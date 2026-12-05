package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// RPO 0 (2/2): the durable sync key decides who may promote and which
// standbys the leader may drop. Patroni replication_modes.rst lines 44-109,
// 129-135, 191, 224.

func replicaNode(self string, lsn uint64, store *fakeDCS) (*Reconciler, *fakePG, *fakeFencer) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: lsn}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.sleep = func(context.Context, time.Duration) {} // no real waiting in tests
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: self, DC: "dc-" + self} })
	return r, pg, f
}

func keyed(leader string, members ...string) *dcs.SyncState {
	return &dcs.SyncState{Leader: leader, Members: members}
}

// D3: the most advanced live node is not necessarily a synchronous member; a
// non-member cannot hold every acknowledged commit and must never promote.
func TestStepNoLeader_NonMemberWithHighestLSNCannotPromote(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}},
	}
	r, pg, f := replicaNode("a", 900, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("non-member promoted=%v fenced=%d: it may lack an acknowledged commit", pg.promoted, f.calls)
	}
}

// D4: a synchronous member that is down (absent from the lease-bound member
// list) may hold the acknowledged commit; promotion must wait for it.
func TestStepNoLeader_DownSyncMemberBlocks(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}}, // b is down
	}
	r, pg, _ := replicaNode("a", 100, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted while sync member b is unreachable")
	}
}

// D4: a live member whose LSN is still 0 is "unknown", not "behind".
func TestStepNoLeader_ZeroLSNPeerBlocks(t *testing.T) {
	for name, st := range map[string]*dcs.SyncState{"with key": keyed("old", "a", "b"), "without key": nil} {
		store := &fakeDCS{
			sync: st, syncRev: 1,
			members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 0}},
		}
		r, pg, _ := replicaNode("a", 100, store)
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if pg.promoted {
			t.Errorf("%s: promoted over a peer whose LSN is unknown", name)
		}
	}
}

// D5: the dead old primary is not in the live list; it is fenced from the key.
func TestStepNoLeader_FencesKeyLeader(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
	}
	r, pg, f := replicaNode("a", 100, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted {
		t.Fatal("did not promote")
	}
	if got := strings.Join(f.names, ","); got != "old,b" {
		t.Fatalf("fenced %q, want the key's leader old first, then the live peer b", got)
	}
}

func TestStepNoLeader_FenceFailureOnKeyLeaderRefuses(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a"), syncRev: 1, members: []dcs.Member{{Name: "a", LSN: 100}}}
	r, pg, f := replicaNode("a", 100, store)
	f.failNames = map[string]bool{"old": true}
	if err := r.step(context.Background()); err == nil || pg.promoted {
		t.Fatalf("err=%v promoted=%v: must refuse when the old leader cannot be fenced", err, pg.promoted)
	}
}

func TestStepNoLeader_ReadSyncErrorRefuses(t *testing.T) {
	store := &fakeDCS{syncErr: errors.New("etcd down"), members: []dcs.Member{{Name: "a", LSN: 1}}}
	r, pg, _ := replicaNode("a", 1, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted without being able to read the sync state")
	}
}

func TestStepNoLeader_MostAdvancedMemberPromotes(t *testing.T) {
	store := &fakeDCS{
		sync: keyed("old", "a", "b"), syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 150}},
	}
	r, pg, _ := replicaNode("a", 100, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("a member promoted although member b holds more WAL")
	}
	r2, pg2, _ := replicaNode("b", 150, store)
	if err := r2.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg2.promoted {
		t.Fatal("the most advanced member did not promote")
	}
}

// A lone primary whose lease lapsed (no sync members) may re-promote itself.
func TestStepNoLeader_SoleLeaderWithNoMembersMayRepromote(t *testing.T) {
	store := &fakeDCS{sync: keyed("a"), syncRev: 1, members: []dcs.Member{{Name: "a", LSN: 5}}}
	r, pg, _ := replicaNode("a", 5, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted {
		t.Fatal("sole leader could not re-promote")
	}
}

func leaderNode(store *fakeDCS, lsn uint64) (*Reconciler, *fakePG) {
	pg := &fakePG{role: postgres.RolePrimary, lsn: lsn, events: store.events}
	r := New(pg, store, &fakeFencer{}, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "n1", DC: "dc-a"} })
	store.leader = dcs.Member{Name: "n1", DC: "dc-a"}
	store.hasLeader = true
	return r, pg
}

func offDC(name string, lsn uint64) dcs.Member {
	return dcs.Member{Name: name, DC: "dc-" + name, LSN: lsn}
}

// D6: a leader with no live off-DC standby must never write an empty list: the
// durable members stay, so commits block rather than go asynchronous.
func TestStepAsLeader_NeverShrinksToEmpty(t *testing.T) {
	store := &fakeDCS{sync: keyed("n1", "n2"), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}}}
	r, pg := leaderNode(store, 50)
	for i := 0; i < 3; i++ {
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(pg.syncStandbys) != 1 || pg.syncStandbys[0] != "n2" {
		t.Fatalf("synchronous list = %v, want the previous [n2]", pg.syncStandbys)
	}
	if store.sync.Pending != nil || len(store.sync.Members) != 1 {
		t.Fatalf("key changed: %+v", store.sync)
	}
}

func TestStepAsLeader_StrictKeepWarnsOnceAndAsyncOptInGoesEmpty(t *testing.T) {
	var buf strings.Builder
	store := &fakeDCS{sync: keyed("n1", "n2"), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}}}
	r, _ := leaderNode(store, 50)
	r.log = slog.New(slog.NewTextHandler(&buf, nil))
	for i := 0; i < 4; i++ {
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(buf.String(), "keeping the previous synchronous set"); n != 1 {
		t.Fatalf("warned %d times over 4 ticks, want 1", n)
	}

	store2 := &fakeDCS{sync: keyed("n1", "n2"), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}}}
	r2, pg2 := leaderNode(store2, 50)
	pg2.allowAsync = true
	if err := r2.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(pg2.syncStandbys) != 0 || pg2.configured == 0 {
		t.Fatalf("async opt-in: list=%v configured=%d, want an empty list", pg2.syncStandbys, pg2.configured)
	}
	if len(store2.sync.Members) != 1 {
		t.Fatal("async opt-in must leave the key's Members in place")
	}
}

// Growing: the key must hold a name BEFORE Postgres waits on it.
func TestStepAsLeader_AddWritesKeyBeforePostgres(t *testing.T) {
	var ev []string
	store := &fakeDCS{
		events: &ev, sync: keyed("n1", "n2"), syncRev: 1,
		members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 10), offDC("n3", 10)},
	}
	r, _ := leaderNode(store, 50)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"key:[n2 n3]", "pg:[n2 n3]"}
	if fmt.Sprint(ev) != fmt.Sprint(want) {
		t.Fatalf("order %v, want %v", ev, want)
	}
}

// Shrinking is two-phase: Postgres first, the key keeps the removed name until
// a remaining member reaches the position captured after the change.
func TestStepAsLeader_ShrinkIsTwoPhase(t *testing.T) {
	var ev []string
	store := &fakeDCS{
		events: &ev, sync: keyed("n1", "n2", "n3"), syncRev: 1,
		members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 10)}, // n3 gone
	}
	r, pg := leaderNode(store, 500)
	ctx := context.Background()
	step := func() {
		t.Helper()
		if err := r.step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Tick A: pending recorded, Postgres shrunk, key still guards n3.
	step()
	if fmt.Sprint(ev) != "[key:[n2 n3] pg:[n2]]" {
		t.Fatalf("tick A order %v", ev)
	}
	if len(store.sync.Members) != 2 || store.sync.Pending == nil || store.sync.Pending.LSN != 0 {
		t.Fatalf("tick A key = %+v", store.sync)
	}
	// Tick B: the position is captured.
	step()
	if store.sync.Pending == nil || store.sync.Pending.LSN != 500 {
		t.Fatalf("tick B pending = %+v, want LSN 500", store.sync.Pending)
	}
	// Tick C with n2 still behind (10 < 500): NOT finalised.
	step()
	if len(store.sync.Members) != 2 {
		t.Fatalf("finalised while n2 (LSN 10) had not reached 500: %+v", store.sync)
	}
	// n2 catches up: finalised, Pending cleared.
	store.members[1].LSN = 500
	step()
	if fmt.Sprint(store.sync.Members) != "[n2]" || store.sync.Pending != nil {
		t.Fatalf("final key = %+v", store.sync)
	}
	if fmt.Sprint(pg.syncStandbys) != "[n2]" {
		t.Fatalf("postgres list %v", pg.syncStandbys)
	}
}

// A new leader keeps the previous set (minus itself) and adds the live ones: a
// standby that may hold an acknowledged commit is not dropped at takeover.
func TestStepAsLeader_TakeoverKeepsPreviousMembers(t *testing.T) {
	store := &fakeDCS{
		sync: keyed("old", "n1", "n3"), syncRev: 1,
		members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 10)},
	}
	r, pg := leaderNode(store, 50)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.sync.Leader != "n1" || fmt.Sprint(store.sync.Members) != "[n2 n3]" {
		t.Fatalf("key after takeover = %+v, want leader n1 members [n2 n3]", store.sync)
	}
	if fmt.Sprint(pg.syncStandbys) != "[n2 n3]" {
		t.Fatalf("postgres list %v", pg.syncStandbys)
	}
}

func TestStepAsLeader_ReadSyncErrorLeavesPostgresUntouched(t *testing.T) {
	store := &fakeDCS{syncErr: errors.New("etcd down"), members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 1)}}
	r, pg := leaderNode(store, 5)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.configured != 0 {
		t.Fatal("changed synchronous_standby_names without being able to record it")
	}
}
