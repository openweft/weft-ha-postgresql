package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

// A failed key write must stop the leader BEFORE Postgres is touched, at every
// phase: Postgres must never run ahead of the record.
func TestStepAsLeader_WriteFailureLeavesPostgresUntouched(t *testing.T) {
	members := func(names ...string) []dcs.Member {
		out := []dcs.Member{{Name: "n1", DC: "dc-a"}}
		for _, n := range names {
			out = append(out, offDC(n, 500))
		}
		return out
	}
	cases := []struct {
		name   string
		st     *dcs.SyncState
		live   []dcs.Member
		inForc []string // list Postgres already runs (tick B/C follow tick A)
		maxCfg int      // tick B re-applies the target it verifies, idempotently
	}{
		{"takeover", keyed("old", "n2"), members("n2"), nil, 0},
		{"first boot", nil, members("n2"), nil, 0},
		{"add", keyed("n1", "n2"), members("n2", "n3"), nil, 0},
		{"clear stale pending", &dcs.SyncState{Leader: "n1", Members: []string{"n2"}, Pending: &dcs.SyncPending{Members: []string{"n2"}}}, members("n2"), nil, 0},
		{"tick A", keyed("n1", "n2", "n3"), members("n2"), nil, 0},
		{"tick B", &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}}}, members("n2"), []string{"n2"}, 1},
		{"tick C", &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}, members("n2"), []string{"n2"}, 0},
	}
	for _, tc := range cases {
		store := &fakeDCS{sync: tc.st, syncRev: 1, members: tc.live, writeErr: errors.New("etcd down")}
		if tc.st == nil {
			store.syncRev = 0
		}
		r, pg := leaderNode(store, 500)
		pg.syncStandbys = tc.inForc
		if err := r.step(context.Background()); err == nil {
			t.Errorf("%s: write failure was swallowed", tc.name)
		}
		if pg.configured > tc.maxCfg || fmt.Sprint(pg.syncStandbys) != fmt.Sprint(tc.inForc) {
			t.Errorf("%s: Postgres reconfigured (%v) although the key was not written", tc.name, pg.syncStandbys)
		}
	}
}

// A Pending left by an earlier target is replaced, never resumed: its LSN
// belongs to another removal.
func TestStepAsLeader_StalePendingIsRestarted(t *testing.T) {
	for name, stale := range map[string][]string{"shorter": {"n2"}, "same length, other names": {"n2", "n4"}} {
		store := &fakeDCS{
			sync:    &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3", "n4"}, Pending: &dcs.SyncPending{Members: stale, LSN: 99}},
			syncRev: 1,
			members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500), offDC("n3", 500)},
		}
		r, _ := leaderNode(store, 500)
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		p := store.sync.Pending
		if p == nil || fmt.Sprint(p.Members) != "[n2 n3]" || p.LSN != 0 {
			t.Errorf("%s: pending = %+v, want {[n2 n3] 0}", name, p)
		}
		if len(store.sync.Members) != 3 {
			t.Errorf("%s: Members changed during restart: %v", name, store.sync.Members)
		}
	}
}

// Desired set equal to Members: a leftover Pending is cleared.
func TestStepAsLeader_StalePendingClearedWhenSetIsStable(t *testing.T) {
	store := &fakeDCS{
		sync:    &dcs.SyncState{Leader: "n1", Members: []string{"n2"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 5}},
		syncRev: 1,
		members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 1)},
	}
	r, _ := leaderNode(store, 50)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.sync.Pending != nil || fmt.Sprint(store.sync.Members) != "[n2]" {
		t.Fatalf("key = %+v, want Pending cleared and Members [n2]", store.sync)
	}
}

// A member whose own LSN is not yet observed cannot prove it is the most
// advanced, even when it is the only member.
func TestStepNoLeader_OwnLSNUnobservedBlocks(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a"), syncRev: 1, members: []dcs.Member{{Name: "a", LSN: 0}}}
	r, pg, _ := replicaNode("a", 0, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted with an unobserved own LSN")
	}
}
