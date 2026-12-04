package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

func shrinkTickB() *dcs.SyncState {
	return &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}}}
}

// D1: tick B must not record the position unless the shrunk list is confirmed
// live. A swallowed ALTER SYSTEM failure used to record Pending.LSN anyway, so
// the key could later shrink while Postgres still waited on the old list.
func TestShrinkTickB_ConfigureFailureDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.configErr = errors.New("alter system failed")
	if err := r.step(context.Background()); err == nil {
		t.Fatal("the configure failure was swallowed")
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: the position was recorded although the list was not applied", p)
	}
}

func TestShrinkTickB_ListNotInForceDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.notInForce = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: recorded although current_setting does not show the new list", p)
	}
}

func TestShrinkTickB_RecordsPositionOnceInForce(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, _ := leaderNode(store, 777)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p := store.sync.Pending; p == nil || p.LSN != 777 {
		t.Fatalf("pending = %+v, want the position 777", p)
	}
}

// Tick C must not shrink the key while the target list is not in force.
func TestShrinkTickC_ListNotInForceKeepsKey(t *testing.T) {
	st := &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}
	store := &fakeDCS{sync: st, syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.notInForce = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sync.Members) != "[n2 n3]" {
		t.Fatalf("key shrunk to %v while the target list was not in force", store.sync.Members)
	}
}

// D2: a rival that rewrites the key while this candidate fences must stop the
// promotion.
func TestStepNoLeader_KeyChangedDuringFencingAborts(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a", "b"), syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, f := replicaNode("a", 900, store)
	f.onFence = func() { store.syncRev++ }
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || store.campaigned != 0 {
		t.Fatalf("promoted=%v campaigned=%d although the sync key moved during fencing", pg.promoted, store.campaigned)
	}
}

func TestStepNoLeader_KeyUnreadableAfterFencingAborts(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a", "b"), syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, f := replicaNode("a", 900, store)
	f.onFence = func() { store.syncErr = errors.New("etcd down") }
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted without being able to re-read the key")
	}
}

// P1: the inherited list (Members minus self) is in force BEFORE pg_promote, so
// the new primary never acknowledges a commit asynchronously.
func TestStepNoLeader_SyncListIsSetBeforePromote(t *testing.T) {
	var ev []string
	store := &fakeDCS{sync: keyed("old", "a", "b"), syncRev: 1, events: &ev,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, _ := replicaNode("a", 900, store)
	pg.events = &ev
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(ev); got != "[pg:[b] pg:promote]" {
		t.Fatalf("events = %s, want the list set before the promote", got)
	}
}

func TestStepNoLeader_NoKeyPromotesWithStrictPlaceholder(t *testing.T) {
	var ev []string
	store := &fakeDCS{events: &ev, members: []dcs.Member{{Name: "a", LSN: 900}}}
	r, pg, _ := replicaNode("a", 900, store)
	pg.events = &ev
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(ev); got != "[pg:[] pg:promote]" {
		t.Fatalf("events = %s, want an empty (strict) list before the promote", got)
	}
}

func TestStepNoLeader_ConfigureFailureAbortsPromotion(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a", "b"), syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, _ := replicaNode("a", 900, store)
	pg.configErr = errors.New("alter system failed")
	if err := r.step(context.Background()); err == nil {
		t.Fatal("configure failure swallowed")
	}
	if pg.promoted {
		t.Fatal("promoted although synchronous_standby_names could not be set")
	}
}

// Tick B records nothing when the position cannot be taken: an error or a zero
// LSN is not a position.
func TestShrinkTickB_UnusablePositionIsNotRecorded(t *testing.T) {
	for name, set := range map[string]func(*fakePG){
		"flush error": func(pg *fakePG) { pg.flushErr = errors.New("flush failed") },
		"zero lsn":    func(pg *fakePG) { pg.lsn = 0 },
	} {
		store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
		r, pg := leaderNode(store, 500)
		set(pg)
		err := r.step(context.Background())
		if (name == "flush error") != (err != nil) {
			t.Errorf("%s: step error = %v", name, err)
		}
		if store.writes != 0 {
			t.Errorf("%s: the key was written (%d) without a usable position", name, store.writes)
		}
	}
}

// With no key, a node that is the most advanced may promote, but an unreadable
// key on the post-fencing re-read must still stop it.
func TestStepNoLeader_NoKeyUnreadableAfterFencingAborts(t *testing.T) {
	store := &fakeDCS{members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, f := replicaNode("a", 900, store)
	f.onFence = func() { store.syncErr = errors.New("etcd down") }
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted although the key became unreadable while fencing")
	}
}

// An unreadable key from the start is "nobody promotes", never "first boot".
func TestStepNoLeader_UnreadableKeyBlocksLegacyPromotion(t *testing.T) {
	store := &fakeDCS{syncErr: errors.New("etcd down"), members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, f := replicaNode("a", 900, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("promoted=%v fenced=%d with an unreadable key", pg.promoted, f.calls)
	}
}
