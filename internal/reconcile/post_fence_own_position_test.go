package reconcile

import (
	"context"
	"errors"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

// The own position is re-read after the old primary was fenced. A node that can
// no longer vouch for it then (the WAL gate closed, the timeline unknown, a read
// error) must refuse, not promote on the value it read before the fence. The
// first row is the control: the same scenario without a change promotes.
func TestStepNoLeader_OwnPositionLostAfterFencingRefuses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		after   func(pg *fakePG)
		promote bool
	}{
		{"control: position still readable", func(*fakePG) {}, true},
		{"LSN reads 0 (gate closed)", func(pg *fakePG) { pg.lsn = 0 }, false},
		{"LSN read fails", func(pg *fakePG) { pg.flushErr = errors.New("pg down") }, false},
		{"timeline reads 0", func(pg *fakePG) { pg.timelineUnknown = true }, false},
		{"timeline read fails", func(pg *fakePG) { pg.timelineErr = errors.New("pg down") }, false},
	} {
		store := &fakeDCS{
			sync:    keyed("old", "a", "b"),
			syncRev: 1,
			members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		}
		r, pg, f := replicaNode("a", 100, store)
		scriptedAfterFence(store, f, []struct {
			ver int64
			lsn uint64
		}{{10, 90}, {11, 90}, {12, 90}})
		fence := f.onFence
		f.onFence = func() { fence(); tc.after(pg) }
		if err := r.step(context.Background()); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if pg.promoted != tc.promote {
			t.Errorf("%s: promoted=%v, want %v", tc.name, pg.promoted, tc.promote)
		}
		// The refusal comes right after the old primary's fence: no standby is
		// stopped on a decision this node cannot stand behind.
		if !tc.promote && len(f.names) != 1 {
			t.Errorf("%s: fenced %v, want only the old primary", tc.name, f.names)
		}
	}
}

// The same refusal, read at the function that owns it: a downstream gate also
// refuses an unknown own timeline, so the end-to-end test above cannot tell
// which layer refused. freshAfterFence itself must say "not fresh".
func TestFreshAfterFence_OwnPositionLostIsNotFresh(t *testing.T) {
	for _, tc := range []struct {
		name  string
		after func(pg *fakePG)
		ok    bool
	}{
		{"control: readable", func(*fakePG) {}, true},
		{"LSN 0", func(pg *fakePG) { pg.lsn = 0 }, false},
		{"LSN error", func(pg *fakePG) { pg.flushErr = errors.New("down") }, false},
		{"timeline 0", func(pg *fakePG) { pg.timelineUnknown = true }, false},
		{"timeline error", func(pg *fakePG) { pg.timelineErr = errors.New("down") }, false},
	} {
		store := &fakeDCS{
			sync:    keyed("old", "a", "b"),
			syncRev: 1,
			members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		}
		r, pg, f := replicaNode("a", 100, store)
		scriptedAfterFence(store, f, []struct {
			ver int64
			lsn uint64
		}{{10, 90}, {11, 90}, {12, 90}})
		if err := f.Fence(context.Background(), "old"); err != nil {
			t.Fatal(err)
		}
		tc.after(pg)
		snap := Snapshot{Self: dcs.Member{Name: "a", LSN: 100, Timeline: 1}, LocalLSN: 100}
		_, ok := r.freshAfterFence(context.Background(), snap, *store.sync)
		if ok != tc.ok {
			t.Errorf("%s: ok=%v, want %v", tc.name, ok, tc.ok)
		}
	}
}
