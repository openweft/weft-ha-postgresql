package reconcile

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// RPO 0 (5/5), review round: a single etcd bump past the post-fence base may
// carry a position read before the fence; timeline 0 is "unknown"; a promotion
// must not strand the key on the old timeline.

// scriptedAfterFence makes the Members answers after the fence follow script
// (1-based; the last entry repeats). Entry 1 is the post-fence base read.
func scriptedAfterFence(store *fakeDCS, f *fakeFencer, script []struct {
	ver int64
	lsn uint64
}) {
	fenced := false
	n := 0
	f.onFence = func() { fenced = true }
	store.script = func(_ int, out []dcs.Member) []dcs.Member {
		if !fenced {
			return out
		}
		n++
		e := script[min(n, len(script))-1]
		for i := range out {
			switch out[i].Name {
			case "a":
				out[i].Version = 10
			case "b":
				out[i].Version, out[i].LSN = e.ver, e.lsn
			}
		}
		return out
	}
}

// b's Put that was in flight at the fence carries a pre-fence position (LSN 90)
// but bumps its ModRevision. Trusting that first bump promotes a at 100 while b
// acknowledged 150: the second bump (LSN 150) is the first one read after the
// fence.
func TestStepNoLeader_FirstBumpPastBaseIsNotFresh(t *testing.T) {
	for _, tc := range []struct {
		name    string
		secondL uint64
		promote bool
	}{
		{"second announcement holds an acknowledged commit", 150, false},
		{"second announcement confirms nothing is ahead", 90, true},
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
		}{{10, 90}, {11, 90}, {12, tc.secondL}})
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if pg.promoted != tc.promote {
			t.Errorf("%s: promoted=%v, want %v", tc.name, pg.promoted, tc.promote)
		}
	}
}

// Timeline 0 is unknown and refuses, like LSN 0 — with a legacy key (timeline 0)
// and with a real one.
func TestStepNoLeader_UnknownOwnTimelineRefuses(t *testing.T) {
	for _, keyTL := range []uint32{0, 2} {
		store := tlStore(keyTL,
			dcs.Member{Name: "a", LSN: 100, Timeline: 2},
			dcs.Member{Name: "b", LSN: 50, Timeline: 2})
		store.rawTimelines = true
		r, pg, f := replicaNode("a", 100, store)
		pg.timelineUnknown = true
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if pg.promoted || f.calls != 0 {
			t.Errorf("key timeline %d: promoted=%v fenced=%d with own timeline unknown", keyTL, pg.promoted, f.calls)
		}
	}
}

func TestStepNoLeader_MemberWithUnknownTimelineRefuses(t *testing.T) {
	for _, keyTL := range []uint32{0, 1} {
		store := tlStore(keyTL,
			dcs.Member{Name: "a", LSN: 100, Timeline: 1},
			dcs.Member{Name: "b", LSN: 50}) // announced no timeline
		store.rawTimelines = true
		r, pg, f := replicaNode("a", 100, store)
		pg.timeline = 1
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if pg.promoted || f.calls != 0 {
			t.Errorf("key timeline %d: promoted=%v fenced=%d with member b's timeline unknown", keyTL, pg.promoted, f.calls)
		}
	}
}

// A key written before timelines existed (timeline 0) skips the key-equality
// checks only; with every timeline known the node still promotes.
func TestStepNoLeader_LegacyKeyWithKnownTimelinesPromotes(t *testing.T) {
	store := tlStore(0,
		dcs.Member{Name: "a", LSN: 100, Timeline: 2},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	store.rawTimelines = true // keep the key at timeline 0
	r, pg, _ := replicaNode("a", 100, store)
	pg.timeline = 2
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted {
		t.Fatal("a legacy key with every timeline known must not block the promotion")
	}
}

// The peer-timeline gate of keyedGate on its own: b is BEHIND a by timeline, so
// ahead() would let a win; only the "member not on the key's timeline" rule
// refuses (positions on another timeline are not comparable).
func TestStepNoLeader_PeerBehindOnOtherTimelineRefuses(t *testing.T) {
	store := tlStore(3,
		dcs.Member{Name: "a", LSN: 100, Timeline: 3},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	r, pg, f := replicaNode("a", 100, store)
	pg.timeline = 3
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("promoted=%v fenced=%d with sync member b on timeline 2 while the key is on 3", pg.promoted, f.calls)
	}
}

func TestIsMostAdvanced_RefusesAnUnknownTimeline(t *testing.T) {
	r := New(&fakePG{}, &fakeDCS{}, &fakeFencer{}, 0, quietLog())
	for name, snap := range map[string]Snapshot{
		"self": {Self: dcs.Member{Name: "a", LSN: 900},
			Members: []dcs.Member{{Name: "b", LSN: 10, Timeline: 1}}},
		"peer": {Self: dcs.Member{Name: "a", LSN: 900, Timeline: 1},
			Members: []dcs.Member{{Name: "b", LSN: 10}}},
	} {
		if r.isMostAdvanced(snap) {
			t.Errorf("%s with timeline 0 judged most advanced", name)
		}
	}
}

// A leader whose timeline it could not read writes no key and touches no
// synchronous_standby_names: a key with timeline 0 would switch every
// timeline check off.
func TestLeader_UnknownTimelineWritesNoKey(t *testing.T) {
	r, pg, store := streamLeader(nil)
	pg.timelineUnknown = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.writes != 0 || pg.configured != 0 {
		t.Fatalf("key writes=%d configured=%d with the own timeline unknown", store.writes, pg.configured)
	}
}

// Liveness: after a promotion the key still names the previous timeline. The
// new leader rewrites it, otherwise no candidate could ever match it once this
// primary dies.
func TestPromotionThenLeaderDeathStillElectsACandidate(t *testing.T) {
	store := &fakeDCS{
		leader: dcs.Member{Name: "l", DC: "dc1"}, hasLeader: true,
		members: []dcs.Member{{Name: "l", DC: "dc1"}, {Name: "x", DC: "dc2"}},
		sync:    &dcs.SyncState{Leader: "l", Members: []string{"x"}, Timeline: 1},
		syncRev: 1,
	}
	// l was promoted: it now runs on timeline 2 while the key says 1.
	pgL := &fakePG{role: postgres.RolePrimary, lsn: 500, timeline: 2}
	rl := New(pgL, store, &fakeFencer{}, 0, quietLog())
	rl.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "l", DC: "dc1"} })
	if err := rl.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.sync.Timeline != 2 || len(store.sync.Members) != 1 || store.sync.Members[0] != "x" {
		t.Fatalf("key after the leader's pass = %+v, want Members [x] on timeline 2", store.sync)
	}

	// l dies; x, which followed it onto timeline 2, campaigns.
	store.hasLeader = false
	store.members = []dcs.Member{{Name: "x", DC: "dc2", LSN: 500, Timeline: 2}}
	pgX := &fakePG{role: postgres.RoleReplica, lsn: 500, timeline: 2}
	rx := New(pgX, store, &fakeFencer{}, time.Second, quietLog())
	rx.sleep = func(context.Context, time.Duration) {}
	rx.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "x", DC: "dc2"} })
	if err := rx.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pgX.promoted {
		t.Fatal("no candidate could be elected after the leader's promotion and death")
	}
}

// A leader already on the key's timeline does not rewrite it.
func TestLeader_KeyOnItsTimelineIsNotRewritten(t *testing.T) {
	r, _, store := streamLeader(nil)
	store.sync = &dcs.SyncState{Leader: "l", Members: []string{"x", "y"}, Timeline: 4}
	store.syncRev = 1
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.writes != 0 {
		t.Fatalf("key rewritten %d times although it already names timeline 4", store.writes)
	}
}

// The campaign refusal for an unknown own timeline is the one that fires (it is
// logged), not a later gate that happens to refuse the same node.
func TestStepNoLeader_UnknownOwnTimelineIsRefusedAtTheCampaignGate(t *testing.T) {
	store := tlStore(0,
		dcs.Member{Name: "a", LSN: 100, Timeline: 2},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	store.rawTimelines = true
	var buf bytes.Buffer
	r, pg, _ := replicaNode("a", 100, store)
	r.log = slog.New(slog.NewTextHandler(&buf, nil))
	pg.timelineUnknown = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "own timeline not yet observed") {
		t.Fatalf("campaign gate did not refuse on the unknown own timeline; log:\n%s", buf.String())
	}
}

// A solo member with an unknown timeline is not "most advanced" by default.
func TestIsMostAdvanced_SoloWithUnknownTimelineRefuses(t *testing.T) {
	r := New(&fakePG{}, &fakeDCS{}, &fakeFencer{}, 0, quietLog())
	if r.isMostAdvanced(Snapshot{Self: dcs.Member{Name: "a", LSN: 900}}) {
		t.Fatal("a node with no known timeline and no peer judged most advanced")
	}
}

// A failed rewrite of the key after a promotion is reported, and the
// synchronous set is left alone.
func TestLeader_KeyTimelineRewriteFailureIsReported(t *testing.T) {
	r, pg, store := streamLeader(nil)
	store.sync = &dcs.SyncState{Leader: "l", Members: []string{"x"}, Timeline: 3} // pg is on 4
	store.syncRev = 1
	store.writeErr = errors.New("etcd down")
	if err := r.step(context.Background()); err == nil {
		t.Fatal("a failed key rewrite was swallowed")
	}
	if pg.configured != 0 {
		t.Fatalf("configured %d times after a failed key write", pg.configured)
	}
}
