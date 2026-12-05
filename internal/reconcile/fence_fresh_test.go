package reconcile

import (
	"context"
	"errors"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/metrics"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// RPO 0 (5/5): the failover decision is taken on data that is final, and
// positions are compared within one timeline.

// Once the old primary is fenced no commit can be acknowledged any more, so
// the members' positions are final: a member found ahead of self at that
// point holds an acknowledged commit self lacks, and self must not promote.
func TestStepNoLeader_MemberAheadAfterFencingRefuses(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		// b's announcement predates commit X.
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
	}
	r, pg, f := replicaNode("a", 100, store)
	f.onFence = func() {
		// While a fences, b re-announces the position it really holds: it
		// acknowledged X (LSN 150) before "old" was stopped.
		store.members = []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 150}}
	}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted at LSN 100 while sync member b holds 150 after the old primary was fenced: acknowledged commit lost")
	}
}

// The old primary is fenced FIRST: fencing a live standby before it stops the
// standby's VM and destroys the copy of a commit only it acknowledged.
func TestStepNoLeader_FencesKeyLeaderFirst(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
	}
	r, _, f := replicaNode("a", 100, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.names) == 0 || f.names[0] != "old" {
		t.Fatalf("fence order %v: the old primary must be fenced before any live standby", f.names)
	}
}

// Only the old primary is fenced before the freshness wait: a standby that
// never re-announces must not have been stopped while the decision is open.
func TestStepNoLeader_StaleAnnouncementAfterFenceRefuses(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		frozen:  map[string]bool{"b": true}, // b's last announcement is older than the fence
	}
	r, pg, f := replicaNode("a", 100, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || store.campaigned != 0 {
		t.Fatal("promoted on an announcement made before the old primary was fenced")
	}
	if len(f.names) != 1 || f.names[0] != "old" {
		t.Fatalf("fenced %v: only the old primary may be stopped while waiting for b", f.names)
	}
}

// A member that disappears while we wait is as bad as a stale one.
func TestStepNoLeader_MemberGoneAfterFenceRefuses(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
	}
	r, pg, f := replicaNode("a", 100, store)
	f.onFence = func() { store.members = []dcs.Member{{Name: "a", LSN: 100}} }
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted {
		t.Fatal("promoted although sync member b vanished after the fence")
	}
}

// Our own position can move while fencing (WAL received up to the stop): the
// decision uses the position read after the fence.
func TestStepNoLeader_OwnPositionReadAfterFence(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
	}
	r, pg, f := replicaNode("a", 100, store)
	f.onFence = func() {
		// a keeps receiving WAL until the old primary stops (130), b announces 120.
		pg.lsn = 130
		store.members = []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 120}}
	}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted {
		t.Fatal("a held 130 after the fence (b: 120) but was judged on its stale announced 100")
	}
}

func TestStepNoLeader_ResetsOverridesGauge(t *testing.T) {
	metrics.SyncCommitOverrides.Set(7)
	store := &fakeDCS{members: []dcs.Member{{Name: "a", LSN: 1}}}
	r, _, _ := replicaNode("a", 1, store)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	var m dto.Metric
	if err := metrics.SyncCommitOverrides.Write(&m); err != nil {
		t.Fatal(err)
	}
	if got := m.GetGauge().GetValue(); got != 0 {
		t.Fatalf("overrides gauge = %v after a no-leader pass, want 0", got)
	}
}

// Timeline rules. The key records the timeline of the leader that wrote it.

func tlStore(keyTL uint32, a, b dcs.Member) *fakeDCS {
	return &fakeDCS{
		sync:    &dcs.SyncState{Leader: "old", Members: []string{"a", "b"}, Timeline: keyTL},
		syncRev: 1,
		members: []dcs.Member{a, b},
	}
}

func TestStepNoLeader_PeerOnOtherTimelineRefuses(t *testing.T) {
	store := tlStore(2,
		dcs.Member{Name: "a", LSN: 100, Timeline: 2},
		dcs.Member{Name: "b", LSN: 50, Timeline: 3})
	r, pg, f := replicaNode("a", 100, store)
	pg.timeline = 2
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("promoted=%v fenced=%d with a sync member on timeline 3 while the key is on 2", pg.promoted, f.calls)
	}
}

func TestStepNoLeader_SelfOnOtherTimelineRefuses(t *testing.T) {
	store := tlStore(2,
		dcs.Member{Name: "a", LSN: 100, Timeline: 1},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	r, pg, f := replicaNode("a", 100, store)
	pg.timeline = 1
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("promoted=%v fenced=%d on timeline 1 while the key is on 2", pg.promoted, f.calls)
	}
}

func TestStepNoLeader_SameTimelinePromotes(t *testing.T) {
	store := tlStore(2,
		dcs.Member{Name: "a", LSN: 100, Timeline: 2},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	r, pg, _ := replicaNode("a", 100, store)
	pg.timeline = 2
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted {
		t.Fatal("did not promote with every member on the key's timeline")
	}
}

// Without a key the legacy rule compares (timeline, LSN): a higher timeline
// wins even with a lower LSN, a lower timeline never wins on LSN alone.
func TestIsMostAdvanced_TimelineBeforeLSN(t *testing.T) {
	r := New(&fakePG{}, &fakeDCS{}, &fakeFencer{}, 0, quietLog())
	snap := Snapshot{
		Self:    dcs.Member{Name: "a", LSN: 900, Timeline: 1},
		Members: []dcs.Member{{Name: "b", LSN: 10, Timeline: 2}},
	}
	if r.isMostAdvanced(snap) {
		t.Fatal("a (timeline 1, LSN 900) judged ahead of b (timeline 2, LSN 10)")
	}
	snap.Self.Timeline = 2
	if !r.isMostAdvanced(snap) {
		t.Fatal("a (timeline 2, LSN 900) not ahead of b (timeline 2, LSN 10)")
	}
}

// Leader side: the timeline is written into the key, and only members that
// stream from this primary enter the synchronous set.

func streamLeader(streamErr error, notStreaming ...string) (*Reconciler, *fakePG, *fakeDCS) {
	pg := &fakePG{role: postgres.RolePrimary, lsn: 500, timeline: 4, notStreaming: notStreaming, streamErr: streamErr}
	store := &fakeDCS{
		leader: dcs.Member{Name: "l", DC: "dc1"}, hasLeader: true,
		members: []dcs.Member{
			{Name: "l", DC: "dc1"}, {Name: "x", DC: "dc2"}, {Name: "y", DC: "dc3"},
		},
	}
	r := New(pg, store, &fakeFencer{}, 0, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "l", DC: "dc1"} })
	return r, pg, store
}

func TestOffDCStandbys_OnlyStreamingMembersEnterTheSet(t *testing.T) {
	r, pg, store := streamLeader(nil, "y")
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := pg.syncStandbys; len(got) != 1 || got[0] != "x" {
		t.Fatalf("synchronous_standby_names = %v, want only the streaming x", got)
	}
	if store.sync == nil || len(store.sync.Members) != 1 || store.sync.Members[0] != "x" {
		t.Fatalf("key = %+v, want Members [x]", store.sync)
	}
	if store.sync.Timeline != 4 {
		t.Fatalf("key timeline = %d, want the leader's 4", store.sync.Timeline)
	}
}

func TestOffDCStandbys_ReadFailureLeavesTheSetUntouched(t *testing.T) {
	r, pg, store := streamLeader(errors.New("pg down"))
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.configured != 0 || store.writes != 0 {
		t.Fatalf("configured=%d key writes=%d after a failed pg_stat_replication read", pg.configured, store.writes)
	}
}

// A read error while waiting for the announcements is a refusal, whether it
// hits the baseline read or a poll. The Members call numbers are taken from the
// fence hook (the call counter when the old primary is stopped), so the test
// does not depend on how many reads observe makes.
func TestStepNoLeader_MembersReadErrorAfterFenceRefuses(t *testing.T) {
	for _, offset := range []int{1, 2} { // 1: baseline read, 2: first poll
		store := &fakeDCS{
			sync:    keyed("old", "a", "b"),
			syncRev: 1,
			members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		}
		r, pg, f := replicaNode("a", 100, store)
		f.onFence = func() {
			store.membersErr = map[int]error{store.membersN + offset: errors.New("etcd down")}
		}
		if err := r.step(context.Background()); err != nil {
			t.Fatal(err)
		}
		if pg.promoted {
			t.Fatalf("promoted although the members read %d after the fence failed", offset)
		}
	}
}

// A member that announces late, inside the bounded wait, is accepted.
func TestStepNoLeader_LateAnnouncementWithinTheWaitPromotes(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		frozen:  map[string]bool{"b": true},
	}
	r, pg, _ := replicaNode("a", 100, store)
	sleeps := 0
	r.sleep = func(context.Context, time.Duration) {
		sleeps++
		if sleeps == 3 {
			store.frozen = nil // b announces
		}
	}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The first bump after b unfreezes is not trusted, the second is: 3 + 1 sleeps.
	if !pg.promoted || sleeps != 4 {
		t.Fatalf("promoted=%v after %d sleeps, want promotion after 4", pg.promoted, sleeps)
	}
}

// The wait is bounded: a silent member costs about three periods of sleep.
func TestStepNoLeader_WaitIsBounded(t *testing.T) {
	store := &fakeDCS{
		sync:    keyed("old", "a", "b"),
		syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 100}, {Name: "b", LSN: 90}},
		frozen:  map[string]bool{"b": true},
	}
	r, _, _ := replicaNode("a", 100, store)
	r.period = 50 * time.Millisecond
	var total time.Duration
	r.sleep = func(_ context.Context, d time.Duration) { total += d }
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if total < 150*time.Millisecond || total > 165*time.Millisecond {
		t.Fatalf("slept %s for a silent member, want about 3 x 50ms", total)
	}
}

// The timeline check on the candidate itself stands alone: here self is AHEAD
// of its peer by (timeline, LSN) but runs on 3 while the key records 2.
func TestStepNoLeader_SelfAheadOnOtherTimelineRefuses(t *testing.T) {
	store := tlStore(2,
		dcs.Member{Name: "a", LSN: 100, Timeline: 3},
		dcs.Member{Name: "b", LSN: 50, Timeline: 2})
	r, pg, f := replicaNode("a", 100, store)
	pg.timeline = 3
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.promoted || f.calls != 0 {
		t.Fatalf("promoted=%v fenced=%d on timeline 3 while the key is on 2", pg.promoted, f.calls)
	}
}

// With no off-DC member there is nothing to ask pg_stat_replication about.
func TestOffDCStandbys_NoCandidateSkipsTheQuery(t *testing.T) {
	r, pg, store := streamLeader(nil)
	store.members = []dcs.Member{{Name: "l", DC: "dc1"}, {Name: "m", DC: "dc1"}}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.streamCalls != 0 {
		t.Fatalf("StreamingAmong called %d times with no off-DC candidate", pg.streamCalls)
	}
}
