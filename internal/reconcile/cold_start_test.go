package reconcile

import (
	"context"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

// Full-cluster cold start: every member restarted, none has a walreceiver, the
// old leader is gone. Each node runs its own reconciler against the same
// announcements. Exactly one must promote, the most advanced as (timeline, LSN).
func TestColdStart_FullClusterElectsExactlyOne(t *testing.T) {
	type node struct {
		name string
		lsn  uint64
		tl   uint32
	}
	for _, tc := range []struct {
		name     string
		nodes    []node
		unknown  bool // every node announces timeline 0 (round 1 behaviour without a persisted value)
		winner   string
		keyTL    uint32
		rawStore bool
	}{
		{"all on the same timeline, no receiver", []node{{"a", 100, 3}, {"b", 120, 3}, {"c", 110, 3}}, false, "b", 3, false},
		{"equal LSN: the lowest name", []node{{"a", 120, 3}, {"b", 120, 3}, {"c", 110, 3}}, false, "a", 3, false},
		// Negative control: the state before the persisted timeline. Everybody
		// announces 0 and nobody may promote: this is the deadlock.
		{"negative control: every member announces timeline 0", []node{{"a", 100, 0}, {"b", 120, 0}, {"c", 110, 0}}, true, "", 3, true},
		// One member still on the parent timeline: its WAL beyond the switch point
		// is not comparable without the lineage, so it is refused, not admitted.
		{"a member on the parent timeline is refused (needs lineage)", []node{{"a", 100, 3}, {"b", 120, 3}, {"c", 130, 2}}, false, "", 3, false},
	} {
		promoted := 0
		who := ""
		for _, self := range tc.nodes {
			var ms []dcs.Member
			for _, n := range tc.nodes {
				ms = append(ms, dcs.Member{Name: n.name, LSN: n.lsn, Timeline: n.tl})
			}
			store := &fakeDCS{
				sync:         &dcs.SyncState{Leader: "old", Members: []string{"a", "b", "c"}, Timeline: tc.keyTL},
				syncRev:      1,
				members:      ms,
				rawTimelines: tc.rawStore,
			}
			r, pg, _ := replicaNode(self.name, self.lsn, store)
			pg.timeline, pg.timelineUnknown = self.tl, tc.unknown
			if err := r.step(context.Background()); err != nil {
				t.Fatalf("%s/%s: %v", tc.name, self.name, err)
			}
			if pg.promoted {
				promoted++
				who = self.name
			}
		}
		wantN := 1
		if tc.winner == "" {
			wantN = 0
		}
		if promoted != wantN || who != tc.winner {
			t.Errorf("%s: %d promoted (%q), want %d (%q)", tc.name, promoted, who, wantN, tc.winner)
		}
	}
}
