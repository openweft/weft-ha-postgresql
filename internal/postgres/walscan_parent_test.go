package postgres

import (
	"testing"
)

// go-supervise#10 r22: the descendants of T are exactly the ids the history file
// lists after T (ids skip, 2->4), and each one is scanned from its OWN parent's
// switch point, the entry before it in that file, not from U-1's.
func TestLineageDescendants_ParentsFollowTheHistoryChain(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		name string
		l    lineage
		t    uint32
		want []descendant
	}{
		{"ids skip: 3 is not a descendant", lineage{Switch: map[uint32]uint64{1: 10, 2: 20}, Max: 4}, 1,
			[]descendant{{2, 10}, {4, 20}}},
		{"the parent is not U-1", lineage{Switch: map[uint32]uint64{2: 10, 3: 20}, Max: 5}, 2,
			[]descendant{{3, 10}, {5, 20}}},
		{"M skips too", lineage{Switch: map[uint32]uint64{2: 10, 4: 30}, Max: 9}, 2,
			[]descendant{{4, 10}, {9, 30}}},
		{"the first descendant's parent is T itself", lineage{Switch: map[uint32]uint64{1: 5, 2: 10, 3: 20}, Max: 4}, 3,
			[]descendant{{4, 20}}},
	} {
		got := tc.l.descendants(tc.t)
		if len(got) != len(tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
			}
		}
	}
}

// A file of U below the segment of S_p (p = U's parent) is a copy or stale:
// the scan of U starts at max(S_T, S_p).
func TestScanLineage_DescendantStartsAtItsParentsSwitchPoint(t *testing.T) {
	defer failOnPanic(t)
	seg := testGeom.Seg
	// History 2 -> 3 -> 5: S_2 inside segment 3, S_3 at the start of segment 6.
	l := lineage{Switch: map[uint32]uint64{2: segS*seg + endOff, 3: 6 * seg}, Max: 5}
	scan := func(dir string) (bool, error) {
		return scanLineage(dir, tlT, l.descendants(tlT), l.Switch[tlT], testGeom)
	}
	// 5 is in the history, but its parent is 3 (switch at segment 6), not 4.
	dir := t.TempDir()
	put(t, dir, 5, newSeg(testGeom, 5, 4), "")
	if got, err := scan(dir); got || err != nil {
		t.Errorf("a file of 5 below S_3 counted: holds = %v, err = %v", got, err)
	}
	put(t, dir, 5, newSeg(testGeom, 5, 6), "")
	if got, err := scan(dir); !got || err != nil {
		t.Errorf("a file of 5 at S_3 ignored: holds = %v, err = %v", got, err)
	}
	// 3 left 2 at S_2, so a file of 3 from the segment after it counts.
	dir = t.TempDir()
	put(t, dir, 3, newSeg(testGeom, 3, segS+1), "")
	if got, err := scan(dir); !got || err != nil {
		t.Errorf("a file of 3 after S_2 ignored: holds = %v, err = %v", got, err)
	}
	// Rule 0(b) at the segment of S_3 when it is mid-segment: the chain must go on
	// past S_3's offset, and a file of 5 in an earlier segment is not looked at.
	l.Switch[3] = 6*seg + endOff
	dir = t.TempDir()
	put(t, dir, 5, twoRecs(5, 6), "")
	if got, err := scan(dir); got || err != nil {
		t.Errorf("a chain ending at S_3: holds = %v, err = %v", got, err)
	}
	more := twoRecs(5, 6)
	more.rec(200)
	put(t, dir, 5, more, "")
	if got, err := scan(dir); !got || err != nil {
		t.Errorf("a chain going on past S_3: holds = %v, err = %v", got, err)
	}
}
