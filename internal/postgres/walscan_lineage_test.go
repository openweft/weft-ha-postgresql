package postgres

import (
	"encoding/binary"
	"fmt"
	"testing"
)

// A page timeline inside (T, U] but absent from the history is no evidence.
func TestRule0_PageTimelineOutsideTheLineage(t *testing.T) {
	defer
	// Rule 0(a): history T -> 4 (3 is not an ancestor of 4); a file of 4 whose
	// first page says 3.
	failOnPanic(t)

	dir := t.TempDir()
	put(t, dir, 4, newSeg(testGeom, 3, segS+1), "")
	if got, err := scanT(dir, []uint32{4}, endOff); got || err != nil {
		t.Errorf("0(a) page 3 outside the lineage: holds = %v, err = %v", got, err)
	}
	// Control: the same file with 3 in the lineage.
	if got, err := scanT(dir, []uint32{3, 4}, endOff); !got || err != nil {
		t.Errorf("0(a) page 3 inside the lineage: holds = %v, err = %v", got, err)
	}
	// Rule 0(b): the same at the switch segment.
	dir = t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	u := twoRecs(3, segS)
	u.rec(200)
	put(t, dir, 4, u, "")
	if got, err := scanT(dir, []uint32{4}, endOff); got || err != nil {
		t.Errorf("0(b) page 3 outside the lineage: holds = %v, err = %v", got, err)
	}
	if got, err := scanT(dir, []uint32{3, 4}, endOff); !got || err != nil {
		t.Errorf("0(b) page 3 inside the lineage: holds = %v, err = %v", got, err)
	}
}

// Rule 0(b): a page whose timeline is lower than the previous page's ends the
// walk, so nothing after it is validated.
func TestRule0b_TimelineGoingDownEndsTheWalk(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		name string
		tli1 uint32
		want bool
	}{
		{"same timeline on the next page", 4, true},
		{"timeline above U on the next page", 5, false},
		{"lower timeline on the next page", 3, false},
	} {
		dir := t.TempDir()
		put(t, dir, tlT, twoRecs(tlT, segS), "")
		u := twoRecs(4, segS)
		u.rec(3000) // starts at 448, continues on pages 1..3
		binary.LittleEndian.PutUint32(u.b[1024+4:], tc.tli1)
		put(t, dir, 4, u, "")
		if got, err := scanT(dir, []uint32{3, 4}, endOff); got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
	}
}

// Rule 2 reads the regular file AND the .partial: either one refuses.
func TestRule2_BothFilesOfTheSwitchSegmentAreRead(t *testing.T) {
	defer failOnPanic(t)
	ok := twoRecs(tlT, segS)
	bad := twoRecs(tlT, segS)
	bad.rec(200)
	for _, tc := range []struct {
		name         string
		reg, partial *segImg
		want         bool
	}{
		{"regular clean, partial refuses", ok, bad, true},
		{"regular refuses, partial clean", bad, ok, true},
		{"both clean", ok, ok, false},
		{"regular only, refuses", bad, nil, true},
		{"partial only, refuses", nil, bad, true},
	} {
		dir := t.TempDir()
		if tc.reg != nil {
			put(t, dir, tlT, tc.reg, "")
		}
		if tc.partial != nil {
			put(t, dir, tlT, tc.partial, ".partial")
		}
		if got, err := scanT(dir, nil, endOff); got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
	}
}

// A lagging standby holds T's WAL and <T+1>.history but no WAL of T+1: its
// position is its T position, never an error.
func TestWalEndPosition_LaggingStandbyWithADescendantHistory(t *testing.T) {
	defer failOnPanic(t)
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	want, err := walEndPosition(dir, testGeom)
	if err != nil || want == 0 {
		t.Fatalf("walEndPosition without history = %d, %v", want, err)
	}
	sw := uint64(segS)*testGeom.Seg + endOff
	hist := fmt.Sprintf("1\t0/%X\tno reason\n2\t0/%X\tno reason\n", segS*testGeom.Seg-100, sw)
	writeSeg(t, dir, "00000003.history", []byte(hist))
	got, err := walEndPosition(dir, testGeom)
	if err != nil || got != want {
		t.Errorf("walEndPosition with <T+1>.history = %d, %v; want %d", got, err, want)
	}
}
