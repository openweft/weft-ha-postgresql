package postgres

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The lineage of the leader of the scenarios below is 1 -> 2 -> 4 (h = 00000004.history
// lists 1 and 2), and the member is on T = 2. Timeline 3 is a sibling of 4.
func offLineage(dir string, log *slog.Logger) lineage {
	return lineage{
		Switch: map[uint32]uint64{1: 10, 2: segS*testGeom.Seg + endOff},
		Max:    4, Dir: dir, Geom: testGeom, Log: log,
	}
}

func TestRule0Prime_TimelinesOutsideTheLineage(t *testing.T) {
	defer failOnPanic(t)
	ids := map[uint32]bool{1: true, 2: true, 4: true}
	for _, tc := range []struct {
		name    string
		prep    func(t *testing.T, dir string)
		want    string // "" = no refusal
		wantErr bool
	}{
		{"empty directory", func(*testing.T, string) {}, "", false},
		{"sibling 3 with a valid first page", func(t *testing.T, d string) {
			put(t, d, 3, newSeg(testGeom, 3, segS), "")
		}, walFileName(3, segS, testGeom.Seg), false},
		{"sibling 3, any segment number", func(t *testing.T, d string) {
			put(t, d, 3, newSeg(testGeom, 2, 77), "")
		}, walFileName(3, 77, testGeom.Seg), false},
		{"sibling .partial", func(t *testing.T, d string) {
			put(t, d, 3, newSeg(testGeom, 3, segS), ".partial")
		}, walFileName(3, segS, testGeom.Seg) + ".partial", false},
		{"V below T (timeline 0x10000 is outside too)", func(t *testing.T, d string) {
			put(t, d, 7, newSeg(testGeom, 7, segS), "")
		}, walFileName(7, segS, testGeom.Seg), false},
		{"foreign .history alone", func(t *testing.T, d string) {
			writeSeg(t, d, "00000003.history", []byte("2\t0/3000000\tno reason\n"))
		}, "", false},
		{"foreign file with a bad magic", func(t *testing.T, d string) {
			g := testGeom
			g.Magic = xlogPageMagic16 // the OTHER major's magic
			if testGeom.Magic == xlogPageMagic16 {
				g.Magic = xlogPageMagic
			}
			writeSeg(t, d, walFileName(3, segS, g.Seg), newSeg(g, 3, segS).bytes())
		}, "", false},
		{"foreign file with a wrong page address", func(t *testing.T, d string) {
			writeSeg(t, d, walFileName(3, segS, testGeom.Seg), newSeg(testGeom, 3, segS+1).bytes())
		}, "", false},
		{"files of T and of the lineage never refuse", func(t *testing.T, d string) {
			put(t, d, tlT, twoRecs(tlT, segS), "")
			put(t, d, 4, newSeg(testGeom, 4, segS+1), "")
			put(t, d, 1, newSeg(testGeom, 1, 1), "")
		}, "", false},
		{"short foreign file cannot be decided", func(t *testing.T, d string) {
			writeSeg(t, d, walFileName(3, segS, testGeom.Seg), []byte("short"))
		}, "", true},
	} {
		dir := t.TempDir()
		tc.prep(t, dir)
		got, err := scanOffLineage(dir, tlT, ids, testGeom)
		if got != tc.want || (err != nil) != tc.wantErr {
			t.Errorf("%s: file = %q, err = %v; want %q, err %v", tc.name, got, err, tc.want, tc.wantErr)
		}
	}
	if _, err := scanOffLineage(t.TempDir(), tlT, ids, walGeom{}); err == nil {
		t.Error("an unusable geometry did not error")
	}
}

// Through admits: a member on 2 whose pg_wal holds a segment of sibling 3 while the
// leader is on 1 -> 2 -> 4 is refused with an alert; a stray 3.history alone is not.
func TestAdmits_OffLineageSiblingRefusedWithAlert(t *testing.T) {
	defer failOnPanic(t)
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, nil))

	dir := t.TempDir()
	if !offLineage(dir, log).admits(tlT) {
		t.Fatal("a clean pg_wal was refused")
	}
	writeSeg(t, dir, "00000003.history", []byte("2\t0/3000000\tx\n"))
	if !offLineage(dir, log).admits(tlT) {
		t.Fatal("a stray .history without a segment was refused")
	}
	if buf.Len() != 0 {
		t.Fatalf("an alert without a refusal: %s", buf.String())
	}
	put(t, dir, 3, newSeg(testGeom, 3, segS), "")
	if offLineage(dir, log).admits(tlT) {
		t.Fatal("a member with a sibling-3 segment was admitted")
	}
	if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "rule 0'") {
		t.Errorf("no rule 0' alert: %q", buf.String())
	}
}

// The window of a member just rewound by pg_rewind (SUPERVISOR.md at 7b0bfc0):
// it keeps ONE segment of its old sibling timeline, with a valid first page, until
// a restartpoint removes it, and a failover that makes h > T inside that window
// refuses this healthy member (not fresh, alert). Once the file is gone the member
// is admitted again. The real-WAL variant is skipped (pgintegration_scan_test.go).
func TestAdmits_RewoundNodeSiblingSegmentWindow(t *testing.T) {
	defer failOnPanic(t)
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, nil))
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	old := newSeg(testGeom, 3, segS) // the old sibling's segment straddling its own switch
	put(t, dir, 3, old, "")
	if offLineage(dir, log).admits(tlT) {
		t.Fatal("a rewound member holding its old sibling's segment was admitted")
	}
	if !strings.Contains(buf.String(), "level=ERROR") {
		t.Errorf("no alert: %q", buf.String())
	}
	if err := os.Remove(filepath.Join(dir, walFileName(3, segS, testGeom.Seg))); err != nil {
		t.Fatal(err)
	}
	if !offLineage(dir, log).admits(tlT) {
		t.Error("the member was still refused after the restartpoint removed the segment")
	}
}

// An unreadable foreign first page is not fresh either, with the alert.
func TestAdmits_OffLineageUnreadableIsNotFresh(t *testing.T) {
	defer failOnPanic(t)
	var buf strings.Builder
	log := slog.New(slog.NewTextHandler(&buf, nil))
	dir := t.TempDir()
	writeSeg(t, dir, walFileName(3, segS, testGeom.Seg), []byte("short"))
	if offLineage(dir, log).admits(tlT) || !strings.Contains(buf.String(), "level=ERROR") {
		t.Errorf("admitted or no alert: %q", buf.String())
	}
}
