package postgres

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// noPanic runs f and turns a panic into a failed assertion: a refusal that is
// only "caught" because the code after it crashes is luck, not an assertion.
func noPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("%s: went on past a refusal and crashed (%v)", name, r)
		}
	}()
	f()
}

// The first-page header of a short buffer is refused, at 19 bytes and at 0.
func TestParsePageHeader_ShortBufferIsRefused(t *testing.T) {
	defer failOnPanic(t)
	for _, n := range []int{0, 1, 19} {
		noPanic(t, "short header", func() {
			if _, ok := parsePageHeader(make([]byte, n), exactTLI(2), 0, smallGeom, false); ok {
				t.Errorf("%d bytes accepted as a page header", n)
			}
		})
	}
}

// A name that is not 24 characters is not a segment name, on either side of 24.
func TestParseWalName_LengthIsExactly24(t *testing.T) {
	defer failOnPanic(t)
	good := walFileName(2, 3, testGeom.Seg)
	if len(good) != 24 {
		t.Fatalf("walFileName gave %q", good)
	}
	noPanic(t, "parseWalName", func() {
		if _, _, ok := parseWalName(good, testGeom.Seg); !ok {
			t.Errorf("%q refused", good)
		}
		for _, bad := range []string{"", good[:23], good + "0", good[:23] + ".partial.x"} {
			if _, _, ok := parseWalName(bad, testGeom.Seg); ok {
				t.Errorf("%q accepted", bad)
			}
		}
	})
}

// An invalid geometry is refused by scanLineage before any file is looked at:
// the member is not fresh.
func TestScanLineage_InvalidGeometryIsRefusedFirst(t *testing.T) {
	defer failOnPanic(t)
	noPanic(t, "scanLineage", func() {
		dir := t.TempDir()
		for _, g := range []walGeom{{}, {Seg: testGeom.Seg, Blk: testGeom.Blk}, {Seg: testGeom.Seg, Blk: testGeom.Blk, Magic: 0xffff}} {
			if ok, err := scanLineage(dir, tlT, nil, 500, g); ok || !errors.Is(err, errWalGeometry) {
				t.Errorf("geometry %+v: %v, %v; want errWalGeometry", g, ok, err)
			}
		}
	})
}

// A failing read inside a record is returned as that error, never a record.
func TestReadRecord_PageErrorIsReturned(t *testing.T) {
	defer failOnPanic(t)
	img := newSeg(smallGeom, 2, 3)
	img.rec(100)
	w := &walSeg{r: &fakeReader{failAt: 1, failErr: errTestBoom}, size: smallGeom.Seg, g: smallGeom, tli: exactTLI(2), base: img.base()}
	noPanic(t, "readRecord", func() {
		if _, err := w.readRecord(40, false); !errors.Is(err, errTestBoom) {
			t.Errorf("a failing page read: %v; want the I/O error", err)
		}
	})
}

// A directory where the switch segment's file should be is refused, not walked.
func TestScanLineage_UnopenableSegmentIsRefusedWithoutCrashing(t *testing.T) {
	defer failOnPanic(t)
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, walFileName(tlT, segS, testGeom.Seg)), 0o700); err != nil {
		t.Fatal(err)
	}
	noPanic(t, "scanT", func() {
		if ok, err := scanT(dir, nil, 500); ok || err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Errorf("a directory at the switch segment: %v, %v; want an error", ok, err)
		}
	})
}
