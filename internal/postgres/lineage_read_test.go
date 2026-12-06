package postgres

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type fakeRow struct {
	val string
	err error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*string)) = r.val
	return nil
}

// fakePool answers the end-of-WAL query with row and the live-major query with
// 17.
type fakePool struct{ row fakeRow }

func (p fakePool) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if strings.Contains(sql, "weft-server-major") {
		return fakeRow{val: "170000"}
	}
	return p.row
}

// noWAL is a scan that finds no WAL of the parent timeline.
func noWAL(string, uint32, []uint32, uint64, walGeom) (bool, error) { return false, nil }

func TestReadLineage_RefusesAnUnusableGeometry(t *testing.T) {
	defer failOnPanic(t)
	dd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte("2\t0/5000000\tx\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	down := livePool{err: errors.New("connection refused")}
	for _, tc := range []struct {
		name       string
		seg, blk   uint64
		wantSubstr string
	}{
		{"segment not a power of two", 16<<20 + 1, 8192, "unusable"},
		{"segment too small", 1 << 19, 8192, "unusable"},
		{"block too large", 16 << 20, 1 << 17, "unusable"},
		{"block not a power of two", 16 << 20, 8000, "unusable"},
		{"segment smaller than block", 0, 8192, "unusable"},
	} {
		useGeometry(t, dd, "17", tc.seg, tc.blk)
		l, err := readLineage(context.Background(), down, dd, 3, nil)
		if err == nil || l != nil || !strings.Contains(err.Error(), tc.wantSubstr) {
			t.Errorf("%s: lineage = %+v, err = %v; want an error containing %q", tc.name, l, err, tc.wantSubstr)
		}
	}
	useGeometry(t, dd, "17", 16<<20, 8192)
	l, err := readLineage(context.Background(), livePool{num: "170004"}, dd, 3, nil)
	if err != nil || l.Geom != (walGeom{Seg: 16 << 20, Blk: 8192, Magic: xlogPageMagic}) || l.Dir != filepath.Join(dd, "pg_wal") {
		t.Errorf("good geometry: %+v, %v", l, err)
	}
	useGeometry(t, dd, "16", 16<<20, 8192)
	l, err = readLineage(context.Background(), down, dd, 3, nil)
	if err != nil || l.Geom.Magic != xlogPageMagic16 {
		t.Errorf("good geometry on 16, nothing running: %+v, %v", l, err)
	}
}

// An unknown or unreadable major is "cannot read": no lineage, an Error alert,
// and no WAL file scanned. Reading its pages against a guessed magic would make
// rules 0, 1 and 2 see "no valid WAL past S" and admit.
func TestReadLineage_UnknownMajorAlertsAndNeverScans(t *testing.T) {
	defer failOnPanic(t)
	dd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte("2\t0/5000000\tx\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	down := livePool{err: errors.New("connection refused")}
	pv := filepath.Join(dd, "PG_VERSION")
	for _, tc := range []struct {
		name  string
		setup func()
		pool  rowQuerier
	}{
		{"major 15", func() { useGeometry(t, dd, "15", 16<<20, 8192) }, down},
		{"major 18", func() { useGeometry(t, dd, "18", 16<<20, 8192) }, down},
		{"major 0", func() { useGeometry(t, dd, "0", 16<<20, 8192) }, down},
		{"PG_VERSION garbage", func() { useGeometry(t, dd, "x", 16<<20, 8192) }, down},
		{"PG_VERSION missing", func() { useGeometry(t, dd, "17", 16<<20, 8192); _ = os.Remove(pv) }, down},
		{"file 17, live 16", func() { useGeometry(t, dd, "17", 16<<20, 8192) }, livePool{num: "160002"}},
		{"pg_controldata fails", func() {
			useGeometry(t, dd, "17", 16<<20, 8192)
			stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
				return nil, nil, errors.New("unreadable pg_control")
			})
		}, down},
	} {
		tc.setup()
		var buf strings.Builder
		log := slog.New(slog.NewTextHandler(&buf, nil))
		l, err := readLineage(context.Background(), tc.pool, dd, 3, log)
		if err == nil || l != nil {
			t.Errorf("%s: lineage = %+v, err = %v; want an error", tc.name, l, err)
		}
		if !strings.Contains(buf.String(), "level=ERROR") {
			t.Errorf("%s: no Error alert in %q", tc.name, buf.String())
		}
	}
}

// readLineage refuses, with an error, everything it cannot read in full: a
// missing, unreadable, oversize or malformed history file. A refusal leaves the
// member not fresh, so every one of them is asserted here by itself.
func TestReadLineage_RefusesWhatItCannotReadInFull(t *testing.T) {
	defer failOnPanic(t)
	const good = "2\t0/5000000\tno recovery target specified\n"
	for _, tc := range []struct {
		name  string
		setup func(path string) error
		pool  fakePool
		want  string // substring of the error; "" = success
	}{
		{"ok", func(p string) error { return os.WriteFile(p, []byte(good), 0o600) }, fakePool{}, ""},
		{"missing file", func(string) error { return nil }, fakePool{}, "no such file"},
		{"unreadable file (a directory)", func(p string) error { return os.Mkdir(p, 0o700) }, fakePool{}, "read history"},
		{"oversize file", func(p string) error { return os.WriteFile(p, []byte(strings.Repeat("#", historyMaxBytes+1)), 0o600) }, fakePool{}, "larger than"},
		{"exactly at the bound", func(p string) error {
			return os.WriteFile(p, []byte(good+strings.Repeat("#", historyMaxBytes-len(good))), 0o600)
		}, fakePool{}, ""},
		{"malformed file", func(p string) error { return os.WriteFile(p, []byte("junk\n"), 0o600) }, fakePool{}, "syntax error"},
	} {
		dd := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := tc.setup(filepath.Join(dd, "pg_wal", "00000003.history")); err != nil {
			t.Fatal(err)
		}
		useGeometry(t, dd, "17", 16<<20, 8192)
		l, err := readLineage(context.Background(), tc.pool, dd, 3, nil)
		if tc.want == "" {
			if err != nil || l == nil || l.Max != 3 || l.Switch[2] != 0x5000000 {
				t.Errorf("%s: lineage = %+v, %v; want max 3, switch[2] 0x5000000", tc.name, l, err)
			}
			continue
		}
		if err == nil || l != nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: lineage = %+v, err = %v; want an error containing %q", tc.name, l, err, tc.want)
		}
	}
}

// admits rests on the scan of pg_wal alone: false for a zero lineage and an
// unknown parent, false when the scan finds WAL, true when it finds none.
func TestLineageAdmits_Table(t *testing.T) {
	defer failOnPanic(t)
	sw := map[uint32]uint64{2: 50}
	if (lineage{}).admits(2) {
		t.Error("zero lineage admitted")
	}
	if !(lineage{Switch: sw, scan: noWAL}).admits(2) {
		t.Error("no WAL past the switch point refused")
	}
	if (lineage{Switch: sw, scan: noWAL}).admits(3) {
		t.Error("unknown parent admitted")
	}
	var got [3]uint64
	var gotDesc []uint32
	l := lineage{Switch: sw, Max: 4, Dir: "d", Geom: walGeom{Seg: 1 << 20, Blk: 8192}, scan: func(d string, tli uint32, desc []uint32, s uint64, g walGeom) (bool, error) {
		if d != "d" || g.Seg != 1<<20 {
			t.Errorf("scan got dir %q geometry %+v", d, g)
		}
		got = [3]uint64{uint64(tli), s, 1}
		gotDesc = desc
		return true, nil
	}}
	if l.admits(2) {
		t.Error("WAL past S was admitted")
	}
	if got != [3]uint64{2, 50, 1} {
		t.Errorf("scan called with %v", got)
	}
	if len(gotDesc) != 1 || gotDesc[0] != 4 {
		t.Errorf("descendants = %v, want [4]", gotDesc)
	}
	l.scan = func(string, uint32, []uint32, uint64, walGeom) (bool, error) { return false, errors.New("unreadable") }
	if l.admits(2) {
		t.Error("an undecidable scan was admitted")
	}
	if (lineage{Switch: sw}).admits(2) {
		t.Error("the default scan, on no directory, admitted")
	}
}

func TestLineageDescendants(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		name string
		l    lineage
		t    uint32
		want []uint32
	}{
		{"history parents above T, then M", lineage{Switch: map[uint32]uint64{2: 10, 3: 20, 5: 30}, Max: 7}, 2, []uint32{3, 5, 7}},
		{"M already a parent", lineage{Switch: map[uint32]uint64{2: 10, 3: 20}, Max: 3}, 2, []uint32{3}},
		{"M equal to T adds nothing", lineage{Switch: map[uint32]uint64{2: 10}, Max: 2}, 2, nil},
		{"parents at or below T excluded", lineage{Switch: map[uint32]uint64{1: 5, 2: 10, 3: 20}, Max: 4}, 3, []uint32{4}},
		{"M below T adds nothing", lineage{Switch: map[uint32]uint64{2: 10}, Max: 1}, 2, nil},
	} {
		got := tc.l.descendants(tc.t)
		if len(got) != len(tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
			continue
		}
		for i := range got {
			if got[i].TLI != tc.want[i] {
				t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
			}
		}
	}
}

// A scan that cannot reach a verdict leaves the member not fresh AND raises an
// ERROR alert on the controller logger; a clean verdict raises none.
func TestLineageAdmits_AlertsWhenTheWALCannotBeRead(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		name  string
		scan  func(string, uint32, []uint32, uint64, walGeom) (bool, error)
		admit bool
		alert bool
	}{
		{"cannot read", func(string, uint32, []uint32, uint64, walGeom) (bool, error) { return false, errWalShort }, false, true},
		{"holds WAL", func(string, uint32, []uint32, uint64, walGeom) (bool, error) { return true, nil }, false, false},
		{"no WAL", noWAL, true, false},
	} {
		var buf strings.Builder
		log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		l := lineage{Switch: map[uint32]uint64{2: 50}, Log: log, scan: tc.scan}
		if got := l.admits(2); got != tc.admit {
			t.Errorf("%s: admits = %v", tc.name, got)
		}
		out := buf.String()
		if has := strings.Contains(out, "level=ERROR"); has != tc.alert {
			t.Errorf("%s: alert = %v, log %q", tc.name, has, out)
		}
		if tc.alert && !strings.Contains(out, "timeline=2") {
			t.Errorf("%s: the alert does not name the timeline: %q", tc.name, out)
		}
	}
}

// Each cause of "cannot read", through the real scan on crafted files, is not
// fresh and raises the alert.
func TestLineageAdmits_EachCannotReadCauseAlerts(t *testing.T) {
	defer failOnPanic(t)
	const s = segS*(1<<20) + endOff
	g := testGeom
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, dir string)
	}{
		{"short file at S", func(t *testing.T, dir string) {
			writeSeg(t, dir, walFileName(tlT, segS, g.Seg), make([]byte, 10))
		}},
		{"short file past S", func(t *testing.T, dir string) {
			writeSeg(t, dir, walFileName(tlT, segS+1, g.Seg), make([]byte, 10))
		}},
		{"record cut by the file end", func(t *testing.T, dir string) {
			x := twoRecs(tlT, segS)
			x.rec(3000)
			writeSeg(t, dir, walFileName(tlT, segS, g.Seg), x.bytes()[:2000])
		}},
		{"unresolvable leading continuation", func(t *testing.T, dir string) {
			x := newSeg(g, tlT, segS)
			x.pageHdr(0, xlpFirstContrec, 5000)
			put(t, dir, tlT, x, "")
		}},
		{"directory named as a segment", func(t *testing.T, dir string) {
			if err := os.Mkdir(filepath.Join(dir, walFileName(tlT, segS+1, g.Seg)), 0o700); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		dir := t.TempDir()
		tc.setup(t, dir)
		var buf strings.Builder
		log := slog.New(slog.NewTextHandler(&buf, nil))
		l := lineage{Switch: map[uint32]uint64{tlT: s}, Max: 3, Dir: dir, Geom: g, Log: log}
		if l.admits(tlT) {
			t.Errorf("%s: admitted", tc.name)
		}
		if !strings.Contains(buf.String(), "level=ERROR") {
			t.Errorf("%s: no alert: %q", tc.name, buf.String())
		}
	}
	// And the same lineage over a clean directory admits without an alert.
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	var buf strings.Builder
	l := lineage{Switch: map[uint32]uint64{tlT: s}, Max: 3, Dir: dir, Geom: g, Log: slog.New(slog.NewTextHandler(&buf, nil))}
	if !l.admits(tlT) || buf.Len() != 0 {
		t.Errorf("clean directory: admitted false or alert %q", buf.String())
	}
}
