package postgres

import (
	"context"
	"errors"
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

// fakePool answers the end-of-WAL query with row and the geometry query with a
// 16 MiB segment and 8 KiB blocks.
type fakePool struct{ row fakeRow }

func (p fakePool) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if strings.Contains(sql, "weft-wal-geometry") {
		return fakeRow{val: "16777216 8192"}
	}
	return p.row
}

// geomPool answers the geometry query with geom and everything else with "100".
type geomPool struct{ geom fakeRow }

func (p geomPool) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if strings.Contains(sql, "weft-wal-geometry") {
		return p.geom
	}
	return fakeRow{val: "100"}
}

// noWAL is a scan that finds no WAL of the parent timeline.
func noWAL(string, uint32, uint64, walGeom) (bool, error) { return false, nil }

func TestReadLineage_RefusesAnUnusableGeometry(t *testing.T) {
	dd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte("2\t0/5000000\tx\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		geom fakeRow
		want string
	}{
		{"server error", fakeRow{err: errors.New("down")}, "read WAL geometry"},
		{"not numbers", fakeRow{val: "a b"}, "WAL geometry"},
		{"one number", fakeRow{val: "16777216"}, "WAL geometry"},
		{"segment not a power of two", fakeRow{val: "16777217 8192"}, "unusable"},
		{"segment too small", fakeRow{val: "524288 8192"}, "unusable"},
		{"block too large", fakeRow{val: "16777216 131072"}, "unusable"},
		{"block not a power of two", fakeRow{val: "16777216 8000"}, "unusable"},
		{"segment smaller than block", fakeRow{val: "0 8192"}, "unusable"},
	} {
		l, err := readLineage(context.Background(), geomPool{tc.geom}, dd, 3)
		if err == nil || l != nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: lineage = %+v, err = %v; want an error containing %q", tc.name, l, err, tc.want)
		}
	}
	l, err := readLineage(context.Background(), geomPool{fakeRow{val: "16777216 8192"}}, dd, 3)
	if err != nil || l.Geom != (walGeom{Seg: 16 << 20, Blk: 8192}) || l.Dir != filepath.Join(dd, "pg_wal") {
		t.Errorf("good geometry: %+v, %v", l, err)
	}
}

// readLineage refuses, with an error, everything it cannot read in full: a
// missing, unreadable, oversize or malformed history file, and an end of WAL
// the server did not give or that is not a number. A refusal leaves the member
// not fresh, so every one of them is asserted here by itself.
func TestReadLineage_RefusesWhatItCannotReadInFull(t *testing.T) {
	const good = "2\t0/5000000\tno recovery target specified\n"
	for _, tc := range []struct {
		name  string
		setup func(path string) error
		pool  fakePool
		want  string // substring of the error; "" = success
	}{
		{"ok", func(p string) error { return os.WriteFile(p, []byte(good), 0o600) }, fakePool{fakeRow{val: "100"}}, ""},
		{"missing file", func(string) error { return nil }, fakePool{fakeRow{val: "100"}}, "no such file"},
		{"unreadable file (a directory)", func(p string) error { return os.Mkdir(p, 0o700) }, fakePool{fakeRow{val: "100"}}, "read history"},
		{"oversize file", func(p string) error { return os.WriteFile(p, []byte(strings.Repeat("#", historyMaxBytes+1)), 0o600) }, fakePool{fakeRow{val: "100"}}, "larger than"},
		{"exactly at the bound", func(p string) error {
			return os.WriteFile(p, []byte(good+strings.Repeat("#", historyMaxBytes-len(good))), 0o600)
		}, fakePool{fakeRow{val: "100"}}, ""},
		{"malformed file", func(p string) error { return os.WriteFile(p, []byte("junk\n"), 0o600) }, fakePool{fakeRow{val: "100"}}, "syntax error"},
		{"server error", func(p string) error { return os.WriteFile(p, []byte(good), 0o600) }, fakePool{fakeRow{err: errors.New("down")}}, "read end of WAL"},
		{"end not a number", func(p string) error { return os.WriteFile(p, []byte(good), 0o600) }, fakePool{fakeRow{val: "x"}}, "end of WAL"},
	} {
		dd := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := tc.setup(filepath.Join(dd, "pg_wal", "00000003.history")); err != nil {
			t.Fatal(err)
		}
		l, err := readLineage(context.Background(), tc.pool, dd, 3)
		if tc.want == "" {
			if err != nil || l == nil || l.End != 100 || l.Switch[2] != 0x5000000 {
				t.Errorf("%s: lineage = %+v, %v; want end 100, switch[2] 0x5000000", tc.name, l, err)
			}
			continue
		}
		if err == nil || l != nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: lineage = %+v, err = %v; want an error containing %q", tc.name, l, err, tc.want)
		}
	}
}

// admits is false for a zero lineage and for an unknown end, true only at or
// before the switch point, and only when the scan of pg_wal finds no WAL.
func TestLineageAdmits_Table(t *testing.T) {
	sw := map[uint32]uint64{2: 50}
	if (lineage{}).admits(2) {
		t.Error("zero lineage admitted")
	}
	if (lineage{Switch: sw, scan: noWAL}).admits(2) {
		t.Error("unknown end admitted")
	}
	if !(lineage{Switch: sw, End: 50, scan: noWAL}).admits(2) {
		t.Error("end at the switch point refused")
	}
	if (lineage{Switch: sw, End: 51, scan: noWAL}).admits(2) {
		t.Error("end past the switch point admitted")
	}
	if (lineage{Switch: sw, End: 40, scan: noWAL}).admits(3) {
		t.Error("unknown parent admitted")
	}
	var got [3]uint64
	l := lineage{Switch: sw, End: 40, Dir: "d", Geom: walGeom{Seg: 1 << 20, Blk: 8192}, scan: func(d string, tli uint32, s uint64, g walGeom) (bool, error) {
		if d != "d" || g.Seg != 1<<20 {
			t.Errorf("scan got dir %q geometry %+v", d, g)
		}
		got = [3]uint64{uint64(tli), s, 1}
		return true, nil
	}}
	if l.admits(2) {
		t.Error("WAL on the parent timeline at or past S was admitted")
	}
	if got != [3]uint64{2, 50, 1} {
		t.Errorf("scan called with %v", got)
	}
	l.scan = func(string, uint32, uint64, walGeom) (bool, error) { return false, errors.New("unreadable") }
	if l.admits(2) {
		t.Error("an undecidable scan was admitted")
	}
	if (lineage{Switch: sw, End: 40}).admits(2) {
		t.Error("the default scan, on no directory, admitted")
	}
}
