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

type fakePool struct{ row fakeRow }

func (p fakePool) QueryRow(context.Context, string, ...any) pgx.Row { return p.row }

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

// admits is false for a nil lineage and for an unknown end, and true only
// at or before the switch point.
func TestLineageAdmits_Table(t *testing.T) {
	var nilL *lineage
	if nilL.admits(2) {
		t.Error("nil lineage admitted")
	}
	if (&lineage{Switch: map[uint32]uint64{2: 50}}).admits(2) {
		t.Error("unknown end admitted")
	}
	if !(&lineage{Switch: map[uint32]uint64{2: 50}, End: 50}).admits(2) {
		t.Error("end at the switch point refused")
	}
	if (&lineage{Switch: map[uint32]uint64{2: 50}, End: 51}).admits(2) {
		t.Error("end past the switch point admitted")
	}
}
