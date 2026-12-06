package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// The version-mismatch refusal names both versions: the pg_control one and the
// PG_VERSION one with the number it wants.
func TestReadWalGeometry_VersionMismatchNamesBothVersions(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("19\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		return controlOutV(1700, 16<<20, 8192), nil, nil
	})
	_, err := readWalGeometry(context.Background(), nil, dd)
	if !errors.Is(err, errControlVersion) {
		t.Fatalf("%v; want errControlVersion", err)
	}
	const want = "pg_control version 1700, PG_VERSION 19 wants 1905"
	if got := err.Error(); len(got) < len(want) || got[:len(want)] != want {
		t.Fatalf("message %q does not start with %q", got, want)
	}
}

func FuzzParseLSN(f *testing.F) {
	for _, s := range []string{"0/0", "0/16B3748", "FFFFFFFF/FFFFFFFF", "1/", "/1", "", "g/1", "1/2/3", "100000000/0"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) { _, _ = parseLSN(s) })
}

func FuzzParseHistory(f *testing.F) {
	for _, s := range []string{
		"", "1\t0/3000060\tno recovery target specified\n",
		"1\t0/3000060\tx\n2\t0/5000000\ty\n", "x\t0/0\t\n", "1\t0/zz\t\n", "\n\n", "1\t0/1",
	} {
		f.Add([]byte(s), uint32(3))
	}
	f.Fuzz(func(t *testing.T, b []byte, child uint32) { _, _ = parseHistory(b, child) })
}

func FuzzParseControlData(f *testing.F) {
	for _, s := range []string{
		"", "Bytes per WAL segment: 16777216\nWAL block size: 8192\n",
		"Bytes per WAL segment: x\nWAL block size: 8192\n",
		"Bytes per WAL segment: 1\nBytes per WAL segment: 2\nWAL block size: 8192\n",
		"::\n:\n", string(controlOutV(1905, 16<<20, 8192)),
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) { _, _, _ = parseControlData(b) })
}

func FuzzParseControlVersion(f *testing.F) {
	for _, s := range []string{
		"", "pg_control version number: 1700\n", "pg_control version number: x\n",
		"pg_control version number: 1\npg_control version number: 2\n",
		string(controlOutV(1300, 16<<20, 8192)), ":\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) { _, _ = parseControlVersion(b) })
}
