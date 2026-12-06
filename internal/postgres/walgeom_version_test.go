package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A PG16 pg_control (version 1300) and a PG17 one (1700), each read under both
// majors: the matching major parses, the other is refused through the version
// mismatch, not through a garbage parse. The outputs are built to pg_controldata's
// printed format; the real files are read by the pgintegration lane.
func TestReadWalGeometry_ControlVersionAgainstMajor(t *testing.T) {
	for _, tc := range []struct {
		name   string
		major  string
		ctlVer uint64
		magic  uint16
		want   error
	}{
		{"PG16 control under 16", "16", 1300, xlogPageMagic16, nil},
		{"PG17 control under 17", "17", 1700, xlogPageMagic, nil},
		{"PG16 control under 17", "17", 1300, 0, errControlVersion},
		{"PG17 control under 16", "16", 1700, 0, errControlVersion},
		{"unknown control version", "17", 1800, 0, errControlVersion},
		{"zero control version", "16", 0, 0, errControlVersion},
	} {
		dd := t.TempDir()
		if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(tc.major+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		calls := 0
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
			calls++
			return controlOutV(tc.ctlVer, 16<<20, 8192), nil, nil
		})
		g, err := readWalGeometry(context.Background(), nil, dd)
		if tc.want == nil {
			if err != nil || g != (walGeom{Seg: 16 << 20, Blk: 8192, Magic: tc.magic}) {
				t.Errorf("%s: %+v, %v", tc.name, g, err)
			}
			continue
		}
		if !errors.Is(err, tc.want) || g != (walGeom{}) {
			t.Errorf("%s: %+v, %v; want %v", tc.name, g, err, tc.want)
		}
		if calls != 1 {
			t.Errorf("%s: %d reads; a version mismatch is permanent and must not be retried", tc.name, calls)
		}
	}
}

func TestReadWalGeometry_ControlVersionLineRefusals(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, out := range map[string]string{
		"no version line":      "Bytes per WAL segment: 16777216\nWAL block size: 8192\n",
		"version not a number": "pg_control version number: x\nBytes per WAL segment: 16777216\nWAL block size: 8192\n",
		"version twice":        "pg_control version number: 1700\npg_control version number: 1700\nBytes per WAL segment: 16777216\nWAL block size: 8192\n",
	} {
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) { return []byte(out), nil, nil })
		if g, err := readWalGeometry(context.Background(), nil, dd); err == nil || g != (walGeom{}) {
			t.Errorf("%s: %+v, %v; want a refusal", name, g, err)
		}
	}
}

// A torn read (CRC warning) that succeeds on retry is accepted; one that never
// does is refused after the bound.
func TestReadWalGeometry_TornReadRetries(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	warn := []byte("WARNING: Calculated CRC checksum does not match value stored in file.\n")
	calls := 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		if calls < 3 {
			return controlOutV(1300, 16<<20, 8192), warn, nil
		}
		return controlOutV(1300, 16<<20, 8192), nil, nil
	})
	g, err := readWalGeometry(context.Background(), nil, dd)
	if err != nil || g.Seg != 16<<20 || calls != 3 {
		t.Fatalf("torn then clean: %+v, %v after %d reads", g, err, calls)
	}

	calls = 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return controlOutV(1300, 16<<20, 8192), warn, nil
	})
	if g, err := readWalGeometry(context.Background(), nil, dd); !errors.Is(err, errControlData) || g != (walGeom{}) {
		t.Fatalf("corrupt CRC: %+v, %v; want errControlData", g, err)
	}
	if calls != controlReadAttempts {
		t.Fatalf("corrupt CRC read %d times, want the bound %d", calls, controlReadAttempts)
	}

	// A failing run (short file: pg_controldata exits non-zero) is not retried.
	calls = 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return nil, []byte("pg_controldata: error: could not read file: read 12 of 8192\n"), errors.New("exit status 1")
	})
	if _, err := readWalGeometry(context.Background(), nil, dd); !errors.Is(err, errControlData) || calls != 1 {
		t.Fatalf("short file: %v after %d reads; want errControlData after 1", err, calls)
	}

	// A cancelled context stops the retries.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls = 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return controlOutV(1300, 16<<20, 8192), warn, nil
	})
	if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errControlData) || calls != 1 {
		t.Fatalf("cancelled: %v after %d reads", err, calls)
	}
}
