package postgres

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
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
		{"PG19 control under 19", "19", 1905, xlogPageMagic19, nil},
		{"PG17 control under 19", "19", 1700, 0, errControlVersion},
		{"PG16 control under 19", "19", 1300, 0, errControlVersion},
		{"PG19 control under 17", "17", 1905, 0, errControlVersion},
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

// Check order: a byte-swapped file (1300 = 0x0514 read as 0x14050000, 1700 as
// 0xA4060000), which also fails its CRC, is a BYTE-ORDER refusal and not a version
// or CRC one, on the first read, with no retry. A wrong version with a CRC
// warning is a version refusal, also without retry; the CRC is judged last.
func TestReadWalGeometry_CheckOrder(t *testing.T) {
	crc := []byte("WARNING: Calculated CRC checksum does not match value stored in file.\n")
	for _, tc := range []struct {
		name    string
		major   string
		ctlVer  uint64
		stderr  []byte
		want    error
		notWant error
	}{
		{"swapped 1300 on 16", "16", 0x14050000, crc, errControlByteOrder, errControlVersion},
		{"swapped 1700 on 17", "17", 0xA4060000, crc, errControlByteOrder, errControlVersion},
		{"swapped 1300 on 17", "17", 0x14050000, nil, errControlByteOrder, errControlVersion},
		{"swapped 1905 on 19", "19", 0x71070000, crc, errControlByteOrder, errControlVersion},
		{"swapped 1905 on 19, no CRC warning", "19", 0x71070000, nil, errControlByteOrder, errControlVersion},
		{"wrong version on 19, CRC warning hidden", "19", 1700, nil, errControlVersion, errControlByteOrder},
		{"wrong version on 19 with CRC warning", "19", 1300, crc, errControlVersion, errControlByteOrder},
		{"wrong version with CRC warning", "17", 1300, crc, errControlVersion, errControlByteOrder},
		{"right version with CRC warning, stable", "16", 1300, crc, errControlData, errControlVersion},
	} {
		dd := t.TempDir()
		if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(tc.major+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		calls := 0
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
			calls++
			return controlOutV(tc.ctlVer, 16<<20, 8192), tc.stderr, nil
		})
		_, err := readWalGeometry(context.Background(), nil, dd)
		if !errors.Is(err, tc.want) || errors.Is(err, tc.notWant) {
			t.Errorf("%s: %v; want %v and not %v", tc.name, err, tc.want, tc.notWant)
		}
		if wantCalls := map[bool]int{true: 2, false: 1}[tc.want == errControlData]; calls != wantCalls {
			t.Errorf("%s: %d reads, want %d (only the CRC step retries, and stops on the same bad read twice)", tc.name, calls, wantCalls)
		}
	}
	for _, v := range []uint64{0, 1, 1300, 1700, 1905, 65535, 65536 * 0} {
		if byteSwapped(v) {
			t.Errorf("byteSwapped(%d) = true", v)
		}
	}
	for _, v := range []uint64{0x14050000, 0xA4060000, 0x71070000, 65536} {
		if !byteSwapped(v) {
			t.Errorf("byteSwapped(%#x) = false", v)
		}
	}
}

// PG_VERSION that cannot be read, or a major with no verified magic, is refused
// with its own cause and before pg_controldata is run.
func TestReadWalGeometry_PGVersionRefusals(t *testing.T) {
	calls := 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return controlOutV(1300, 16<<20, 8192), nil, nil
	})
	missing := t.TempDir()
	unreadable := t.TempDir() // PG_VERSION is a directory: open works, read fails
	if err := os.Mkdir(filepath.Join(unreadable, "PG_VERSION"), 0o700); err != nil {
		t.Fatal(err)
	}
	unknown := t.TempDir()
	if err := os.WriteFile(filepath.Join(unknown, "PG_VERSION"), []byte("15\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		dd   string
		want error
	}{
		"missing":    {missing, errPGVersion},
		"unreadable": {unreadable, errPGVersion},
		"unknown":    {unknown, errWalMajor},
	} {
		g, err := readWalGeometry(context.Background(), nil, tc.dd)
		if !errors.Is(err, tc.want) || g != (walGeom{}) {
			t.Errorf("%s: %+v, %v; want %v", name, g, err, tc.want)
		}
	}
	// The cause of each is kept, and the verified majors agree between the tables.
	if _, err := readPGVersion(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing PG_VERSION: %v; want the open error", err)
	}
	if _, err := readSmallFile(filepath.Join(unreadable, "PG_VERSION")); err == nil {
		t.Error("a directory was read as a file")
	}
	if _, err := readSmallFile(filepath.Join(missing, "PG_VERSION")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("readSmallFile of a missing file: %v", err)
	}
	if len(majorMagic) != len(controlVersion) {
		t.Errorf("majorMagic has %d majors, controlVersion %d", len(majorMagic), len(controlVersion))
	}
	for m := range controlVersion {
		if _, ok := majorMagic[m]; !ok {
			t.Errorf("major %d has a control version and no page magic", m)
		}
	}
	if calls != 0 {
		t.Errorf("pg_controldata ran %d times before the major was accepted", calls)
	}
	// A failing pg_controldata is reported with its own cause.
	boom := errors.New("boom")
	ok := t.TempDir()
	if err := os.WriteFile(filepath.Join(ok, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		return controlOutV(1300, 16<<20, 8192), nil, boom
	})
	if _, err := readWalGeometry(context.Background(), nil, ok); !errors.Is(err, boom) || !errors.Is(err, errControlData) {
		t.Errorf("failing run: %v; want errControlData wrapping the cause", err)
	}
}

// The installation's major is judged before pg_control is read: a pg_controldata
// of another major is refused under its own error, with no pg_control read.
func TestReadWalGeometry_BinaryMajorIsJudgedFirst(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name, out string
		runErr    error
		want      error
	}{
		{"same major", "pg_controldata (PostgreSQL) 17.2\n", nil, nil},
		{"same major, devel", "pg_controldata (PostgreSQL) 17devel\n", nil, nil},
		{"older binary", "pg_controldata (PostgreSQL) 16.4\n", nil, errControlBinaryMajor},
		{"newer binary", "pg_controldata (PostgreSQL) 18beta1\n", nil, errControlBinaryMajor},
		{"no output", "", nil, errControlData},
		{"no number", "pg_controldata (PostgreSQL) x\n", nil, errControlData},
		{"cannot run", "", boom, errControlData},
	} {
		dd := t.TempDir()
		useGeometry(t, dd, "17", 16<<20, 8192)
		reads := 0
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
			reads++
			return controlOutV(1700, 16<<20, 8192), nil, nil
		})
		old := runControlVersion
		runControlVersion = func(context.Context, string) ([]byte, error) { return []byte(tc.out), tc.runErr }
		g, err := readWalGeometry(context.Background(), nil, dd)
		runControlVersion = old
		if tc.want == nil {
			if err != nil || g.Seg != 16<<20 || reads != 1 {
				t.Errorf("%s: %+v, %v, %d reads", tc.name, g, err, reads)
			}
			continue
		}
		if !errors.Is(err, tc.want) || g != (walGeom{}) || reads != 0 {
			t.Errorf("%s: %+v, %v, %d reads; want %v and no pg_control read", tc.name, g, err, reads, tc.want)
		}
		if tc.runErr != nil && !errors.Is(err, tc.runErr) {
			t.Errorf("%s: the cause was lost: %v", tc.name, err)
		}
		if tc.want == errControlBinaryMajor && errors.Is(err, errControlVersion) {
			t.Errorf("%s: named a version cause: %v", tc.name, err)
		}
	}
	if m, err := binaryMajor(append(bytes.Repeat([]byte(" "), controlDataMaxBytes+1), '1', '7')); err == nil {
		t.Errorf("oversized version output accepted: %d", m)
	}
}

func TestBinaryMajor_EmptyOutputIsRefused(t *testing.T) {
	for _, out := range []string{"", " \n\t"} {
		if m, err := binaryMajor([]byte(out)); !errors.Is(err, errControlData) {
			t.Errorf("binaryMajor(%q) = %d, %v; want errControlData", out, m, err)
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
		if calls < 3 { // each torn read differs from the last
			return controlOutV(1300, 16<<20, uint64(8192+calls)), warn, nil
		}
		return controlOutV(1300, 16<<20, 8192), nil, nil
	})
	g, err := readWalGeometry(context.Background(), nil, dd)
	if err != nil || g.Seg != 16<<20 || calls != 3 {
		t.Fatalf("torn then clean: %+v, %v after %d reads", g, err, calls)
	}

	// A stable corruption (the same bad read twice in a row) stops at once.
	calls = 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return controlOutV(1300, 16<<20, 8192), warn, nil
	})
	if g, err := readWalGeometry(context.Background(), nil, dd); !errors.Is(err, errControlData) || g != (walGeom{}) {
		t.Fatalf("corrupt CRC: %+v, %v; want errControlData", g, err)
	}
	if calls != 2 {
		t.Fatalf("stable corruption read %d times, want 2", calls)
	}

	// Torn reads that keep changing are retried up to 10 times, then refused.
	for _, major := range []string{"16", "17"} {
		if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(major+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		calls = 0
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
			calls++
			return controlOutV(controlVersionOf(major), 16<<20, uint64(8192+calls)), warn, nil
		})
		if g, err := readWalGeometry(context.Background(), nil, dd); !errors.Is(err, errControlData) || g != (walGeom{}) {
			t.Fatalf("%s: endless torn reads: %+v, %v; want errControlData", major, g, err)
		}
		if calls != 11 || controlReadRetries != 10 || controlReadPause != 10*time.Millisecond {
			t.Fatalf("%s: %d reads, %d retries, pause %v; want 1+10 reads, 10 ms apart", major, calls, controlReadRetries, controlReadPause)
		}
	}
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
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
