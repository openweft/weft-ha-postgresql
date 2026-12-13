package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// controlOut is the part of pg_controldata's output the geometry reads.
func controlOut(seg, blk uint64) []byte { return controlOutV(1700, seg, blk) }

// controlOutV is controlOut for a given pg_control version number (1300 is
// PostgreSQL 16, 1700 is 17). These are built to pg_controldata's printed
// format, not taken from a real file (the pgintegration lane reads a real one).
func controlOutV(ver, seg, blk uint64) []byte {
	return []byte(fmt.Sprintf("pg_control version number:            %d\nDatabase block size:                  8192\nBlocks per segment of large relation: 131072\nWAL block size:                       %d\nBytes per WAL segment:                %d\nMaximum length of identifiers:        64\n", ver, blk, seg))
}

// controlVersionOf is the pg_control version a PG_VERSION major goes with.
func controlVersionOf(major string) uint64 {
	switch strings.TrimSpace(major) {
	case "16":
		return 1300
	case "19":
		return 1905
	}
	return 1700
}

// stubControlData replaces the pg_controldata run for the test.
func stubControlData(t *testing.T, f func(ctx context.Context, dd string) ([]byte, []byte, error)) {
	t.Helper()
	old := runControlData
	runControlData = f
	t.Cleanup(func() { runControlData = old })
}

// useGeometry gives the data directory dd the PG_VERSION major and a pg_control
// whose geometry is seg/blk.
func useGeometry(t *testing.T, dd, major string, seg, blk uint64) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(major+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stubControlData(t, func(_ context.Context, got string) ([]byte, []byte, error) {
		if got != dd {
			return nil, nil, fmt.Errorf("pg_controldata run on %q, want %q", got, dd)
		}
		return controlOutV(controlVersionOf(major), seg, blk), nil, nil
	})
}

// livePool answers the running server's server_version_num with num; err means no
// server runs.
type livePool struct {
	num string
	err error
}

func (p livePool) QueryRow(context.Context, string, ...any) pgx.Row {
	return fakeRow{val: p.num, err: p.err}
}

func TestReadWalGeometry_OfflineMajorAndGeometry(t *testing.T) {
	ctx := context.Background()
	down := livePool{err: errors.New("connection refused")}
	for _, tc := range []struct {
		name    string
		major   string // PG_VERSION content; "" writes no file
		pool    rowQuerier
		want    uint16
		wantErr error
	}{
		{"16, nothing running", "16\n", down, xlogPageMagic16, nil},
		{"17, nothing running", "17\n", down, xlogPageMagic, nil},
		{"17, no trailing newline", "17", down, xlogPageMagic, nil},
		{"17, padded", "  17 \r\n", down, xlogPageMagic, nil},
		{"17 and a live 17", "17\n", livePool{num: "170004"}, xlogPageMagic, nil},
		{"16 and a live 16", "16\n", livePool{num: "160002"}, xlogPageMagic16, nil},
		{"file 16, live 17", "16\n", livePool{num: "170004"}, 0, errWalMajorMismatch},
		{"file 17, live 16", "17\n", livePool{num: "160002"}, 0, errWalMajorMismatch},
		{"live answer is garbage", "17\n", livePool{num: "x"}, 0, nil},
		{"missing", "", down, 0, errPGVersion},
		{"garbage", "seventeen\n", down, 0, errPGVersion},
		{"decimal point", "9.6\n", down, 0, errPGVersion},
		{"negative", "-17\n", down, 0, errPGVersion},
		{"empty", "\n", down, 0, errPGVersion},
		{"major 15", "15\n", down, 0, errWalMajor},
		{"major 18", "18\n", down, 0, errWalMajor},
		{"major 0", "0\n", down, 0, errWalMajor},
	} {
		dd := t.TempDir()
		useGeometry(t, dd, strings.TrimSpace(tc.major), 16<<20, 8192)
		if tc.major == "" {
			if err := os.Remove(filepath.Join(dd, "PG_VERSION")); err != nil {
				t.Fatal(err)
			}
		} else if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(tc.major), 0o600); err != nil {
			t.Fatal(err)
		}
		g, err := readWalGeometry(ctx, tc.pool, dd)
		switch {
		case tc.name == "live answer is garbage":
			if err == nil || g != (walGeom{}) {
				t.Errorf("%s: %+v, %v; want an error", tc.name, g, err)
			}
		case tc.wantErr != nil:
			if !errors.Is(err, tc.wantErr) || g != (walGeom{}) {
				t.Errorf("%s: %+v, %v; want %v", tc.name, g, err, tc.wantErr)
			}
		default:
			if err != nil || g != (walGeom{Seg: 16 << 20, Blk: 8192, Magic: tc.want}) {
				t.Errorf("%s: %+v, %v", tc.name, g, err)
			}
		}
	}
}

// An unreadable PG_VERSION (permissions) is not fresh. Skipped for root, which
// reads any file.
func TestReadWalGeometry_UnreadablePGVersion(t *testing.T) {
	dd := t.TempDir()
	useGeometry(t, dd, "17", 16<<20, 8192)
	p := filepath.Join(dd, "PG_VERSION")
	if err := os.Chmod(p, 0); err != nil {
		t.Fatal(err)
	}
	if f, err := os.Open(p); err == nil {
		_ = f.Close()
		t.Skip("the file is readable despite mode 0 (running as root)")
	}
	if _, err := readWalGeometry(context.Background(), nil, dd); !errors.Is(err, errPGVersion) {
		t.Errorf("err = %v, want errPGVersion", err)
	}
}

func TestReadWalGeometry_PGControlRefusals(t *testing.T) {
	ctx := context.Background()
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("x", controlDataMaxBytes+10)
	for _, tc := range []struct {
		name string
		out  []byte
		errb []byte
		err  error
	}{
		{"binary missing or failing", nil, nil, errors.New("exec: not found")},
		{"CRC warning on stderr with exit 0", controlOut(16<<20, 8192), []byte("WARNING: Calculated CRC checksum does not match value stored in file.\n"), nil},
		{"CRC warning on stdout with exit 0 (PG16)", append([]byte("WARNING: Calculated CRC checksum does not match value stored in file.\n"), controlOut(16<<20, 8192)...), nil, nil},
		{"no output", nil, nil, nil},
		{"no segment line", []byte("WAL block size:  8192\n"), nil, nil},
		{"no block line", []byte("Bytes per WAL segment:  16777216\n"), nil, nil},
		{"repeated segment line", append(controlOut(16<<20, 8192), []byte("Bytes per WAL segment:  16777216\n")...), nil, nil},
		{"segment not a number", []byte("Bytes per WAL segment: big\nWAL block size: 8192\n"), nil, nil},
		{"segment not a power of two", controlOut(16<<20+1, 8192), nil, nil},
		{"segment below 1 MiB", controlOut(1<<19, 8192), nil, nil},
		{"block above 64 KiB", controlOut(16<<20, 1<<17), nil, nil},
		{"oversize output", []byte(big), nil, nil},
		{"oversize stderr", controlOut(16<<20, 8192), []byte(big), nil},
	} {
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) { return tc.out, tc.errb, tc.err })
		g, err := readWalGeometry(ctx, nil, dd)
		if err == nil || g != (walGeom{}) {
			t.Errorf("%s: %+v, %v; want a refusal", tc.name, g, err)
		}
	}
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) { return controlOut(1<<30, 1<<16), nil, nil })
	if g, err := readWalGeometry(ctx, nil, dd); err != nil || g.Seg != 1<<30 || g.Blk != 1<<16 {
		t.Errorf("largest geometry: %+v, %v", g, err)
	}
}

func TestParseControlData(t *testing.T) {
	seg, blk, err := parseControlData([]byte("junk without colon\nBytes per WAL segment:   1048576  \nOther: 1\nWAL block size:\t4096\n"))
	if err != nil || seg != 1<<20 || blk != 4096 {
		t.Errorf("%d %d %v", seg, blk, err)
	}
}

func TestCappedBuffer_KeepsOneByteBeyondTheBound(t *testing.T) {
	var c cappedBuffer
	n, err := c.Write(make([]byte, controlDataMaxBytes))
	if n != controlDataMaxBytes || err != nil || len(c.b) != controlDataMaxBytes {
		t.Fatalf("first write: %d, %v, kept %d", n, err, len(c.b))
	}
	n, _ = c.Write(make([]byte, 100))
	if n != 100 || len(c.b) != controlDataMaxBytes+1 {
		t.Errorf("second write: %d, kept %d; want 100 and %d", n, len(c.b), controlDataMaxBytes+1)
	}
	if n, _ = c.Write(make([]byte, 5)); n != 5 || len(c.b) != controlDataMaxBytes+1 {
		t.Errorf("third write: %d, kept %d", n, len(c.b))
	}
}

// The live cross-check asks for server_version_num and nothing else.
func TestServerMajorQuery(t *testing.T) {
	if !strings.Contains(serverMajorQuery, "server_version_num") {
		t.Error("serverMajorQuery lacks server_version_num")
	}
}

// A page whose magic is 0 is never valid, on either major.
func TestParsePageHeader_ZeroMagicIsNeverValid(t *testing.T) {
	for _, m := range []uint16{xlogPageMagic16, xlogPageMagic} {
		g := testGeom
		g.Magic = m
		x := newSeg(g, tlT, segS)
		b := x.bytes()[:g.Blk]
		if _, ok := parsePageHeader(b, exactTLI(tlT), x.base(), g, true); !ok {
			t.Fatalf("magic %#x: the control page was refused", m)
		}
		b[0], b[1] = 0, 0
		if _, ok := parsePageHeader(b, exactTLI(tlT), x.base(), g, true); ok {
			t.Errorf("magic %#x: a page with magic 0 was valid", m)
		}
		if (walGeom{Seg: g.Seg, Blk: g.Blk}).valid() {
			t.Error("a geometry with magic 0 is valid")
		}
	}
}

// PG19's pg_controldata prints extra lines (and a wider layout); the two
// geometry lines are found among them and the others are ignored.
func TestParseControlData_PG19Output(t *testing.T) {
	out := controlOutV(1905, 16<<20, 8192)
	out = append(out, []byte("Data page checksum version:           1\nDefault char data signedness:         signed\nMock authentication nonce:            00ff\nSome future line without a number:    x/y\n")...)
	seg, blk, err := parseControlData(out)
	if err != nil || seg != 16<<20 || blk != 8192 {
		t.Errorf("%d %d %v", seg, blk, err)
	}
}

// An LSN in a history file reads the same padded or not, and a half that is
// not hex, or does not fit 32 bits, is refused.
func TestParseHistory_LSNFormats(t *testing.T) {
	for _, tc := range []struct {
		line string
		want uint64
		ok   bool
	}{
		{"1\t0/30\tr", 0x30, true},
		{"1\t0/00000030\tr", 0x30, true},
		{"1\t00000000/0000000A\tr", 0xA, true},
		{"1\tA/0\tr", 0xA << 32, true},
		{"1\t0/FFFFFFFF\tr", 0xFFFFFFFF, true},
		{"1\t0/1FFFFFFFF\tr", 0, false},
		{"1\t100000000/0\tr", 0, false},
		{"1\t0/3G\tr", 0, false},
		{"1\tZ/30\tr", 0, false},
		{"1\t0/\tr", 0, false},
		{"1\t/30\tr", 0, false},
		{"1\t30\tr", 0, false},
		{"1", 0, false},
		{"x\t0/30\tr", 0, false},
	} {
		es, err := parseHistory([]byte(tc.line+"\n"), 2)
		if tc.ok {
			if err != nil || len(es) != 1 || es[0].Switch != tc.want {
				t.Errorf("%q: %+v, %v; want %#x", tc.line, es, err, tc.want)
			}
			continue
		}
		if err == nil {
			t.Errorf("%q accepted: %+v", tc.line, es)
		}
	}
}
