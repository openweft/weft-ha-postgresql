package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// The WAL geometry and the major are read OFFLINE, from the data directory, so
// that a full-cluster cold start (nothing running, server_version_num
// unreachable) can still judge every member:
//
//   - the major from <PGDATA>/PG_VERSION (trimmed, decimal), looked up in the table
//     of verified majors (majorMagic);
//   - wal_segment_size and wal_block_size from pg_control, through pg_controldata.
//     Source chosen: the pg_controldata binary of the installation rather than a
//     parse of global/pg_control here. The layout of ControlFileData moves between
//     majors (CheckPoint grew a field in 17), so a hand parse would need one table
//     per major and could read a wrong offset on a major it was not checked against;
//     pg_controldata is built from the same headers as the server, verifies the CRC
//     itself, and its lines are stable. The layout is therefore pg_controldata's,
//     not parsed here. Checks, in this order: the layout comes from PG_VERSION;
//     the "pg_control version number" is read; its byte order (a swapped number
//     is a byte-order refusal, never a version one); its exact value, the major's
//     (controlVersion: 1300 for 16, 1700 for 17, 1905 for 19), else refused (no layout is
//     tried until one fits) - all judged on the FIRST read and never retried; then
//     the CRC. A CRC failure is only a WARNING on stderr (PG17) or stdout (PG16), exit 0: only that
//     step is retried (a torn read; see controlReadRetries), then refused. A
//     non-zero exit, a missing binary or a missing or repeated line is "cannot
//     read": not fresh plus an alert.
//
// When a server IS running its server_version_num must agree with PG_VERSION; a
// disagreement is refused.
var (
	errWalMajorMismatch = errors.New("the running server's major differs from PG_VERSION")
	errPGVersion        = errors.New("PG_VERSION cannot be read as a major version")
	errControlData      = errors.New("pg_controldata gave no usable WAL geometry")
)

// controlDataMaxBytes bounds what is read of pg_controldata's output (about 3 KB
// in practice).
const controlDataMaxBytes = 64 << 10

// controlDataTimeout bounds one pg_controldata run.
const controlDataTimeout = 30 * time.Second

// serverMajorQuery returns server_version_num of the running server: a cross-check
// of PG_VERSION, never the source of the major.
const serverMajorQuery = `/* weft-server-major */ SELECT current_setting('server_version_num')`

// controlCommand builds a pg_controldata command whose environment is EXACTLY
// LC_ALL=C and PATH: nothing of the parent's locale (LC_ALL, LC_MESSAGES, LANG,
// LANGUAGE) reaches it, because labels and the CRC warning are translated and
// parseControlData and crcWarning read them in English. The one place the
// environment is built, so a test can read it.
func controlCommand(ctx context.Context, bin string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = []string{"LC_ALL=C", "PATH=" + os.Getenv("PATH")}
	return cmd
}

// runControlData runs pg_controldata on a data directory and returns its stdout
// and stderr. A variable so that a test can replace the binary.
var runControlData = func(ctx context.Context, dd string) (stdout, stderr []byte, err error) {
	bin, err := exec.LookPath("pg_controldata")
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, controlDataTimeout)
	defer cancel()
	var out, errb cappedBuffer
	cmd := controlCommand(ctx, bin, "--", dd)
	cmd.Stdout, cmd.Stderr = &out, &errb
	err = cmd.Run()
	return out.b, errb.b, err
}

// errControlBinaryMajor marks a pg_controldata whose major is not PG_VERSION's:
// a binary of another major would fail on the CRC (safe, but it names the wrong
// cause), so the installation is judged first and refused under its own error.
var errControlBinaryMajor = errors.New("the installed pg_controldata is of another major than PG_VERSION")

// runControlVersion runs `pg_controldata --version` (its stdout). A variable so
// that a test can replace the binary; dd is only for the stub.
var runControlVersion = func(ctx context.Context, _ string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, controlDataTimeout)
	defer cancel()
	var out cappedBuffer
	cmd := controlCommand(ctx, "pg_controldata", "--version") // a missing binary fails in Run
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	return out.b, nil
}

// binaryMajor parses "pg_controldata (PostgreSQL) 17.2" (or "17devel", "17beta1")
// into 17: the last field, up to the first non-digit.
func binaryMajor(out []byte) (uint64, error) {
	f := strings.Fields(string(out))
	if len(f) == 0 || len(out) > controlDataMaxBytes {
		return 0, fmt.Errorf("%w: unreadable version output", errControlData)
	}
	v := f[len(f)-1]
	n := 0
	for n < len(v) && v[n] >= '0' && v[n] <= '9' {
		n++
	}
	m, err := strconv.ParseUint(v[:n], 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: version %q: %w", errControlData, v, err)
	}
	return m, nil
}

// cappedBuffer keeps at most controlDataMaxBytes+1 bytes: one more than the bound
// is enough to tell that the bound was exceeded.
type cappedBuffer struct{ b []byte }

func (c *cappedBuffer) Write(p []byte) (int, error) {
	if room := controlDataMaxBytes + 1 - len(c.b); room > 0 {
		c.b = append(c.b, p[:min(room, len(p))]...)
	}
	return len(p), nil
}

// readSmallFile reads at most 64 bytes of a file; an open or read failure is
// returned as is.
func readSmallFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, 64))
}

// readPGVersion reads the major from <dd>/PG_VERSION.
func readPGVersion(dd string) (uint64, error) {
	data, err := readSmallFile(filepath.Join(dd, "PG_VERSION"))
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errPGVersion, err)
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errPGVersion, err)
	}
	return v, nil
}

// parseControlData reads "Bytes per WAL segment" and "WAL block size" from the
// output of pg_controldata. Each label must appear exactly once.
func parseControlData(out []byte) (seg, blk uint64, err error) {
	var nSeg, nBlk int
	for _, line := range strings.Split(string(out), "\n") {
		label, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		var dst *uint64
		switch strings.TrimSpace(label) {
		case "Bytes per WAL segment":
			dst, nSeg = &seg, nSeg+1
		case "WAL block size":
			dst, nBlk = &blk, nBlk+1
		default:
			continue
		}
		v, perr := strconv.ParseUint(strings.TrimSpace(val), 10, 64)
		if perr != nil {
			return 0, 0, fmt.Errorf("%w: %q: %w", errControlData, line, perr)
		}
		*dst = v
	}
	if nSeg != 1 || nBlk != 1 {
		return 0, 0, fmt.Errorf("%w: segment size lines %d, block size lines %d", errControlData, nSeg, nBlk)
	}
	return seg, blk, nil
}

// controlVersion maps a verified major to its PG_CONTROL_VERSION (1300 on 16,
// 1700 on 17, 1905 on 19: the ControlFileData layout moves between them). The layout is the
// one pg_controldata of that major prints, so the version it reports must be the
// major's; a mismatch (a pg_controldata of another major, or a pg_control of
// another major than PG_VERSION says) is refused, never re-read under another
// layout.
//
// 19 is 1905 (PG_CONTROL_VERSION, pg_control.h at REL_19_STABLE 46bdf07): its
// ControlFileData gained logicalDecodingEnabled and slru_pages_per_segment, and
// the block and segment sizes and the CRC moved (pg_control.h:213-214, :247). The
// three layouts are therefore three version-keyed checks over pg_controldata's
// output, never a hand parse of the binary file.
var controlVersion = map[uint64]uint64{16: 1300, 17: 1700, 19: 1905}

// errControlVersion marks a pg_control_version that is not the major's.
var errControlVersion = errors.New("pg_control version number does not match PG_VERSION")

// errControlByteOrder marks a pg_control written with the other byte order.
var errControlByteOrder = errors.New("pg_control has the other byte order")

// byteSwapped is the test pg_controldata itself uses for "possible byte ordering
// mismatch": a version number whose low 16 bits are zero and whose high bits are
// not is a small version read with its bytes reversed (1300 = 0x0514 reads as
// 0x14050000). It is checked BEFORE the exact version, so the alert names the
// right cause. Opened: pg_controldata.c of REL_19_STABLE 46bdf07 (the version
// warning and the CRC warning are an if / else if: on a version mismatch the CRC
// is never reported, :170-182, so the version is judged FIRST here and a missing
// CRC warning is never read as a good CRC). The 16 and 17 sources were not opened;
// what is known of them was measured on the CI lanes with the real binaries
// (TestPG_RealControlFilesOfThreeMajors, testdata/pgcontrol): pg_controldata 16
// prints the CRC warning on stdout (see readControlGeometry), 17 on stderr.
func byteSwapped(v uint64) bool {
	return v%65536 == 0 && v/65536 != 0
}

// Torn reads: a pg_control written while pg_controldata reads it fails its CRC,
// which pg_controldata reports as a WARNING on stderr (PG17) or stdout (PG16), exit 0. As
// get_controlfile does, the read is retried a bounded number of times, and only
// then refused; a transient torn read must not raise a false alert.
//
// At most controlReadRetries retries, controlReadPause apart, the same on 16 and
// 17. The same bad read twice in a row (identical output and warning) is a stable
// corruption, not a torn read: the retries stop there.
const (
	controlReadRetries  = 10
	controlReadAttempts = controlReadRetries + 1
	controlReadPause    = 10 * time.Millisecond
)

// crcWarning is the head of pg_controldata's CRC warning (run with LC_ALL=C).
const crcWarning = "Calculated CRC checksum does not match"

// parseControlVersion reads "pg_control version number", which must appear once.
func parseControlVersion(out []byte) (uint64, error) {
	n := 0
	var ver uint64
	for _, line := range strings.Split(string(out), "\n") {
		label, val, ok := strings.Cut(line, ":")
		if !ok || strings.TrimSpace(label) != "pg_control version number" {
			continue
		}
		n++
		v, err := strconv.ParseUint(strings.TrimSpace(val), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: %q: %w", errControlData, line, err)
		}
		ver = v
	}
	if n != 1 {
		return 0, fmt.Errorf("%w: version lines %d", errControlData, n)
	}
	return ver, nil
}

// readControlGeometry takes wal_segment_size and wal_block_size from pg_control
// of the given major, checking pg_control's version number against it.
func readControlGeometry(ctx context.Context, dd string, major uint64) (seg, blk uint64, err error) {
	want, ok := controlVersion[major]
	if !ok {
		return 0, 0, fmt.Errorf("PG_VERSION %d: %w", major, errWalMajor)
	}
	// The installation's major first: before pg_control is read at all.
	vout, err := runControlVersion(ctx, dd)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: pg_controldata --version: %w", errControlData, err)
	}
	bm, err := binaryMajor(vout)
	if err != nil {
		return 0, 0, err
	}
	if bm != major {
		return 0, 0, fmt.Errorf("pg_controldata is major %d, PG_VERSION says %d: %w", bm, major, errControlBinaryMajor)
	}
	var last error
	var prev, prevErr []byte // the previous bad read, to tell a stable corruption from a torn read
	for i := 0; i < controlReadAttempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return 0, 0, fmt.Errorf("%w: %w", errControlData, ctx.Err())
			case <-time.After(controlReadPause):
			}
		}
		stdout, stderr, err := runControlData(ctx, dd)
		if err != nil {
			return 0, 0, fmt.Errorf("%w: %w", errControlData, err)
		}
		if len(stdout) > controlDataMaxBytes || len(stderr) > controlDataMaxBytes {
			return 0, 0, fmt.Errorf("%w: output larger than %d bytes", errControlData, controlDataMaxBytes)
		}
		// Order: the layout is the major's (above); the version is read, then its
		// byte order, then its exact value, all judged on the FIRST read and never
		// retried; only then the CRC, the one step that is retried.
		if i == 0 {
			ver, err := parseControlVersion(stdout)
			if err != nil {
				return 0, 0, err
			}
			if byteSwapped(ver) {
				return 0, 0, fmt.Errorf("pg_control version number %d reads as a byte-swapped number: the file was written with the other byte order: %w", ver, errControlByteOrder)
			}
			if ver != want {
				return 0, 0, fmt.Errorf("pg_control version %d, PG_VERSION %d wants %d: %w", ver, major, want, errControlVersion)
			}
		}
		w := bytes.TrimSpace(stderr)
		if len(w) == 0 && bytes.Contains(stdout, []byte(crcWarning)) {
			// Measured on the PG16 CI lane (pgintegration, real pg_controldata 16): the
			// CRC warning is on STDOUT there, with exit 0 and an empty stderr.
			w = []byte(crcWarning)
		}
		if len(w) != 0 { // a bad CRC (torn read) is a warning with exit 0
			last = fmt.Errorf("%w: stderr: %q", errControlData, w)
			if prev != nil && bytes.Equal(prev, stdout) && bytes.Equal(prevErr, w) {
				return 0, 0, fmt.Errorf("the same bad read twice in a row (stable corruption): %w", last)
			}
			prev, prevErr = append([]byte{}, stdout...), append([]byte{}, w...)
			continue
		}
		return parseControlData(stdout)
	}
	return 0, 0, fmt.Errorf("after %d reads: %w", controlReadAttempts, last)
}

// readWalGeometry resolves the geometry and the page magic of the data directory
// dd offline (see the top of this file). A live server's major, when one answers,
// must agree.
func readWalGeometry(ctx context.Context, pool rowQuerier, dd string) (walGeom, error) {
	major, err := readPGVersion(dd)
	if err != nil {
		return walGeom{}, err
	}
	// readControlGeometry refuses a major outside controlVersion (the same keys
	// as majorMagic, asserted by a test) before anything is run.
	seg, blk, err := readControlGeometry(ctx, dd, major)
	if err != nil {
		return walGeom{}, err
	}
	g := walGeom{Seg: seg, Blk: blk, Magic: majorMagic[major]}
	if !g.valid() {
		return walGeom{}, fmt.Errorf("WAL geometry %d/%d: %w", seg, blk, errWalGeometry)
	}
	if pool != nil {
		var row string
		if pool.QueryRow(ctx, serverMajorQuery).Scan(&row) == nil { // no answer: no server runs
			num, err := strconv.ParseUint(strings.TrimSpace(row), 10, 64)
			if err != nil {
				return walGeom{}, fmt.Errorf("server_version_num %q: %w", row, err)
			}
			if num/10000 != major {
				return walGeom{}, fmt.Errorf("server_version_num %d, PG_VERSION %d: %w", num, major, errWalMajorMismatch)
			}
		}
	}
	return g, nil
}
