package postgres

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Assertions on which refusal fired, not only that one did: a guard whose
// removal still ends in some other error is not held by a test that checks
// err != nil alone.
func TestGeometryRefusalsAreTheNamedOnes(t *testing.T) {
	defer failOnPanic(t)
	dd := t.TempDir()
	ctx := context.Background()

	// PG_VERSION missing, then unreadable as a file (a directory).
	if _, err := readPGVersion(dd); !errors.Is(err, errPGVersion) {
		t.Errorf("missing PG_VERSION: %v", err)
	}
	if err := os.Mkdir(filepath.Join(dd, "PG_VERSION"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := readPGVersion(dd); !errors.Is(err, errPGVersion) {
		t.Errorf("PG_VERSION a directory: %v", err)
	}
	if err := os.Remove(filepath.Join(dd, "PG_VERSION")); err != nil {
		t.Fatal(err)
	}

	// An unknown major never runs pg_controldata.
	calls := 0
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		calls++
		return controlOutV(1700, 16<<20, 8192), nil, nil
	})
	if _, _, err := readControlGeometry(ctx, dd, 18); !errors.Is(err, errWalMajor) || calls != 0 {
		t.Errorf("readControlGeometry(18): %v after %d runs", err, calls)
	}
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("18\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errWalMajor) || calls != 0 {
		t.Errorf("readWalGeometry(18): %v after %d runs", err, calls)
	}
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Lines that are present but not numbers are errControlData, not another error.
	for name, out := range map[string]string{
		"segment not a number": "pg_control version number: 1700\nBytes per WAL segment: x\nWAL block size: 8192\n",
		"version not a number": "pg_control version number: x\nBytes per WAL segment: 16777216\nWAL block size: 8192\n",
		"no version line":      "Bytes per WAL segment: 16777216\nWAL block size: 8192\n",
	} {
		stubControlData(t, func(context.Context, string) ([]byte, []byte, error) { return []byte(out), nil, nil })
		if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errControlData) {
			t.Errorf("%s: %v; want errControlData", name, err)
		}
	}

	// Output over the bound is refused even when it parses.
	big := append(controlOutV(1700, 16<<20, 8192), bytes.Repeat([]byte("x"), controlDataMaxBytes+1)...)
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) { return big, nil, nil })
	if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errControlData) || !strings.Contains(err.Error(), "larger") {
		t.Errorf("oversize stdout: %v", err)
	}
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		return controlOutV(1700, 16<<20, 8192), big, nil
	})
	if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errControlData) || !strings.Contains(err.Error(), "larger") {
		t.Errorf("oversize stderr: %v", err)
	}

	// A live server's version number that is not a number is not read as 0.
	useGeometry(t, dd, "17", 16<<20, 8192)
	if _, err := readWalGeometry(ctx, livePool{num: "abc"}, dd); err == nil || errors.Is(err, errWalMajorMismatch) {
		t.Errorf("garbled server_version_num: %v", err)
	}
}

func TestRunControlData_MissingBinary(t *testing.T) {
	defer failOnPanic(t)
	t.Setenv("PATH", t.TempDir())
	if _, _, err := runControlData(context.Background(), t.TempDir()); !errors.Is(err, exec.ErrNotFound) {
		t.Errorf("no pg_controldata on PATH: %v", err)
	}
}

func TestScanOffLineage_UnreadableDirectoryIsUndecided(t *testing.T) {
	defer failOnPanic(t)
	g := walGeom{Seg: 16 << 20, Blk: 8192, Magic: xlogPageMagic}
	if f, err := scanOffLineage(filepath.Join(t.TempDir(), "absent"), 2, map[uint32]bool{2: true}, g); err == nil || f != "" {
		t.Errorf("absent pg_wal: %q, %v; want an error", f, err)
	}
}

func TestLocalController_ConnectCachesThePool(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, nil), slogDiscard())
	t.Cleanup(c.Close)
	p1, err := c.connect(newCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	p2, err := c.connect(newCtx(t))
	if err != nil || p1 != p2 {
		t.Errorf("second connect built another pool: %v", err)
	}
}

func TestDemote_AlterSystemFailureIsNamed(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		{match: "primary_conninfo", queryErr: "denied"},
		{match: "pg_reload_conf", colName: "pg_reload_conf", colOID: 16, value: "t"},
	}), slogDiscard())
	t.Cleanup(c.Close)
	if err := c.Demote(newCtx(t), "x"); err == nil || !strings.Contains(err.Error(), "alter system") {
		t.Errorf("ALTER SYSTEM failure: %v", err)
	}
}

func TestPromote_FailureModesAreNamed(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{promotePrivAnswer("t", ""), {match: "SELECT pg_promote(wait", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	if err := c.Promote(newCtx(t)); err == nil || strings.Contains(err.Error(), "returned false") || !strings.Contains(err.Error(), "pg_promote:") {
		t.Errorf("pg_promote query error: %v", err)
	}
	var buf bytes.Buffer
	c2 := NewLocalController(startMockPostgres(t, []mockQuery{promotePrivAnswer("", "boom")}), slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(c2.Close)
	if err := c2.Promote(newCtx(t)); !errors.Is(err, ErrPrivileges) || !strings.Contains(buf.String(), "cannot be checked") {
		t.Errorf("privilege check error: %v\n%s", err, buf.String())
	}
}
