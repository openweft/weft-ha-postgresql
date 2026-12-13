package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/openweft/weft-ha-postgresql/internal/metrics"
)

const ctlSysID = "7400000000000000001"

// ctlAnswer canned-answers controlQuery: the five space-separated facts.
func ctlAnswer(sys string, ckptLSN uint64, ckptTLI, minRecTLI, waldirMax uint32) mockQuery {
	return mockQuery{match: "pg_control_system", colName: "c", colOID: 25,
		value: fmt.Sprintf("%s %d %d %d %d", sys, ckptLSN, ckptTLI, minRecTLI, waldirMax)}
}

func refusals(t *testing.T, reason string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.TimelineRefusals.WithLabelValues(reason).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func rec(sys string, lsn uint64, tli uint32) tliRecord {
	return tliRecord{Version: tliStateVersion, SystemID: sys, CheckpointLSN: lsn, Timeline: tli}
}

// The file is trusted only when it is shown to describe this data directory:
// same cluster, a checkpoint that has not gone back, and every lower bound the
// node's own files give. Each refusal is one row.
func TestTLIRecord_Validate(t *testing.T) {
	facts := controlFacts{SystemID: ctlSysID, CheckpointLSN: 1000, CheckpointTLI: 2, MinRecoveryTLI: 3, WaldirMaxTLI: 4}
	for _, tc := range []struct {
		name string
		r    tliRecord
		f    controlFacts
		want string // "" = accepted, else a substring of the refusal
	}{
		{"accepted", rec(ctlSysID, 900, 4), facts, ""},
		{"accepted at equal checkpoint", rec(ctlSysID, 1000, 5), facts, ""},
		{"other cluster", rec("999", 900, 4), facts, "system identifier"},
		{"checkpoint behind: restored from an older backup", rec(ctlSysID, 1001, 4), facts, "went back in time"},
		{"below checkpoint timeline", rec(ctlSysID, 900, 1), controlFacts{SystemID: ctlSysID, CheckpointLSN: 1000, CheckpointTLI: 2}, "checkpoint timeline"},
		{"below min_recovery_end_timeline", rec(ctlSysID, 900, 2), controlFacts{SystemID: ctlSysID, CheckpointLSN: 1000, MinRecoveryTLI: 3}, "min_recovery_end_timeline"},
		{"below a timeline named in pg_wal", rec(ctlSysID, 900, 3), controlFacts{SystemID: ctlSysID, CheckpointLSN: 1000, WaldirMaxTLI: 4}, "pg_wal"},
		{"timeline 0", rec(ctlSysID, 900, 0), facts, "timeline 0"},
		{"unknown version", tliRecord{Version: 2, SystemID: ctlSysID, CheckpointLSN: 900, Timeline: 4}, facts, "version"},
	} {
		err := tc.r.validate(tc.f)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: err = %v; want one naming %q", tc.name, err, tc.want)
		}
	}
}

func TestParseControl(t *testing.T) {
	f, err := parseControl("7400000000000000001 4294967296 2 3 4")
	if err != nil || !reflect.DeepEqual(f, controlFacts{SystemID: "7400000000000000001", CheckpointLSN: 4294967296, CheckpointTLI: 2, MinRecoveryTLI: 3, WaldirMaxTLI: 4}) {
		t.Fatalf("parseControl = %+v, %v", f, err)
	}
	for _, bad := range []string{"", "1 2 3 4", "1 2 3 4 5 6", "x 2 3 4 5", "1 -2 3 4 5", "1 2 3 4 4294967296", "1 2 a 4 5"} {
		if _, err := parseControl(bad); err == nil {
			t.Errorf("parseControl(%q) accepted", bad)
		}
	}
}

func TestTLIFile_RoundTripAtomicAndBounded(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tli.json")
	if _, err := readTLIFile(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("absent file: %v; want ErrNotExist", err)
	}
	want := rec(ctlSysID, 123456789012, 7)
	for i := 0; i < 2; i++ { // the second write replaces the first
		if err := writeTLIFile(p, want); err != nil {
			t.Fatal(err)
		}
	}
	got, err := readTLIFile(p)
	if err != nil || got != want {
		t.Fatalf("read back %+v, %v; want %+v", got, err, want)
	}
	ents, _ := os.ReadDir(dir)
	if len(ents) != 1 {
		t.Errorf("directory holds %d entries after the writes; want only the file (no temporary left)", len(ents))
	}
	for name, content := range map[string]string{
		"garbage":       "not json",
		"empty":         "",
		"unknown field": `{"version":1,"system_identifier":"1","checkpoint_lsn":1,"timeline":1,"extra":1}`,
		"oversized":     `{"version":1,"system_identifier":"` + strings.Repeat("9", tliStateMaxBytes) + `"}`,
	} {
		bad := filepath.Join(dir, "bad.json")
		if err := os.WriteFile(bad, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readTLIFile(bad); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if err := removeTLIFile(p); err != nil {
		t.Fatal(err)
	}
	if err := removeTLIFile(p); err != nil {
		t.Fatalf("removing an absent file: %v", err)
	}
}

// A standby without a receiver whose WAL gate is open announces the persisted
// timeline only when the file is bound to this data directory; every other case
// is a refusal (0) counted under its reason.
func TestTimeline_PersistedFileBindingAndRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		file   func(path string) // nil: leave absent
		ctl    mockQuery
		want   uint32
		reason string
	}{
		{"valid file", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 90, 3)) }, ctlAnswer(ctlSysID, 100, 1, 0, 0), 3, ""},
		// Every refusal announces 0 (not fresh): never the checkpoint timeline, which
		// can be BELOW the replayed one and would reorder the election.
		{"absent", nil, ctlAnswer(ctlSysID, 100, 2, 0, 0), 0, "absent"},
		{"garbage", func(p string) { _ = os.WriteFile(p, []byte("{"), 0o600) }, ctlAnswer(ctlSysID, 100, 2, 0, 0), 0, "unreadable"},
		{"other cluster", func(p string) { _ = writeTLIFile(p, rec("1", 90, 3)) }, ctlAnswer(ctlSysID, 100, 2, 0, 0), 0, "mismatch"},
		{"data directory went back in time", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 500, 3)) }, ctlAnswer(ctlSysID, 100, 2, 0, 0), 0, "mismatch"},
		{"below checkpoint timeline", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 90, 3)) }, ctlAnswer(ctlSysID, 100, 4, 0, 0), 0, "mismatch"},
		{"below min recovery timeline", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 90, 3)) }, ctlAnswer(ctlSysID, 100, 1, 4, 0), 0, "mismatch"},
		{"timeline switch crossed after the last restartpoint (higher .history or segment in pg_wal)", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 90, 3)) }, ctlAnswer(ctlSysID, 100, 2, 0, 4), 0, "mismatch"},
		{"no pg_control proof at all: 0", nil, ctlAnswer(ctlSysID, 100, 0, 0, 0), 0, "absent"},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), tc.ctl,
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(), WithTimelineFile(p))
		before := 0.0
		if tc.reason != "" {
			before = refusals(t, tc.reason)
		}
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if tc.reason != "" && refusals(t, tc.reason) != before+1 {
			t.Errorf("%s: refusal counter for %q did not move", tc.name, tc.reason)
		}
	}
}

// The in-memory value is subject to the same lower bounds as the file.
func TestTimeline_CachedValueBelowPgWalIsRefused(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 6),
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(),
		WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
	t.Cleanup(c.Close)
	c.lastTLI = 5
	before := refusals(t, "cached")
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 0 {
		t.Fatalf("timeline = %d, %v; want 0 (cached 5 is below pg_wal's 6: not fresh, and neither 1 nor 6 is announced)", got, err)
	}
	if refusals(t, "cached") != before+1 {
		t.Fatal("the refusal was not counted under \"cached\"")
	}
}

// inLineage reads the history of h under the same bound as readLineage, and each
// failure keeps its own cause: a missing file is the OS error, a file that cannot
// be read is a read error, an oversize file is refused by size.
func TestInLineage_HistoryReadFailuresKeepTheirCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(p string) error
		check func(err error) bool
	}{
		{"missing", func(string) error { return nil }, func(err error) bool { return errors.Is(err, os.ErrNotExist) }},
		{"unreadable (a directory)", func(p string) error { return os.Mkdir(p, 0o700) },
			func(err error) bool {
				return err != nil && !errors.Is(err, os.ErrNotExist) && strings.Contains(err.Error(), "read history of timeline 3")
			}},
		{"over the size bound", func(p string) error {
			return os.WriteFile(p, []byte("# "+strings.Repeat("x", historyMaxBytes)+"\n"), 0o600)
		}, func(err error) bool { return err != nil && strings.Contains(err.Error(), "is larger than") }},
	} {
		dd := filepath.Join(t.TempDir(), "data")
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := tc.setup(filepath.Join(dd, "pg_wal", "00000003.history")); err != nil {
			t.Fatal(err)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "data_directory", colName: "d", colOID: 25, value: dd}}), slogDiscard())
		pool, err := c.connect(newCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		in, err := c.inLineage(newCtx(t), pool, 3, 2)
		c.Close()
		if in || !tc.check(err) {
			t.Errorf("%s: inLineage = %v, %v", tc.name, in, err)
		}
	}
}

// The cached value is checked against the lower bounds on its own, with no
// server: a cached timeline below the checkpoint timeline is refused as "cached".
func TestRecordedTimeline_CachedBelowCheckpointIsRefused(t *testing.T) {
	c := NewLocalController("postgres://unused", slogDiscard())
	facts := controlFacts{SystemID: "1", CheckpointLSN: 10, CheckpointTLI: 3}
	tli, reason, err := c.recordedTimeline(newCtx(t), nil, facts, 2)
	if err == nil || reason != "cached" || tli != 0 {
		t.Fatalf("recordedTimeline = %d, %q, %v; want 0, \"cached\", an error", tli, reason, err)
	}
}

// A control-read failure is an error (the reconciler keeps its previous view),
// not a silent 0 and not the file's value.
func TestTimeline_ControlReadErrorPropagates(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tli.json")
	if err := writeTLIFile(p, rec(ctlSysID, 90, 3)); err != nil {
		t.Fatal(err)
	}
	c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"),
		{match: "pg_control_system", queryErr: "boom"},
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slogDiscard(), WithTimelineFile(p))
	t.Cleanup(c.Close)
	if got, err := c.Timeline(newCtx(t)); err == nil {
		t.Fatalf("timeline = %d, nil; want the control error", got)
	}
}

func TestTimeline_AnnouncementsArePersisted(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        uint32
	}{{"receiver", "r3", 3}, {"primary", "w00000004", 4}} {
		p := filepath.Join(t.TempDir(), "tli.json")
		c := NewLocalController(startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 1, 0, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: tc.value}}), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Fatalf("%s: %d, %v", tc.name, got, err)
		}
		r, err := readTLIFile(p)
		if err != nil || r != rec(ctlSysID, 100, tc.want) {
			t.Errorf("%s: persisted %+v, %v; want %+v", tc.name, r, err, rec(ctlSysID, 100, tc.want))
		}
	}
}

// Persisting is best-effort: a failure to write must not fail the announcement.
func TestTimeline_PersistFailureDoesNotFailTheAnnouncement(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 1, 0, 0),
		{match: "received_tli", colName: "tli", colOID: 25, value: "r3"}}), slogDiscard(),
		WithTimelineFile(filepath.Join(t.TempDir(), "no-such-dir", "tli.json")))
	t.Cleanup(c.Close)
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 3 {
		t.Fatalf("timeline = %d, %v; want 3", got, err)
	}
}

func TestDemote_ClearsThePersistedTimeline(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tli.json")
	if err := writeTLIFile(p, rec(ctlSysID, 90, 3)); err != nil {
		t.Fatal(err)
	}
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		{match: "primary_conninfo", colName: "x", colOID: 25, value: "ok"},
		{match: "pg_reload_conf", colName: "pg_reload_conf", colOID: 16, value: "t"},
	}), slogDiscard(), WithTimelineFile(p))
	t.Cleanup(c.Close)
	c.lastTLI, c.persistedTLI = 3, 3
	if err := c.Demote(newCtx(t), "postgres://leader:5432/db"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("file after Demote: %v; want removed", err)
	}
	if c.lastTLI != 0 || c.persistedTLI != 0 {
		t.Errorf("memory after Demote: lastTLI=%d persistedTLI=%d; want 0", c.lastTLI, c.persistedTLI)
	}
}

func TestTimelinePath_DefaultIsBesideTheDataDirectory(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		{match: "data_directory", colName: "d", colOID: 25, value: "/var/lib/postgresql/17/main/"}}), slogDiscard())
	t.Cleanup(c.Close)
	pool, err := c.connect(newCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.timelinePath(newCtx(t), pool)
	if err != nil || p != "/var/lib/postgresql/17/main.weft-timeline.json" {
		t.Fatalf("path = %q, %v", p, err)
	}
	for _, bad := range []string{"relative/dir", "/"} {
		c2 := NewLocalController(startMockPostgres(t, []mockQuery{
			{match: "data_directory", colName: "d", colOID: 25, value: bad}}), slogDiscard())
		pool2, err := c2.connect(newCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		if p, err := c2.timelinePath(newCtx(t), pool2); err == nil {
			t.Errorf("data_directory %q gave path %q", bad, p)
		}
		c2.Close()
	}
}

func privMock(t *testing.T, stats string, ctl mockQuery, dd mockQuery) *LocalController {
	t.Helper()
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		{match: "pg_has_role", colName: "r", colOID: 25, value: stats}, ctl, dd}), slogDiscard())
	t.Cleanup(c.Close)
	return c
}

func TestCheckPrivileges(t *testing.T) {
	okDD := mockQuery{match: "data_directory", colName: "d", colOID: 25, value: "/data/pg"}
	okCtl := ctlAnswer(ctlSysID, 1, 1, 0, 0)
	for _, tc := range []struct {
		name    string
		c       *LocalController
		wantErr string // "" = ok
		refusal bool   // wraps ErrPrivileges
	}{
		{"ok", privMock(t, "t", okCtl, okDD), "", false},
		{"no pg_read_all_stats", privMock(t, "f", okCtl, okDD), "pg_read_all_stats", true},
		{"pg_control denied", privMock(t, "t", mockQuery{match: "pg_control_system", queryErr: "permission denied", queryCode: "42501"}, okDD), "pg_monitor", true},
		{"control query fails for another reason", privMock(t, "t", mockQuery{match: "pg_control_system", queryErr: "boom"}, okDD), "boom", false},
		{"data_directory denied", privMock(t, "t", okCtl, mockQuery{match: "data_directory", queryErr: "must be superuser", queryCode: "42501"}), "pg_read_all_settings", true},
	} {
		err := tc.c.CheckPrivileges(newCtx(t))
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
			t.Errorf("%s: err = %v; want one naming %q", tc.name, err, tc.wantErr)
		case tc.wantErr != "" && errors.Is(err, ErrPrivileges) != tc.refusal:
			t.Errorf("%s: errors.Is(ErrPrivileges) = %v; want %v", tc.name, !tc.refusal, tc.refusal)
		}
	}
}

func TestWaitPrivileges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Postgres still starting: retried until the check answers.
	var n atomic.Int32
	err := WaitPrivileges(ctx, func(context.Context) error {
		if n.Add(1) < 3 {
			return errors.New("connection refused")
		}
		return nil
	}, time.Millisecond, slogDiscard())
	if err != nil || n.Load() != 3 {
		t.Fatalf("retry: %v after %d calls; want nil after 3", err, n.Load())
	}
	// A refusal is final and is not retried.
	n.Store(0)
	err = WaitPrivileges(ctx, func(context.Context) error { n.Add(1); return fmt.Errorf("x: %w", ErrPrivileges) }, time.Millisecond, slogDiscard())
	if !errors.Is(err, ErrPrivileges) || n.Load() != 1 {
		t.Fatalf("refusal: %v after %d calls; want ErrPrivileges after 1", err, n.Load())
	}
	// Cancellation ends the wait.
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if err := WaitPrivileges(cctx, func(context.Context) error { return errors.New("down") }, time.Hour, slogDiscard()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
