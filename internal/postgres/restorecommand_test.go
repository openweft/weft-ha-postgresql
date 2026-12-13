package postgres

import (
	"bytes"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
)

// A standby whose effective restore_command is non-empty can fetch WAL, T+1 WAL
// included, from an archive behind the operator's back (xlogrecovery.c,
// WaitForWALToBecomeAvailable), so its announced position does not bound what it
// can replay. restore_command is PGC_SIGHUP (guc_tables.c, REL_17_STABLE): read
// it as the running server holds it, each time.
func restoreAnswer(value, queryErr string) mockQuery {
	return mockQuery{match: "current_setting('restore_command'", colName: "coalesce", colOID: 25, value: value, queryErr: queryErr}
}

func TestTimeline_RestoreCommandGate(t *testing.T) {
	for _, tc := range []struct {
		name, value, queryErr string
		want                  uint32
		alert                 bool
	}{
		{"empty: announced as usual", "", "", 3, false},
		{"set: not fresh", "cp /archive/%f %p", "", 0, true},
		{"unreadable: not fresh", "", "boom", 0, true},
	} {
		var buf bytes.Buffer
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			restoreAnswer(tc.value, tc.queryErr),
			{match: "received_tli", colName: "tli", colOID: 25, value: "r3"}}),
			slog.New(slog.NewTextHandler(&buf, nil)),
			WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if has := strings.Contains(buf.String(), "level=ERROR") && strings.Contains(buf.String(), "restore_command"); has != tc.alert {
			t.Errorf("%s: alert = %v, want %v:\n%s", tc.name, has, tc.alert, buf.String())
		}
	}
}

// The gate covers the standby that has no receiver as well: it is the cold-start
// path, where the announced position is the persisted one.
func TestTimeline_RestoreCommandGateNoReceiver(t *testing.T) {
	for _, tc := range []struct{ name, value, queryErr string }{
		{"set", "cp /archive/%f %p", ""},
		{"unreadable", "", "boom"},
	} {
		var buf lockedBuf
		// viewAbsent: without it the member would refuse LATER as
		// replayed-unreadable and this test would pass with the gate removed.
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			restoreAnswer(tc.value, tc.queryErr), walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}),
			slog.New(slog.NewTextHandler(&buf, nil)),
			WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
		c.lastTLI = 5
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (not fresh) despite the cached 5", tc.name, got, err)
		}
		if s := buf.String(); !strings.Contains(s, "level=ERROR") || !strings.Contains(s, "restore_command") {
			t.Errorf("%s: the restore_command alert is missing, the refusal came from elsewhere:\n%s", tc.name, s)
		}
	}
}

// A primary does not fetch WAL: restore_command does not make it stale.
func TestTimeline_RestoreCommandIgnoredOnPrimary(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		restoreAnswer("cp /archive/%f %p", ""),
		{match: "received_tli", colName: "tli", colOID: 25, value: "w00000003"}}), slogDiscard(),
		WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
	got, err := c.Timeline(newCtx(t))
	c.Close()
	if err != nil || got != 3 {
		t.Fatalf("primary: %d, %v; want 3", got, err)
	}
}

func TestPromote_RestoreCommandGate(t *testing.T) {
	for _, tc := range []struct {
		name, value, queryErr string
		refuse                bool
	}{
		{"empty: promoted", "", "", false},
		{"set: refused", "cp /archive/%f %p", "", true},
		{"unreadable: refused", "", "boom", true},
	} {
		var buf bytes.Buffer
		dsn, sqls := startRecordingMock(t, []mockQuery{
			restoreAnswer(tc.value, tc.queryErr), promotePrivAnswer("t", ""),
			{match: "pg_promote", colName: "pg_promote", colOID: 16, value: "t"}})
		c := NewLocalController(dsn, slog.New(slog.NewTextHandler(&buf, nil)))
		err := c.Promote(newCtx(t))
		c.Close()
		promoted := false
		for _, s := range sqls.all() {
			promoted = promoted || strings.Contains(s, "SELECT pg_promote(wait")
		}
		if tc.refuse {
			if !errors.Is(err, ErrRestoreCommand) || promoted {
				t.Errorf("%s: err = %v, pg_promote sent = %v; want ErrRestoreCommand and no pg_promote", tc.name, err, promoted)
			}
			if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "restore_command") {
				t.Errorf("%s: no alert:\n%s", tc.name, buf.String())
			}
		} else if err != nil || !promoted {
			t.Errorf("%s: err = %v, pg_promote sent = %v; want a promotion", tc.name, err, promoted)
		}
	}
}

// The in-memory timeline is vouched for only under the identity it was seen
// under: a restore done while the agent keeps running (another cluster, or a
// checkpoint that went back) must drop it, as it drops the persisted record.
func TestTimeline_CachedValueDroppedOnRestoreUnderRunningAgent(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctl  mockQuery
		want uint32
	}{
		{"same cluster, checkpoint moved on: kept", ctlAnswer(ctlSysID, 200, 2, 2, 2), 5},
		{"another cluster: dropped", ctlAnswer("7000000000000000001", 100, 2, 2, 2), 0},
		{"checkpoint went back: dropped", ctlAnswer(ctlSysID, 50, 2, 2, 2), 0},
	} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), tc.ctl,
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(),
			WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
		c.lastTLI = 5
		c.seenFacts = &controlFacts{SystemID: ctlSysID, CheckpointLSN: 100, CheckpointTLI: 2}
		got, err := c.Timeline(newCtx(t))
		c.mu.Lock()
		left := c.lastTLI
		c.mu.Unlock()
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if tc.want == 0 && left != 0 {
			t.Errorf("%s: the cache still holds %d", tc.name, left)
		}
	}
}

// admits must refuse, not panic, on a zero lineage and on an unknown parent.
func TestLineage_AdmitsZeroAndUnknownParent(t *testing.T) {
	if (lineage{}).admits(2) {
		t.Error("a zero lineage admitted a timeline")
	}
	if (lineage{Switch: map[uint32]uint64{2: 100}, scan: noWAL}).admits(3) {
		t.Error("a timeline that is not a parent in the history was admitted")
	}
	if !(lineage{Switch: map[uint32]uint64{2: 100}, scan: noWAL}).admits(2) {
		t.Error("a parent whose files hold no WAL past S was refused")
	}
}
