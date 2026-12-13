package postgres

import (
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
)

// The timeline is the CURRENT one: after a promotion pg_control_checkpoint
// still names the old timeline until the next checkpoint, so a primary reads
// it from the WAL file name of its write position (the first 8 hex digits are
// the timeline ID, PostgreSQL 17 docs 25.3.6) and a standby from its receiver.
func TestTimeline_Sources(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        uint32
	}{
		{"primary: WAL file name", "w00000003", 3},
		{"primary: hex, not decimal", "w0000000A", 10},
		{"standby: receiver", "r4", 4},
		{"standby, no receiver, no cache, no file: not fresh (0), never the checkpoint timeline 1", "n", 0},
		{"nothing known", "", 0},
	} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: tc.value}}), slogDiscard(),
			WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s (%q): timeline = %d, %v; want %d", tc.name, tc.value, got, err, tc.want)
		}
	}
}

// A standby whose receiver stopped (the old primary died) keeps the timeline
// it last received on; the stale checkpoint value must not replace it.
func TestTimeline_StoppedReceiverKeepsLastTimeline(t *testing.T) {
	answers := []mockQuery{{match: "received_tli", colName: "tli", colOID: 25, value: "r5"}}
	dsn, _ := startRecordingMock(t, answers)
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 5 {
		t.Fatalf("streaming: %d, %v; want 5", got, err)
	}
	c.Close()
	dsn2 := startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0),
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent})
	c2 := NewLocalController(dsn2, slogDiscard(), WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
	t.Cleanup(c2.Close)
	c2.lastTLI = 5
	if got, err := c2.Timeline(newCtx(t)); err != nil || got != 5 {
		t.Fatalf("receiver gone: %d, %v; want the cached 5", got, err)
	}
}

// Cold start: the standby is still replaying local WAL, so even a cached
// timeline is not vouched for; it announces 0 until its WAL has ended.
func TestTimeline_ColdStartStillReplayingRefuses(t *testing.T) {
	// Everything after the gate answers well (facts, absent view, a cached value
	// that passes every bound): only the gate itself can make this 0.
	// The facts are coherent with the cached TLI 5 (checkpoint on 5, pg_wal at 5).
	dsn, rec := startRecordingMock(t, []mockQuery{walGate("f"), ctlAnswer(ctlSysID, 100, 5, 0, 5),
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent})
	var buf lockedBuf
	c := NewLocalController(dsn, slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(c.Close)
	c.lastTLI = 5
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 0 {
		t.Fatalf("timeline = %d, %v; want 0 while local WAL is replayed", got, err)
	}
	if out := buf.String(); !strings.Contains(out, "WAL gate closed") {
		t.Fatalf("the gate did not read closed: log %q", out)
	}
	// noteGate logs before the gate decides, so the log alone cannot tell the
	// gate's refusal from another: the refusal is the gate's only if the timeline
	// recovery behind it (pg_control facts, the view) was never queried.
	gateRead := false
	for _, s := range rec.all() {
		if strings.Contains(s, "backend_type") {
			gateRead = true
		}
		for _, behind := range []string{"pg_control_system", "to_regclass"} {
			if strings.Contains(s, behind) {
				t.Fatalf("the closed gate let the recovery run (%s): %q", behind, s)
			}
		}
	}
	if !gateRead {
		t.Fatal("the WAL gate query never ran")
	}
}

func TestTimeline_GateErrorPropagates(t *testing.T) {
	dsn := startMockPostgres(t, []mockQuery{
		{match: "backend_type", queryErr: "boom"},
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.Timeline(newCtx(t)); err == nil {
		t.Fatal("expected the gate error")
	}
}

// A server that cannot be reached is an error, never timeline 0 ("unknown").
func TestTimeline_UnreachableServerIsAnError(t *testing.T) {
	got, err := noConn().Timeline(newCtx(t))
	if err == nil || got != 0 {
		t.Fatalf("Timeline on an unreachable server = %d, %v; want 0 and an error", got, err)
	}
}

func TestTimeline_RejectsGarbage(t *testing.T) {
	for _, v := range []string{"r-1", "r4294967296", "wZZZZZZZZ", "x3", "r"} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			{match: "received_tli", colName: "tli", colOID: 25, value: v}}), slogDiscard())
		if got, err := c.Timeline(newCtx(t)); err == nil {
			t.Errorf("value %q accepted as timeline %d", v, got)
		}
		c.Close()
	}
}

func TestTimeline_QueryUsesTheCurrentWAL(t *testing.T) {
	dsn, rec := startRecordingMock(t, []mockQuery{{match: "received_tli", colName: "tli", colOID: 25, value: "r2"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.Timeline(newCtx(t)); err != nil {
		t.Fatal(err)
	}
	var q string
	for _, s := range rec.all() {
		if strings.Contains(s, "received_tli") {
			q = s
		}
	}
	for _, want := range []string{"pg_stat_wal_receiver", "pg_walfile_name", "pg_current_wal_lsn", "pg_is_in_recovery"} {
		if !strings.Contains(q, want) {
			t.Errorf("query %q lacks %q", q, want)
		}
	}
}
