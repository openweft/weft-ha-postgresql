package postgres

import (
	"strings"
	"testing"
)

func TestTimeline_ReadsTheValue(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  uint32
	}{{"3", 3}, {"0", 0}} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			{match: "received_tli", colName: "tli", colOID: 20, value: tc.value}}), slogDiscard())
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("value=%s: timeline = %d, %v; want %d", tc.value, got, err, tc.want)
		}
	}
}

func TestTimeline_QueryShapeAndErrors(t *testing.T) {
	dsn, rec := startRecordingMock(t, []mockQuery{{match: "received_tli", colName: "tli", colOID: 20, value: "2"}})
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
	for _, want := range []string{"pg_stat_wal_receiver", "pg_control_checkpoint"} {
		if !strings.Contains(q, want) {
			t.Errorf("query %q lacks %q", q, want)
		}
	}

	for _, v := range []string{"-1", "4294967296"} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			{match: "received_tli", colName: "tli", colOID: 20, value: v}}), slogDiscard())
		if got, err := c.Timeline(newCtx(t)); err == nil {
			t.Errorf("value %s accepted as timeline %d", v, got)
		}
		c.Close()
	}

	e := NewLocalController(startMockPostgres(t, []mockQuery{{match: "received_tli", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(e.Close)
	if _, err := e.Timeline(newCtx(t)); err == nil {
		t.Fatal("query failure not reported")
	}
}

// Only walsenders in state 'streaming' count, and names match with ASCII folding.
func TestStreamingAmong(t *testing.T) {
	dsn, rec := startRecordingMock(t, []mockQuery{
		{match: "FROM pg_stat_replication", colName: "n", colOID: 25, value: "x\x01y"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	got, err := c.StreamingAmong(newCtx(t), []string{"X", "z", "y"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "X" || got[1] != "y" {
		t.Fatalf("streaming = %v, want [X y]", got)
	}
	var q string
	for _, s := range rec.all() {
		if strings.Contains(s, "pg_stat_replication") {
			q = s
		}
	}
	if !strings.Contains(q, "state = 'streaming'") {
		t.Errorf("query %q does not restrict to streaming walsenders", q)
	}
}

func TestStreamingAmong_NoneAndErrors(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{
		{match: "FROM pg_stat_replication", colName: "n", colOID: 25, value: ""}}), slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.StreamingAmong(newCtx(t), []string{"x"}); err != nil || len(got) != 0 {
		t.Fatalf("no walsender: %v, %v; want none", got, err)
	}
	e := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_stat_replication", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(e.Close)
	if _, err := e.StreamingAmong(newCtx(t), []string{"x"}); err == nil || !strings.Contains(err.Error(), "read pg_stat_replication") {
		t.Fatalf("query failure: %v", err)
	}
}

// An unreachable server is an error, never an empty answer.
func TestTimelineAndStreamingAmong_ConnectFailure(t *testing.T) {
	bad := NewLocalController("postgres://u:p@host:notaport/db", slogDiscard())
	t.Cleanup(bad.Close)
	if got, err := bad.Timeline(newCtx(t)); err == nil || got != 0 {
		t.Fatalf("Timeline on a bad DSN: %d, %v; want 0 and an error", got, err)
	}
	if got, err := bad.StreamingAmong(newCtx(t), []string{"x"}); err == nil || got != nil {
		t.Fatalf("StreamingAmong on a bad DSN: %v, %v; want nil and an error", got, err)
	}
}
