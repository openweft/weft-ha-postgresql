package postgres

import (
	"strings"
	"testing"
)

func TestTimeline_QueryError(t *testing.T) {
	defer failOnPanic(t)
	e := NewLocalController(startMockPostgres(t, []mockQuery{{match: "received_tli", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(e.Close)
	if _, err := e.Timeline(newCtx(t)); err == nil {
		t.Fatal("query failure not reported")
	}
}

// Only walsenders in state 'streaming' count, and names match with ASCII folding.
func TestStreamingAmong(t *testing.T) {
	defer failOnPanic(t)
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
	defer failOnPanic(t)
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
	defer failOnPanic(t)
	bad := NewLocalController("postgres://u:p@host:notaport/db", slogDiscard())
	t.Cleanup(bad.Close)
	if got, err := bad.Timeline(newCtx(t)); err == nil || got != 0 {
		t.Fatalf("Timeline on a bad DSN: %d, %v; want 0 and an error", got, err)
	}
	if got, err := bad.StreamingAmong(newCtx(t), []string{"x"}); err == nil || got != nil {
		t.Fatalf("StreamingAmong on a bad DSN: %v, %v; want nil and an error", got, err)
	}
}
