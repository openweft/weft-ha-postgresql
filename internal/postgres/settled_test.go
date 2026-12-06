package postgres

import (
	"strings"
	"testing"
)

func settledAnswer(violations string) []mockQuery {
	return []mockQuery{{match: "FROM pg_stat_replication", colName: "count", colOID: 20, value: violations}}
}

// The verdict is "no connected walsender contradicts the list".
func TestSyncStandbysSettled_Verdict(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		violations string
		want       bool
	}{{"0", true}, {"1", false}, {"3", false}} {
		c := NewLocalController(startMockPostgres(t, settledAnswer(tc.violations)), slogDiscard())
		got, err := c.SyncStandbysSettled(newCtx(t), []string{"s2"})
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("violations=%s: settled = %v, %v; want %v", tc.violations, got, err, tc.want)
		}
	}
}

// The query must flag a removed standby that is not async, must NOT constrain
// kept standbys (a catching-up one reads potential and would stall the shrink),
// and must match names with ASCII-only folding on both sides (syncrep.c uses
// pg_strcasecmp; a non-C database would lower() non-ASCII letters too).
func TestSyncStandbysSettled_QueryShape(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, settledAnswer("0"))
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.SyncStandbysSettled(newCtx(t), []string{"Gone", "Nœud-É"}); err != nil {
		t.Fatal(err)
	}
	var q string
	for _, s := range rec.all() {
		if strings.Contains(s, "pg_stat_replication") {
			q = s
		}
	}
	for _, want := range []string{"sync_state <> 'async'", `lower(application_name COLLATE "C")`, "gone", "nœud-É"} {
		if !strings.Contains(q, want) {
			t.Errorf("query %q lacks %q", q, want)
		}
	}
	if strings.Contains(q, "quorum") {
		t.Errorf("query constrains kept standbys: %q", q)
	}
	if strings.Contains(q, "Gone") || strings.Contains(q, "nœud-é") {
		t.Errorf("names were folded beyond ASCII or not at all: %q", q)
	}
}

func TestSyncStandbysSettled_Errors(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_stat_replication", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	got, err := c.SyncStandbysSettled(newCtx(t), []string{"s2"})
	if err == nil || got || !strings.Contains(err.Error(), "read pg_stat_replication") {
		t.Fatalf("query failure: %v, %v; want false and a read error", got, err)
	}

	bad := NewLocalController("postgres://u:p@host:notaport/db", slogDiscard())
	t.Cleanup(bad.Close)
	if got, err := bad.SyncStandbysSettled(newCtx(t), nil); err == nil || got {
		t.Fatalf("bad DSN: %v, %v; want false and an error", got, err)
	}
}
