package postgres

import (
	"strings"
	"testing"
)

func inForceAnswer(value string) []mockQuery {
	return []mockQuery{{match: "current_setting('synchronous_standby_names')", colName: "current_setting", colOID: 25, value: value}}
}

// SyncStandbysInForce compares the RUNNING value with what would be written.
func TestSyncStandbysInForce_ComparesRunningValue(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		name    string
		running string
		list    []string
		want    bool
	}{
		{"same list", `ANY 1 ("s1","s2")`, []string{"s1", "s2"}, true},
		{"old list still running", `ANY 1 ("s1","s2")`, []string{"s1"}, false},
		{"strict placeholder", `ANY 1 ("__weft_strict_sync_placeholder__")`, nil, true},
		{"empty running, strict wanted", ``, nil, false},
	} {
		c := NewLocalController(startMockPostgres(t, inForceAnswer(tc.running)), slogDiscard())
		got, err := c.SyncStandbysInForce(newCtx(t), tc.list)
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: in force = %v, %v; want %v", tc.name, got, err, tc.want)
		}
	}
}

func TestSyncStandbysInForce_Errors(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "current_setting", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	got, err := c.SyncStandbysInForce(newCtx(t), []string{"s1"})
	if err == nil || got || !strings.Contains(err.Error(), "read synchronous_standby_names") {
		t.Fatalf("query failure: %v, %v; want false and a read error", got, err)
	}

	bad := NewLocalController("postgres://u:p@host:notaport/db", slogDiscard())
	t.Cleanup(bad.Close)
	if got, err := bad.SyncStandbysInForce(newCtx(t), nil); err == nil || got {
		t.Fatalf("bad DSN: %v, %v; want false and an error", got, err)
	}
}

// A failed ALTER SYSTEM stops before the reload and names its step.
func TestConfigureSyncStandbys_AlterFailureStopsBeforeReload(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, []mockQuery{
		{match: "ALTER SYSTEM", queryErr: "denied"},
		{match: "pg_reload_conf", colName: "x", colOID: 16, value: "t"},
	})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	err := c.ConfigureSyncStandbys(newCtx(t), []string{"s1"})
	if err == nil || !strings.Contains(err.Error(), "alter system") {
		t.Fatalf("err = %v, want the alter system error", err)
	}
	for _, s := range rec.all() {
		if strings.Contains(s, "pg_reload_conf") {
			t.Fatalf("reload issued after a failed ALTER SYSTEM: %v", rec.all())
		}
	}
}

// A failed write must not count as "already warned": the retry logs again.
func TestConfigureSyncStandbys_FailedWriteRearmsWarning(t *testing.T) {
	defer failOnPanic(t)
	dsn, _ := startRecordingMock(t, []mockQuery{
		{match: "ALTER SYSTEM", queryErr: "denied"},
	})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), []string{"s1"}); err == nil {
		t.Fatal("want the alter system error")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lastSetting != nil {
		t.Fatalf("lastSetting = %q after a failed write; the retry would stay silent", *c.lastSetting)
	}
}
