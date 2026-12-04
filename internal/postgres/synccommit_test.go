package postgres

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/openweft/weft-ha-postgresql/internal/metrics"
)

// RPO 0 (4/4). PG 17 docs 19.5.1: off, local and remote_write acknowledge a
// commit before a standby has flushed it; on waits for the flush, remote_apply
// for the apply. 26.2.8: on needs the synchronous standby's flush.

func gaugeValue(t *testing.T) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.SyncCommitOverrides.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

func commitAnswers(current string) []mockQuery {
	return []mockQuery{
		{match: "current_setting('synchronous_commit')", colName: "current_setting", colOID: 25, value: current},
		{match: "ALTER SYSTEM SET synchronous_commit", colName: "x", colOID: 25, value: ""},
		{match: "pg_reload_conf", colName: "pg_reload_conf", colOID: 16, value: "t"},
	}
}

func TestSyncCommitInForce_Verdict(t *testing.T) {
	for _, tc := range []struct {
		setting string
		want    bool
	}{{"on", true}, {"remote_apply", true}, {"remote_write", false}, {"local", false}, {"off", false}} {
		c := NewLocalController(startMockPostgres(t, commitAnswers(tc.setting)), slogDiscard())
		got, err := c.SyncCommitInForce(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: in force = %v, %v; want %v", tc.setting, got, err, tc.want)
		}
	}
}

func TestEnsureSyncCommit_WritesOnWhenBelowOn(t *testing.T) {
	for _, weak := range []string{"off", "local", "remote_write"} {
		dsn, rec := startRecordingMock(t, commitAnswers(weak))
		c := NewLocalController(dsn, slogDiscard())
		if err := c.EnsureSyncCommit(newCtx(t)); err != nil {
			t.Fatalf("%s: %v", weak, err)
		}
		c.Close()
		var alter, reload bool
		for _, s := range rec.all() {
			alter = alter || strings.Contains(s, "ALTER SYSTEM SET synchronous_commit = 'on'")
			reload = reload || strings.Contains(s, "pg_reload_conf")
		}
		if !alter || !reload {
			t.Errorf("%s: alter=%v reload=%v; want both", weak, alter, reload)
		}
	}
}

func TestEnsureSyncCommit_LeavesOnAndRemoteApplyAlone(t *testing.T) {
	for _, ok := range []string{"on", "remote_apply"} {
		dsn, rec := startRecordingMock(t, commitAnswers(ok))
		c := NewLocalController(dsn, slogDiscard())
		if err := c.EnsureSyncCommit(newCtx(t)); err != nil {
			t.Fatalf("%s: %v", ok, err)
		}
		c.Close()
		for _, s := range rec.all() {
			if strings.Contains(s, "ALTER SYSTEM") {
				t.Errorf("%s: rewrote an acceptable setting: %q", ok, s)
			}
		}
	}
}

func TestEnsureSyncCommit_Errors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answers []mockQuery
		want    string
	}{
		{"read", []mockQuery{{match: "current_setting", queryErr: "boom"}}, "read synchronous_commit"},
		{"alter", []mockQuery{
			{match: "current_setting", colName: "c", colOID: 25, value: "off"},
			{match: "ALTER SYSTEM", queryErr: "denied"},
			{match: "pg_reload_conf", colName: "r", colOID: 16, value: "t"},
		}, "alter system synchronous_commit"},
		{"reload", []mockQuery{
			{match: "current_setting", colName: "c", colOID: 25, value: "off"},
			{match: "ALTER SYSTEM", colName: "x", colOID: 25, value: ""},
			{match: "pg_reload_conf", queryErr: "no"},
		}, "pg_reload_conf"},
	} {
		c := NewLocalController(startMockPostgres(t, tc.answers), slogDiscard())
		err := c.EnsureSyncCommit(newCtx(t))
		c.Close()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v; want an error containing %q", tc.name, err, tc.want)
		}
	}
}

func TestSyncCommit_ReadAndConnectErrors(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "current_setting", queryErr: "boom"}}), slogDiscard())
	got, err := c.SyncCommitInForce(newCtx(t))
	c.Close()
	if err == nil || got || !strings.Contains(err.Error(), "read synchronous_commit") {
		t.Fatalf("query failure: %v, %v; want false and a read error", got, err)
	}

	bad := NewLocalController("postgres://u:p@host:notaport/db", slogDiscard())
	t.Cleanup(bad.Close)
	if got, err := bad.SyncCommitInForce(newCtx(t)); err == nil || got {
		t.Fatalf("SyncCommitInForce bad DSN: %v, %v", got, err)
	}
	if err := bad.EnsureSyncCommit(newCtx(t)); err == nil {
		t.Fatal("EnsureSyncCommit bad DSN: no error")
	}
	if n, err := bad.AuditSyncCommitOverrides(newCtx(t)); err == nil || n != 0 {
		t.Fatalf("AuditSyncCommitOverrides bad DSN: %d, %v", n, err)
	}
}

func TestAuditSyncCommitOverrides_CountsLogsAndExports(t *testing.T) {
	dsn, rec := startRecordingMock(t, []mockQuery{{match: "pg_db_role_setting", colName: "count", colOID: 20, value: "2"}})
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	c := NewLocalController(dsn, log)
	t.Cleanup(c.Close)
	n, err := c.AuditSyncCommitOverrides(newCtx(t))
	if err != nil || n != 2 {
		t.Fatalf("overrides = %d, %v; want 2", n, err)
	}
	var q string
	for _, s := range rec.all() {
		if strings.Contains(s, "pg_db_role_setting") {
			q = s
		}
	}
	for _, want := range []string{"synchronous_commit=", "setconfig", "remote_apply"} {
		if !strings.Contains(q, want) {
			t.Errorf("query %q lacks %q", q, want)
		}
	}
	if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "RPO 0") {
		t.Errorf("no loud log: %q", buf.String())
	}
	if got := gaugeValue(t); got != 2 {
		t.Errorf("gauge = %v, want 2", got)
	}

	// Back to zero: the gauge follows, and nothing is logged as an error.
	dsn0 := startMockPostgres(t, []mockQuery{{match: "pg_db_role_setting", colName: "count", colOID: 20, value: "0"}})
	buf.Reset()
	c0 := NewLocalController(dsn0, log)
	t.Cleanup(c0.Close)
	if n, err := c0.AuditSyncCommitOverrides(newCtx(t)); err != nil || n != 0 {
		t.Fatalf("overrides = %d, %v; want 0", n, err)
	}
	if got := gaugeValue(t); got != 0 {
		t.Errorf("gauge = %v, want 0", got)
	}
	if strings.Contains(buf.String(), "level=ERROR") {
		t.Errorf("error logged with no override: %q", buf.String())
	}
}

func TestAuditSyncCommitOverrides_ReadError(t *testing.T) {
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_db_role_setting", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.AuditSyncCommitOverrides(newCtx(t)); err == nil || !strings.Contains(err.Error(), "pg_db_role_setting") {
		t.Fatalf("read failure: %v", err)
	}
}
