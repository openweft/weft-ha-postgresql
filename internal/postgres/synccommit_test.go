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
		{match: "pg_file_settings", colName: "setting", colOID: 25, value: current},
		{match: "ALTER SYSTEM SET synchronous_commit", colName: "x", colOID: 25, value: ""},
		{match: "pg_reload_conf", colName: "pg_reload_conf", colOID: 16, value: "t"},
	}
}

func TestSyncCommitInForce_Verdict(t *testing.T) {
	defer failOnPanic(t)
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
	defer failOnPanic(t)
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
	defer failOnPanic(t)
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
	defer failOnPanic(t)
	for _, tc := range []struct {
		name    string
		answers []mockQuery
		want    string
	}{
		{"read", []mockQuery{{match: "pg_file_settings", queryErr: "boom"}}, "read synchronous_commit"},
		{"alter", []mockQuery{
			{match: "pg_file_settings", colName: "c", colOID: 25, value: "off"},
			{match: "ALTER SYSTEM", queryErr: "denied"},
			{match: "pg_reload_conf", colName: "r", colOID: 16, value: "t"},
		}, "alter system synchronous_commit"},
		{"reload", []mockQuery{
			{match: "pg_file_settings", colName: "c", colOID: 25, value: "off"},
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
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_file_settings", queryErr: "boom"}}), slogDiscard())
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
	defer
	// Three entries: two weak, one "on". The count is decided in Go.
	failOnPanic(t)

	dsn, rec := startRecordingMock(t, []mockQuery{{match: "pg_db_role_setting", colName: "string_agg", colOID: 25,
		value: "synchronous_commit=off\nsynchronous_commit=on\nsynchronous_commit=remote_write"}})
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
	for _, want := range []string{"synchronous", "setconfig"} {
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
	dsn0 := startMockPostgres(t, []mockQuery{promotePrivAnswer("t", ""), {match: "pg_db_role_setting", colName: "string_agg", colOID: 25, value: ""}})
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

// D1 (review of c37a38c): the old SQL took substr(s, 19), which starts at the
// '=' sign, so EVERY override, "on" included, was counted as weak.
func TestCountWeakOverrides(t *testing.T) {
	defer failOnPanic(t)
	for _, tc := range []struct {
		in   string
		want int
	}{
		{"", 0},
		{"synchronous_commit=on", 0},
		{"synchronous_commit=remote_apply", 0},
		{"synchronous_commit=ON", 0},
		{"synchronous_commit=off", 1},
		{"synchronous_commit=local", 1},
		{"synchronous_commit=remote_write", 1},
		{"synchronous_commit=on\nsynchronous_commit=off\nsynchronous_commit=remote_apply", 1},
		{"synchronous_commit_x=off", 0}, // another key
		{"synchronous_commit", 0},       // no '='
		{"work_mem=off", 0},
		{"synchronous_commit==on", 1}, // value "=on" is not on
	} {
		if got := countWeakOverrides(tc.in); got != tc.want {
			t.Errorf("countWeakOverrides(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestParseSetting(t *testing.T) {
	defer failOnPanic(t)
	k, v, ok := parseSetting("a=b=c")
	if !ok || k != "a" || v != "b=c" {
		t.Fatalf("got %q %q %v", k, v, ok)
	}
	if _, _, ok := parseSetting("novalue"); ok {
		t.Fatal("no '=' accepted")
	}
}

func FuzzCountWeakOverrides(f *testing.F) {
	for _, s := range []string{"", "synchronous_commit=on", "synchronous_commit=off\nx", "=", "\n\n", "synchronous_commit=\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		n := countWeakOverrides(s)
		if n < 0 || n > strings.Count(s, "\n")+1 {
			t.Fatalf("count %d out of range for %q", n, s)
		}
		// Appending an acceptable entry never changes the count.
		if m := countWeakOverrides(s + "\nsynchronous_commit=on"); m != n {
			t.Fatalf("appending an on entry changed %d to %d", n, m)
		}
	})
}

func TestAuditSyncCommitOverrides_ErrorResetsGauge(t *testing.T) {
	defer failOnPanic(t)
	metrics.SyncCommitOverrides.Set(5)
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_db_role_setting", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.AuditSyncCommitOverrides(newCtx(t)); err == nil {
		t.Fatal("no error")
	}
	if got := gaugeValue(t); got != 0 {
		t.Errorf("gauge = %v after a read error, want 0", got)
	}
}

// D3: the server value is the file value, never the session's current_setting.
func TestSyncCommit_ReadsFileValueNotSessionValue(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, commitAnswers("off"))
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.SyncCommitInForce(newCtx(t)); err != nil || got {
		t.Fatalf("in force = %v, %v", got, err)
	}
	for _, s := range rec.all() {
		if strings.Contains(s, "current_setting") {
			t.Errorf("query reads the session value: %q", s)
		}
	}
}

func TestAuditSyncCommitOverrides_ReadError(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_db_role_setting", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.AuditSyncCommitOverrides(newCtx(t)); err == nil || !strings.Contains(err.Error(), "pg_db_role_setting") {
		t.Fatalf("read failure: %v", err)
	}
}
