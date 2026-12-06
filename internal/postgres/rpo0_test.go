// Copyright (c) 2026, the openweft/weft-ha-postgresql authors
// SPDX-License-Identifier: BSD-3-Clause

package postgres

import (
	"log/slog"
	"strings"
	"testing"
)

var syncAnswers = []mockQuery{
	{match: "synchronous_standby_names", colName: "x", colOID: 25, value: "ok"},
	{match: "pg_reload_conf", colName: "pg_reload_conf", colOID: 16, value: "t"},
}

// alterStmt returns the ALTER SYSTEM statement the mock saw.
func alterStmt(t *testing.T, rec *sqlLog) string {
	t.Helper()
	for _, s := range rec.all() {
		if strings.HasPrefix(s, "ALTER SYSTEM SET synchronous_standby_names") {
			return s
		}
	}
	t.Fatalf("no ALTER SYSTEM synchronous_standby_names seen: %q", rec.all())
	return ""
}

// D1: a standby that FLUSHED an acknowledged commit but replays slowly must
// report the flushed position.
func TestFlushLSN_UsesReceiveLSNOnStandby(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, []mockQuery{walGate("t"), {match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: "42"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if _, err := c.FlushLSN(newCtx(t)); err != nil {
		t.Fatal(err)
	}
	sql := strings.Join(rec.all(), "\n")
	for _, want := range []string{"pg_last_wal_receive_lsn", "pg_last_wal_replay_lsn", "GREATEST", "pg_current_wal_lsn"} {
		if !strings.Contains(sql, want) {
			t.Fatalf("flush-lsn SQL lacks %s:\n%s", want, sql)
		}
	}
}

// D2: an empty standby list must NOT silently become asynchronous.
func TestConfigureSyncStandbys_EmptyIsStrictPlaceholder(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, syncAnswers)
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), nil); err != nil {
		t.Fatal(err)
	}
	got := alterStmt(t, rec)
	want := `ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 ("__weft_strict_sync_placeholder__")'`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// D2: only the explicit opt-in writes the empty string.
func TestConfigureSyncStandbys_AsyncFallbackOptIn(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, syncAnswers)
	c := NewLocalController(dsn, slogDiscard(), WithAllowAsyncFallback(true))
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), nil); err != nil {
		t.Fatal(err)
	}
	got := alterStmt(t, rec)
	if want := `ALTER SYSTEM SET synchronous_standby_names = ''`; got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// A member named "*" is a wildcard even when quoted (PostgreSQL drops the
// quotes before matching), so it must never reach the list.
func TestConfigureSyncStandbys_WildcardNameDropped(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, syncAnswers)
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), []string{"*", "s1"}); err != nil {
		t.Fatal(err)
	}
	got := alterStmt(t, rec)
	want := `ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 ("s1")'`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	dsn2, rec2 := startRecordingMock(t, syncAnswers)
	c2 := NewLocalController(dsn2, slogDiscard())
	t.Cleanup(c2.Close)
	if err := c2.ConfigureSyncStandbys(newCtx(t), []string{"*"}); err != nil {
		t.Fatal(err)
	}
	got = alterStmt(t, rec2)
	if !strings.Contains(got, StrictPlaceholder) {
		t.Fatalf("lone wildcard must give the placeholder, got %s", got)
	}
}

// D2b: a hostile member name must not change the list's meaning.
func TestConfigureSyncStandbys_QuotesHostileNames(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, syncAnswers)
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), []string{"s1", `a",b) --`, "it's"}); err != nil {
		t.Fatal(err)
	}
	got := alterStmt(t, rec)
	want := `ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 ("s1","a"",b) --","it''s")'`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// A control character in a name (newline, NUL, ...) must be dropped, not
// quoted into the setting.
func TestConfigureSyncStandbys_ControlCharacterNameDropped(t *testing.T) {
	defer failOnPanic(t)
	dsn, rec := startRecordingMock(t, syncAnswers)
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if err := c.ConfigureSyncStandbys(newCtx(t), []string{"s1", "bad\nname", "nul\x00"}); err != nil {
		t.Fatal(err)
	}
	got := alterStmt(t, rec)
	if want := `ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 ("s1")'`; got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// The strict-mode warning is logged once per activation (Patroni
// replication_modes.rst line 103), not on every reconcile tick.
func TestConfigureSyncStandbys_StrictWarnOnlyOnStateChange(t *testing.T) {
	defer failOnPanic(t)
	dsn, _ := startRecordingMock(t, syncAnswers)
	var buf strings.Builder
	c := NewLocalController(dsn, slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(c.Close)
	for i := 0; i < 3; i++ {
		if err := c.ConfigureSyncStandbys(newCtx(t), nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(buf.String(), "commits will BLOCK"); n != 1 {
		t.Fatalf("strict warning logged %d times over 3 ticks, want 1:\n%s", n, buf.String())
	}
	if err := c.ConfigureSyncStandbys(newCtx(t), []string{"s1"}); err != nil {
		t.Fatal(err)
	}
	if err := c.ConfigureSyncStandbys(newCtx(t), nil); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "commits will BLOCK"); n != 2 {
		t.Fatalf("a new activation must warn again: %d, want 2", n)
	}
}
