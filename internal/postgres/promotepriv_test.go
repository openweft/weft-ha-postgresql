package postgres

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// promotePrivAnswer answers the pg_promote privilege check. It must precede any
// "pg_promote" entry, which would match the check's text first.
func promotePrivAnswer(value, queryErr string) mockQuery {
	return mockQuery{match: "weft-promote-priv", colName: "has_function_privilege", colOID: 16, value: value, queryErr: queryErr}
}

// pg_promote is revoked from PUBLIC (system_functions.sql:635 on 16, :670 on 17,
// as cited by the coordinator): the promotion is attempted only when the role holds
// EXECUTE; a false or a failed check is an Error alert and a refusal, with no
// pg_promote call sent.
func TestPromote_PrivilegeGate(t *testing.T) {
	for _, tc := range []struct {
		name, value, queryErr string
		refuse                bool
	}{
		{"granted: promoted", "t", "", false},
		{"not granted: refused", "f", "", true},
		{"check fails: refused", "", "boom", true},
	} {
		var buf bytes.Buffer
		dsn, sqls := startRecordingMock(t, []mockQuery{
			promotePrivAnswer(tc.value, tc.queryErr),
			{match: "pg_promote", colName: "pg_promote", colOID: 16, value: "t"}})
		c := NewLocalController(dsn, slog.New(slog.NewTextHandler(&buf, nil)))
		err := c.Promote(newCtx(t))
		c.Close()
		promoted := false
		for _, s := range sqls.all() {
			promoted = promoted || strings.Contains(s, "SELECT pg_promote(wait")
		}
		if tc.refuse {
			if !errors.Is(err, ErrPrivileges) || promoted {
				t.Errorf("%s: err = %v, pg_promote sent = %v; want ErrPrivileges and no pg_promote", tc.name, err, promoted)
			}
			if !strings.Contains(buf.String(), "level=ERROR") || !strings.Contains(buf.String(), "pg_promote") {
				t.Errorf("%s: no alert:\n%s", tc.name, buf.String())
			}
		} else if err != nil || !promoted {
			t.Errorf("%s: err = %v, pg_promote sent = %v; want a promotion", tc.name, err, promoted)
		}
	}
}

// Without pg_read_all_stats pg_stat_wal_receiver returns the pid with the
// privileged columns NULL (walreceiver.c:1553-1563, as cited by the coordinator).
// That is an unreadable view, never "no receiver": fail closed with an alert,
// announce nothing, and never take the no-receiver path. Zero rows is still "no
// receiver"; a full row is normal.
func TestTimeline_UnreadableReceiverFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name, ans string
		want      uint32
		alert     bool
		noRecv    bool // the no-receiver path (walEnded) was taken
	}{
		{"hidden columns: unreadable", "u", 0, true, false},
		{"full row: streaming", "r3", 3, false, false},
		{"zero rows: no receiver, cached value", "n", 5, false, true},
	} {
		var buf bytes.Buffer
		dsn, sqls := startRecordingMock(t, []mockQuery{
			restoreAnswer("", ""), walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: tc.ans}})
		c := NewLocalController(dsn, slog.New(slog.NewTextHandler(&buf, nil)),
			WithTimelineFile(filepath.Join(t.TempDir(), "tli.json")))
		c.lastTLI = 5
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if has := strings.Contains(buf.String(), "level=ERROR") && strings.Contains(buf.String(), "pg_read_all_stats"); has != tc.alert {
			t.Errorf("%s: alert = %v, want %v:\n%s", tc.name, has, tc.alert, buf.String())
		}
		ctl := false
		for _, s := range sqls.all() {
			ctl = ctl || strings.Contains(s, "pg_control_checkpoint")
		}
		if tc.ans == "u" && ctl {
			t.Errorf("%s: the no-receiver path ran after an unreadable view", tc.name)
		}
		if tc.ans == "n" && !ctl {
			t.Errorf("%s: the no-receiver path did not run", tc.name)
		}
	}
}

// A cold start with PostgreSQL down decides freshness from the data directory
// alone: PG_VERSION, pg_control (through pg_controldata) and the WAL scan send no
// SQL. A nil pool cannot answer one, and the run must not need it.
func TestColdStart_FreshnessNeedsNoSQL(t *testing.T) {
	dd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte("2\t0/5000000\tx\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	useGeometry(t, dd, "17", 16<<20, 8192)
	l, err := readLineage(context.Background(), nil, dd, 3, nil)
	if err != nil {
		t.Fatalf("readLineage with no database: %v", err)
	}
	if !l.admits(2) {
		t.Error("a parent whose files hold no WAL past its switch point was refused")
	}
	if l.admits(1) {
		t.Error("a timeline outside the history was admitted")
	}
}
