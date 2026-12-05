// Copyright (c) 2026, the openweft/weft-ha-postgresql authors
// SPDX-License-Identifier: BSD-3-Clause

package postgres

import (
	"strings"
	"testing"
)

// walGate canned-answers the "has local WAL ended" statement ('t' or 'f').
func walGate(v string) mockQuery {
	return mockQuery{match: "backend_type", colName: "gate", colOID: 25, value: v}
}

// A standby that cold-started is still replaying its local pg_wal while it
// already accepts connections: its replay position is below the end of its own
// WAL, so it must announce 0 (a refusal), not that position.
func TestFlushLSN_ColdStartStillReplayingAnnouncesZero(t *testing.T) {
	dsn := startMockPostgres(t, []mockQuery{
		walGate("f"),
		{match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: "4242"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.FlushLSN(newCtx(t)); err != nil || got != 0 {
		t.Fatalf("FlushLSN = %d, %v; want 0 while the standby replays local WAL", got, err)
	}
}

func TestFlushLSN_WALEndedAnnouncesPosition(t *testing.T) {
	dsn := startMockPostgres(t, []mockQuery{
		walGate("t"),
		{match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: "4242"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.FlushLSN(newCtx(t)); err != nil || got != 4242 {
		t.Fatalf("FlushLSN = %d, %v; want 4242", got, err)
	}
}

func TestFlushLSN_GateErrorPropagates(t *testing.T) {
	dsn := startMockPostgres(t, []mockQuery{
		{match: "backend_type", queryErr: "boom"},
		{match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: "4242"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.FlushLSN(newCtx(t)); err == nil {
		t.Fatalf("FlushLSN = %d, nil; want the gate error", got)
	}
}

// The gate statement names the three conditions of the rule.
func TestWALEndedQuery_Terms(t *testing.T) {
	for _, want := range []string{
		"pg_is_in_recovery()", "pg_last_wal_receive_lsn() IS NOT NULL",
		"backend_type = 'startup'", "wait_event = 'RecoveryRetrieveRetryInterval'",
	} {
		if !strings.Contains(walEndedQuery, want) {
			t.Errorf("gate lacks %q", want)
		}
	}
}
