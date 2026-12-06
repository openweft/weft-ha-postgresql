// Copyright (c) 2026, the openweft/weft-ha-postgresql authors
// SPDX-License-Identifier: BSD-3-Clause

package postgres

import (
	"os"
	"path/filepath"
	"strconv"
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
	defer failOnPanic(t)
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
	defer failOnPanic(t)
	dsn := startMockPostgres(t, []mockQuery{
		walGate("t"),
		{match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: "4242"}})
	c := NewLocalController(dsn, slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.FlushLSN(newCtx(t)); err != nil || got != 4242 {
		t.Fatalf("FlushLSN = %d, %v; want 4242", got, err)
	}
}

// walpos, the end of the WAL the files of pg_wal hold, raises the announced
// position of a standby above its SQL positions (ranking only), and never
// lowers it; a primary ignores it.
func TestFlushLSN_FilePositionRanksAStandby(t *testing.T) {
	defer failOnPanic(t)
	g := testGeom
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	filePos, err := walEndPosition(dir, g)
	if err != nil || filePos <= 4242 {
		t.Fatalf("walEndPosition = %d, %v; want a position above 4242", filePos, err)
	}
	for _, tc := range []struct {
		name, recovery, lsn string
		want                uint64
	}{
		{"standby, files ahead of SQL", "t", "4242", filePos},
		{"standby, SQL ahead of files", "t", strconv.FormatUint(filePos+10, 10), filePos + 10},
		{"primary ignores the files", "f", "4242", 4242},
	} {
		dd := t.TempDir()
		useGeometry(t, dd, "17", g.Seg, g.Blk)
		if err := os.Rename(dir, filepath.Join(dd, "pg_wal")); err != nil {
			t.Fatal(err)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			walGate("t"),
			{match: "pg_wal_lsn_diff", colName: "lsn", colOID: 20, value: tc.lsn},
			{match: "pg_is_in_recovery", colName: "r", colOID: 16, value: tc.recovery},
			{match: "data_directory", colName: "d", colOID: 25, value: dd},
			{match: "weft-server-major", colName: "g", colOID: 25, value: "170000"},
		}), slogDiscard())
		got, err := c.FlushLSN(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: FlushLSN = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if err := os.Rename(filepath.Join(dd, "pg_wal"), dir); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFlushLSN_GateErrorPropagates(t *testing.T) {
	defer failOnPanic(t)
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
	defer failOnPanic(t)
	for _, want := range []string{
		"pg_is_in_recovery()", "pg_last_wal_receive_lsn() IS NOT NULL",
		"backend_type = 'startup'", "wait_event = 'RecoveryRetrieveRetryInterval'",
	} {
		if !strings.Contains(walEndedQuery, want) {
			t.Errorf("gate lacks %q", want)
		}
	}
}
