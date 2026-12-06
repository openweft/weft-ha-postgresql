//go:build pgintegration

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestPG19_CrossCheckReplayedOnARealStandby drives crossCheckReplayed against a
// real PostgreSQL 19 standby (member c of buildCluster: it replays the streamed
// timeline 2 from b). It asserts that pg_stat_recovery returns a row with a
// NON-NULL last_replayed_tli, that the value is the one the cross-check reads,
// and then the three outcomes: R in the lineage is accepted; a sibling history
// that excludes R is refused; a recorded timeline below R with the history of R
// missing is refused. Skipped on the lanes whose major has no such view.
func TestPG_CrossCheckReplayedOnPG19Standby(t *testing.T) {
	if os.Getenv("WEFT_PG_MAJOR") != "19" {
		t.Skip("pg_stat_recovery exists on PostgreSQL 19 only (WEFT_PG_MAJOR=19)")
	}
	_, _, c := buildCluster(t)
	ctx := context.Background()

	// C2: the view has a row and its last_replayed_tli is not NULL.
	waitFor(t, "pg_stat_recovery.last_replayed_tli to be non-NULL", 60*time.Second, func() bool {
		v, ok := trySQL(c, `SELECT COALESCE((SELECT last_replayed_tli::text FROM pg_catalog.pg_stat_recovery LIMIT 1), '')`)
		return ok && v == "2"
	})
	if n := c.sql(t, `SELECT count(*) FROM pg_catalog.pg_stat_recovery`); n != "1" {
		t.Fatalf("pg_stat_recovery has %s rows; want 1", n)
	}

	ctrl := c.controller()
	defer ctrl.Close()
	pool, err := ctrl.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, ok, err := ctrl.replayedTimeline(ctx, pool)
	if err != nil || !ok || r != 2 {
		t.Fatalf("replayedTimeline = %d, %v, %v; want 2, true, nil", r, ok, err)
	}

	wal := filepath.Join(c.dir, "pg_wal")
	hist2 := filepath.Join(wal, "00000002.history")
	if _, err := os.Stat(hist2); err != nil {
		t.Fatalf("the standby has no history file of timeline 2: %v", err)
	}

	// Accepted: R = 2 is h* (recorded 2) and is in the lineage of 2 (recorded 1).
	for _, rec := range []uint32{1, 2} {
		if err := ctrl.crossCheckReplayed(ctx, pool, rec); err != nil {
			t.Errorf("recorded %d, R 2 in its lineage: %v; want accepted", rec, err)
		}
	}

	// Refused on contradiction: a history of timeline 3 whose parent is 1 makes h*
	// = 3 with the lineage {1, 3}; R = 2 is a sibling.
	sib := filepath.Join(wal, "00000003.history")
	if err := os.WriteFile(sib, []byte("1\t0/3000000\tsibling\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err = ctrl.crossCheckReplayed(ctx, pool, 1)
	if err == nil || errors.Is(err, errCrossCheckUnread) || !strings.Contains(err.Error(), "sibling") {
		t.Errorf("sibling history: %v; want the sibling-timeline refusal", err)
	}
	if err := os.Remove(sib); err != nil {
		t.Fatal(err)
	}

	// R too high for the record: with the history of 2 out of sight, recorded 1
	// has h* = 1 and R = 2 is above it, outside the lineage, even after the
	// second listing.
	hidden := hist2 + ".hidden"
	if err := os.Rename(hist2, hidden); err != nil {
		t.Fatal(err)
	}
	err = ctrl.crossCheckReplayed(ctx, pool, 1)
	if rerr := os.Rename(hidden, hist2); rerr != nil {
		t.Fatal(rerr)
	}
	if err == nil || errors.Is(err, errCrossCheckUnread) || !strings.Contains(err.Error(), "sibling") {
		t.Errorf("recorded timeline below R, history hidden: %v; want the sibling-timeline refusal", err)
	}
	// And the member is accepted again once the file is back.
	if err := ctrl.crossCheckReplayed(ctx, pool, 1); err != nil {
		t.Errorf("history restored: %v; want accepted", err)
	}
}
