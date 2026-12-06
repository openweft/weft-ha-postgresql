package postgres

import (
	"context"
	"testing"
)

// A false pg_promote is not a verdict (SUPERVISOR.md:2819-2843 @
// 0690cd189709dc39830b268e71a2a889bf9bbcc3, line 2830): whether the promotion
// happened is decided from the data directory by BindLineage, outcome (a) when
// the new timeline's history file exists, (b) when only its segment does. These
// tests run the false answer and then the decision on the same controller, so a
// change that made Promote decide (or BindLineage trust the answer) fails here.
func promoteFalseThenBind(t *testing.T, wal map[string]string) BindResult {
	t.Helper()
	dsn := startMockPostgres(t, []mockQuery{promotePrivAnswer("t", ""), {match: "pg_promote", colName: "pg_promote", colOID: 16, value: "f"}})
	c, dd, _ := bindNode(t, false, false, wal)
	live := NewLocalController(dsn, slogDiscard())
	t.Cleanup(live.Close)
	live.dataDirPath = dd
	live.stateFn = c.stateFn
	if err := live.Promote(newCtx(t)); err != nil {
		t.Fatalf("a false pg_promote is not an error: %v", err)
	}
	res, err := live.BindLineage(context.Background())
	if err != nil {
		t.Fatalf("BindLineage after a false pg_promote: %v", err)
	}
	return res
}

func TestPromoteFalse_HistoryFileMeansTheNodePromotedAnyway(t *testing.T) {
	res := promoteFalseThenBind(t, map[string]string{
		"00000002.history": "1\t0/4000000\tno recovery target specified\n",
		seg2:               "short",
	})
	if res.Kind != BindBound || res.TLI != 2 || res.Switch != 0x4000000 {
		t.Fatalf("BindLineage = %+v; want outcome (a): bound on timeline 2", res)
	}
}

func TestPromoteFalse_SegmentWithoutHistoryMeansItDidNot(t *testing.T) {
	res := promoteFalseThenBind(t, map[string]string{seg2: "x"})
	if res.Kind != BindCancelled {
		t.Fatalf("BindLineage = %+v; want outcome (b): cancelled", res)
	}
}
