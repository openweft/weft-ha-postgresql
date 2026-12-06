package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// C': a role without EXECUTE on pg_promote refuses BEFORE phase 1, on every
// tick: the check runs each time, no peer is fenced, no sync key or pending
// record is written, pg_promote is never called, and the step returns at once
// (it refuses, it does not wait).
func TestStepNoLeader_MissingPromotePrivilegeRefusesEveryTick(t *testing.T) {
	store := &fakeDCS{sync: keyed("old", "a", "b"), syncRev: 1,
		members: []dcs.Member{{Name: "a", LSN: 900}, {Name: "b", LSN: 100}}}
	r, pg, f := replicaNode("a", 900, store)
	pg.privErr = fmt.Errorf("pg_promote refused: %w", postgres.ErrPrivileges)
	const ticks = 3
	for i := 1; i <= ticks; i++ {
		if err := r.step(context.Background()); !errors.Is(err, postgres.ErrPrivileges) {
			t.Fatalf("tick %d: err = %v; want ErrPrivileges", i, err)
		}
		if pg.privCalls != i {
			t.Fatalf("tick %d: privilege checked %d times; want once per tick", i, pg.privCalls)
		}
	}
	if pg.promoted || pg.configured != 0 || store.writes != 0 || store.campaigned != 0 || f.calls != 0 {
		t.Fatalf("promoted=%v configured=%d writes=%d campaigned=%d fenced=%v; want nothing done",
			pg.promoted, pg.configured, store.writes, store.campaigned, f.names)
	}
}
