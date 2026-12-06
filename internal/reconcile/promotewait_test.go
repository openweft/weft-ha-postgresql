package reconcile

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// waitingR is a node whose promotion is pending with Postgres still in recovery.
func waitingR(t *testing.T, bound time.Duration) (*Reconciler, *fakePG, *fakeFencer, *time.Time) {
	t.Helper()
	tok := tokFor(t, "node1", 3)
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{
		strict: true, wait: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tok}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	fe := &fakeFencer{}
	r := New(pg, store, fe, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "node1"} })
	r.SetPromoteWait(bound)
	clock := time.Unix(1000, 0)
	r.now = func() time.Time { return clock }
	return r, pg, fe, &clock
}

func TestPromoteWait_NoFenceBeforeTheBound(t *testing.T) {
	r, _, fe, clock := waitingR(t, time.Minute)
	_ = r.step(context.Background())
	*clock = clock.Add(time.Minute) // exactly the bound: not past it
	_ = r.step(context.Background())
	if fe.calls != 0 {
		t.Fatalf("fenced %d times within the bound", fe.calls)
	}
}

func TestPromoteWait_FencesPastTheBound(t *testing.T) {
	r, _, fe, clock := waitingR(t, time.Minute)
	_ = r.step(context.Background())
	*clock = clock.Add(time.Minute + time.Second)
	_ = r.step(context.Background())
	if fe.calls != 1 || len(fe.names) != 1 || fe.names[0] != "node1" {
		t.Fatalf("fence calls = %d names = %v, want one fence of node1", fe.calls, fe.names)
	}
	// The timer restarts after the fence: the next tick does not fence again.
	_ = r.step(context.Background())
	if fe.calls != 1 {
		t.Fatalf("fenced again on the tick after the fence: %d", fe.calls)
	}
}

func TestPromoteWait_ResetsWhenNoLongerWaiting(t *testing.T) {
	r, pg, fe, clock := waitingR(t, time.Minute)
	_ = r.step(context.Background())
	pg.ln.wait = false
	pg.ln.list = nil
	pg.ln.strict = false
	_ = r.step(context.Background())
	if !r.pendingSince.IsZero() {
		t.Fatal("pendingSince not reset after the wait ended")
	}
	pg.ln.wait = true
	pg.ln.strict = true
	pg.ln.list = lineage.List{{Pending: true, Parent: 1, P: 90, Token: tokFor(t, "node1", 3)}}
	*clock = clock.Add(10 * time.Minute)
	_ = r.step(context.Background()) // restarts the timer, does not fence
	if fe.calls != 0 {
		t.Fatalf("fenced on the first tick of a new wait: %d", fe.calls)
	}
}

func TestPromoteWait_FenceErrorIsReturned(t *testing.T) {
	r, _, fe, clock := waitingR(t, time.Minute)
	fe.failNames = map[string]bool{"node1": true}
	_ = r.step(context.Background())
	*clock = clock.Add(time.Hour)
	err := r.step(context.Background())
	if err == nil || !strings.Contains(err.Error(), "promote-wait bound") {
		t.Fatalf("step = %v, want the fence failure named", err)
	}
	if r.pendingSince.IsZero() {
		t.Fatal("the timer was reset although the fence failed")
	}
}

func TestPromoteWait_DefaultBound(t *testing.T) {
	r, _, fe, clock := waitingR(t, 0)
	_ = r.step(context.Background())
	*clock = clock.Add(DefaultPromoteWait - time.Second)
	_ = r.step(context.Background())
	if fe.calls != 0 {
		t.Fatal("fenced before the default bound")
	}
	*clock = clock.Add(2 * time.Second)
	_ = r.step(context.Background())
	if fe.calls != 1 {
		t.Fatalf("fence calls past the default bound = %d, want 1", fe.calls)
	}
}
