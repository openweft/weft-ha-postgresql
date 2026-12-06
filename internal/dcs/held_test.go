package dcs

import (
	"context"
	"errors"
	"testing"
)

// The upgrade seed continues a leadership the node already holds
// (SUPERVISOR.md:2819-2843 @ 0690cd189709dc39830b268e71a2a889bf9bbcc3): the
// transaction must take the key it holds, not insist on creating it.
func TestContinueWhileHoldingTheElection(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "held", nil)
	self := Member{Name: "n1"}

	e1, err := st.Continue(ctx, self, 2, nil)
	if err != nil || e1 != 1 {
		t.Fatalf("first leadership: epoch %d, %v", e1, err)
	}
	e2, err := st.Continue(ctx, self, 2, nil)
	if err != nil || e2 != 2 {
		t.Fatalf("a leadership continued while held: epoch %d, %v; want 2", e2, err)
	}
	if m, has, err := st.Leader(ctx); err != nil || !has || m.Name != "n1" {
		t.Fatalf("leader after the continuation: %v %v %v", m, has, err)
	}
	s, err := st.ReadLineage(ctx)
	if err != nil || s.Counter != 2 {
		t.Fatalf("the counter after the continuation: %+v %v", s, err)
	}
	// The election resumed on the key's own revision: resigning deletes it.
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, has, _ := st.Leader(ctx); has {
		t.Errorf("the key survived a resignation: the election was resumed on a wrong revision")
	}
}

// A lost election closes its session: the lease is revoked, and the next attempt
// opens ONE new session, so leases do not accumulate.
func TestLostElectionClosesItsSession(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	first := newStore(t, ep, "leak", nil)
	if _, err := first.BeginPromotion(ctx, Member{Name: "n1"}, 1, 10); err != nil {
		t.Fatal(err)
	}
	second := connectedStore(t, ep, "leak")
	count := func() int {
		t.Helper()
		r, err := second.client.Leases(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(r.Leases)
	}
	before := count()
	if _, err := second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10); !errors.Is(err, ErrNotWon) {
		t.Fatalf("second promotion = %v, want ErrNotWon", err)
	}
	if _, _, err := second.connect(ctx); err != nil {
		t.Fatal(err)
	}
	if after := count(); after != before {
		t.Errorf("leases: %d before the lost election, %d after the next connection: the lost session leaked", before, after)
	}
}
