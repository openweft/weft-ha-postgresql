package dcs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// E1/F1: a restarted process of the member that leads takes its leadership over
// in place: the key of its previous process (still running out its lease) is
// reused on the new lease, so the election is won and survives the old lease.
func TestContinueTakesOverTheKeyOfAPreviousProcess(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}

	old := newStore(t, ep, "restart", nil)
	if e, err := old.Continue(ctx, self, 2, nil); err != nil || e != 1 {
		t.Fatalf("first process: epoch %d, %v", e, err)
	}

	fresh := newStore(t, ep, "restart", nil)
	e, err := fresh.Continue(ctx, self, 2, nil)
	if err != nil {
		t.Fatalf("the restarted process did not take its leadership over: %v", err)
	}
	if e != 2 {
		t.Fatalf("epoch %d, want 2 (one epoch, not one per attempt)", e)
	}

	// The old process dies: its lease is revoked. The key now lives on the new
	// lease and must survive.
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if m, has, err := fresh.Leader(ctx); err != nil || !has || m.Name != "n1" {
		t.Fatalf("leader after the old lease ended: %v %v %v", m, has, err)
	}
	s, err := fresh.ReadLineage(ctx)
	if err != nil || s.Counter != 2 {
		t.Fatalf("counter after the takeover: %+v %v; want 2", s, err)
	}
}

// A key of ANOTHER member is never taken over.
func TestContinueDoesNotTakeOverAnotherMembersKey(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	a := newStore(t, ep, "other", nil)
	if _, err := a.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatal(err)
	}
	b := newStore(t, ep, "other", nil)
	if _, err := b.Continue(ctx, Member{Name: "n2"}, 2, nil); !errors.Is(err, ErrNotWon) {
		t.Fatalf("n2 continuing under n1's key = %v, want ErrNotWon", err)
	}
	if m, has, _ := b.Leader(ctx); !has || m.Name != "n1" {
		t.Fatalf("leader = %v %v, want n1", m, has)
	}
}

// E4: one failed read of the rank, on a key this node already held, is not a
// loss: the key and the session survive and the next attempt succeeds.
func TestRankReadFailureOnAHeldKeyKeepsTheLeadership(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "rank", nil)
	self := Member{Name: "n1"}
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	h := hookOf(st)
	var failed atomic.Bool
	h.getErr = func(key string) error {
		if key == st.electionPrefix()+"/" && failed.CompareAndSwap(false, true) {
			return errBoom
		}
		return nil
	}
	if _, err := st.Continue(ctx, self, 2, nil); !errors.Is(err, errBoom) {
		t.Fatalf("Continue = %v, want the rank read error", err)
	}
	if m, has, err := st.Leader(ctx); err != nil || !has || m.Name != "n1" {
		t.Fatalf("the key was deleted by an unreadable rank: %v %v %v", m, has, err)
	}
	st.mu.Lock()
	dropped := st.session == nil
	st.mu.Unlock()
	if dropped {
		t.Fatal("the session was dropped by an unreadable rank on a held key")
	}
	if e, err := st.Continue(ctx, self, 2, nil); err != nil || e != 3 {
		t.Fatalf("next attempt: epoch %d, %v; want 3", e, err)
	}
}

// E2/F4: a cancellation that fails on the store is remembered and retried at the
// next announcement, so the pending record does not stay pending for good.
func TestFailedCancellationIsRetriedAtTheNextAnnouncement(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "orphan", nil)
	self := Member{Name: "n1"}
	tok, err := st.BeginPromotion(ctx, self, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	h := hookOf(st)
	h.getErr = func(key string) error {
		if key == st.recKey(tok.Epoch) {
			return errBoom
		}
		return nil
	}
	if err := st.CancelPromotion(ctx, tok); !errors.Is(err, errBoom) {
		t.Fatalf("CancelPromotion = %v, want the store error", err)
	}
	if s, _ := st.ReadLineage(ctx); len(s.Records) != 1 || s.Records[0].Kind != KindPending {
		t.Fatalf("records after the failed cancellation: %+v", s.Records)
	}
	h.getErr = nil
	if err := st.AnnounceMember(ctx, self); err != nil {
		t.Fatal(err)
	}
	s, err := st.ReadLineage(ctx)
	if err != nil || len(s.Records) != 1 || s.Records[0].Kind != KindCancelled {
		t.Fatalf("the orphan was not cancelled by the announcement: %+v %v", s.Records, err)
	}
	st.mu.Lock()
	left := len(st.orphans)
	st.mu.Unlock()
	if left != 0 {
		t.Errorf("%d orphans remain after a successful retry", left)
	}
}

// A settled record (already cancelled, gone) is not remembered as an orphan.
func TestSettledCancellationIsNotAnOrphan(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "settled", nil)
	tok, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CancelPromotion(ctx, tok); err != nil {
		t.Fatal(err)
	}
	if err := st.CancelPromotion(ctx, tok); err != nil {
		t.Fatalf("a second cancellation = %v, want idempotent nil", err)
	}
	st.mu.Lock()
	n := len(st.orphans)
	st.mu.Unlock()
	if n != 0 {
		t.Errorf("%d orphans for a settled record", n)
	}
}

// E2: a leadership transaction that fails on the wire may have been applied: the
// session is dropped so the lease (and the key it may have created) goes.
func TestLeadershipCommitErrorDropsTheSession(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := connectedStore(t, ep, "commit")
	h := hookOf(st)
	base := h.txns
	h.txnErr = func(n int) error {
		if n == base+2 { // the first transaction reads, the second commits
			return errBoom
		}
		return nil
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, errBoom) {
		t.Fatalf("Continue = %v, want the commit error", err)
	}
	st.mu.Lock()
	kept := st.session != nil
	st.mu.Unlock()
	if kept {
		t.Fatal("the session of an ambiguous leadership transaction was kept")
	}
}
