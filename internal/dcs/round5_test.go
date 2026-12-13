package dcs

import (
	"context"
	"errors"
	"testing"
)

// The in-transaction check decides on every record it read, not on the last
// one: a cancellation (TLI 0) behind a bound child must not hide the child.
func TestContinueRefusesASupersededTimelineBehindACancellation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		second string
	}{{"same member", "n2"}, {"another member", "n3"}} {
		t.Run(tc.name, func(t *testing.T) {
			ep := startEmbeddedEtcd(t)
			ctx := context.Background()
			st := newStore(t, ep, "r5-cancel", nil)
			tok, err := st.BeginPromotion(ctx, Member{Name: "n2"}, 2, 5)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.BindPromotion(ctx, tok, 3, 2, 9); err != nil {
				t.Fatal(err)
			}
			if err := st.Resign(ctx); err != nil {
				t.Fatal(err)
			}
			tok2, err := st.BeginPromotion(ctx, Member{Name: tc.second}, 3, 12)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.CancelPromotion(ctx, tok2); err != nil {
				t.Fatal(err)
			}
			if err := st.Resign(ctx); err != nil {
				t.Fatal(err)
			}
			s, err := st.ReadLineage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := s.Superseded(2); !ok {
				t.Fatalf("the snapshot does not see timeline 2 as superseded: %+v", s.Records)
			}
			if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrSuperseded) {
				t.Fatalf("Continue(2) = %v, want ErrSuperseded", err)
			}
			// The leader key must not be left behind by the refused attempt.
			if _, err := st.Continue(ctx, Member{Name: "n1"}, 3, nil); err != nil {
				t.Fatalf("Continue(3), the live timeline, = %v", err)
			}
		})
	}
}

// An orphaned pending record whose parent is OLDER than t does not leave t: the
// transaction lets a primary on t lead (the reconcile gate stays stricter).
func TestContinueIgnoresAPendingRecordThatDoesNotLeaveTheTimeline(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "r5-orphan", nil)
	if _, err := st.BeginPromotion(ctx, Member{Name: "n2"}, 1, 5); err != nil {
		t.Fatal(err)
	}
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatalf("Continue(2) behind a pending record of parent 1 = %v", err)
	}
}

// After a takeover, the old process's Resign leaves the new process's key.
func TestResignByTheOldProcessKeepsTheNewLeaderKey(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	old := newStore(t, ep, "r5-resign", nil)
	if _, err := old.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	fresh := newStore(t, ep, "r5-resign", nil)
	if _, err := fresh.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := old.Resign(ctx); err != nil {
		t.Fatalf("Resign: %v", err)
	}
	if _, ok, err := fresh.Leader(ctx); err != nil || !ok {
		t.Fatalf("the old process's Resign removed the new leader key: %v %v", ok, err)
	}
	if err := fresh.PublishLineage(ctx, self); err != nil {
		t.Fatalf("the new process lost its leadership: %v", err)
	}
	// The holder's own Resign still works, and twice.
	for range 2 {
		if err := fresh.Resign(ctx); err != nil {
			t.Fatalf("Resign by the holder: %v", err)
		}
	}
	if _, ok, _ := fresh.Leader(ctx); ok {
		t.Fatal("the holder's Resign left its key")
	}
}

// A failed guarded delete is reported, not swallowed: with a cancelled context
// Resign returns the transaction error and the key stays.
func TestResignReportsATransactionError(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	st := newStore(t, ep, "r5-resign-err", nil)
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	dead, cancel := context.WithCancel(ctx)
	cancel()
	if err := st.Resign(dead); err == nil {
		t.Fatal("Resign with a cancelled context reported success")
	}
	if _, ok, err := st.Leader(ctx); err != nil || !ok {
		t.Fatalf("the key must remain after a failed Resign: %v %v", ok, err)
	}
}

// Resign without ever having campaigned is a no-op that opens no session.
func TestResignWithoutCampaigningIsANoOp(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "r5-noop", nil)
	if err := st.Resign(context.Background()); err != nil {
		t.Fatalf("Resign: %v", err)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.session != nil || st.election != nil {
		t.Fatalf("Resign opened a session: %v %v", st.session, st.election)
	}
}

// After a takeover, the old process cannot write the sync key.
func TestWriteSyncByTheOldProcessIsRefusedAfterATakeover(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	old := newStore(t, ep, "r5-sync", nil)
	if _, err := old.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	fresh := newStore(t, ep, "r5-sync", nil)
	if _, err := fresh.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	st := SyncState{Leader: "n1", Timeline: 2}
	if err := old.WriteSync(ctx, st, 0); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("WriteSync by the old process = %v, want ErrNotLeader", err)
	}
	if err := fresh.WriteSync(ctx, st, 0); err != nil {
		t.Fatalf("WriteSync by the holder: %v", err)
	}
}
