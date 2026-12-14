package dcs

import (
	"context"
	"errors"
	"testing"
)

// The gap check of the leadership transaction is made on what the read saw; the
// commit must fail if a record the check relied on changed in between.

// A middle record deleted between the read and the commit: the commit must not
// land on a gapped store. The retry reads the gap and refuses.
func TestContinueFailsWhenAMiddleRecordIsDeletedBetweenReadAndCommit(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "atomic-del", nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 5)
	h := hookOf(st)
	h.before = func(n int) {
		if n == 2 { // the commit transaction, after the read
			if _, err := h.KV.Delete(ctx, st.recKey(3)); err != nil {
				t.Error(err)
			}
		}
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue over a record deleted before its commit = %v, want ErrBadRecord", err)
	}
	if resp, err := st.client.Get(ctx, st.recKey(6)); err != nil || len(resp.Kvs) != 0 {
		t.Fatalf("a record 6 was written onto the gapped store: %v, %v", resp, err)
	}
}

// A record older than the compared window, rewritten between the read and the
// commit: the range compare refuses that commit; the retry succeeds.
func TestContinueRetriesWhenAnOldRecordIsRewrittenBetweenReadAndCommit(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "atomic-old", nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, recCompareWindow+6)
	h := hookOf(st)
	h.before = func(n int) {
		if n == 2 {
			resp, err := h.KV.Get(ctx, st.recKey(2))
			if err != nil || len(resp.Kvs) != 1 {
				t.Error(err)
				return
			}
			if _, err := h.KV.Put(ctx, st.recKey(2), string(resp.Kvs[0].Value)); err != nil {
				t.Error(err)
			}
		}
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatalf("Continue = %v", err)
	}
	if h.txns != 4 {
		t.Fatalf("%d transactions, want 4: the first commit must have been refused and retried", h.txns)
	}
}
