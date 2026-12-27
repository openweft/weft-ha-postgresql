package dcs

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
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

// continueAfterDeleting fills a store with 70 records, deletes
// the record numbered del between the read and the commit of Continue, and
// returns Continue's error.
func continueAfterDeleting(t *testing.T, name string, del uint64) error {
	t.Helper()
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, name, nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 70)
	h := hookOf(st)
	h.before = func(n int) {
		if n == 2 {
			if _, err := h.KV.Delete(ctx, st.recKey(del)); err != nil {
				t.Error(err)
			}
		}
	}
	_, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil)
	return err
}

// The window is pinned on both sides, with literal numbers: the newest 64 records
// are compared one by one, so the oldest of them is protected.
func TestContinueFailsWhenTheOldestRecordInsideTheWindowIsDeleted(t *testing.T) {
	// 70 records, window 64: records 7..70 are compared one by one.
	if err := continueAfterDeleting(t, "atomic-in", 7); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue = %v, want ErrBadRecord", err)
	}
}

// The stated residual, asserted: the first record outside the window is only
// covered by the range compare, which cannot see a deletion, so the commit lands.
func TestContinueCommitsWhenTheFirstRecordOutsideTheWindowIsDeleted(t *testing.T) {
	// 70 records, window 64: record 6 is the first one outside it.
	if err := continueAfterDeleting(t, "atomic-out", 6); err != nil {
		t.Fatalf("Continue = %v, want nil (the documented residual)", err)
	}
}

// The range compare is always present: a record inserted between the read and
// the commit fails the commit on a small store too. The retry reads the stray
// record (it ends past the counter) and refuses.
func TestContinueFailsWhenARecordIsInsertedOnASmallStoreBetweenReadAndCommit(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "atomic-ins", nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 3)
	h := hookOf(st)
	h.before = func(n int) {
		if n == 2 {
			rec := Record{Kind: KindContinued, From: 4, To: 4, TLI: 2, Member: "x"}
			if _, err := h.KV.Put(ctx, st.recKey(4), string(encodeJSON(rec))); err != nil {
				t.Error(err)
			}
		}
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue = %v, want ErrBadRecord", err)
	}
}

// minTxnOps probe: the smallest --max-txn-ops under which a leadership
// transaction over a store of more than recCompareWindow records still commits.
func continueUnderMaxTxnOps(t *testing.T, ops uint) error {
	t.Helper()
	ep := startEmbeddedEtcdWith(t, func(c *embed.Config) { c.MaxTxnOps = ops })
	ctx := context.Background()
	st := newStore(t, ep, "atomic-ops", nil)
	// The client is dialled here, so that the startup probe does not stop the
	// store before its commit: this measures the commit itself.
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{ep}, DialTimeout: 5 * time.Second, MaxCallRecvMsgSize: st.recvLimit()})
	if err != nil {
		t.Fatal(err)
	}
	st.client, st.recvCap = cli, st.recvLimit()
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, recCompareWindow+6)
	_, err = st.Continue(ctx, Member{Name: "n1"}, 2, nil)
	return err
}

func TestMinTxnOpsIsTheSmallestMaxTxnOpsThatWorks(t *testing.T) {
	if MinTxnOps != 67 { // the README and the CHANGELOG say 67
		t.Fatalf("MinTxnOps = %d: update the README and the CHANGELOG", MinTxnOps)
	}
	if err := continueUnderMaxTxnOps(t, MinTxnOps); err != nil {
		t.Fatalf("Continue under --max-txn-ops %d = %v, want nil", MinTxnOps, err)
	}
	err := continueUnderMaxTxnOps(t, MinTxnOps-1)
	if !errors.Is(err, rpctypes.ErrTooManyOps) {
		t.Fatalf("Continue under --max-txn-ops %d = %v, want etcd's ErrTooManyOps: MinTxnOps is not minimal", MinTxnOps-1, err)
	}
	if !errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Fatalf("the refused commit = %v, want ErrMaxTxnOpsTooLow", err)
	}
}
