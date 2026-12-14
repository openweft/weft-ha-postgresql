package dcs

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/server/v3/embed"
)

// A --max-txn-ops under MinTxnOps refuses the first connection, naming the
// setting and the minimum.
func TestConnectRefusesAMaxTxnOpsUnderTheMinimum(t *testing.T) {
	ep := startEmbeddedEtcdWith(t, func(c *embed.Config) { c.MaxTxnOps = MinTxnOps - 1 })
	st := newStore(t, ep, "probe-low", nil)
	_, err := st.ReadLineage(context.Background())
	if !errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Fatalf("ReadLineage under --max-txn-ops %d = %v, want ErrMaxTxnOpsTooLow", MinTxnOps-1, err)
	}
	if !errors.Is(err, rpctypes.ErrTooManyOps) {
		t.Errorf("the etcd error is lost: %v", err)
	}
	if !strings.Contains(err.Error(), "--max-txn-ops") || !strings.Contains(err.Error(), "67") {
		t.Errorf("%q names neither the setting nor the minimum", err)
	}
	if st.client != nil {
		t.Error("a refused connection left a client behind: the next call would skip the probe")
	}
}

func TestConnectAcceptsTheMinimumMaxTxnOps(t *testing.T) {
	ep := startEmbeddedEtcdWith(t, func(c *embed.Config) { c.MaxTxnOps = MinTxnOps })
	st := newStore(t, ep, "probe-min", nil)
	if _, err := st.ReadLineage(context.Background()); err != nil {
		t.Fatalf("ReadLineage under --max-txn-ops %d = %v", MinTxnOps, err)
	}
}

// Any other probe error keeps its own meaning: it is not relabelled.
func TestProbeDoesNotRelabelOtherErrors(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-other", nil)
	_, err := st.ReadLineage(cancelledCtx())
	if err == nil {
		t.Fatal("a cancelled context was accepted")
	}
	if errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Fatalf("a cancelled probe is labelled as a --max-txn-ops error: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("the cause is lost: %v", err)
	}
}

// The same refusal on the leadership commit (the server changed after startup)
// surfaces the same diagnostic.
func TestLeadershipCommitMapsTooManyOps(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-commit", nil)
	if _, err := st.ReadLineage(context.Background()); err != nil {
		t.Fatal(err)
	}
	h := hookOf(st)
	h.txnErr = func(n int) error {
		if n == 2 { // the commit, after the read
			return rpctypes.ErrTooManyOps
		}
		return nil
	}
	_, err := st.Continue(context.Background(), Member{Name: "n1"}, 2, nil)
	if !errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Fatalf("Continue = %v, want ErrMaxTxnOpsTooLow", err)
	}
}
