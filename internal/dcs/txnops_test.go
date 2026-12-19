package dcs

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// The probe compares a key the leadership commit already compares (the counter),
// MinTxnOps times: no extra READ permission under etcd auth.
func TestProbeComparesTheCounterKeyMinTxnOpsTimes(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-key", nil)
	if _, err := st.ReadLineage(context.Background()); err != nil {
		t.Fatal(err)
	}
	h := &kvHook{KV: st.client}
	if err := st.probeMaxTxnOps(context.Background(), h); err != nil {
		t.Fatal(err)
	}
	if len(h.ifs) != 1 || len(h.ifs[0]) != int(MinTxnOps) {
		t.Fatalf("the probe sent %d transactions %v, want one of %d compares", len(h.ifs), h.ifs, MinTxnOps)
	}
	for i, c := range h.ifs[0] {
		if string(c.Key) != st.counterKey() {
			t.Fatalf("probe compare %d is on %q, want the counter %q", i, c.Key, st.counterKey())
		}
	}
}

// MinTxnOps is the largest compare count of the real leadership transactions on a
// full store: a compare added to either builder without raising MinTxnOps (and
// so the probe) fails here, not in production.
func TestMinTxnOpsIsTheRealLeadershipCommitsCompareCount(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-count", nil)
	ctx := context.Background()
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, recCompareWindow+6)
	h := hookOf(st)
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatal(err)
	}
	continued := len(h.ifs)
	if _, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 2, 1); err != nil {
		t.Fatal(err)
	}
	for name, txs := range map[string][][]clientv3.Cmp{"Continue": h.ifs[:continued], "BeginPromotion": h.ifs[continued:]} {
		most := 0
		for _, cmps := range txs {
			most = max(most, len(cmps))
		}
		if most != int(MinTxnOps) {
			t.Errorf("%s sends at most %d compares on a full store, MinTxnOps is %d", name, most, MinTxnOps)
		}
	}
}

// The seed is the one other transaction with several compares and ops: on a full
// store, splitting a range (its largest form), it stays within MinTxnOps, so a
// setting the probe accepts never refuses it. etcd counts the largest of the
// compares and the success ops.
func TestSeedStaysWithinMinTxnOps(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-seed", nil)
	ctx := context.Background()
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, recCompareWindow+6)
	// Two terms in a row: the second extends the first's record into a range of
	// two epochs, which is what the seed then splits.
	self := Member{Name: "n1"}
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	epoch, err := st.Continue(ctx, self, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := hookOf(st)
	if err := st.Seed(ctx, mustTok(t, "n1", epoch), 2, 1, 5); err != nil {
		t.Fatal(err)
	}
	if len(h.ifs) != 1 || len(h.thens) != 1 {
		t.Fatalf("the seed sent %d compare lists and %d op lists, want one transaction", len(h.ifs), len(h.thens))
	}
	if len(h.thens[0]) != 3 {
		t.Fatalf("the seed sent %d ops, want the 3 of a split: this is not its largest form", len(h.thens[0]))
	}
	if got := max(len(h.ifs[0]), len(h.thens[0])); got > int(MinTxnOps) {
		t.Errorf("the seed counts %d operations, over MinTxnOps %d", got, MinTxnOps)
	}
}

// A refused connection closes the client it dialled: leaving it open leaks a
// connection per call.
func TestRefusedConnectionClosesItsClient(t *testing.T) {
	ep := startEmbeddedEtcdWith(t, func(c *embed.Config) { c.MaxTxnOps = MinTxnOps - 1 })
	var dialled []*clientv3.Client
	old := newEtcdClient
	newEtcdClient = func(cfg clientv3.Config) (*clientv3.Client, error) {
		cli, err := old(cfg)
		if err == nil {
			dialled = append(dialled, cli)
		}
		return cli, err
	}
	t.Cleanup(func() { newEtcdClient = old })
	st := newStore(t, ep, "probe-close", nil)
	if _, err := st.ReadLineage(context.Background()); !errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Fatalf("ReadLineage = %v, want ErrMaxTxnOpsTooLow", err)
	}
	if len(dialled) != 1 {
		t.Fatalf("%d clients dialled, want 1", len(dialled))
	}
	select {
	case <-dialled[0].Ctx().Done():
	default:
		t.Fatal("the refused connection's client is still open")
	}
}

// Each size refusal is the configuration error, whatever layer raises it; the
// other errors keep their cause and a nil stays nil.
func TestProbeMapsEachRefusal(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	st := newStore(t, ep, "probe-map", nil)
	if _, err := st.ReadLineage(context.Background()); err != nil {
		t.Fatal(err)
	}
	probeError := func(in error) error {
		h := &kvHook{KV: st.client, txnErr: func(int) error { return in }}
		return st.probeMaxTxnOps(context.Background(), h)
	}
	if probeError(nil) != nil {
		t.Error("nil was mapped to an error")
	}
	if err := probeError(rpctypes.ErrTooManyOps); !errors.Is(err, ErrMaxTxnOpsTooLow) {
		t.Errorf("ErrTooManyOps = %v, want ErrMaxTxnOpsTooLow", err)
	}
	for name, in := range map[string]error{
		"gRPC size limit": status.Error(codes.ResourceExhausted, "received message larger than max"),
		"etcd size check": rpctypes.ErrRequestTooLarge,
	} {
		err := probeError(in)
		if errors.Is(err, ErrMaxTxnOpsTooLow) || !strings.Contains(err.Error(), "refused the request") || !errors.Is(err, in) {
			t.Errorf("%s: %v", name, err)
		}
	}
	other := errors.New("boom")
	if err := probeError(other); !errors.Is(err, other) || errors.Is(err, ErrMaxTxnOpsTooLow) || strings.Contains(err.Error(), "refused the request") {
		t.Errorf("other error relabelled: %v", err)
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
