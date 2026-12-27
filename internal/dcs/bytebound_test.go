package dcs

import (
	"context"
	"errors"
	"math"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// byteKV sums the bytes of every value a range of the store RETURNS, so the
// byte bound is asserted on what crossed the wire and not on the refusal alone.
type byteKV struct {
	clientv3.KV
	bytes int
}

func (b *byteKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	r, err := b.KV.Get(ctx, key, opts...)
	if err == nil {
		for _, kv := range r.Kvs {
			b.bytes += len(kv.Value)
		}
	}
	return r, err
}

func (b *byteKV) Txn(ctx context.Context) clientv3.Txn {
	return &byteTxn{Txn: b.KV.Txn(ctx), b: b}
}

type byteTxn struct {
	clientv3.Txn
	b *byteKV
}

func (t *byteTxn) If(cs ...clientv3.Cmp) clientv3.Txn  { t.Txn = t.Txn.If(cs...); return t }
func (t *byteTxn) Then(os ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Then(os...); return t }
func (t *byteTxn) Else(os ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Else(os...); return t }
func (t *byteTxn) Commit() (*clientv3.TxnResponse, error) {
	r, err := t.Txn.Commit()
	if err == nil {
		for _, op := range r.Responses {
			if rr := op.GetResponseRange(); rr != nil {
				for _, kv := range rr.Kvs {
					t.b.bytes += len(kv.Value)
				}
			}
		}
	}
	return r, err
}

// fillHuge writes n records of size bytes each (far above MaxRecordBytes, below
// etcd's 1.5 MiB request limit) and the counter.
func fillHuge(t *testing.T, st *EtcdDCS, n, size int) {
	t.Helper()
	ctx := context.Background()
	big := strings.Repeat("x", size)
	for i := 1; i <= n; i++ {
		if _, err := st.client.Put(ctx, st.recKey(uint64(i)), big); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.client.Put(ctx, st.counterKey(), "1"); err != nil {
		t.Fatal(err)
	}
}

// A few records far above MaxRecordBytes are refused by the client's receive
// cap, never read: the count bound alone let bound+1 of them through whole.
// Dropping MaxCallRecvMsgSize returns the bytes (byteKV counts them), dropping
// the tooLarge mapping turns the refusal into a bare gRPC error.
func TestLineageReadsRefuseAByteBombWithoutReadingIt(t *testing.T) {
	// 1.4 MiB each (under etcd's put limit): bound+1 of them are above the cap,
	// which keeps room for three maximal values.
	const bound, held, size = 4, 8, 1400 * 1024
	old := debug.SetMemoryLimit(1 << 30)
	t.Cleanup(func() { debug.SetMemoryLimit(old) })
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()

	// The cap is fixed when the client is dialled: bound first, then connect.
	rd := newStore(t, ep, "bb-read", nil)
	rd.maxRecords = bound
	if _, err := rd.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	fillHuge(t, rd, held, size)
	kv := &byteKV{KV: rd.client.KV}
	rd.client.KV = kv
	if _, err := rd.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage of %d records of %d bytes = %v, want ErrLineageTooLarge", held, size, err)
	}
	if kv.bytes != 0 {
		t.Fatalf("ReadLineage received %d bytes of a store whose records are %d bytes each, want 0", kv.bytes, size)
	}

	ld := newStore(t, ep, "bb-lead", nil)
	ld.maxRecords = bound
	if _, err := ld.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillHuge(t, ld, held, size)
	lkv := &byteKV{KV: ld.client.KV}
	ld.client.KV = lkv
	if _, err := ld.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue over huge records = %v, want ErrLineageTooLarge", err)
	}
	if lkv.bytes != 0 {
		t.Fatalf("the leadership transaction received %d bytes, want 0", lkv.bytes)
	}
}

// The refusal is judged against the cap the client was dialled with: a bound
// raised after the dial moves recvLimit(), not the client's cap, and comparing
// against recvLimit() would report the client's own refusal as the server's.
func TestTooLargeComparesAgainstTheDialledCap(t *testing.T) {
	const bound, held, size = 4, 8, 1400 * 1024
	old := debug.SetMemoryLimit(1 << 30)
	t.Cleanup(func() { debug.SetMemoryLimit(old) })
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "bb-dialled", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil { // dials with the cap of bound 4
		t.Fatal(err)
	}
	fillHuge(t, st, held, size)
	st.maxRecords = bound * 1000
	if st.recvLimit() == st.dialledCap() {
		t.Fatal("raising the bound did not move recvLimit(): the test does not exercise the dialled cap")
	}
	if _, err := st.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage over the dialled cap after the bound was raised = %v, want ErrLineageTooLarge", err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue over the dialled cap after the bound was raised = %v, want ErrLineageTooLarge", err)
	}
}

// The cap leaves room for a store AT the bound whose records are all maximal:
// a refusal there would stop a legitimate leadership change.
func TestLineageReadsAcceptABoundedStoreOfMaximalRecords(t *testing.T) {
	const bound = 3
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "bb-ok", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	// Maximal and not valid JSON records: DecodeRecord refuses them with
	// ErrBadRecord, which proves they crossed the wire under the cap.
	fillHuge(t, st, bound, MaxRecordBytes)
	kv := &byteKV{KV: st.client.KV}
	st.client.KV = kv
	_, err := st.ReadLineage(ctx)
	if errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage of %d maximal records refused by the byte cap: %v", bound, err)
	}
	if kv.bytes < bound*MaxRecordBytes {
		t.Fatalf("received %d bytes, want at least %d", kv.bytes, bound*MaxRecordBytes)
	}
	if kv.bytes > st.recvLimit() {
		t.Fatalf("received %d bytes, above the cap %d", kv.bytes, st.recvLimit())
	}
}

// The cap grows with the bound, covers its proof keys, and clamps at MaxInt32.
func TestRecvLimitGrowsWithTheBoundAndClamps(t *testing.T) {
	small := &EtcdDCS{cluster: "c", maxRecords: 2}
	large := &EtcdDCS{cluster: "c", maxRecords: 200}
	floor := 3*(MaxRecordBytes+len(small.recPrefix())) + recvValues*maxStoredValue
	if got := small.recvLimit(); got < floor || got > 8<<20 {
		t.Fatalf("recvLimit(bound 2) = %d, want in [%d, 8 MiB]", got, floor)
	}
	if s, l := small.recvLimit(), large.recvLimit(); l-s < 190*MaxRecordBytes {
		t.Fatalf("recvLimit(bound 200) = %d is not proportional to recvLimit(bound 2) = %d", l, s)
	}
	huge := &EtcdDCS{cluster: "c", maxRecords: math.MaxInt32}
	if got := huge.recvLimit(); got != math.MaxInt32 {
		t.Fatalf("recvLimit(bound MaxInt32) = %d, want the clamp %d", got, math.MaxInt32)
	}
}

// Only the client's RECEIVE-size refusal is a byte refusal: another
// ResourceExhausted (the send-size cap, an HTTP/2 ENHANCE_YOUR_CALM) says
// nothing about the store, and the cause stays reachable behind the refusal.
func TestTooLargeMatchesOnlyTheReceiveSizeRefusal(t *testing.T) {
	recv := status.Error(codes.ResourceExhausted, "grpc: received message larger than max (3146043 vs. 283404)")
	got := tooLarge(recv, 283404)
	if !errors.Is(got, ErrLineageTooLarge) {
		t.Fatalf("tooLarge(receive-size refusal) = %v, want ErrLineageTooLarge", got)
	}
	if !strings.Contains(got.Error(), "3146043") {
		t.Fatalf("the cause is lost from %q", got)
	}
	if !errors.Is(got, recv) {
		t.Fatalf("the cause is not wrapped (%%w) in %q", got)
	}
	for _, other := range []error{
		status.Error(codes.ResourceExhausted, "trying to send message larger than max (3146043 vs. 283404)"),
		status.Error(codes.ResourceExhausted, "transport: received GOAWAY ENHANCE_YOUR_CALM too_many_pings"),
		status.Error(codes.Unavailable, "grpc: received message larger than max (1 vs. 0)"),
		errors.New("boom"),
		nil,
	} {
		if err := tooLarge(other, 283404); err != nil {
			t.Errorf("tooLarge(%v) = %v, want nil", other, err)
		}
	}
}

// etcd's SERVER refuses an oversized request with the same gRPC text as the
// client refuses an oversized response; only the limit differs. That one is not
// the store's size: it must not be reported as ErrLineageTooLarge (which tells an
// operator to prune records), and the cause must stay reachable.
func TestTooLargeTellsTheServersRequestRefusalApart(t *testing.T) {
	srv := status.Error(codes.ResourceExhausted, "grpc: received message larger than max (800070 vs. 589824)")
	got := tooLarge(srv, 283404)
	if got == nil {
		t.Fatal("tooLarge(server refusal) = nil: the refusal is swallowed")
	}
	if errors.Is(got, ErrLineageTooLarge) {
		t.Fatalf("the server's request refusal is reported as ErrLineageTooLarge: %v", got)
	}
	if !errors.Is(got, srv) || !strings.Contains(got.Error(), "589824") {
		t.Fatalf("the cause is lost from %q", got)
	}
	// A message whose limit cannot be read is not proved to come from the server:
	// it stays the byte refusal it was before.
	for _, msg := range []string{"grpc: received message larger than max", "grpc: received message larger than max (5 vs. )"} {
		if got := tooLarge(status.Error(codes.ResourceExhausted, msg), 283404); !errors.Is(got, ErrLineageTooLarge) {
			t.Errorf("tooLarge(%q) = %v, want ErrLineageTooLarge", msg, got)
		}
	}
}

// The same on a real etcd, whose --max-request-bytes is lowered: a cluster name
// that fits the client but not the server's request limit is a configuration
// error, not ErrLineageTooLarge, on both reads that send the name.
func TestOversizedRequestIsNotReportedAsAnOversizedStore(t *testing.T) {
	endpoint := startEmbeddedEtcdWith(t, func(c *embed.Config) { c.MaxRequestBytes = 64 * 1024 })
	store := NewEtcdDCS([]string{endpoint}, strings.Repeat("a", 400000), 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := store.ReadLineage(ctx)
	if err == nil {
		t.Fatal("ReadLineage: the oversized request was accepted: the test does not exercise the server limit")
	}
	if errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage: an oversized REQUEST is reported as ErrLineageTooLarge: %v", err)
	}
	if !strings.Contains(err.Error(), "refused the request") {
		t.Fatalf("ReadLineage: not the server's request refusal: %v", err)
	}
	_, err = store.Continue(ctx, Member{Name: "n1"}, 2, nil)
	if err == nil {
		t.Fatal("Continue: the oversized request was accepted: the test does not exercise the server limit")
	}
	if errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue: an oversized REQUEST is reported as ErrLineageTooLarge: %v", err)
	}
	if !strings.Contains(err.Error(), "refused the request") {
		t.Fatalf("Continue: not the server's request refusal: %v", err)
	}
}

// recvSlack has no term for the adoption-off marker (ReadLineage reads it in the
// place of the election keys): two election frames are never smaller than the
// marker's, whatever the name. If a key were renamed so this stopped holding,
// the slack would have to take the larger again.
func TestRecvSlackNeedsNoMarkerTerm(t *testing.T) {
	for _, n := range []int{1, 7, 200, 20000, 253, 100000} {
		d := &EtcdDCS{cluster: strings.Repeat("c", n)}
		election := valueFrame(len(d.maxElectionKey()), maxStoredValue) - maxStoredValue
		marker := valueFrame(len(d.offKey()), maxStoredValue) - maxStoredValue
		if 2*election < marker {
			t.Errorf("name %d: 2*election %d < marker %d: recvSlack must take the larger again", n, 2*election, marker)
		}
	}
}

// The cap is not luck: it covers the largest legitimate response of each read,
// sized with the real protobuf encoding, at the minimum bound and above, with a
// long key prefix, every varint at its maximum and election values at the
// largest etcd stores.
func TestRecvLimitCoversTheLargestLegitimateResponses(t *testing.T) {
	hdr := &pb.ResponseHeader{ClusterId: math.MaxUint64, MemberId: math.MaxUint64, Revision: math.MaxInt64, RaftTerm: math.MaxUint64}
	// The cluster name is in every key and nothing bounds it, so the cap is held
	// at a short and at a very long one. The long name takes a small bound: its
	// keys are held in memory once per record.
	for _, c := range []struct{ name, bound, margin int }{
		{200, MaxLeadershipRecords, 16}, {200, 200000, 14}, {20000, 1000, 14}, {200000, 2, 16},
	} {
		bound := c.bound
		d := &EtcdDCS{cluster: strings.Repeat("c", c.name), maxRecords: bound}
		record := make([]byte, MaxRecordBytes)
		huge := make([]byte, maxStoredValue)
		kv := func(key string, val []byte) *mvccpb.KeyValue {
			return &mvccpb.KeyValue{Key: []byte(key), Value: val, CreateRevision: math.MaxInt64, ModRevision: math.MaxInt64, Version: math.MaxInt64, Lease: math.MaxInt64}
		}
		recs := func(n int) []*mvccpb.KeyValue {
			kvs := make([]*mvccpb.KeyValue, 0, n+2)
			for i := 0; i < n; i++ {
				kvs = append(kvs, kv(d.recKey(math.MaxUint64), record))
			}
			return kvs
		}
		// ReadLineage: the bound's records, the counter and the marker at its largest.
		read := &pb.RangeResponse{Header: hdr, Count: math.MaxInt64, More: true,
			Kvs: append(recs(bound), kv(d.counterKey(), []byte("18446744073709551615")), kv(d.offKey(), huge))}
		// Leadership: bound+1 records, the node's own election key and the first created.
		own, first := kv(d.electionPrefix()+"/ffffffffffffffff", huge), kv(d.electionPrefix()+"/ffffffffffffffff", huge)
		rng := func(kvs ...*mvccpb.KeyValue) *pb.ResponseOp {
			return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{Header: hdr, Count: math.MaxInt64, More: true, Kvs: kvs}}}
		}
		counter := kv(d.counterKey(), []byte("18446744073709551615"))
		txn := &pb.TxnResponse{Header: hdr, Succeeded: true, Responses: []*pb.ResponseOp{
			rng(counter), rng(recs(bound + 1)...), rng(own), rng(first)}}
		limit := d.recvLimit()
		t.Logf("name %d, bound %d: margin ReadLineage %d, Txn %d", c.name, bound, limit-read.Size(), limit-txn.Size())
		// The leadership transaction's margin is EXACT: the cap is the model of
		// that response (respHeader, more, succeeded, the keys' framing, the lease
		// suffix of each election key, ...) plus the unused width of its length
		// varints, which is 14 or 16 bytes for these cases and fixed for each. A
		// bound of "at most 20" left room for a term of 8 bytes (more) or 2
		// (succeeded) or one byte of respHeader to vanish unseen; an equality
		// turns any change of a term red, in either direction.
		if m := limit - txn.Size(); m != c.margin {
			t.Errorf("name %d, bound %d: the leadership transaction margin is %d, the model says exactly %d: a term of the cap was added or lost", c.name, bound, m, c.margin)
		}
		for name, size := range map[string]int{"ReadLineage": read.Size(), "leadership transaction": txn.Size()} {
			if size > limit {
				t.Errorf("name %d, bound %d: the largest legitimate %s response is %d bytes, above the cap %d", c.name, bound, name, size, limit)
			}
			if size < limit/2 {
				t.Errorf("name %d, bound %d: the cap %d is more than twice the largest %s response (%d): it protects nothing", c.name, bound, limit, name, size)
			}
		}
	}
}
