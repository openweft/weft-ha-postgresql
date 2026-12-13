package dcs

import (
	"context"
	"errors"
	"math"
	"runtime/debug"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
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
	got := tooLarge(recv)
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
		if err := tooLarge(other); err != nil {
			t.Errorf("tooLarge(%v) = %v, want nil", other, err)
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
	for _, c := range []struct{ name, bound int }{
		{200, MaxLeadershipRecords}, {200, 200000}, {20000, 1000}, {200000, 2},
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
		for name, size := range map[string]int{"ReadLineage": read.Size(), "leadership transaction": txn.Size()} {
			if size > limit {
				t.Errorf("name %d, bound %d: the largest legitimate %s response is %d bytes, above the cap %d", c.name, bound, name, size, limit)
			}
			if size < limit/2 {
				t.Errorf("name %d, bound %d: the cap %d is more than twice the largest %s response (%d): it protects nothing", c.name, bound, limit, name, size)
			}
		}
		// The slack must be tight, or a fixed cushion would hide a missing key term:
		// the leadership transaction's margin is the unused width of its length
		// fields (a few bytes), whatever the name. Smaller than any key term, the
		// 17 bytes of an election key's lease suffix (34 for the two) included.
		if m := limit - txn.Size(); m > 20 {
			t.Errorf("name %d, bound %d: the leadership transaction margin %d is above 20 bytes: a term of the cap is hidden", c.name, bound, m)
		}
	}
}
