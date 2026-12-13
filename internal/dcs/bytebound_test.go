package dcs

import (
	"context"
	"errors"
	"math"
	"runtime/debug"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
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
	const bound, held, size = 2, 8, 1 << 20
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
	floor := (2 + 3) * (MaxRecordBytes + len(small.recPrefix()))
	if got := small.recvLimit(); got < floor || got > 1<<20 {
		t.Fatalf("recvLimit(bound 2) = %d, want in [%d, 1 MiB]", got, floor)
	}
	if s, l := small.recvLimit(), large.recvLimit(); l-s < 190*MaxRecordBytes {
		t.Fatalf("recvLimit(bound 200) = %d is not proportional to recvLimit(bound 2) = %d", l, s)
	}
	huge := &EtcdDCS{cluster: "c", maxRecords: math.MaxInt32}
	if got := huge.recvLimit(); got != math.MaxInt32 {
		t.Fatalf("recvLimit(bound MaxInt32) = %d, want the clamp %d", got, math.MaxInt32)
	}
	if err := tooLarge(errors.New("boom")); err != nil {
		t.Fatalf("tooLarge took an unrelated error for a byte refusal: %v", err)
	}
}
