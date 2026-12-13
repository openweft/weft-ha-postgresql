package dcs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// A pending or cancelled record has no timeline: one that names a timeline
// above t would make Superseded refuse a leader the store never left, and a
// store that holds one is torn.
func TestDecodeRecordRefusesATimelineOnAPendingOrCancelledRecord(t *testing.T) {
	tok, err := lineage.NewToken("n2", 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{KindPending, KindCancelled} {
		ok := Record{Kind: kind, From: 2, To: 2, Token: tok.String(), Parent: 2}
		if _, err := DecodeRecord(encodeJSON(ok)); err != nil {
			t.Fatalf("%s record without a timeline refused: %v", kind, err)
		}
		bad := ok
		bad.TLI = 3
		if _, err := DecodeRecord(encodeJSON(bad)); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s record naming timeline 3 = %v, want ErrBadRecord", kind, err)
		}
	}
}

// Continue on t refuses a store holding a pending record that names a later
// timeline, as the code before the lineage tokens did.
func TestContinueRefusesAPendingRecordThatNamesALaterTimeline(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-pending-tli", nil)
	if _, err := st.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	tok, err := lineage.NewToken("n2", 1)
	if err != nil {
		t.Fatal(err)
	}
	rec := Record{Kind: KindPending, From: 1, To: 1, Token: tok.String(), Parent: 1, TLI: 3}
	if _, err := st.client.Put(ctx, st.recKey(1), string(encodeJSON(rec))); err != nil {
		t.Fatal(err)
	}
	if _, err := st.client.Put(ctx, st.counterKey(), "1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue(2) behind a pending record naming timeline 3 = %v, want ErrBadRecord", err)
	}
}

// The same store with a CANCELLED record naming a later timeline: the pending
// case was already refused by the supersession check, only validate refuses
// this one.
func TestContinueRefusesACancelledRecordThatNamesALaterTimeline(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-cancelled-tli", nil)
	if _, err := st.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	tok, err := lineage.NewToken("n2", 1)
	if err != nil {
		t.Fatal(err)
	}
	rec := Record{Kind: KindCancelled, From: 1, To: 1, Token: tok.String(), Parent: 1, TLI: 3}
	if _, err := st.client.Put(ctx, st.recKey(1), string(encodeJSON(rec))); err != nil {
		t.Fatal(err)
	}
	if _, err := st.client.Put(ctx, st.counterKey(), "1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue(2) behind a cancelled record naming timeline 3 = %v, want ErrBadRecord", err)
	}
}

// countKV records how many keys each range of the store RETURNS, so a bound is
// asserted on what crossed the wire and not on the refusal alone.
type countKV struct {
	clientv3.KV
	returned []int
}

func (c *countKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	r, err := c.KV.Get(ctx, key, opts...)
	if err == nil {
		c.returned = append(c.returned, len(r.Kvs))
	}
	return r, err
}

func (c *countKV) Txn(ctx context.Context) clientv3.Txn {
	return &countTxn{Txn: c.KV.Txn(ctx), c: c}
}

type countTxn struct {
	clientv3.Txn
	c *countKV
}

func (t *countTxn) If(cs ...clientv3.Cmp) clientv3.Txn  { t.Txn = t.Txn.If(cs...); return t }
func (t *countTxn) Then(os ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Then(os...); return t }
func (t *countTxn) Else(os ...clientv3.Op) clientv3.Txn { t.Txn = t.Txn.Else(os...); return t }
func (t *countTxn) Commit() (*clientv3.TxnResponse, error) {
	r, err := t.Txn.Commit()
	if err == nil {
		for _, op := range r.Responses {
			if rr := op.GetResponseRange(); rr != nil {
				t.c.returned = append(t.c.returned, len(rr.Kvs))
			}
		}
	}
	return r, err
}

func (c *countKV) most() int {
	m := 0
	for _, n := range c.returned {
		m = max(m, n)
	}
	return m
}

// fillStore writes n continued records and the counter.
func fillStore(t *testing.T, st *EtcdDCS, n int) {
	t.Helper()
	ctx := context.Background()
	for i := 1; i <= n; i++ {
		rec := Record{Kind: KindContinued, From: uint64(i), To: uint64(i), TLI: 2, Member: fmt.Sprintf("m%d", i)}
		if _, err := st.client.Put(ctx, st.recKey(uint64(i)), string(encodeJSON(rec))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.client.Put(ctx, st.counterKey(), fmt.Sprint(n)); err != nil {
		t.Fatal(err)
	}
}

// Both readers fetch at most the bound plus the proof key (ReadLineage also the
// counter and the marker) from a store holding far more: dropping WithLimit
// returns every key, dropping the +1 returns one short of the proof.
func TestLineageReadsFetchAtMostTheBoundPlusItsProofKeys(t *testing.T) {
	const bound, held = 4, 30
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()

	st := newStore(t, ep, "fu-count-leader", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	fillStore(t, st, held)
	kv := &countKV{KV: st.client.KV}
	st.client.KV = kv
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue = %v, want ErrLineageTooLarge", err)
	}
	if got := kv.most(); got != bound+1 {
		t.Fatalf("the leadership transaction fetched %d records from a store of %d, want exactly %d (bound+1)", got, held, bound+1)
	}

	rd := newStore(t, ep, "fu-count-read", nil)
	rd.maxRecords = bound
	if _, err := rd.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, rd, held)
	if _, err := rd.client.Put(ctx, rd.offKey(), "x"); err != nil {
		t.Fatal(err)
	}
	rkv := &countKV{KV: rd.client.KV}
	rd.client.KV = rkv
	if _, err := rd.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage of %d records, bound %d = %v, want ErrLineageTooLarge", held, bound, err)
	}
	if got := rkv.most(); got != bound+2 {
		t.Fatalf("ReadLineage fetched %d keys from a store of %d, want exactly %d (bound+counter+marker)", got, held, bound+2)
	}

	// A store AT the bound is read whole, marker and counter included.
	ok := newStore(t, ep, "fu-count-ok", nil)
	ok.maxRecords = bound
	if _, err := ok.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, ok, bound)
	if _, err := ok.client.Put(ctx, ok.offKey(), "x"); err != nil {
		t.Fatal(err)
	}
	s, err := ok.ReadLineage(ctx)
	if err != nil || len(s.Records) != bound || s.Counter != bound || !s.AdoptionOff {
		t.Fatalf("ReadLineage at the bound = %+v, %v", s, err)
	}
}

// The bound derives from the configured alert and stays strictly above it,
// whatever the alert, without overflowing.
func TestBoundFollowsTheConfiguredAlert(t *testing.T) {
	const old = MaxLeadershipRecords
	for _, c := range []struct{ alert, want int }{
		{0, old},
		{-5, old},
		{1, old},
		{DefaultRecordAlert, old},
		{old, 4 * old},
		{old + 1, 4 * (old + 1)},
		{MaxRecordAlert, MaxRecordBound},
		{MaxRecordAlert + 1, MaxRecordBound},
		{math.MaxInt / 4, MaxRecordBound},
		{math.MaxInt/4 + 1, MaxRecordBound},
		{math.MaxInt, MaxRecordBound},
	} {
		if got := boundFor(c.alert, old); got != c.want {
			t.Errorf("boundFor(%d) = %d, want %d", c.alert, got, c.want)
		}
		if c.alert > 0 && c.alert <= MaxRecordAlert && boundFor(c.alert, old) <= c.alert {
			t.Errorf("boundFor(%d) = %d is not above the alert", c.alert, boundFor(c.alert, old))
		}
	}
	st := newStore(t, "", "fu-alert", nil)
	st.SetRecordAlert(3 * old)
	if got := st.recordLimit(); got != 12*old {
		t.Fatalf("recordLimit with alert %d = %d, want %d", 3*old, got, 12*old)
	}
}

// etcd reads a limit <= 0 as unlimited: whatever the alert, the limit sent is
// positive and not below the bound it proves (a wrapped limit made ReadLineage
// return nil on a store of any size).
func TestFetchLimitNeverWrapsToUnlimited(t *testing.T) {
	st := newStore(t, "", "fu-limit", nil)
	for _, alert := range []int{0, 1, MaxRecordAlert, MaxRecordAlert + 1, math.MaxInt/4 + 1, math.MaxInt} {
		st.SetRecordAlert(alert)
		for _, extra := range []int{1, 2, 3} {
			got := st.fetchLimit(extra)
			if got <= 0 || got < int64(st.recordLimit()) {
				t.Errorf("alert %d, extra %d: limit %d (bound %d)", alert, extra, got, st.recordLimit())
			}
		}
	}
}

func TestValidateRecordAlert(t *testing.T) {
	for _, n := range []int{0, 1, DefaultRecordAlert, MaxRecordAlert} {
		if err := ValidateRecordAlert(n); err != nil {
			t.Errorf("ValidateRecordAlert(%d) = %v", n, err)
		}
	}
	for _, n := range []int{-1, MaxRecordAlert + 1, math.MaxInt} {
		if err := ValidateRecordAlert(n); err == nil {
			t.Errorf("ValidateRecordAlert(%d) = nil", n)
		}
	}
}

// ReadLineage must refuse a truncated read by resp.More, not by the margin
// arithmetic: counter, marker and bound+1 records return bound+2 keys with
// bound records, which the record count alone accepts.
func TestReadLineageRefusesATruncatedReadByMore(t *testing.T) {
	const bound = 4
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-more", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, bound+1)
	if _, err := st.client.Put(ctx, st.offKey(), "x"); err != nil {
		t.Fatal(err)
	}
	if s, err := st.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage of %d records, bound %d = %d records, %v; want ErrLineageTooLarge", bound+1, bound, len(s.Records), err)
	}
}

// Without the adoption-off marker, counter and bound+1 records are bound+2 keys:
// the read is not truncated (no More) and only the record count refuses it.
func TestReadLineageRefusesOneRecordOverTheBoundWithoutAMarker(t *testing.T) {
	const bound = 4
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-nomarker", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, bound+1)
	if s, err := st.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage of %d records, bound %d = %d records, %v; want ErrLineageTooLarge", bound+1, bound, len(s.Records), err)
	}
}

// The recovery the README names: a store the bound refuses is accepted again
// once the agents restart with a higher alert. Nothing is deleted.
func TestAHigherAlertAcceptsTheStoreTheBoundRefused(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-raise", nil)
	st.floor = 3
	st.SetRecordAlert(1) // bound max(3, 4) = 4
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 6)
	if _, err := st.ReadLineage(ctx); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("ReadLineage with bound %d = %v, want ErrLineageTooLarge", st.recordLimit(), err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue with bound %d = %v, want ErrLineageTooLarge", st.recordLimit(), err)
	}
	st.SetRecordAlert(2) // bound 8: the restarted agent
	s, err := st.ReadLineage(ctx)
	if err != nil || len(s.Records) != 6 || s.Gap() != nil {
		t.Fatalf("ReadLineage with bound %d = %d records, %v, gap %v", st.recordLimit(), len(s.Records), err, s.Gap())
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatalf("Continue with bound %d = %v", st.recordLimit(), err)
	}
}

// Deleting the oldest records is not a recovery: every epoch 1..Counter must lie
// in a record, so a store without its oldest records is torn and refused.
func TestAStoreWithoutItsOldestRecordsIsRefused(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-torn", nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 5)
	for i := uint64(1); i <= 2; i++ {
		if _, err := st.client.Delete(ctx, st.recKey(i)); err != nil {
			t.Fatal(err)
		}
	}
	s, err := st.ReadLineage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Gap(); err == nil {
		t.Fatal("Gap() = nil on a store whose records 1 and 2 were deleted")
	}
	if _, err := s.Adopt(2, 1, 0); err == nil {
		t.Fatal("Adopt accepted a store whose oldest records were deleted")
	}
}

// A leader must not continue a timeline whose superseding records were deleted:
// five continued records on timeline 2, records 1 and 2 gone, counter 5.
func TestContinueRefusesAStoreWithoutItsOldestRecords(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-torn-leader", nil)
	if _, err := st.ReadLineage(ctx); err != nil {
		t.Fatal(err)
	}
	fillStore(t, st, 5)
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatalf("Continue on an intact store = %v", err)
	}
	for i := uint64(1); i <= 2; i++ {
		if _, err := st.client.Delete(ctx, st.recKey(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Continue(ctx, Member{Name: "n2"}, 2, nil); !errors.Is(err, ErrBadRecord) {
		t.Fatalf("Continue on a store without records 1 and 2 = %v, want ErrBadRecord", err)
	}
}

// The adoption gap check holds by itself: the one record that names the parent
// at the switch point matches, but record 1 is missing, so only Gap refuses.
func TestAdoptRefusesAGapEvenWhenOneRecordMatches(t *testing.T) {
	b := mustTok(t, "b", 2)
	s := Snapshot{Counter: 2, Records: []Record{recBound(t, b, 2, 1, 100)}}
	if _, err := s.Adopt(1, 100, 0); !errors.Is(err, ErrAdoptionBlocked) || !strings.Contains(err.Error(), "missing or overlapped") {
		t.Fatalf("Adopt over a store without epoch 1 = %v, want a gap refusal", err)
	}
	whole := Snapshot{Counter: 2, Records: []Record{recPending(mustTok(t, "a", 1), 1, 1), recBound(t, b, 2, 1, 100)}}
	if got, err := whole.Adopt(1, 100, 0); err != nil || got != b {
		t.Fatalf("Adopt over the whole store = %v, %v", got, err)
	}
}

// The leadership transaction reads at most the bound it states, however many
// records the store holds, and refuses a larger store without writing anything.
func TestBecomeLeaderRefusesAStoreAboveTheRecordBound(t *testing.T) {
	const bound = 3
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, ep, "fu-bound", nil)
	st.maxRecords = bound
	if _, err := st.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	for i := 1; i <= bound+1; i++ {
		rec := Record{Kind: KindContinued, From: uint64(i), To: uint64(i), TLI: 2, Member: fmt.Sprintf("m%d", i)}
		if _, err := st.client.Put(ctx, st.recKey(uint64(i)), string(encodeJSON(rec))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.client.Put(ctx, st.counterKey(), fmt.Sprint(bound+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); !errors.Is(err, ErrLineageTooLarge) {
		t.Fatalf("Continue on %d records, bound %d = %v, want ErrLineageTooLarge", bound+1, bound, err)
	}
	st.maxRecords = 100 // ReadLineage is bounded too: read the evidence with a wider bound
	s, err := st.ReadLineage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s.Counter != bound+1 || len(s.Records) != bound+1 {
		t.Fatalf("the refused attempt wrote: counter %d, %d records", s.Counter, len(s.Records))
	}
	if _, ok, err := st.Leader(ctx); ok || (err != nil && !errors.Is(err, ErrNoLeader)) {
		t.Fatalf("the refused attempt left a leader key: %v %v", ok, err)
	}
	// A store AT the bound is read whole: the refusal is the bound's.
	st2 := newStore(t, ep, "fu-bound-ok", nil)
	st2.maxRecords = bound
	if _, err := st2.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	for i := 1; i <= bound; i++ {
		rec := Record{Kind: KindContinued, From: uint64(i), To: uint64(i), TLI: 2, Member: fmt.Sprintf("m%d", i)}
		if _, err := st2.client.Put(ctx, st2.recKey(uint64(i)), string(encodeJSON(rec))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st2.client.Put(ctx, st2.counterKey(), fmt.Sprint(bound)); err != nil {
		t.Fatal(err)
	}
	if _, err := st2.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatalf("Continue on exactly %d records = %v", bound, err)
	}
}
