package dcs

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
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
