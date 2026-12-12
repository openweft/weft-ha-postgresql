package dcs

import (
	"context"
	"errors"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
)

// I2: after a restarted process took the key over onto its own lease, the old
// process (still running out its lease) can neither Seed nor publish.
func TestOldProcessCannotSeedOrPublishAfterATakeover(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}

	setup := func(prefix string) (old, fresh *EtcdDCS) {
		old = newStore(t, ep, prefix, nil)
		if _, err := old.Continue(ctx, self, 2, nil); err != nil {
			t.Fatal(err)
		}
		fresh = newStore(t, ep, prefix, nil)
		if _, err := fresh.Continue(ctx, self, 2, nil); err != nil {
			t.Fatalf("takeover: %v", err)
		}
		return old, fresh
	}
	tok := mustTok(t, "n1", 2)

	// Control: the new process does both.
	_, fresh := setup("i2-control")
	if err := fresh.Seed(ctx, tok, 2, 1, 5); err != nil {
		t.Fatalf("the new process cannot seed: %v", err)
	}
	if err := fresh.PublishLineage(ctx, self); err != nil {
		t.Fatalf("the new process cannot publish: %v", err)
	}

	old, fresh := setup("i2-seed")
	mustIs(t, "a seed by the old process", old.Seed(ctx, tok, 2, 1, 5), ErrLineageConflict)
	s, err := fresh.ReadLineage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range s.Records {
		if r.Kind == KindBound {
			t.Errorf("the old process bound a record: %+v", s.Records)
		}
	}

	old, _ = setup("i2-publish")
	mustIs(t, "a publish by the old process", old.PublishLineage(ctx, self), ErrNotLeader)
}

// J1 / I1: Continue refuses, inside its transaction, a timeline the store says
// was left.
func TestContinueRefusesASupersededTimeline(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}

	st := newStore(t, ep, "sup-bound", nil)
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
	if _, err := st.Continue(ctx, self, 2, nil); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("Continue on the left timeline = %v, want ErrSuperseded", err)
	}
	if _, err := st.Continue(ctx, self, 3, &tok); err != nil {
		t.Fatalf("Continue on the current timeline: %v", err)
	}
}

func TestSnapshotSupersededAndLast(t *testing.T) {
	s := Snapshot{Counter: 4, Records: []Record{
		{Kind: KindBound, From: 1, To: 1, TLI: 2, Parent: 1},
		{Kind: KindContinued, From: 2, To: 2, TLI: 2, Member: "n1"},
		{Kind: KindBound, From: 3, To: 3, TLI: 3, Parent: 2},
		{Kind: KindCancelled, From: 4, To: 4},
	}}
	if _, ok := s.Superseded(2); !ok {
		t.Error("timeline 2 has a bound child: superseded")
	}
	if _, ok := s.Superseded(3); ok {
		t.Error("timeline 3 is the current one")
	}
	if r, ok := s.Last(); !ok || r.From != 3 {
		t.Errorf("Last = %+v %v, want the record at epoch 3 (a cancellation is skipped)", r, ok)
	}
	if _, ok := (Snapshot{}).Last(); ok {
		t.Error("Last of an empty store")
	}
	if _, ok := (Snapshot{Records: []Record{{Kind: KindContinued, From: 1, To: 1, TLI: 4}}}).Superseded(3); !ok {
		t.Error("a continuation of a later timeline supersedes")
	}
	if _, ok := (Snapshot{Records: []Record{{Kind: KindPending, From: 1, To: 1, Parent: 3}}}).Superseded(3); !ok {
		t.Error("a pending record leaving timeline 3 supersedes it")
	}
}

// G4: a continued record never vouches for a token: a losing candidate commits an
// epoch before it learns it lost.
func TestProvesIgnoresContinuedRecords(t *testing.T) {
	tok := mustTok(t, "n1", 5)
	s := Snapshot{Counter: 5, Records: []Record{{Kind: KindContinued, From: 1, To: 5, TLI: 3, Token: tok.String(), Member: "n1"}}}
	if proven, forks := s.Proves(3, tok); proven || forks {
		t.Errorf("a continued record proved/forked: %v %v", proven, forks)
	}
	b := Snapshot{Counter: 5, Records: []Record{{Kind: KindBound, From: 5, To: 5, TLI: 3, Token: tok.String()}}}
	if proven, forks := b.Proves(3, tok); !proven || forks {
		t.Errorf("a bound record: %v %v", proven, forks)
	}
	other := lineage.Token(mustTok(t, "n2", 5))
	if proven, forks := b.Proves(3, other); proven || !forks {
		t.Errorf("another token on a bound record: %v %v", proven, forks)
	}
}

// J3: only the member that wrote an untokened continuation takes it back.
func TestContinuedByNamesItsWriter(t *testing.T) {
	rec := func(member string) Snapshot {
		return Snapshot{Counter: 1, Records: []Record{{Kind: KindContinued, From: 1, To: 1, TLI: 3, Member: member}}}
	}
	if !rec("n1").ContinuedBy("n1", 3) {
		t.Error("the writer does not take its record back")
	}
	if rec("n2").ContinuedBy("n1", 3) {
		t.Error("another member's record was taken back")
	}
	if rec("").ContinuedBy("n1", 3) || rec("").ContinuedBy("", 3) {
		t.Error("a record that names nobody was taken back")
	}
	if rec("n1").ContinuedBy("n1", 4) {
		t.Error("another timeline was taken back")
	}
	tok := mustTok(t, "n1", 1)
	tokened := Snapshot{Counter: 1, Records: []Record{{Kind: KindContinued, From: 1, To: 1, TLI: 3, Token: tok.String(), Member: "n1"}}}
	if tokened.ContinuedBy("n1", 3) {
		t.Error("a tokened record is not an untokened continuation")
	}
	earlier := Snapshot{Counter: 2, Records: []Record{
		{Kind: KindContinued, From: 1, To: 1, TLI: 3, Member: "n1"},
		{Kind: KindBound, From: 2, To: 2, TLI: 3, Token: tok.String()},
	}}
	if earlier.ContinuedBy("n1", 3) {
		t.Error("only the LAST record counts")
	}
}

func TestRecordMemberOnlyOnContinued(t *testing.T) {
	ok := Record{Kind: KindBound, From: 1, To: 1, TLI: 2, Parent: 1, Switch: 100, Token: mustTok(t, "n1", 1).String()}
	if err := ok.validate(); err != nil {
		t.Fatalf("the control bound record is invalid: %v", err)
	}
	named := ok
	named.Member = "n1"
	if err := named.validate(); err == nil {
		t.Error("a bound record naming a member validated")
	}
	cont := Record{Kind: KindContinued, From: 1, To: 1, TLI: 2, Member: "n1"}
	if err := cont.validate(); err != nil {
		t.Errorf("a continued record naming its writer is invalid: %v", err)
	}
}
