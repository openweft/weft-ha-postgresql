package dcs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/fuzzcorpus"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
)

func mustTok(t *testing.T, m string, e uint64) lineage.Token {
	t.Helper()
	k, err := lineage.NewToken(m, e)
	if err != nil {
		t.Fatalf("NewToken: %v", err)
	}
	return k
}

func recBound(t *testing.T, tok lineage.Token, tli, parent uint32, sw uint64) Record {
	t.Helper()
	return Record{Kind: KindBound, From: tok.Epoch, To: tok.Epoch, Token: tok.String(), TLI: tli, Parent: parent, Switch: sw}
}

func recPending(tok lineage.Token, parent uint32, p uint64) Record {
	return Record{Kind: KindPending, From: tok.Epoch, To: tok.Epoch, Token: tok.String(), Parent: parent, P: p}
}

func TestDecodeRecordRefusals(t *testing.T) {
	good := mustTok(t, "a", 1).String()
	for name, in := range map[string]string{
		"empty":            ``,
		"unknown field":    `{"kind":"pending","from":1,"to":1,"token":"` + good + `","parent":1,"x":1}`,
		"unknown kind":     `{"kind":"weird","from":1,"to":1}`,
		"trailing":         `{"kind":"continued","from":1,"to":1,"tli":2} {}`,
		"zero from":        `{"kind":"continued","from":0,"to":1,"tli":2}`,
		"to before from":   `{"kind":"continued","from":3,"to":2,"tli":2}`,
		"pending range":    `{"kind":"pending","from":1,"to":2,"token":"` + good + `","parent":1}`,
		"wrong epoch":      `{"kind":"pending","from":2,"to":2,"token":"` + good + `","parent":1}`,
		"bad token":        `{"kind":"pending","from":1,"to":1,"token":"zz","parent":1}`,
		"no parent":        `{"kind":"pending","from":1,"to":1,"token":"` + good + `"}`,
		"bound not above":  `{"kind":"bound","from":1,"to":1,"token":"` + good + `","tli":2,"parent":2,"switch":5}`,
		"bound no switch":  `{"kind":"bound","from":1,"to":1,"token":"` + good + `","tli":3,"parent":2}`,
		"continued parent": `{"kind":"continued","from":1,"to":1,"tli":2,"parent":1}`,
		"continued no tli": `{"kind":"continued","from":1,"to":1}`,
		"future token":     `{"kind":"continued","from":1,"to":1,"tli":2,"token":"` + mustTok(t, "a", 9).String() + `"}`,
		"too big":          strings.Repeat(" ", MaxRecordBytes+1),
	} {
		if _, err := DecodeRecord([]byte(in)); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: DecodeRecord = %v, want ErrBadRecord", name, err)
		}
	}
}

func TestSnapshotGap(t *testing.T) {
	a, b := mustTok(t, "a", 1), mustTok(t, "b", 2)
	cont := func(from, to uint64) Record { return Record{Kind: KindContinued, From: from, To: to, TLI: 2} }
	ok := Snapshot{Counter: 2, Records: []Record{recPending(a, 1, 1), recPending(b, 1, 1)}}
	if err := ok.Gap(); err != nil {
		t.Errorf("dense epochs: %v", err)
	}
	for name, s := range map[string]Snapshot{
		"missing first": {Counter: 2, Records: []Record{recPending(b, 1, 1)}},
		"missing last":  {Counter: 2, Records: []Record{recPending(a, 1, 1)}},
		"hole":          {Counter: 4, Records: []Record{cont(1, 1), cont(3, 4)}},
		"overlap":       {Counter: 3, Records: []Record{cont(1, 2), cont(2, 3)}},
		"above counter": {Counter: 1, Records: []Record{cont(1, 2)}},
		"counter ahead": {Counter: 5, Records: []Record{cont(1, 2)}},
	} {
		if err := s.Gap(); err == nil {
			t.Errorf("%s: Gap accepted a broken store", name)
		}
	}
}

func TestAdoptMatrix(t *testing.T) {
	a, b, c := mustTok(t, "a", 1), mustTok(t, "b", 2), mustTok(t, "c", 3)
	base := Snapshot{Counter: 3, Records: []Record{recBound(t, a, 2, 1, 100), recPending(b, 2, 500), {Kind: KindCancelled, From: 3, To: 3, Token: c.String(), Parent: 2}}}

	// A bound record matches by its switch point.
	if got, err := base.Adopt(1, 100, 3); err != nil || got != a {
		t.Fatalf("bound match: %v %v", got, err)
	}
	// A pending record matches while l <= P (outcome (a)).
	if got, err := base.Adopt(2, 500, 3); err != nil || got != b {
		t.Fatalf("pending match at P: %v %v", got, err)
	}
	if got, err := base.Adopt(2, 400, 3); err != nil || got != b {
		t.Fatalf("pending match below P: %v %v", got, err)
	}
	blocked := func(name string, s Snapshot, t0 uint32, l, maxE uint64) {
		t.Helper()
		if _, err := s.Adopt(t0, l, maxE); !errors.Is(err, ErrAdoptionBlocked) {
			t.Errorf("%s: Adopt = %v, want ErrAdoptionBlocked", name, err)
		}
	}
	blocked("beyond P", base, 2, 501, 3)
	blocked("wrong switch", base, 1, 99, 3)
	blocked("no record for the parent", base, 7, 1, 3)
	blocked("a cancelled record never matches", Snapshot{Counter: 3, Records: base.Records[:2]}, 2, 500, 4)
	blocked("rollback seen by a member", base, 1, 100, 4)
	off := base
	off.AdoptionOff = true
	blocked("adoption-off marker", off, 1, 100, 3)
	blocked("gap", Snapshot{Counter: 3, Records: base.Records[:2]}, 1, 100, 3)
	two := Snapshot{Counter: 2, Records: []Record{recBound(t, a, 2, 1, 100), recBound(t, b, 3, 1, 100)}}
	blocked("two matches", two, 1, 100, 2)
}

func FuzzDecodeRecord(f *testing.F) {
	fuzzcorpus.Require(f, "")
	k, _ := lineage.NewToken("a", 1)
	for _, r := range []Record{
		{Kind: KindPending, From: 1, To: 1, Token: k.String(), Parent: 1, P: 9},
		{Kind: KindBound, From: 1, To: 1, Token: k.String(), TLI: 2, Parent: 1, Switch: 9},
		{Kind: KindContinued, From: 1, To: 4, TLI: 3},
	} {
		b, _ := json.Marshal(r)
		f.Add(b)
	}
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		r, err := DecodeRecord(in)
		if err != nil {
			if !errors.Is(err, ErrBadRecord) {
				t.Fatalf("foreign error: %v", err)
			}
			return
		}
		if err := r.validate(); err != nil {
			t.Fatalf("accepted record does not validate: %v", err)
		}
	})
}

func TestEtcdDCS_PromotionBindsOnTheStore(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := NewEtcdDCS([]string{endpoint}, "lin-bind", 5, quietLog())
	t.Cleanup(func() { _ = st.Close() })

	tok, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 1, 0x500)
	if err != nil {
		t.Fatalf("BeginPromotion: %v", err)
	}
	if tok.Member != "n1" || tok.Epoch != 1 {
		t.Fatalf("token %v, want n1 epoch 1", tok)
	}
	if got, has, err := st.Leader(ctx); err != nil || !has || got.Name != "n1" {
		t.Fatalf("Leader after phase 1: %+v %v %v", got, has, err)
	}
	// The election is usable: a leader-guarded write works.
	if err := st.WriteSync(ctx, SyncState{Leader: "n1"}, 0); err != nil {
		t.Fatalf("WriteSync after phase 1: %v", err)
	}
	s, err := st.ReadLineage(ctx)
	if err != nil || s.Counter != 1 || len(s.Records) != 1 || s.Records[0].Kind != KindPending {
		t.Fatalf("after phase 1: %+v %v", s, err)
	}
	if got, err := s.Adopt(1, 0x400, 1); err != nil || got != tok {
		t.Fatalf("a pending record adopts below P: %v %v", got, err)
	}

	if err := st.BindPromotion(ctx, tok, 2, 1, 0x480); err != nil {
		t.Fatalf("BindPromotion: %v", err)
	}
	if err := st.BindPromotion(ctx, tok, 2, 1, 0x480); err != nil {
		t.Errorf("a second identical bind must be idempotent: %v", err)
	}
	if err := st.BindPromotion(ctx, tok, 2, 1, 0x481); !errors.Is(err, ErrLineageConflict) {
		t.Errorf("a different bind of a bound record = %v, want ErrLineageConflict", err)
	}
	if err := st.CancelPromotion(ctx, tok); !errors.Is(err, ErrLineageConflict) {
		t.Errorf("cancelling a bound record = %v, want ErrLineageConflict", err)
	}
	s, _ = st.ReadLineage(ctx)
	if s.Records[0].Kind != KindBound || s.Records[0].Switch != 0x480 {
		t.Fatalf("bound record: %+v", s.Records[0])
	}
	if _, err := s.Adopt(1, 0x400, 1); !errors.Is(err, ErrAdoptionBlocked) {
		t.Errorf("a bound record no longer adopts below its switch point: %v", err)
	}
	if got, err := s.Adopt(1, 0x480, 1); err != nil || got != tok {
		t.Errorf("adopt at the switch point: %v %v", got, err)
	}
}

func TestEtcdDCS_LostElectionCancelsItsRecord(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	first := NewEtcdDCS([]string{endpoint}, "lin-lost", 5, quietLog())
	second := NewEtcdDCS([]string{endpoint}, "lin-lost", 5, quietLog())
	t.Cleanup(func() { _ = first.Close(); _ = second.Close() })

	if _, err := first.BeginPromotion(ctx, Member{Name: "n1"}, 1, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10); !errors.Is(err, ErrNotWon) {
		t.Fatalf("second promotion = %v, want ErrNotWon", err)
	}
	if got, _, _ := second.Leader(ctx); got.Name != "n1" {
		t.Errorf("leader after the lost election: %+v", got)
	}
	if err := second.WriteSync(ctx, SyncState{Leader: "n2"}, 0); !errors.Is(err, ErrNotLeader) {
		t.Errorf("the loser must not hold leadership: %v", err)
	}
	s, err := second.ReadLineage(ctx)
	if err != nil || s.Counter != 2 || len(s.Records) != 2 {
		t.Fatalf("store: %+v %v", s, err)
	}
	if s.Records[0].Kind != KindPending || s.Records[1].Kind != KindCancelled {
		t.Fatalf("kinds: %s, %s; want pending, cancelled", s.Records[0].Kind, s.Records[1].Kind)
	}
	if err := s.Gap(); err != nil {
		t.Errorf("the epochs stay dense: %v", err)
	}
}

// The election a leadership transaction resumes ranges over "leader/", not
// "leader": a key under the sibling "leaderX", older than the leader's, is not
// taken for the leader. Without the "/" ResumeElection appends nothing, and
// Leader() returns the sibling.
func TestEtcdDCS_ResumedElectionIgnoresASiblingPrefix(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := newStore(t, endpoint, "lin-sibling", nil)
	if _, err := st.ReadLineage(ctx); err != nil { // connects
		t.Fatal(err)
	}
	if _, err := st.client.Put(ctx, st.electionPrefix()+"X/0", string(encodeJSON(Member{Name: "sibling"}))); err != nil {
		t.Fatal(err)
	}
	self := Member{Name: "n1"}
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatalf("Continue: %v", err)
	}
	got, has, err := st.Leader(ctx)
	if err != nil || !has {
		t.Fatalf("Leader after Continue = %+v, %v, %v", got, has, err)
	}
	if got.Name != self.Name {
		t.Fatalf("Leader after Continue = %q, want %q: the resumed election ranges over a sibling prefix", got.Name, self.Name)
	}
}

func TestEtcdDCS_ContinueExtendsThenSeedSplits(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := NewEtcdDCS([]string{endpoint}, "lin-cont", 5, quietLog())
	t.Cleanup(func() { _ = st.Close() })

	self := Member{Name: "n1"}
	if e, err := st.Continue(ctx, self, 2, nil); err != nil || e != 1 {
		t.Fatalf("first continuation: epoch %d, %v", e, err)
	}
	// Re-campaigning on the same (T, no token) adds no record, only the range.
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	s, _ := st.ReadLineage(ctx)
	if s.Counter != 2 || len(s.Records) != 1 || s.Records[0].From != 1 || s.Records[0].To != 2 {
		t.Fatalf("after two continuations: %+v", s)
	}
	// A continuation on another timeline starts a new record.
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, self, 3, nil); err != nil {
		t.Fatal(err)
	}
	if s, _ = st.ReadLineage(ctx); len(s.Records) != 2 || s.Gap() != nil {
		t.Fatalf("after a change of timeline: %+v", s)
	}

	// The seed turns the leader's own untokened record into a bound one, splitting.
	tok := mustTok(t, "n1", 3)
	if err := st.Seed(ctx, tok, 3, 2, 0x900); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	s, _ = st.ReadLineage(ctx)
	if s.Gap() != nil || len(s.Records) != 2 || s.Records[1].Kind != KindBound || s.Records[1].Token != tok.String() {
		t.Fatalf("after the seed: %+v", s)
	}
	if err := st.Seed(ctx, tok, 3, 2, 0x900); !errors.Is(err, ErrLineageConflict) {
		t.Errorf("a second seed = %v, want ErrLineageConflict", err)
	}

	never := NewEtcdDCS([]string{endpoint}, "lin-cont", 5, quietLog())
	t.Cleanup(func() { _ = never.Close() })
	if err := never.Seed(ctx, tok, 3, 2, 0x900); !errors.Is(err, ErrNotLeader) {
		t.Errorf("a non-leader seed = %v, want ErrNotLeader", err)
	}
}

func TestEtcdDCS_AdoptionOffMarkerAndSeed(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := NewEtcdDCS([]string{endpoint}, "lin-off", 5, quietLog())
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.SetAdoptionOff(ctx, "restored from a backup"); err != nil {
		t.Fatal(err)
	}
	s, _ := st.ReadLineage(ctx)
	if !s.AdoptionOff {
		t.Fatal("the marker was not read back")
	}
	if _, err := s.Adopt(1, 1, 1); !errors.Is(err, ErrAdoptionBlocked) {
		t.Errorf("Adopt with the marker = %v", err)
	}
	if err := st.Seed(ctx, mustTok(t, "n1", 1), 2, 1, 0x10); err != nil {
		t.Fatal(err)
	}
	if s, _ = st.ReadLineage(ctx); s.AdoptionOff {
		t.Errorf("the seed must clear the marker")
	}
}

func TestEtcdDCS_PublishLineageIsLeaderGuarded(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := NewEtcdDCS([]string{endpoint}, "lin-pub", 5, quietLog())
	t.Cleanup(func() { _ = st.Close() })
	never := NewEtcdDCS([]string{endpoint}, "lin-pub", 5, quietLog())
	t.Cleanup(func() { _ = never.Close() })

	if err := never.PublishLineage(ctx, Member{Name: "x", Lineage: "l"}); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a non-leader publish = %v, want ErrNotLeader", err)
	}
	if _, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := st.PublishLineage(ctx, Member{Name: "n1", Lineage: "weft-lineage 1\n"}); err != nil {
		t.Fatal(err)
	}
	got, has, err := never.Leader(ctx)
	if err != nil || !has || got.Lineage != "weft-lineage 1\n" {
		t.Fatalf("leader key after publish: %+v %v %v", got, has, err)
	}
	// The key stays on its lease: closing the session drops it.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, has, _ := never.Leader(ctx); has {
		t.Errorf("the republished leader key outlived its lease")
	}
}
