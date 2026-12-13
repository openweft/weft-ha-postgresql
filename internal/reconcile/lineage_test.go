package reconcile

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// lineageFake is the lineage half of fakePG. Unless strict is set, Lineage
// answers a list that covers every timeline up to the node's own, so the tests
// that are not about lineage tokens are not refused by them.
type lineageFake struct {
	strict    bool // Lineage answers exactly list
	list      lineage.List
	listErr   error
	pendErr   error
	bindErr   error
	wait      bool // BindLineage answers Wait
	cancel    bool // BindLineage answers Cancelled
	holes     []postgres.Hole
	cur       curSwitch
	recorded  int
	committed int
	adoptErr  error

	failNth   int   // the nth Lineage call (1-based) fails with nthErr and still returns its list
	nthErr    error // the error of that call
	calls     int   // Lineage calls so far
	holesErr  error // Holes fails with it and still returns holes
	curErr    error // CurrentSwitch fails with it and still returns cur
	commitErr error // CommitLineage fails with it
}

type curSwitch struct {
	t, parent uint32
	sw        uint64
}

func (f *fakePG) Lineage(ctx context.Context) (lineage.List, error) {
	f.ln.calls++
	if f.ln.failNth != 0 && f.ln.calls == f.ln.failNth {
		out, _ := f.lineageList(ctx)
		return out, f.ln.nthErr
	}
	return f.lineageList(ctx)
}

func (f *fakePG) lineageList(ctx context.Context) (lineage.List, error) {
	if f.ln.listErr != nil {
		return nil, f.ln.listErr
	}
	if f.ln.strict {
		return f.ln.list, nil
	}
	top, _ := f.Timeline(ctx)
	for _, e := range f.ln.list {
		if !e.Pending && e.TLI > top {
			top = e.TLI
		}
	}
	var out lineage.List
	for t := uint32(2); t <= top; t++ {
		tok, ok := f.ln.list.Get(t)
		if !ok {
			tok, _ = lineage.NewToken("synth", 1)
		}
		out = append(out, lineage.Entry{TLI: t, Token: tok})
	}
	if pe, ok := f.ln.list.Pending(); ok {
		out = append(out, pe)
	}
	return out, nil
}

func (f *fakePG) RecordPending(ctx context.Context, tok lineage.Token, parent uint32, p uint64) error {
	f.ln.recorded++
	if f.ln.pendErr != nil {
		return f.ln.pendErr
	}
	l, err := f.ln.list.WithPending(tok, parent, p)
	if err != nil {
		return err
	}
	f.ln.list = l
	return nil
}

func (f *fakePG) BindLineage(ctx context.Context) (postgres.BindResult, error) {
	if f.ln.bindErr != nil {
		return postgres.BindResult{}, f.ln.bindErr
	}
	pe, ok := f.ln.list.Pending()
	if !ok {
		return postgres.BindResult{Kind: postgres.BindNone}, nil
	}
	switch {
	case f.ln.wait:
		return postgres.BindResult{Kind: postgres.BindWait}, nil
	case f.ln.cancel:
		return postgres.BindResult{Kind: postgres.BindCancelled, Token: pe.Token}, nil
	}
	return postgres.BindResult{Kind: postgres.BindBound, Token: pe.Token, TLI: pe.Parent + 1, Parent: pe.Parent, Switch: pe.P}, nil
}

func (f *fakePG) CommitLineage(ctx context.Context, res postgres.BindResult) error {
	f.ln.committed++
	var err error
	switch res.Kind {
	case postgres.BindBound:
		f.ln.list, err = f.ln.list.Bind(res.TLI)
	case postgres.BindCancelled:
		f.ln.list = f.ln.list.Cancel()
		f.ln.cancel = false // one cancelled promotion, not every later one
	}
	if f.ln.commitErr != nil {
		return f.ln.commitErr
	}
	return err
}

func (f *fakePG) Holes(ctx context.Context) ([]postgres.Hole, error) {
	return f.ln.holes, f.ln.holesErr
}

func (f *fakePG) CurrentSwitch(ctx context.Context) (t, parent uint32, sw uint64, err error) {
	return f.ln.cur.t, f.ln.cur.parent, f.ln.cur.sw, f.ln.curErr
}

func (f *fakePG) AdoptToken(ctx context.Context, t uint32, tok lineage.Token) error {
	if f.ln.adoptErr != nil {
		return f.ln.adoptErr
	}
	l, err := f.ln.list.WithBound(t, tok)
	if err != nil {
		return err
	}
	f.ln.list = l
	return nil
}

func (f *fakePG) AdoptLineage(ctx context.Context, leader lineage.List) (lineage.List, error) {
	l, err := f.ln.list.Adopt(leader)
	if err == nil {
		f.ln.list = l
	}
	return l, err
}

// lineageDCSFake is the lineage half of fakeDCS.
type lineageDCSFake struct {
	notWon      bool
	beginErr    error
	begun       int
	bound       []lineage.Entry
	cancelled   int
	bindErr     error
	continues   int
	continueTok *lineage.Token
	seeded      []lineage.Entry
	published   int
	snap        dcs.Snapshot

	cancelErr   error // CancelPromotion fails with it
	readErr     error // ReadLineage fails with it
	continueErr error // Continue fails with it
	seedErr     error // Seed fails with it
}

func (f *fakeDCS) BeginPromotion(ctx context.Context, self dcs.Member, parent uint32, p uint64) (lineage.Token, error) {
	if f.ld.notWon {
		return lineage.Token{}, dcs.ErrNotWon
	}
	if f.ld.beginErr != nil {
		return lineage.Token{}, f.ld.beginErr
	}
	f.ld.begun++
	f.campaigned++
	f.leader = self
	f.hasLeader = true
	return lineage.NewToken("node1", uint64(f.ld.begun))
}

func (f *fakeDCS) BindPromotion(ctx context.Context, tok lineage.Token, t, parent uint32, sw uint64) error {
	if f.ld.bindErr != nil {
		return f.ld.bindErr
	}
	f.ld.bound = append(f.ld.bound, lineage.Entry{TLI: t, Parent: parent, P: sw, Token: tok})
	return nil
}

func (f *fakeDCS) CancelPromotion(ctx context.Context, tok lineage.Token) error {
	f.ld.cancelled++
	return f.ld.cancelErr
}

func (f *fakeDCS) Continue(ctx context.Context, self dcs.Member, t uint32, tok *lineage.Token) (uint64, error) {
	f.ld.continues++
	f.ld.continueTok = tok
	if f.ld.continueErr != nil {
		return 7, f.ld.continueErr
	}
	// The election: the first to ask leads, a later one is not the oldest key.
	if f.hasLeader && f.leader.Name != self.Name {
		return 0, dcs.ErrNotWon
	}
	f.leader, f.hasLeader = self, true
	return 7, nil
}

func (f *fakeDCS) Seed(ctx context.Context, tok lineage.Token, t, parent uint32, sw uint64) error {
	if f.ld.seedErr != nil {
		return f.ld.seedErr
	}
	f.ld.seeded = append(f.ld.seeded, lineage.Entry{TLI: t, Parent: parent, P: sw, Token: tok})
	return nil
}

func (f *fakeDCS) SetAdoptionOff(ctx context.Context, reason string) error { return nil }

func (f *fakeDCS) PublishLineage(ctx context.Context, self dcs.Member) error {
	f.ld.published++
	return nil
}

func (f *fakeDCS) ReadLineage(ctx context.Context) (dcs.Snapshot, error) {
	return f.ld.snap, f.ld.readErr
}

func tokFor(t *testing.T, member string, epoch uint64) lineage.Token {
	t.Helper()
	tok, err := lineage.NewToken(member, epoch)
	if err != nil {
		t.Fatalf("NewToken: %v", err)
	}
	return tok
}

func marshalList(t *testing.T, l lineage.List) string {
	t.Helper()
	b, err := l.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return string(b)
}

func newLineageR(pg *fakePG, store *fakeDCS, self string) *Reconciler {
	r := New(pg, store, &fakeFencer{}, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: self} })
	return r
}

func TestLineage_PromotionBindsTheTokenInStoreAndNode(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if !pg.promoted {
		t.Fatal("did not promote")
	}
	if len(store.ld.bound) != 1 || store.ld.bound[0].TLI != 2 {
		t.Errorf("store bound = %+v, want one record on timeline 2", store.ld.bound)
	}
	if _, ok := pg.ln.list.Pending(); ok {
		t.Error("a pending entry remains after the bind")
	}
	if _, ok := pg.ln.list.Get(2); !ok {
		t.Errorf("node list = %+v does not hold timeline 2", pg.ln.list)
	}
}

func TestLineage_NotWonDoesNotPromote(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}, ld: lineageDCSFake{notWon: true}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.promoted {
		t.Error("promoted without winning the leadership")
	}
	if pg.ln.recorded != 0 {
		t.Error("recorded a pending entry without winning")
	}
}

func TestLineage_RecordPendingFailureCancelsAndDoesNotPromote(t *testing.T) {
	boom := errors.New("disk full")
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{pendErr: boom}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	err := newLineageR(pg, store, "node1").step(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("step err = %v, want the record failure", err)
	}
	if pg.promoted {
		t.Error("promoted although the pending entry was not durable")
	}
	if store.ld.cancelled != 1 {
		t.Errorf("cancelled = %d, want 1", store.ld.cancelled)
	}
	if store.resigned != 1 {
		t.Errorf("resigned = %d, want 1", store.resigned)
	}
}

func TestLineage_PendingEntryBlocksCampaign(t *testing.T) {
	tok := tokFor(t, "node1", 3)
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{
		strict: true, wait: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tok}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	// The waiting node does nothing at all: no campaign, no announcement.
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step = %v, want the quiet wait", err)
	}
	if store.announced != 0 {
		t.Errorf("announced %d times with an unresolved pending entry", store.announced)
	}
	if pg.promoted || store.campaigned != 0 {
		t.Errorf("campaigned (%d) or promoted (%v) with a pending entry", store.campaigned, pg.promoted)
	}
}

func TestLineage_UncertainOutcomeBlocksAnnounceAndCampaign(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{bindErr: postgres.ErrLineageUncertain}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	err := newLineageR(pg, store, "node1").step(context.Background())
	if !errors.Is(err, postgres.ErrLineageUncertain) {
		t.Fatalf("step err = %v, want ErrLineageUncertain", err)
	}
	if store.announced != 0 {
		t.Errorf("announced %d times while the outcome is uncertain", store.announced)
	}
	if store.campaigned != 0 || pg.promoted {
		t.Error("campaigned or promoted while the outcome is uncertain")
	}
}

func TestLineage_CancelledPromotionCancelsInStoreAndResigns(t *testing.T) {
	tok := tokFor(t, "node1", 3)
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{
		strict: true, cancel: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tok}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	_ = newLineageR(pg, store, "node1").step(context.Background())
	if store.ld.cancelled != 1 {
		t.Errorf("store cancelled = %d, want 1", store.ld.cancelled)
	}
	if store.resigned != 1 {
		t.Errorf("resigned = %d, want 1", store.resigned)
	}
	if _, ok := pg.ln.list.Pending(); ok {
		t.Error("the pending entry survives the cancel")
	}
}

func TestLineage_StoreFailureKeepsThePendingEntryForTheNextTick(t *testing.T) {
	tok := tokFor(t, "node1", 3)
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{
		strict: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tok}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}, ld: lineageDCSFake{bindErr: errors.New("etcd down")}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err == nil {
		t.Fatal("step returned nil although the store refused the bind")
	}
	if _, ok := pg.ln.list.Pending(); !ok {
		t.Error("the node resolved the entry before the store accepted it")
	}
	if pg.ln.committed != 0 {
		t.Errorf("committed = %d, want 0", pg.ln.committed)
	}
}

func TestLineage_ForkAmongMembersRefusesCampaign(t *testing.T) {
	mine := lineage.List{{TLI: 2, Token: tokFor(t, "a", 1)}}
	theirs := lineage.List{{TLI: 2, Token: tokFor(t, "b", 1)}}
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, timeline: 2, ln: lineageFake{strict: true, list: mine}}
	store := &fakeDCS{members: []dcs.Member{
		{Name: "node1", LSN: 100},
		{Name: "node2", LSN: 50, Lineage: marshalList(t, theirs)},
	}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err == nil {
		t.Fatal("step returned nil with a forked list")
	}
	if pg.promoted || store.campaigned != 0 {
		t.Error("promoted or campaigned with a forked list")
	}
}

func TestLineage_UnprovenTimelineRefusesCampaign(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, timeline: 3, ln: lineageFake{
		strict: true, holes: []postgres.Hole{{TLI: 3, Parent: 2, Switch: 500}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err == nil {
		t.Fatal("step returned nil with an unproven timeline")
	}
	if pg.promoted || store.campaigned != 0 {
		t.Error("promoted or campaigned with an unproven timeline")
	}
}

func TestLineage_DamagedListRefusesCampaign(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{listErr: lineage.ErrDamaged}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err == nil {
		t.Fatal("step returned nil with a damaged list")
	}
	if pg.promoted || store.campaigned != 0 {
		t.Error("promoted or campaigned with a damaged list")
	}
}

func TestLineage_FollowerForkRefusesTheStreamWithoutDemoting(t *testing.T) {
	mine := lineage.List{{TLI: 2, Token: tokFor(t, "a", 1)}}
	theirs := lineage.List{{TLI: 2, Token: tokFor(t, "b", 1)}}
	pg := &fakePG{role: postgres.RoleReplica, timeline: 2, ln: lineageFake{strict: true, list: mine}}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1", ConnURI: "postgres://node1/db", Lineage: marshalList(t, theirs)},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
	}
	if err := newLineageR(pg, store, "node2").step(context.Background()); err == nil {
		t.Fatal("step returned nil with a forked leader")
	}
	if pg.demotedTo != "" {
		t.Errorf("pointed the standby at %q although the lineage forks", pg.demotedTo)
	}
	if pg.stopCalls != 1 {
		t.Errorf("StopStreaming calls = %d, want 1 (a fork must stop the walreceiver)", pg.stopCalls)
	}
}

func TestLineage_ForkStopStreamingFailureIsReported(t *testing.T) {
	mine := lineage.List{{TLI: 2, Token: tokFor(t, "a", 1)}}
	theirs := lineage.List{{TLI: 2, Token: tokFor(t, "b", 1)}}
	pg := &fakePG{role: postgres.RoleReplica, timeline: 2, stopErr: errors.New("reload denied"),
		ln: lineageFake{strict: true, list: mine}}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1", ConnURI: "postgres://node1/db", Lineage: marshalList(t, theirs)},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
	}
	err := newLineageR(pg, store, "node2").step(context.Background())
	if err == nil || !strings.Contains(err.Error(), "reload denied") || !strings.Contains(err.Error(), "lineage fork") {
		t.Fatalf("step = %v, want the fork refusal carrying the StopStreaming failure", err)
	}
}

func TestLineage_AgreeingListsDoNotStopStreaming(t *testing.T) {
	tok := tokFor(t, "a", 1)
	l := lineage.List{{TLI: 2, Token: tok}}
	pg := &fakePG{role: postgres.RoleReplica, timeline: 2, ln: lineageFake{strict: true, list: l}}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1", ConnURI: "postgres://node1/db", Lineage: marshalList(t, l)},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
	}
	if err := newLineageR(pg, store, "node2").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.stopCalls != 0 {
		t.Errorf("StopStreaming calls = %d, want 0 when the lists agree", pg.stopCalls)
	}
}

func TestLineage_FollowerAdoptsTheLeadersTokenForItsHole(t *testing.T) {
	tok := tokFor(t, "node1", 4)
	lead := lineage.List{{TLI: 3, Token: tok}}
	pg := &fakePG{role: postgres.RoleReplica, timeline: 3, ln: lineageFake{
		strict: true, holes: []postgres.Hole{{TLI: 3, Parent: 2, Switch: 500}},
	}}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1", ConnURI: "postgres://node1/db", Lineage: marshalList(t, lead)},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
	}
	r := newLineageR(pg, store, "node2")
	r.prevLeader, r.prevTLI = "node1", 2 // followed node1 across the switch
	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if got, ok := pg.ln.list.Get(3); !ok || got != tok {
		t.Errorf("node token for 3 = %v (%v), want %v", got, ok, tok)
	}
}

func TestLineage_LeaderSeedsWhenEverySyncMemberStreams(t *testing.T) {
	pg := &fakePG{role: postgres.RolePrimary, timeline: 3, ln: lineageFake{strict: true}}
	pg.ln.cur.t, pg.ln.cur.parent, pg.ln.cur.sw = 3, 2, 500
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1"},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
		sync:      &dcs.SyncState{Members: []string{"node1", "node2"}, Timeline: 3, Leader: "node1"},
	}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.continues != 1 || len(store.ld.seeded) != 1 {
		t.Fatalf("continues = %d, seeded = %d, want 1 and 1", store.ld.continues, len(store.ld.seeded))
	}
	if _, ok := pg.ln.list.Get(3); !ok {
		t.Error("the seeded token was not adopted by the node")
	}
}

func TestLineage_LeaderDoesNotSeedWhileASyncMemberIsNotStreaming(t *testing.T) {
	pg := &fakePG{role: postgres.RolePrimary, timeline: 3, notStreaming: []string{"node2"}, ln: lineageFake{strict: true}}
	pg.ln.cur.t, pg.ln.cur.parent, pg.ln.cur.sw = 3, 2, 500
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1"},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}, {Name: "node2"}},
		sync:      &dcs.SyncState{Members: []string{"node1", "node2"}, Timeline: 3},
	}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
		t.Errorf("continues = %d, seeded = %d, want 0 and 0", store.ld.continues, len(store.ld.seeded))
	}
}

func TestLineage_LeaderPublishesAChangedList(t *testing.T) {
	l := lineage.List{{TLI: 2, Token: tokFor(t, "node1", 2)}}
	pg := &fakePG{role: postgres.RolePrimary, timeline: 2, ln: lineageFake{strict: true, list: l}}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "node1"},
		hasLeader: true,
		members:   []dcs.Member{{Name: "node1"}},
	}
	if err := newLineageR(pg, store, "node1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.published != 1 {
		t.Errorf("published = %d, want 1", store.ld.published)
	}
}
