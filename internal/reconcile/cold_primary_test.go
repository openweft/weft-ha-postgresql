package reconcile

// A primary that finds no leader key (the lease expired before the restart) on a
// timeline above 1: it campaigns through the seeded leadership transaction when
// the store cannot contradict its lineage, and refuses when it can.

import (
	"context"
	"errors"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

func coldPrimary(t *testing.T, list lineage.List) (*fakePG, *fakeDCS) {
	t.Helper()
	pg := &fakePG{role: postgres.RolePrimary, timeline: 3, ln: lineageFake{strict: true, list: list}}
	pg.ln.cur = curSwitch{t: 3, parent: 2, sw: 500}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "n1"}, {Name: "n2"}, {Name: "n3"}},
		sync:    &dcs.SyncState{Members: []string{"n1", "n2", "n3"}, Timeline: 3, Leader: "n1"},
	}
	return pg, store
}

// Three nodes on timeline 3, an empty lineage store, no leader key: exactly one
// node, the primary, becomes leader through the seed; the standbys do not
// campaign, whatever order the ticks come in.
func TestColdStart_ThreeNodesEmptyStoreExactlyOneLeads(t *testing.T) {
	ctx := context.Background()
	pg1, store := coldPrimary(t, nil)
	r1 := newLineageR(pg1, store, "n1")
	var standbys []*fakePG
	for _, n := range []string{"n2", "n3"} {
		pg := &fakePG{role: postgres.RoleReplica, timeline: 3, lsn: 100, ln: lineageFake{strict: true}}
		standbys = append(standbys, pg)
		// A standby ticking before the leader exists must not take the key.
		_ = newLineageR(pg, store, n).step(ctx)
	}
	if store.ld.continues != 0 || store.campaigned != 0 || store.ld.begun != 0 {
		t.Fatalf("a standby took the leadership first: continues %d, campaigned %d, begun %d", store.ld.continues, store.campaigned, store.ld.begun)
	}
	if err := r1.step(ctx); err != nil {
		t.Fatalf("primary step: %v", err)
	}
	if !store.hasLeader || store.leader.Name != "n1" {
		t.Fatalf("leader = %q (%v), want n1", store.leader.Name, store.hasLeader)
	}
	if store.ld.continues != 1 || len(store.ld.seeded) != 1 {
		t.Fatalf("continues %d, seeded %d, want 1 and 1", store.ld.continues, len(store.ld.seeded))
	}
	for i, n := range []string{"n2", "n3"} {
		_ = newLineageR(standbys[i], store, n).step(ctx)
		if standbys[i].promoted {
			t.Errorf("%s promoted behind a leader", n)
		}
	}
	if store.ld.continues != 1 || store.ld.begun != 0 || store.leader.Name != "n1" {
		t.Errorf("after the standbys ticked: continues %d, begun %d, leader %s", store.ld.continues, store.ld.begun, store.leader.Name)
	}
	// A second primary on the same timeline loses the election.
	pg2, _ := coldPrimary(t, nil)
	if err := newLineageR(pg2, store, "n2").step(ctx); err != nil {
		t.Fatalf("second primary: %v", err)
	}
	if store.leader.Name != "n1" {
		t.Errorf("leader = %s after a second primary: the first leader was displaced", store.leader.Name)
	}
}

// Its own token is bound and the store vouches for it: Continue on that token.
func TestColdStart_PrimaryWithAProvenTokenTakesTheLeadershipBack(t *testing.T) {
	tok := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: tok}})
	store.ld.snap = provenSnap(tok)
	if err := newLineageR(pg, store, "n1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.continues != 1 || store.ld.continueTok == nil || *store.ld.continueTok != tok {
		t.Fatalf("continues %d, token %v: want one Continue on %v", store.ld.continues, store.ld.continueTok, tok)
	}
	if !store.hasLeader || store.leader.Name != "n1" {
		t.Error("n1 does not lead")
	}
	if len(store.ld.seeded) != 0 {
		t.Error("a proven token was seeded a second time")
	}
}

// provenSnap is a store that holds the token as a bound record, behind the
// continuation that numbers the epochs before it.
func provenSnap(tok lineage.Token) dcs.Snapshot {
	return dcs.Snapshot{Counter: 5, Records: []dcs.Record{
		{Kind: dcs.KindContinued, From: 1, To: 4, TLI: 2},
		{Kind: dcs.KindBound, From: 5, To: 5, TLI: 3, Parent: 2, Switch: 500, Token: tok.String()},
	}}
}

// The lineage store holds no record at all while the primary's own token names
// epoch 5: the store was rolled back, and a rolled-back store proves nothing.
func TestColdStart_PrimaryWithATokenAndAnEmptyStoreDoesNotCampaign(t *testing.T) {
	tok := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: tok}})
	err := newLineageR(pg, store, "n1").step(context.Background())
	if err == nil {
		t.Fatal("step = nil: a rolled-back store was taken as empty")
	}
	mustContain(t, "error", err.Error(), "rolled back")
	if store.ld.continues != 0 || store.hasLeader {
		t.Errorf("continues %d, leader %v", store.ld.continues, store.hasLeader)
	}
}

// A primary whose token conflicts with the store does not campaign.
func TestColdStart_PrimaryWhoseTokenConflictsWithTheStoreDoesNotCampaign(t *testing.T) {
	own := tokFor(t, "n1", 5)
	other := tokFor(t, "n2", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}})
	store.ld.snap = provenSnap(other)
	r, logs := loudR(pg, store, "n1")
	err := r.step(context.Background())
	if err == nil {
		t.Fatal("step = nil: a forked primary campaigned or stayed silent")
	}
	mustContain(t, "error", err.Error(), "lineage fork")
	mustContain(t, "log", logs.String(), "does not campaign")
	if store.ld.continues != 0 || store.hasLeader {
		t.Errorf("continues %d, leader %v: a forked primary took the leadership", store.ld.continues, store.hasLeader)
	}
}

// Records that prove nothing about the own token block it as well.
func TestColdStart_PrimaryTheStoreCannotVouchForDoesNotCampaign(t *testing.T) {
	own := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}})
	store.ld.snap = dcs.Snapshot{Counter: 1, Records: []dcs.Record{
		{Kind: dcs.KindContinued, From: 1, To: 1, TLI: 2},
	}}
	err := newLineageR(pg, store, "n1").step(context.Background())
	if err == nil {
		t.Fatal("step = nil")
	}
	mustContain(t, "error", err.Error(), "lineage unproven")
	if store.ld.continues != 0 {
		t.Errorf("continues = %d, want 0", store.ld.continues)
	}
}

// A member that published another token for the same timeline id is a fork too,
// even when the store is empty.
func TestColdStart_PrimaryForkedFromAMemberDoesNotCampaign(t *testing.T) {
	own := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}})
	theirs := lineage.List{{TLI: 3, Parent: 2, P: 500, Token: tokFor(t, "n2", 6)}}
	store.members[1].Lineage = marshalList(t, theirs)
	err := newLineageR(pg, store, "n1").step(context.Background())
	if err == nil {
		t.Fatal("step = nil")
	}
	mustContain(t, "error", err.Error(), "lineage fork")
	if store.ld.continues != 0 {
		t.Errorf("continues = %d, want 0", store.ld.continues)
	}
}

// Another member already holds the key: the primary does not displace it.
func TestColdStart_LosingTheElectionIsNotAnError(t *testing.T) {
	tok := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: tok}})
	store.ld.snap = provenSnap(tok)
	store.ld.continueErr = dcs.ErrNotWon
	if err := newLineageR(pg, store, "n1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	// Any other failure is reported.
	store.ld.continueErr = errors.New("etcd down")
	if err := newLineageR(pg, store, "n1").step(context.Background()); err == nil {
		t.Fatal("a failed Continue was swallowed")
	}
}

// A damaged or pending local list never campaigns.
func TestColdStart_PrimaryWithAnUnreadableListDoesNotCampaign(t *testing.T) {
	pg, store := coldPrimary(t, nil)
	pg.ln.listErr = errors.New("unreadable")
	if err := newLineageR(pg, store, "n1").step(context.Background()); err == nil {
		t.Fatal("step = nil")
	}
	if store.ld.continues != 0 {
		t.Errorf("continues = %d, want 0", store.ld.continues)
	}
}

// Timeline 1: a cluster that never forked has nothing to seed or prove.
func TestColdStart_PrimaryOnTimelineOneIsLeftAlone(t *testing.T) {
	pg, store := coldPrimary(t, nil)
	pg.timeline = 1
	if err := newLineageR(pg, store, "n1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.continues != 0 || store.hasLeader {
		t.Errorf("continues %d, leader %v", store.ld.continues, store.hasLeader)
	}
}

// primaryWithoutLeader called directly: each refusal on its own, so none is
// hidden behind the refusal of an earlier stage of step.
func TestColdStart_RefusalsOfThePrimaryWithoutLeader(t *testing.T) {
	boom := errors.New("boom")
	own := tokFor(t, "n1", 5)
	covered := lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}}
	tests := []struct {
		name  string
		list  lineage.List
		lerr  error // Snapshot.LineageErr
		perr  error // the second read of the list
		rerr  error // ReadLineage
		want  string
		wraps error
	}{
		{"snapshot list error", covered, boom, nil, nil, "unreadable", boom},
		{"list read error", covered, nil, boom, nil, "unreadable", boom},
		{"pending entry", lineage.List{{Pending: true, Parent: 2, P: 500, Token: own}}, nil, nil, nil, "unresolved", nil},
		{"store read error", covered, nil, nil, boom, "cannot read the store records", boom},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pg, store := coldPrimary(t, tc.list)
			pg.ln.listErr = tc.perr
			store.ld.readErr = tc.rerr
			snap := Snapshot{Self: dcs.Member{Name: "n1", Timeline: 3}, LineageErr: tc.lerr}
			snap.Members = store.members
			err := newLineageR(pg, store, "n1").primaryWithoutLeader(context.Background(), snap)
			if err == nil {
				t.Fatal("primaryWithoutLeader = nil")
			}
			mustContain(t, "error", err.Error(), tc.want)
			if tc.wraps != nil && !errors.Is(err, tc.wraps) {
				t.Errorf("error %v does not wrap %v", err, tc.wraps)
			}
			if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
				t.Errorf("continues %d, seeded %d: it campaigned", store.ld.continues, len(store.ld.seeded))
			}
		})
	}
}

// Uncovered locally, but the store holds the record this very member bound:
// it takes that record back through the seed, it does not look for adoption.
func TestColdStart_PrimaryTakesItsOwnStoreRecordBack(t *testing.T) {
	tok := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, nil)
	store.ld.snap = provenSnap(tok)
	if err := newLineageR(pg, store, "n1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	got, ok := pg.ln.list.Get(3)
	if !ok || got != tok {
		t.Fatalf("local list = %+v, want timeline 3 adopted with %v", pg.ln.list, tok)
	}
	if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
		t.Errorf("continues %d, seeded %d: a second record was written", store.ld.continues, len(store.ld.seeded))
	}
}
