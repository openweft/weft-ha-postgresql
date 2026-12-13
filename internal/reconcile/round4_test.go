package reconcile

// Round 4 of the review: a primary without a leader key must not lead a
// timeline the store, a member or the sync key says was left, a rolled-back
// store is not an empty one, a partial seed is taken back by its writer only,
// and a failed member read proves nothing.

import (
	"context"
	"errors"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/metrics"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
	dto "github.com/prometheus/client_model/go"
)

// supersededFixture is n1, primary on timeline 2 with its own token covered
// locally and bound in the store, no leader key, and nothing that says timeline
// 2 was left: the control the variants below each break in one place.
func supersededFixture(t *testing.T) (*fakePG, *fakeDCS, lineage.Token) {
	t.Helper()
	t2 := tokFor(t, "n1", 1)
	pg := &fakePG{role: postgres.RolePrimary, timeline: 2, ln: lineageFake{strict: true, list: lineage.List{{TLI: 2, Parent: 1, P: 100, Token: t2}}}}
	pg.ln.cur = curSwitch{t: 2, parent: 1, sw: 100}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "n1"}, {Name: "n3", Timeline: 2, LSN: 900}},
		sync:    &dcs.SyncState{Leader: "n1", Members: []string{"n3"}, Timeline: 2},
	}
	store.ld.snap = dcs.Snapshot{Counter: 1, Records: []dcs.Record{
		{Kind: dcs.KindBound, From: 1, To: 1, TLI: 2, Parent: 1, Switch: 100, Token: t2.String()},
	}}
	return pg, store, t2
}

// ownAtEpoch2 puts the member's own bound record of timeline 2 LAST (epoch 2),
// with the token the node's own list holds, behind `child` at epoch 1: the
// Last() gate does not fire and the node is not a fork, so the Superseded gate
// of mayContinue is the only thing that can refuse.
func ownAtEpoch2(t *testing.T, pg *fakePG, st *fakeDCS, child dcs.Record) {
	t.Helper()
	own := tokFor(t, "n1", 2)
	pg.ln.list = lineage.List{{TLI: 2, Parent: 1, P: 100, Token: own}}
	st.ld.snap.Counter = 2
	st.ld.snap.Records = []dcs.Record{
		child,
		{Kind: dcs.KindBound, From: 2, To: 2, TLI: 2, Parent: 1, Switch: 100, Token: own.String()},
	}
}

// refusals is the value of the lineage refusal counter of one kind.
func refusals(t *testing.T, kind string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.LineageRefusals.WithLabelValues(kind).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func TestReviewH_SupersededPrimaryControlCampaigns(t *testing.T) {
	pg, store, _ := supersededFixture(t)
	if err := newLineageR(pg, store, "n1").step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.ld.continues != 1 || !store.hasLeader || store.leader.Name != "n1" {
		t.Fatalf("the control did not campaign: continues %d, leader %q", store.ld.continues, store.leader.Name)
	}
}

// H1 / J1 / I1: each signal that timeline 2 was left, on its own, refuses.
func TestReviewH_SupersededPrimaryMustNotCampaign(t *testing.T) {
	t3 := tokFor(t, "n2", 2)
	boom := errors.New("boom")
	tests := []struct {
		name  string
		tweak func(t *testing.T, pg *fakePG, st *fakeDCS)
		want  string
	}{
		{"a bound child in the store", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			st.ld.snap.Counter = 2
			st.ld.snap.Records = append(st.ld.snap.Records, dcs.Record{Kind: dcs.KindBound, From: 2, To: 2, TLI: 3, Parent: 2, Switch: 500, Token: t3.String()})
		}, "superseded"},
		{"a pending child in the store", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			st.ld.snap.Counter = 2
			st.ld.snap.Records = append(st.ld.snap.Records, dcs.Record{Kind: dcs.KindPending, From: 2, To: 2, TLI: 0, Parent: 2})
		}, "superseded"},
		{"a continuation of a later timeline", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			st.ld.snap.Counter = 2
			st.ld.snap.Records = append(st.ld.snap.Records, dcs.Record{Kind: dcs.KindContinued, From: 2, To: 2, TLI: 3, Member: "n2"})
		}, "superseded"},
		{"a member on a later timeline", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.members[1].Timeline = 3 }, "timeline"},
		{"a sync key of a later timeline", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.sync.Timeline = 3; st.sync.Leader = "n2" }, "timeline"},
		{"an unreadable sync key", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.syncErr = boom; st.syncKeeps = true }, ""},
		{"the store refusing at Continue", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.ld.continueErr = dcs.ErrSuperseded }, "superseded"},
		{"a later continuation of the same timeline by another member", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			st.ld.snap.Counter = 2
			st.ld.snap.Records = append(st.ld.snap.Records, dcs.Record{Kind: dcs.KindContinued, From: 2, To: 2, TLI: 2, Member: "n3"})
		}, "superseded"},
		// The next three leave the own bound record as the LAST one, so the Last()
		// gate does not fire: only mayContinue's Superseded gate refuses them.
		{"a bound child at an earlier epoch than the own record", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			ownAtEpoch2(t, pg, st, dcs.Record{Kind: dcs.KindBound, From: 1, To: 1, TLI: 3, Parent: 2, Switch: 500, Token: t3.String()})
		}, "superseded"},
		{"a pending child at an earlier epoch than the own record", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			ownAtEpoch2(t, pg, st, dcs.Record{Kind: dcs.KindPending, From: 1, To: 1, Parent: 2})
		}, "superseded"},
		{"a continuation of a later timeline at an earlier epoch", func(t *testing.T, pg *fakePG, st *fakeDCS) {
			ownAtEpoch2(t, pg, st, dcs.Record{Kind: dcs.KindContinued, From: 1, To: 1, TLI: 3, Member: "n2"})
		}, "superseded"},
		{"torn store records", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.ld.snap.Counter = 3 }, "unproven"},
		{"the adoption marker", func(t *testing.T, pg *fakePG, st *fakeDCS) { st.ld.snap.AdoptionOff = true }, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pg, store, _ := supersededFixture(t)
			tc.tweak(t, pg, store)
			r, logs := loudR(pg, store, "n1")
			before := refusals(t, "superseded")
			err := r.step(context.Background())
			if store.hasLeader && store.leader.Name == "n1" {
				t.Fatalf("a superseded primary took the leadership (step err %v)", err)
			}
			// The refusal KIND, counted where the gate refuses, not read from the
			// text: a refusal of another kind (a fork) does not move this counter.
			if got := refusals(t, "superseded") - before; tc.want == "superseded" && got != 1 {
				t.Errorf("superseded refusals counted = %v, want 1 (err %v)", got, err)
			}
			if err == nil && tc.want != "" {
				t.Errorf("step = nil, log %q", logs.String())
			}
			if tc.want != "" && err != nil {
				mustContain(t, "error", err.Error(), tc.want)
			}
		})
	}
}

// H2 / J2: the store was wiped while a member's list names epoch 6. Every path
// that would Continue refuses: the empty-store seed, the bound-by-self seed, the
// continued-by-self seed and the covered Continue.
func TestReviewH_RolledBackStoreMustNotBeTakenAsEmpty(t *testing.T) {
	own := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}})
	store.members[1].Lineage = marshalList(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}, {TLI: 4, Parent: 3, P: 700, Token: tokFor(t, "n2", 6)}})
	_ = newLineageR(pg, store, "n1").step(context.Background())
	if store.ld.continues != 0 {
		t.Fatalf("a primary campaigned on a store whose counter (0) is below the epochs members name (6): continues %d", store.ld.continues)
	}
}

func TestRollback_EveryContinuePathRefuses(t *testing.T) {
	own := tokFor(t, "n1", 5)
	theirs := lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}, {TLI: 4, Parent: 3, P: 700, Token: tokFor(t, "n2", 6)}}
	tests := []struct {
		name  string
		list  lineage.List
		snap  dcs.Snapshot
		hole  bool
		local bool
	}{
		{"an empty store, nothing covered", nil, dcs.Snapshot{}, false, false},
		{"a covered token on an empty store", lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}}, dcs.Snapshot{}, false, false},
		{"a bound record of its own", nil, provenSnapFrom(own, 1), false, false},
		{"a continued record of its own", nil, dcs.Snapshot{Counter: 1, Records: []dcs.Record{{Kind: dcs.KindContinued, From: 1, To: 1, TLI: 3, Member: "n1"}}}, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pg, store := coldPrimary(t, tc.list)
			store.members[1].Lineage = marshalList(t, theirs)
			store.ld.snap = tc.snap
			_ = newLineageR(pg, store, "n1").step(context.Background())
			if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
				t.Errorf("continues %d, seeded %d on a rolled-back store", store.ld.continues, len(store.ld.seeded))
			}
		})
	}
}

// provenSnapFrom is a store that binds tok at the given epoch for timeline 3,
// with a counter below the epochs a member names.
func provenSnapFrom(tok lineage.Token, epoch uint64) dcs.Snapshot {
	return dcs.Snapshot{Counter: epoch, Records: []dcs.Record{
		{Kind: dcs.KindBound, From: epoch, To: epoch, TLI: 3, Parent: 2, Switch: 500, Token: tok.String()},
	}}
}

// H3 / J3: a seed that committed Continue and failed before Seed leaves one
// untokened continued record. Its writer takes it back; another member, or a
// record that names no writer, does not.
func TestReviewH_PartialSeedThenLeaseLossIsRecoverable(t *testing.T) {
	pg, store := coldPrimary(t, nil)
	pg.ln.holes = []postgres.Hole{{TLI: 3, Parent: 2, Switch: 500}}
	store.ld.snap = dcs.Snapshot{Counter: 1, Records: []dcs.Record{
		{Kind: dcs.KindContinued, From: 1, To: 1, TLI: 3, Member: "n1"},
	}}
	err := newLineageR(pg, store, "n1").step(context.Background())
	if store.ld.continues == 0 && len(store.ld.seeded) == 0 {
		t.Fatalf("partial seed is unrecoverable: no Continue, no Seed; step err = %v", err)
	}
}

func TestPartialSeed_OnlyItsWriterTakesItBack(t *testing.T) {
	for _, writer := range []string{"n2", ""} {
		name := "written by " + writer
		if writer == "" {
			name = "written by nobody"
		}
		t.Run(name, func(t *testing.T) {
			pg, store := coldPrimary(t, nil)
			pg.ln.holes = []postgres.Hole{{TLI: 3, Parent: 2, Switch: 500}}
			store.ld.snap = dcs.Snapshot{Counter: 1, Records: []dcs.Record{
				{Kind: dcs.KindContinued, From: 1, To: 1, TLI: 3, Member: writer},
			}}
			err := newLineageR(pg, store, "n1").step(context.Background())
			if err == nil {
				t.Error("step = nil: a record of another writer was taken back")
			}
			if store.ld.continues != 0 || len(store.ld.seeded) != 0 || store.hasLeader {
				t.Errorf("continues %d, seeded %d, leader %v", store.ld.continues, len(store.ld.seeded), store.hasLeader)
			}
		})
	}
}

// I3 (W1d): a failed Members() read is "unproven", not an empty member list.
func TestMembersReadFailureProvesNothing(t *testing.T) {
	own := tokFor(t, "n1", 5)
	pg, store := coldPrimary(t, lineage.List{{TLI: 3, Parent: 2, P: 500, Token: own}})
	store.ld.snap = provenSnap(own)
	store.membersErr = map[int]error{1: errors.New("etcd down")}
	err := newLineageR(pg, store, "n1").step(context.Background())
	if err == nil {
		t.Fatal("step = nil: a failed member read was taken as no members")
	}
	mustContain(t, "error", err.Error(), "unproven")
	if store.ld.continues != 0 || store.hasLeader {
		t.Errorf("continues %d, leader %v", store.ld.continues, store.hasLeader)
	}
}

// A primary whose own record is in the store, with nothing covered locally, takes
// it back only when no record says the timeline was left: the seed path passes
// the same gate as the covered Continue.
func TestSeedPathRefusesASupersededTimeline(t *testing.T) {
	pg, store, _ := supersededFixture(t)
	pg.ln.list = nil
	t3 := tokFor(t, "n2", 2)
	store.ld.snap.Counter = 2
	store.ld.snap.Records = append(store.ld.snap.Records, dcs.Record{Kind: dcs.KindBound, From: 2, To: 2, TLI: 3, Parent: 2, Switch: 500, Token: t3.String()})
	err := newLineageR(pg, store, "n1").step(context.Background())
	if err == nil {
		t.Fatal("step = nil: a superseded primary took its record back")
	}
	mustContain(t, "error", err.Error(), "superseded")
	if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
		t.Errorf("continues %d, seeded %d", store.ld.continues, len(store.ld.seeded))
	}
}

// A node whose role is unknown does not campaign, however alone it is.
func TestStepNoLeader_UnknownRoleDoesNotPromote(t *testing.T) {
	pg := &fakePG{role: postgres.RoleUnknown, lsn: 100}
	store := &fakeDCS{members: []dcs.Member{{Name: "only"}}}
	r := newLineageR(pg, store, "only")
	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.promoted || store.hasLeader {
		t.Errorf("promoted %v, leader %v with an unknown role", pg.promoted, store.hasLeader)
	}
}
