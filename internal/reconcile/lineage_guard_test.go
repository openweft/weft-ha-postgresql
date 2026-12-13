package reconcile

// Each test here fails one call of the lineage state machine and asserts the
// outcome that only the guard of that call produces: an error text, a counter
// of what ran after it, or a log line. The fakes' fault fields live in
// lineage_test.go and reconcile_test.go.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// loudR is newLineageR with a logger whose output the test can read.
func loudR(pg *fakePG, store *fakeDCS, self string) (*Reconciler, *bytes.Buffer) {
	r := newLineageR(pg, store, self)
	var b bytes.Buffer
	r.log = slog.New(slog.NewTextHandler(&b, nil))
	return r, &b
}

func mustContain(t *testing.T, what, got, want string) {
	t.Helper()
	if !strings.Contains(got, want) {
		t.Errorf("%s = %q, want it to contain %q", what, got, want)
	}
}

func TestLineageGuard_ParseListEmptyAndFilled(t *testing.T) {
	l, err := parseList("")
	if err != nil || l != nil {
		t.Fatalf("parseList(\"\") = %v, %v, want nil, nil", l, err)
	}
	want := lineage.List{{TLI: 2, Token: tokFor(t, "a", 1)}}
	got, err := parseList(marshalList(t, want))
	if err != nil || len(got) != 1 || got[0].TLI != 2 {
		t.Fatalf("parseList(list) = %v, %v, want the list back", got, err)
	}
}

func TestLineageGuard_ObserveStampsTheBoundListOrTheError(t *testing.T) {
	boom := errors.New("unreadable")
	r := newLineageR(&fakePG{ln: lineageFake{listErr: boom}}, &fakeDCS{}, "n1")
	var snap Snapshot
	r.observeLineage(context.Background(), &snap)
	if !errors.Is(snap.LineageErr, boom) || snap.Self.Lineage != "" {
		t.Errorf("snap = err %v, lineage %q, want the error and no list", snap.LineageErr, snap.Self.Lineage)
	}

	l := lineage.List{{TLI: 2, Token: tokFor(t, "a", 1)}}
	r = newLineageR(&fakePG{ln: lineageFake{strict: true, list: l}}, &fakeDCS{}, "n1")
	snap = Snapshot{}
	r.observeLineage(context.Background(), &snap)
	if snap.LineageErr != nil || snap.Self.Lineage == "" {
		t.Errorf("snap = err %v, lineage %q, want the bound list and no error", snap.LineageErr, snap.Self.Lineage)
	}
}

func pendingList(t *testing.T) lineage.List {
	t.Helper()
	l, err := lineage.List(nil).WithPending(tokFor(t, "n1", 1), 1, 100)
	if err != nil {
		t.Fatalf("WithPending: %v", err)
	}
	return l
}

func TestLineageGuard_CancelledPromotion(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("store down")

	pg := &fakePG{ln: lineageFake{strict: true, list: pendingList(t), cancel: true}}
	store := &fakeDCS{ld: lineageDCSFake{cancelErr: boom}}
	if _, err := newLineageR(pg, store, "n1").bindPending(ctx); !errors.Is(err, boom) {
		t.Errorf("bindPending err = %v, want the store failure", err)
	}
	if pg.ln.committed != 0 || store.resigned != 0 {
		t.Errorf("committed %d, resigned %d after a store failure, want 0 and 0", pg.ln.committed, store.resigned)
	}

	pg = &fakePG{ln: lineageFake{strict: true, list: pendingList(t), cancel: true, commitErr: boom}}
	store = &fakeDCS{}
	if _, err := newLineageR(pg, store, "n1").bindPending(ctx); !errors.Is(err, boom) {
		t.Errorf("bindPending err = %v, want the commit failure", err)
	}
	if store.resigned != 0 {
		t.Errorf("resigned %d after a commit failure, want 0", store.resigned)
	}

	pg = &fakePG{ln: lineageFake{strict: true, list: pendingList(t), cancel: true}}
	store = &fakeDCS{}
	if _, err := newLineageR(pg, store, "n1").bindPending(ctx); err != nil {
		t.Errorf("bindPending err = %v, want nil", err)
	}
	if store.ld.cancelled != 1 || pg.ln.committed != 1 || store.resigned != 1 {
		t.Errorf("cancelled %d, committed %d, resigned %d, want 1, 1, 1", store.ld.cancelled, pg.ln.committed, store.resigned)
	}
}

func boundList(t *testing.T) lineage.List {
	return lineage.List{{TLI: 2, Token: tokFor(t, "n1", 1)}}
}

func TestLineageGuard_ProvenRefusals(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	hole := postgres.Hole{TLI: 2, Parent: 1, Switch: 500}
	tok := tokFor(t, "n1", 1)
	rec := dcs.Record{Kind: dcs.KindBound, From: 1, To: 1, TLI: 2, Parent: 1, Switch: 500, Token: tok.String()}
	adoptable := dcs.Snapshot{Counter: 1, Records: []dcs.Record{rec}}
	self := dcs.Member{Name: "n1", Timeline: 2}

	tests := []struct {
		name string
		pg   lineageFake
		snap dcs.Snapshot
		lerr error  // Snapshot.LineageErr
		want string // "" = no error
		is   error
	}{
		{"snapshot error", lineageFake{strict: true}, dcs.Snapshot{}, boom, "unreadable", boom},
		{"own list error", lineageFake{listErr: boom}, dcs.Snapshot{}, nil, "unreadable", boom},
		{"covered ignores the holes error", lineageFake{strict: true, list: boundList(t), holesErr: boom, holes: []postgres.Hole{hole}}, dcs.Snapshot{}, nil, "", nil},
		{"holes error", lineageFake{strict: true, holesErr: boom, holes: []postgres.Hole{hole}}, adoptable, nil, "cannot list the uncovered", boom},
		{"read error", lineageFake{strict: true, holes: []postgres.Hole{hole}}, dcs.Snapshot{Counter: 7}, nil, "cannot read the store records", boom},
		{"adoption blocked", lineageFake{strict: true, holes: []postgres.Hole{hole}}, dcs.Snapshot{}, nil, "cannot be adopted", dcs.ErrAdoptionBlocked},
		{"token refused", lineageFake{strict: true, holes: []postgres.Hole{hole}, adoptErr: boom}, adoptable, nil, "token from the store is refused", boom},
		{"adopted", lineageFake{strict: true, holes: []postgres.Hole{hole}}, adoptable, nil, "", nil},
		{"second read fails after adopting", lineageFake{strict: true, holes: []postgres.Hole{hole}, failNth: 2, nthErr: boom}, adoptable, nil, "does not cover", boom},
		{"nothing to adopt", lineageFake{strict: true}, dcs.Snapshot{}, nil, "does not cover", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeDCS{ld: lineageDCSFake{snap: tc.snap}}
			if tc.name == "read error" {
				store.ld.readErr = boom
			}
			pg := &fakePG{ln: tc.pg}
			err := newLineageR(pg, store, "n1").lineageProven(ctx, Snapshot{Self: self, LineageErr: tc.lerr})
			if tc.want == "" {
				if err != nil {
					t.Fatalf("lineageProven = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("lineageProven = nil, want %q", tc.want)
			}
			mustContain(t, "error", err.Error(), tc.want)
			if tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("error %v does not wrap %v", err, tc.is)
			}
		})
	}
}

// A member's list that cannot be read is not "no difference": the candidate
// refuses, even with its own timeline covered (SUPERVISOR.md:2819-2843 @
// 0690cd189709dc39830b268e71a2a889bf9bbcc3).
func TestLineageGuard_UnreadablePeerListRefuses(t *testing.T) {
	pg := &fakePG{ln: lineageFake{strict: true, list: boundList(t)}}
	snap := Snapshot{
		Self:    dcs.Member{Name: "n1", Timeline: 2},
		Members: []dcs.Member{{Name: "n1"}, {Name: "n3", Lineage: "{not a list"}},
	}
	err := newLineageR(pg, &fakeDCS{}, "n1").lineageProven(context.Background(), snap)
	if err == nil {
		t.Fatal("lineageProven = nil: a peer whose list cannot be read was ignored")
	}
	mustContain(t, "error", err.Error(), "lineage unproven")
	mustContain(t, "error", err.Error(), "n3")
}

func followSnap(t *testing.T, lead lineage.List) Snapshot {
	t.Helper()
	return Snapshot{Self: dcs.Member{Name: "n2"}, Leader: dcs.Member{Name: "n1", Lineage: marshalList(t, lead)}}
}

func TestLineageGuard_FollowLineage(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	tok := tokFor(t, "n1", 4)
	lead := lineage.List{{TLI: 3, Token: tok}}
	hole := postgres.Hole{TLI: 3, Parent: 2, Switch: 500}

	t.Run("an unreadable leader list refuses the stream and stops it", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, listErr: boom}}
		r, logs := loudR(pg, &fakeDCS{}, "n2")
		snap := Snapshot{Leader: dcs.Member{Lineage: "{not a list"}}
		err := r.followLineage(ctx, snap)
		if err == nil {
			t.Fatal("followLineage = nil: a leader whose list cannot be read must not be streamed from")
		}
		mustContain(t, "error", err.Error(), "lineage unproven")
		mustContain(t, "log", logs.String(), "not streaming")
		if pg.stopCalls != 1 {
			t.Errorf("StopStreaming calls = %d, want 1", pg.stopCalls)
		}
	})
	t.Run("an empty leader list does not read the own list", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, listErr: boom}}
		if err := newLineageR(pg, &fakeDCS{}, "n2").followLineage(ctx, Snapshot{}); err != nil {
			t.Fatalf("followLineage = %v, want nil", err)
		}
		if pg.ln.calls != 0 {
			t.Errorf("Lineage calls = %d, want 0", pg.ln.calls)
		}
	})
	t.Run("an unreadable own list refuses the stream", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{listErr: boom}}
		err := newLineageR(pg, &fakeDCS{}, "n2").followLineage(ctx, followSnap(t, lead))
		if !errors.Is(err, boom) {
			t.Fatalf("followLineage = %v, want the read failure", err)
		}
		mustContain(t, "error", err.Error(), "not streaming")
	})
	t.Run("a failed holes read refuses the stream and stops it", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, holes: []postgres.Hole{hole}, holesErr: boom}}
		r, logs := loudR(pg, &fakeDCS{}, "n2")
		err := r.followLineage(ctx, followSnap(t, lead))
		if !errors.Is(err, boom) {
			t.Fatalf("followLineage = %v, want the holes failure", err)
		}
		if _, ok := pg.ln.list.Get(3); ok {
			t.Error("adopted a token although the holes could not be listed")
		}
		mustContain(t, "log", logs.String(), "cannot list the uncovered")
		if pg.stopCalls != 1 {
			t.Errorf("StopStreaming calls = %d, want 1", pg.stopCalls)
		}
	})
	t.Run("a refused token refuses the stream", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, holes: []postgres.Hole{hole}, adoptErr: boom}}
		r := newLineageR(pg, &fakeDCS{}, "n2")
		r.prevLeader, r.prevTLI = "n1", 2
		err := r.followLineage(ctx, followSnap(t, lead))
		if !errors.Is(err, boom) {
			t.Fatalf("followLineage = %v, want the adoption failure", err)
		}
		mustContain(t, "error", err.Error(), "token is refused")
		// G3: the refusal is enforced, the walreceiver is stopped.
		if pg.stopCalls != 1 {
			t.Errorf("StopStreaming calls = %d, want 1", pg.stopCalls)
		}
	})
	t.Run("an unreadable own list stops the stream", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{listErr: boom}}
		if err := newLineageR(pg, &fakeDCS{}, "n2").followLineage(ctx, followSnap(t, lead)); err == nil {
			t.Fatal("followLineage = nil")
		}
		if pg.stopCalls != 1 {
			t.Errorf("StopStreaming calls = %d, want 1 (G3)", pg.stopCalls)
		}
	})
	// G1: a hole is adopted from the leader's list on the strength of the live
	// stream only when this node followed this leader across the switch; after a
	// restart (no previous tick) or behind another leader only the store proves it.
	t.Run("a hole is not adopted live without a previous tick behind this leader", func(t *testing.T) {
		for _, prev := range []struct {
			name   string
			leader string
			tli    uint32
		}{{"restart", "", 0}, {"another leader", "n9", 2}, {"same timeline", "n1", 3}} {
			pg := &fakePG{ln: lineageFake{strict: true, holes: []postgres.Hole{hole}}}
			r := newLineageR(pg, &fakeDCS{}, "n2")
			r.prevLeader, r.prevTLI = prev.leader, prev.tli
			err := r.followLineage(ctx, followSnap(t, lead))
			if err == nil {
				t.Fatalf("%s: followLineage = nil: adopted on an unproven live stream", prev.name)
			}
			mustContain(t, prev.name+" error", err.Error(), "cannot be proven from the store")
			if _, ok := pg.ln.list.Get(3); ok {
				t.Errorf("%s: token adopted without proof", prev.name)
			}
			if pg.stopCalls != 1 {
				t.Errorf("%s: StopStreaming calls = %d, want 1", prev.name, pg.stopCalls)
			}
		}
	})
	t.Run("an unreadable store refuses an unproven hole", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, holes: []postgres.Hole{hole}}}
		store := &fakeDCS{}
		store.ld.readErr = boom
		err := newLineageR(pg, store, "n2").followLineage(ctx, followSnap(t, lead))
		if !errors.Is(err, boom) {
			t.Fatalf("followLineage = %v, want the store read error", err)
		}
		mustContain(t, "error", err.Error(), "cannot read the store records")
		if pg.stopCalls != 1 {
			t.Errorf("StopStreaming calls = %d, want 1", pg.stopCalls)
		}
	})
	t.Run("a hole is adopted live after following this leader across the switch", func(t *testing.T) {
		pg := &fakePG{ln: lineageFake{strict: true, holes: []postgres.Hole{hole}}}
		r := newLineageR(pg, &fakeDCS{}, "n2")
		r.prevLeader, r.prevTLI = "n1", 2
		if err := r.followLineage(ctx, followSnap(t, lead)); err != nil {
			t.Fatalf("followLineage = %v", err)
		}
		if got, ok := pg.ln.list.Get(3); !ok || got != tok {
			t.Errorf("token for 3 = %v (%v), want %v", got, ok, tok)
		}
	})
}

func TestLineageGuard_LeaderLineage(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	snap := Snapshot{Self: dcs.Member{Name: "n1", Timeline: 1, Lineage: "mine"}, Leader: dcs.Member{Name: "n1", Lineage: "stored"}}

	t.Run("the snapshot error stops it", func(t *testing.T) {
		store := &fakeDCS{}
		r, logs := loudR(&fakePG{ln: lineageFake{strict: true}}, store, "n1")
		s := snap
		s.LineageErr = boom
		r.leaderLineage(ctx, s)
		if store.ld.published != 0 {
			t.Errorf("published %d, want 0", store.ld.published)
		}
		mustContain(t, "log", logs.String(), "the local list is unreadable")
	})
	t.Run("an unreadable list stops it", func(t *testing.T) {
		store := &fakeDCS{}
		newLineageR(&fakePG{ln: lineageFake{listErr: boom}}, store, "n1").leaderLineage(ctx, snap)
		if store.ld.published != 0 {
			t.Errorf("published %d, want 0", store.ld.published)
		}
	})
	t.Run("a changed list is published", func(t *testing.T) {
		store := &fakeDCS{}
		newLineageR(&fakePG{ln: lineageFake{strict: true}}, store, "n1").leaderLineage(ctx, snap)
		if store.ld.published != 1 {
			t.Errorf("published %d, want 1", store.ld.published)
		}
	})
}

// seedFixture is a leader on timeline 3 with a sync key naming n1 and n2, both
// streaming, and a switch point to bind.
func seedFixture() (*fakePG, *fakeDCS) {
	pg := &fakePG{role: postgres.RolePrimary, timeline: 3, ln: lineageFake{strict: true}}
	pg.ln.cur = curSwitch{t: 3, parent: 2, sw: 500}
	store := &fakeDCS{sync: &dcs.SyncState{Members: []string{"n1", "n2"}, Timeline: 3, Leader: "n1"}}
	return pg, store
}

// G2: a lineage refusal on a node whose Postgres is still primary fences it
// (the demote that would follow is skipped by the refusal).
func TestLineageGuard_RefusalFencesALocalPrimary(t *testing.T) {
	ctx := context.Background()
	for _, role := range []postgres.Role{postgres.RolePrimary, postgres.RoleReplica} {
		pg := &fakePG{role: role, ln: lineageFake{strict: true, listErr: errors.New("unreadable")}}
		fe := &fakeFencer{}
		r := New(pg, &fakeDCS{}, fe, time.Second, quietLog())
		snap := followSnap(t, nil)
		snap.Leader.Lineage = "{not a list" // unreadable: the stream is refused
		snap.LocalRole = role
		err := r.stepAsFollower(ctx, snap)
		if err == nil {
			t.Fatalf("role %v: stepAsFollower = nil on a refusal", role)
		}
		want := 0
		if role == postgres.RolePrimary {
			want = 1
		}
		if fe.calls != want {
			t.Errorf("role %v: fenced %d times, want %d", role, fe.calls, want)
		}
	}
	// A failing fence is part of the error.
	pg := &fakePG{role: postgres.RolePrimary, ln: lineageFake{strict: true, listErr: errors.New("unreadable")}}
	fe := &fakeFencer{failNames: map[string]bool{"n2": true}}
	r := New(pg, &fakeDCS{}, fe, time.Second, quietLog())
	snap := followSnap(t, nil)
	snap.Leader.Lineage = "{not a list"
	snap.LocalRole = postgres.RolePrimary
	err := r.stepAsFollower(ctx, snap)
	if err == nil {
		t.Fatal("stepAsFollower = nil")
	}
	mustContain(t, "error", err.Error(), "fence a primary under a lineage refusal")
}

// F2: a previous seed wrote the store and failed on the node; the retry takes
// that record back instead of seeding a second bound record for the timeline.
func TestLineageGuard_SeedRetryAdoptsTheStoresOwnRecord(t *testing.T) {
	ctx := context.Background()
	pg, store := seedFixture()
	tok := tokFor(t, "n1", 5)
	store.ld.snap = dcs.Snapshot{Counter: 5, Records: []dcs.Record{
		{Kind: dcs.KindBound, TLI: 3, Token: tok.String(), From: 5, To: 5},
	}}
	r, logs := loudR(pg, store, "n1")
	r.seed(ctx, Snapshot{Self: dcs.Member{Name: "n1", Timeline: 3}}, 3)
	if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
		t.Errorf("Continue %d, seeded %d: a second record was written", store.ld.continues, len(store.ld.seeded))
	}
	if got, ok := pg.ln.list.Get(3); !ok || got != tok {
		t.Errorf("token for 3 = %v (%v), want %v", got, ok, tok)
	}
	mustContain(t, "log", logs.String(), "seeded from the store's own record")
}

func TestLineageGuard_SeedRetryStopsOnTheStoreOrTheNode(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	tok := tokFor(t, "n1", 5)
	rec := dcs.Snapshot{Counter: 5, Records: []dcs.Record{
		{Kind: dcs.KindBound, TLI: 3, Token: tok.String(), From: 5, To: 5},
	}}
	t.Run("an unreadable store", func(t *testing.T) {
		pg, store := seedFixture()
		store.ld.readErr = boom
		r, logs := loudR(pg, store, "n1")
		r.seed(ctx, Snapshot{Self: dcs.Member{Name: "n1", Timeline: 3}}, 3)
		if store.ld.continues != 0 {
			t.Errorf("Continue calls = %d: seeded without reading the store", store.ld.continues)
		}
		mustContain(t, "log", logs.String(), "cannot read the store records")
	})
	t.Run("the node refuses the store's own record", func(t *testing.T) {
		pg, store := seedFixture()
		store.ld.snap = rec
		pg.ln.adoptErr = boom
		r, logs := loudR(pg, store, "n1")
		r.seed(ctx, Snapshot{Self: dcs.Member{Name: "n1", Timeline: 3}}, 3)
		if store.ld.continues != 0 || len(store.ld.seeded) != 0 {
			t.Errorf("Continue %d, seeded %d: a second record after a refused adoption", store.ld.continues, len(store.ld.seeded))
		}
		mustContain(t, "log", logs.String(), "refused the token of the store")
		if strings.Contains(logs.String(), "lineage: seeded") {
			t.Errorf("logged a completed seed: %s", logs.String())
		}
	})
}

func TestLineageGuard_SeedStopsAtEachFailure(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	self := dcs.Member{Name: "n1", Timeline: 3}

	tests := []struct {
		name   string
		tweak  func(pg *fakePG, st *fakeDCS)
		self   dcs.Member
		cont   int    // Continue calls expected
		seeded string // "" = nothing seeded
		log    string // log line expected
	}{
		{"sync key error", func(pg *fakePG, st *fakeDCS) { st.syncErr = boom }, self, 0, "", "seed waits for the sync key"},
		{"sync key error with a key", func(pg *fakePG, st *fakeDCS) { st.syncErr = boom; st.syncKeeps = true }, self, 0, "", "seed waits for the sync key"},
		{"no sync key", func(pg *fakePG, st *fakeDCS) { st.sync = nil }, self, 0, "", "seed waits for the sync key"},
		{"streaming error", func(pg *fakePG, st *fakeDCS) { pg.streamErr = boom; pg.streamKeeps = true }, self, 0, "", "every sync member streams"},
		{"continue error", func(pg *fakePG, st *fakeDCS) { st.ld.continueErr = boom }, self, 1, "", "continuing the leadership failed"},
		{"sync key of another timeline", func(pg *fakePG, st *fakeDCS) { st.sync.Timeline = 4 }, self, 0, "", "sync key is this leader's"},
		{"sync key of another leader", func(pg *fakePG, st *fakeDCS) { st.sync.Leader = "n2" }, self, 0, "", "sync key is this leader's"},
		{"sync key without a leader", func(pg *fakePG, st *fakeDCS) { st.sync.Leader = "" }, self, 0, "", "sync key is this leader's"},
		{"bad token", func(pg *fakePG, st *fakeDCS) { st.sync.Leader = "" }, dcs.Member{Name: "", Timeline: 3}, 1, "", "seed: token"},
		{"switch read error", func(pg *fakePG, st *fakeDCS) { pg.ln.curErr = boom }, self, 1, "", "cannot read the switch point"},
		{"switch on another timeline", func(pg *fakePG, st *fakeDCS) { pg.ln.cur.t = 4 }, self, 1, "", "cannot read the switch point"},
		{"store refuses", func(pg *fakePG, st *fakeDCS) { st.ld.seedErr = boom }, self, 1, "", "refused by the store"},
		{"local list refuses", func(pg *fakePG, st *fakeDCS) { pg.ln.adoptErr = boom }, self, 1, "", "refused the token"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pg, store := seedFixture()
			tc.tweak(pg, store)
			r, logs := loudR(pg, store, "n1")
			r.seed(ctx, Snapshot{Self: tc.self}, 3)
			if store.ld.continues != tc.cont {
				t.Errorf("Continue calls = %d, want %d", store.ld.continues, tc.cont)
			}
			if _, ok := pg.ln.list.Get(3); ok {
				t.Error("the node adopted a token")
			}
			want := 0
			if tc.name == "local list refuses" {
				want = 1 // the store took the record, the node did not
			}
			if len(store.ld.seeded) != want {
				t.Errorf("seeded %d records, want %d", len(store.ld.seeded), want)
			}
			mustContain(t, "log", logs.String(), tc.log)
			if strings.Contains(logs.String(), "lineage: seeded") {
				t.Errorf("logged a completed seed: %s", logs.String())
			}
		})
	}
}
