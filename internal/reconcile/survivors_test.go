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

// pendingBoundR is a node whose pending promotion binds at the next bindPending.
func pendingBoundR(t *testing.T) (*Reconciler, *fakePG, *fakeDCS, *fakeFencer) {
	t.Helper()
	tok := tokFor(t, "node1", 3)
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, ln: lineageFake{
		strict: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tok}},
	}}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	fe := &fakeFencer{}
	r := New(pg, store, fe, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "node1"} })
	return r, pg, store, fe
}

// An unreadable leader key is an error of the tick, not "no leader".
func TestStep_LeaderReadErrorFailsTheTick(t *testing.T) {
	boom := errors.New("etcd unreachable")
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{leaderErr: boom, members: []dcs.Member{{Name: "node1", LSN: 100}}}
	r := newLineageR(pg, store, "node1")
	if err := r.step(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("step = %v, want the leader read error", err)
	}
	if store.campaigned != 0 || pg.promoted {
		t.Fatalf("campaigned %d, promoted %v on an unreadable leader key", store.campaigned, pg.promoted)
	}
	if _, err := r.observe(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("observe = %v, want the leader read error", err)
	}
}

func TestBindPending_BoundButLeaderUnreadableIsAnError(t *testing.T) {
	r, _, store, fe := pendingBoundR(t)
	store.leaderErr = errors.New("etcd unreachable")
	_, err := r.bindPending(context.Background())
	if err == nil || !strings.Contains(err.Error(), "read the leader after binding") {
		t.Fatalf("bindPending = %v, want the leader read failure named", err)
	}
	if fe.calls != 0 {
		t.Fatalf("fenced %d times on an unreadable leader key", fe.calls)
	}
}

// E3: the fence comes BEFORE the commit, so a failed commit is retried with the
// primary already fenced and a failed fence never commits a record.
func TestBindPending_CommitFailureIsRetriedAfterTheFence(t *testing.T) {
	r, pg, _, fe := pendingBoundR(t)
	boom := errors.New("disk full")
	pg.ln.commitErr = boom
	if _, err := r.bindPending(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("bindPending = %v, want the commit error", err)
	}
	if fe.calls != 1 {
		t.Fatalf("fenced %d times, want 1 (fence before commit)", fe.calls)
	}
}

func TestBindPending_FenceFailureCommitsNothingAndIsRetried(t *testing.T) {
	r, pg, _, fe := pendingBoundR(t)
	fe.failNames = map[string]bool{"node1": true}
	if _, err := r.bindPending(context.Background()); err == nil {
		t.Fatal("bindPending = nil on a fence failure")
	}
	if pg.ln.committed != 0 {
		t.Fatalf("committed %d times although the fence failed", pg.ln.committed)
	}
	fe.failNames = nil
	if _, err := r.bindPending(context.Background()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if pg.ln.committed != 1 {
		t.Fatalf("committed %d times after the retry, want 1", pg.ln.committed)
	}
}

func TestBindPending_FenceFailureIsReturned(t *testing.T) {
	r, _, _, fe := pendingBoundR(t)
	fe.failNames = map[string]bool{"node1": true}
	_, err := r.bindPending(context.Background())
	if err == nil || !strings.Contains(err.Error(), "fence a primary without a leader key") {
		t.Fatalf("bindPending = %v, want the fence failure named", err)
	}
}

func TestLineageProven_PendingOwnListRefuses(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, ln: lineageFake{
		strict: true, list: lineage.List{{Pending: true, Parent: 1, P: 90, Token: tokFor(t, "node1", 3)}},
	}}
	r := newLineageR(pg, &fakeDCS{}, "node1")
	err := r.lineageProven(context.Background(), Snapshot{Self: dcs.Member{Name: "node1", Timeline: 1}})
	if err == nil || !strings.Contains(err.Error(), "lineage pending") {
		t.Fatalf("lineageProven = %v, want a pending refusal", err)
	}
}

// A node in recovery that the store names leader gives the key up.
func TestStepAsLeader_ReplicaRoleResigns(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{leader: dcs.Member{Name: "node1"}, hasLeader: true, members: []dcs.Member{{Name: "node1", LSN: 100}}}
	r := newLineageR(pg, store, "node1")
	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.resigned != 1 {
		t.Fatalf("resigned %d times, want 1", store.resigned)
	}
}

// A primary with no leader key is left alone: no fence, no campaign.
func TestStepNoLeader_PrimaryRoleDoesNotCampaign(t *testing.T) {
	pg := &fakePG{role: postgres.RolePrimary, lsn: 100}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	r := newLineageR(pg, store, "node1")
	fe := r.fencer.(*fakeFencer)
	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if store.campaigned != 0 || store.ld.begun != 0 || pg.promoted || fe.calls != 0 || pg.privCalls != 0 {
		t.Fatalf("campaigned %d begun %d promoted %v fenced %d priv %d on a primary", store.campaigned, store.ld.begun, pg.promoted, fe.calls, pg.privCalls)
	}
}

func TestStepNoLeader_PromoteErrorIsReturned(t *testing.T) {
	boom := errors.New("pg_promote failed")
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100, promoteErr: boom}
	store := &fakeDCS{members: []dcs.Member{{Name: "node1", LSN: 100}}}
	r := newLineageR(pg, store, "node1")
	if err := r.step(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("step = %v, want the promote error", err)
	}
	if len(store.ld.bound) != 0 {
		t.Fatalf("bound %d records after a failed promote", len(store.ld.bound))
	}
}

func TestKeyedGate_OwnLSNZeroRefuses(t *testing.T) {
	r := newLineageR(&fakePG{}, &fakeDCS{}, "b")
	snap := Snapshot{Self: dcs.Member{Name: "b", Timeline: 1, LSN: 0}}
	if r.keyedGate(snap, dcs.SyncState{Members: []string{"b"}, Timeline: 1}) {
		t.Fatal("a member with an unobserved own LSN passed the gate")
	}
	snap.Self.LSN = 10
	if !r.keyedGate(snap, dcs.SyncState{Members: []string{"b"}, Timeline: 1}) {
		t.Fatal("control: the same member with its LSN observed must pass")
	}
}
