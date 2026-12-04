package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// RPO 0 (4/4). With synchronous_commit off, local or remote_write a commit is
// acknowledged before a standby has FLUSHED it (PG 17 docs, 19.5.1), while the
// promotion compares flush positions: the shrink protocol is only sound when
// every commit waits for a flush (on) or an apply (remote_apply).

func TestShrinkTickB_WeakSynchronousCommitDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	pg.commitWeak = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: position recorded while synchronous_commit is below on", p)
	}
}

func TestShrinkTickB_SynchronousCommitReadFailureDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	pg.commitErr = errors.New("current_setting unreadable")
	if err := r.step(context.Background()); err == nil {
		t.Fatal("the synchronous_commit read failure was swallowed")
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: recorded without reading synchronous_commit", p)
	}
}

func TestShrinkTickC_WeakSynchronousCommitKeepsKey(t *testing.T) {
	st := &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}
	store := &fakeDCS{sync: st, syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.syncStandbys = []string{"n2"} // the list is in force
	pg.commitWeak = true
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sync.Members) != "[n2 n3]" {
		t.Fatalf("key shrunk to %v while synchronous_commit is below on", store.sync.Members)
	}
}

// D2 (review of c37a38c): a failover must not promote a node whose
// synchronous_commit is below on (ALTER SYSTEM is not replicated).
func noLeaderNode() (*Reconciler, *fakePG, *fakeDCS) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 10}
	store := &fakeDCS{members: []dcs.Member{{Name: "a", LSN: 10}, {Name: "b", LSN: 5}}}
	r := New(pg, store, &fakeFencer{}, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "a"} })
	return r, pg, store
}

func TestStepNoLeader_RefusesToPromoteWithWeakSynchronousCommit(t *testing.T) {
	r, pg, store := noLeaderNode()
	pg.commitWeak = true
	if err := r.step(context.Background()); err == nil {
		t.Fatal("promotion refused silently: want an error")
	}
	if pg.promoted || store.campaigned != 0 {
		t.Fatalf("promoted=%v campaigns=%d with synchronous_commit below on", pg.promoted, store.campaigned)
	}
	if pg.ensureCalls == 0 {
		t.Fatal("EnsureSyncCommit not attempted before refusing")
	}
}

func TestStepNoLeader_RefusesToPromoteWhenSynchronousCommitUnreadable(t *testing.T) {
	for _, mod := range []func(*fakePG){
		func(p *fakePG) { p.commitErr = errors.New("unreadable") },
		func(p *fakePG) { p.ensureErr = errors.New("alter system refused") },
	} {
		r, pg, _ := noLeaderNode()
		mod(pg)
		if err := r.step(context.Background()); err == nil {
			t.Fatal("want an error")
		}
		if pg.promoted {
			t.Fatal("promoted without a verified synchronous_commit")
		}
	}
}

func TestStepNoLeader_PromotesWhenSynchronousCommitOn(t *testing.T) {
	r, pg, _ := noLeaderNode()
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !pg.promoted || pg.ensureCalls == 0 {
		t.Fatalf("promoted=%v ensure=%d", pg.promoted, pg.ensureCalls)
	}
}

// The leader makes synchronous_commit on and audits the overrides on every
// pass; an audit failure is logged and never stops the reconcile.
func TestLeaderEnsuresAndAuditsSynchronousCommit(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	pg.overrides = 2
	pg.auditErr = nil
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pg.ensureCalls == 0 || pg.auditCalls == 0 {
		t.Fatalf("ensure=%d audit=%d calls; want both at least once", pg.ensureCalls, pg.auditCalls)
	}

	store2 := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r2, pg2 := leaderNode(store2, 777)
	pg2.auditErr = errors.New("pg_db_role_setting unreadable")
	pg2.ensureErr = errors.New("alter system refused")
	if err := r2.step(context.Background()); err != nil {
		t.Fatalf("an ensure/audit failure stopped the reconcile: %v", err)
	}
}
