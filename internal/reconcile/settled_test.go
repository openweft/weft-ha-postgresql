package reconcile

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

// RPO 0 (3/3). current_setting shows the new list, but a walsender refreshes its
// sync_standby_priority only when it handles the reload (syncrep.c,
// SyncRepInitConfig "called at WALSender startup and after each SIGHUP"), and
// SyncRepReleaseWaiters trusts that stored priority. Until the removed standby's
// pg_stat_replication.sync_state is async, it can still release a commit under
// the old list, so neither the position (tick B) nor the shrink (tick C) may be
// taken.

func TestShrinkTickB_RemovedStandbyStillCountingDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	pg.stillCounting = []string{"n3"}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: recorded while the removed standby n3 still counts as synchronous", p)
	}
}

func TestShrinkTickB_SettledReadFailureDoesNotRecordPosition(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	pg.settledErr = errors.New("pg_stat_replication unreadable")
	if err := r.step(context.Background()); err == nil {
		t.Fatal("the sync_state read failure was swallowed")
	}
	if p := store.sync.Pending; p == nil || p.LSN != 0 {
		t.Fatalf("pending = %+v: recorded without reading sync_state", p)
	}
}

func TestShrinkTickB_AsksAboutKeptAndRemovedNames(t *testing.T) {
	store := &fakeDCS{sync: shrinkTickB(), syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 777)
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(pg.settledCalls) == 0 {
		t.Fatal("sync_state was never read")
	}
	last := pg.settledCalls[len(pg.settledCalls)-1]
	if fmt.Sprint(last[0]) != "[n2]" || fmt.Sprint(last[1]) != "[n3]" {
		t.Fatalf("keep=%v removed=%v, want keep [n2] removed [n3]", last[0], last[1])
	}
	if p := store.sync.Pending; p == nil || p.LSN != 777 {
		t.Fatalf("pending = %+v, want the position 777 once settled", p)
	}
}

func TestShrinkTickC_RemovedStandbyStillCountingKeepsKey(t *testing.T) {
	st := &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}
	store := &fakeDCS{sync: st, syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.syncStandbys = []string{"n2"} // the list is in force
	pg.stillCounting = []string{"n3"}
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sync.Members) != "[n2 n3]" {
		t.Fatalf("key shrunk to %v while n3 still counts as synchronous", store.sync.Members)
	}
}

func TestShrinkTickC_SettledReadFailureKeepsKey(t *testing.T) {
	st := &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}
	store := &fakeDCS{sync: st, syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.syncStandbys = []string{"n2"} // the list is in force
	pg.settledErr = errors.New("pg_stat_replication unreadable")
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sync.Members) != "[n2 n3]" {
		t.Fatalf("key shrunk to %v without reading sync_state", store.sync.Members)
	}
}

func TestShrinkTickC_ShrinksOnceSettled(t *testing.T) {
	st := &dcs.SyncState{Leader: "n1", Members: []string{"n2", "n3"}, Pending: &dcs.SyncPending{Members: []string{"n2"}, LSN: 400}}
	store := &fakeDCS{sync: st, syncRev: 1, members: []dcs.Member{{Name: "n1", DC: "dc-a"}, offDC("n2", 500)}}
	r, pg := leaderNode(store, 500)
	pg.syncStandbys = []string{"n2"} // the list is in force
	if err := r.step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(store.sync.Members) != "[n2]" {
		t.Fatalf("key = %v, want [n2]", store.sync.Members)
	}
}
