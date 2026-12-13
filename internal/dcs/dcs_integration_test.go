// dcs_integration_test.go — exercises the EtcdDCS against an embedded
// etcd. The embedded etcd dep is paid only in the test binary (the
// build tag is implicit — *_test.go files don't ship in the agent
// binary).
//
// These tests prove the safety hinge of weft-ha-postgresql :
//
//   - Campaign blocks until a node wins the lease ; subsequent calls
//     return immediately when the same node tries to re-campaign.
//   - Leader returns the winner with the encoded Member payload.
//   - AnnounceMember + Members round-trip JSON-encoded members.
//   - Closing the session drops the lease — the leader key vanishes.
//
// All four assertions match production behaviour : a fenced primary's
// lease expires on session close, peers see "no leader" on the next
// poll, the candidate fences the old primary then promotes.

package dcs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

// startEmbeddedEtcd boots a single-member etcd against loopback:0 and
// returns its client URL. The test t.Cleanup tears it down so a panic
// in the body still drains the server.
func startEmbeddedEtcd(t *testing.T) string {
	t.Helper()
	return startEmbeddedEtcdWith(t, nil)
}

// startEmbeddedEtcdWith is startEmbeddedEtcd with a hook on the server's
// configuration (a smaller request limit, for instance).
func startEmbeddedEtcdWith(t *testing.T, tune func(*embed.Config)) string {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = filepath.Join(t.TempDir(), "etcd")
	cfg.Name = "test"
	lcURL, _ := url.Parse("http://127.0.0.1:0")
	lpURL, _ := url.Parse("http://127.0.0.1:0")
	cfg.ListenClientUrls = []url.URL{*lcURL}
	cfg.AdvertiseClientUrls = []url.URL{*lcURL}
	cfg.ListenPeerUrls = []url.URL{*lpURL}
	cfg.AdvertisePeerUrls = []url.URL{*lpURL}
	cfg.InitialCluster = cfg.Name + "=" + lpURL.String()
	cfg.LogLevel = "error"
	cfg.Logger = "zap"
	if tune != nil {
		tune(cfg)
	}

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("StartEtcd: %v", err)
	}
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(15 * time.Second):
		e.Close()
		t.Fatal("embedded etcd never became ready in 15s")
	}
	t.Cleanup(func() { e.Close() })
	return "http://" + e.Clients[0].Addr().String()
}

func quietLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestEtcdDCS_CampaignAndLeader(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "test-cluster", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })

	self := Member{
		Name:    "node-1",
		DC:      "dc-a",
		APIAddr: ":8008",
		ConnURI: "postgres://node-1:5432/db",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := store.Campaign(ctx, self); err != nil {
		t.Fatalf("Campaign: %v", err)
	}

	got, has, err := store.Leader(ctx)
	if err != nil {
		t.Fatalf("Leader: %v", err)
	}
	if !has {
		t.Fatal("Leader returned !has after a successful Campaign")
	}
	if got.Name != "node-1" || got.DC != "dc-a" || got.ConnURI != self.ConnURI {
		t.Errorf("Leader = %+v ; want %+v", got, self)
	}
}

func TestEtcdDCS_NoLeaderInitially(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "empty-cluster", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })

	_, has, err := store.Leader(context.Background())
	if has {
		t.Fatalf("Leader returned has=true on an empty cluster")
	}
	// err is either ErrNoLeader or nil with has=false depending on
	// which etcd path serves the empty-prefix Get ; both are safe.
	if err != nil && err != ErrNoLeader {
		t.Errorf("unexpected error on empty cluster: %v", err)
	}
}

func TestEtcdDCS_AnnounceMemberRoundtrip(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "members-cluster", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })

	want := Member{
		Name:    "n2",
		DC:      "dc-b",
		APIAddr: "10.50.0.12:8008",
		ConnURI: "postgres://n2:5432/db",
	}
	if err := store.AnnounceMember(context.Background(), want); err != nil {
		t.Fatalf("AnnounceMember: %v", err)
	}
	got, err := store.Members(context.Background())
	if err != nil {
		t.Fatalf("Members: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("Members = %d, want 1", len(got))
	}
	v1 := got[0].Version
	if v1 <= 0 {
		t.Errorf("Version = %d, want the etcd ModRevision (> 0)", v1)
	}
	got[0].Version = 0
	if got[0] != want {
		t.Errorf("Members[0] = %+v ; want %+v", got[0], want)
	}

	// The freshness wait of a failover relies on every re-announcement, even
	// an identical one, moving Version forward.
	if err := store.AnnounceMember(context.Background(), want); err != nil {
		t.Fatalf("AnnounceMember again: %v", err)
	}
	again, err := store.Members(context.Background())
	if err != nil || len(again) != 1 {
		t.Fatalf("Members again: %v, %d", err, len(again))
	}
	if again[0].Version <= v1 {
		t.Errorf("Version after re-announcement = %d, not above %d", again[0].Version, v1)
	}
}

func TestEtcdDCS_ResignReleasesLeader(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "resign-cluster", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })

	self := Member{Name: "n1", DC: "dc-a", ConnURI: "x"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := store.Campaign(ctx, self); err != nil {
		t.Fatalf("Campaign: %v", err)
	}
	if _, has, _ := store.Leader(ctx); !has {
		t.Fatal("Leader missing after Campaign")
	}
	if err := store.Resign(ctx); err != nil {
		t.Fatalf("Resign: %v", err)
	}
	// Resign closes the underlying election ; a fresh Leader() check
	// should report no leader. We poll briefly because etcd takes a
	// few ms to propagate the watch event after Resign.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, has, _ := store.Leader(ctx)
		if !has {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("Leader still present 2s after Resign")
}

func TestEtcdDCS_CloseDropsLease(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "fence-cluster", 3, quietLog())

	// Campaign, announce a member, then close the store — simulating
	// a node abruptly fenced. A FRESH client should see the lease
	// expire and the member row disappear within session TTL + grace.
	self := Member{Name: "n1", DC: "dc-a", ConnURI: "x"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := store.Campaign(ctx, self); err != nil {
		t.Fatalf("Campaign: %v", err)
	}
	if err := store.AnnounceMember(ctx, self); err != nil {
		t.Fatalf("AnnounceMember: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Spin up a fresh observer.
	observer, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("observer client: %v", err)
	}
	defer observer.Close()

	// Wait for the lease (TTL 3 s) to expire plus a small grace ;
	// the members-prefix should empty out.
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := observer.Get(ctx, "/weft-ha-postgresql/fence-cluster/members/", clientv3.WithPrefix())
		if err == nil && len(resp.Kvs) == 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("member row still present 8s after Close — lease did NOT expire")
}

// TestEtcdDCS_SyncStateCAS : the sync key is a non-lease compare-and-swap
// record. Create-if-absent, update at the right revision, and a stale
// revision loses with ErrSyncConflict.
func TestEtcdDCS_SyncStateCAS(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	store := NewEtcdDCS([]string{endpoint}, "sync-cluster", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()

	if _, _, ok, err := store.ReadSync(ctx); err != nil || ok {
		t.Fatalf("ReadSync on empty store: ok=%v err=%v", ok, err)
	}
	first := SyncState{Leader: "n1", Members: []string{"n2", "n3"}}
	if err := store.Campaign(ctx, Member{Name: "n1"}); err != nil {
		t.Fatal(err)
	}
	if err := store.WriteSync(ctx, first, 0); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.WriteSync(ctx, first, 0); err != ErrSyncConflict {
		t.Fatalf("second create-if-absent: got %v, want ErrSyncConflict", err)
	}
	got, rev, ok, err := store.ReadSync(ctx)
	if err != nil || !ok || got.Leader != "n1" || len(got.Members) != 2 {
		t.Fatalf("ReadSync = %+v ok=%v err=%v", got, ok, err)
	}
	second := SyncState{Leader: "n1", Members: []string{"n2"}, Pending: &SyncPending{Members: []string{"n2"}, LSN: 7}}
	if err := store.WriteSync(ctx, second, rev); err != nil {
		t.Fatalf("update at current rev: %v", err)
	}
	if err := store.WriteSync(ctx, first, rev); err != ErrSyncConflict {
		t.Fatalf("update at stale rev: got %v, want ErrSyncConflict", err)
	}
	got, _, _, _ = store.ReadSync(ctx)
	if got.Pending == nil || got.Pending.LSN != 7 {
		t.Fatalf("pending lost: %+v", got)
	}
}

// TestEtcdDCS_SyncStateErrors : every failure of the sync key surfaces as an
// error (never as "absent" or "written"), because the reconciler treats an
// error as "leave things alone" and "absent" as "first boot".
func TestEtcdDCS_SyncStateErrors(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	dead, cancel := context.WithCancel(context.Background())
	cancel()
	st := SyncState{Leader: "n1"}

	// Cannot even open a session.
	fresh := NewEtcdDCS([]string{endpoint}, "err-cluster", 5, quietLog())
	t.Cleanup(func() { _ = fresh.Close() })
	if _, _, ok, err := fresh.ReadSync(dead); err == nil || ok || !strings.Contains(err.Error(), "etcd session") {
		t.Fatalf("ReadSync without a session: ok=%v err=%v, want the session error", ok, err)
	}
	if err := fresh.WriteSync(dead, st, 0); err == nil || !strings.Contains(err.Error(), "etcd session") {
		t.Fatalf("WriteSync without a session: err=%v, want the session error", err)
	}

	// An encoding failure must not reach etcd.
	enc := NewEtcdDCS([]string{endpoint}, "err-cluster3", 5, quietLog())
	t.Cleanup(func() { _ = enc.Close() })
	if err := enc.Campaign(context.Background(), Member{Name: "n1"}); err != nil {
		t.Fatal(err)
	}
	orig := marshalSync
	marshalSync = func(any) ([]byte, error) { return nil, errors.New("boom") }
	err := enc.WriteSync(context.Background(), st, 0)
	marshalSync = orig
	if err == nil || !strings.Contains(err.Error(), "marshal sync") {
		t.Fatalf("WriteSync with a failing encoder: %v, want marshal error", err)
	}
	if _, _, ok, _ := enc.ReadSync(context.Background()); ok {
		t.Fatal("a failed encode still wrote the key")
	}

	// Connected, then the request itself fails.
	store := NewEtcdDCS([]string{endpoint}, "err-cluster2", 5, quietLog())
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Campaign(context.Background(), Member{Name: "n1"}); err != nil {
		t.Fatal(err)
	}
	if err := store.WriteSync(context.Background(), st, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := store.ReadSync(dead); err == nil || ok || !strings.Contains(err.Error(), "read sync") {
		t.Fatalf("ReadSync on a dead context: ok=%v err=%v, want a read error", ok, err)
	}
	if err := store.WriteSync(dead, st, 1); err == nil || errors.Is(err, ErrSyncConflict) || !strings.Contains(err.Error(), "write sync") {
		t.Fatalf("WriteSync on a dead context: err=%v, want a write error", err)
	}
	// Absent is (false, nil), distinct from every error above.
	if _, rev, ok, err := enc.ReadSync(context.Background()); ok || err != nil || rev != 0 {
		t.Fatalf("absent key: rev=%d ok=%v err=%v, want 0 false nil", rev, ok, err)
	}

	// A corrupt value is an error, not an absent key.
	if _, err := store.client.Put(context.Background(), store.syncKey(), "{not json"); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := store.ReadSync(context.Background()); err == nil || ok {
		t.Fatalf("ReadSync of a corrupt value: ok=%v err=%v, want a decode error", ok, err)
	}
}

// WriteSync is guarded by leadership inside the same transaction: a node that
// never campaigned, and a leader whose election key is gone (lease lost), are
// refused with ErrNotLeader — not ErrSyncConflict — and nothing is written.
func TestEtcdDCS_WriteSyncRequiresLeadership(t *testing.T) {
	endpoint := startEmbeddedEtcd(t)
	ctx := context.Background()
	st := SyncState{Leader: "n1", Members: []string{"n2"}}

	never := NewEtcdDCS([]string{endpoint}, "lead-cluster", 5, quietLog())
	t.Cleanup(func() { _ = never.Close() })
	if err := never.WriteSync(ctx, st, 0); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("never campaigned: %v, want ErrNotLeader", err)
	}
	if _, _, ok, _ := never.ReadSync(ctx); ok {
		t.Fatal("a non-leader wrote the key")
	}

	old := NewEtcdDCS([]string{endpoint}, "lead-cluster", 5, quietLog())
	t.Cleanup(func() { _ = old.Close() })
	if err := old.Campaign(ctx, Member{Name: "n1"}); err != nil {
		t.Fatal(err)
	}
	if err := old.WriteSync(ctx, st, 0); err != nil {
		t.Fatalf("leader write: %v", err)
	}
	_, rev, _, _ := old.ReadSync(ctx)

	// Depose it: its election key disappears (lease expiry has this effect).
	_, elec, _ := old.connect(ctx)
	if _, err := old.client.Delete(ctx, elec.Key()); err != nil {
		t.Fatal(err)
	}
	next := SyncState{Leader: "n1", Members: []string{"n2", "n3"}}
	if err := old.WriteSync(ctx, next, rev); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("deposed leader: %v, want ErrNotLeader", err)
	}
	got, _, _, _ := old.ReadSync(ctx)
	if len(got.Members) != 1 {
		t.Fatalf("a deposed leader changed the key: %+v", got)
	}
}
