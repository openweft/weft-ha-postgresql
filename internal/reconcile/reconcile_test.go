package reconcile

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// fakePG is a hand-rolled stub for the postgres.Controller. Each method
// records whether it was called so the assertions read like English.
type fakePG struct {
	role         postgres.Role
	lsn          uint64
	roleErr      error
	promoted     bool
	demotedTo    string
	syncStandbys []string
	configured   int
	allowAsync   bool
	events       *[]string // shared with fakeDCS to assert call order
	configErr    error     // ConfigureSyncStandbys fails with it, list unchanged
	notInForce   bool      // reload "succeeds" but the value is not in force
	flushErr     error     // FlushLSN fails with it
	streamCalls  int       // StreamingAmong calls

	stillCounting []string   // removed names whose walsender still counts as sync
	settledErr    error      // SyncStandbysSettled fails with it
	settledCalls  [][]string // removed names of each SyncStandbysSettled call

	commitWeak  bool  // synchronous_commit is off/local/remote_write
	commitErr   error // SyncCommitInForce fails with it
	ensureErr   error // EnsureSyncCommit fails with it
	ensureCalls int
	overrides   int // per-role/database overrides below on
	auditErr    error
	auditCalls  int

	timeline        uint32   // value Timeline returns (0 reads as 1: see Timeline)
	timelineUnknown bool     // Timeline answers 0, "not read", with no error
	timelineErr     error    // Timeline fails with it
	notStreaming    []string // standbys with no pg_stat_replication row in 'streaming'
	streamErr       error    // StreamingAmong fails with it
	streamKeeps     bool     // ... and still returns the whole answer
	privErr         error    // PromotePrivilege refuses with it
	privCalls       int      // PromotePrivilege calls
	stopCalls       int      // StopStreaming calls
	stopErr         error    // StopStreaming fails with it
	promoteErr      error    // Promote fails with it

	ln lineageFake // lineage tokens (lineage_test.go)
}

func (f *fakePG) AllowAsyncFallback() bool { return f.allowAsync }

// Timeline: an unset timeline reads as 1, because the gate refuses an unknown
// (0) timeline and most tests are not about timelines; timelineUnknown asks for
// the real 0.
func (f *fakePG) Timeline(ctx context.Context) (uint32, error) {
	if f.timelineErr != nil {
		return 0, f.timelineErr
	}
	if f.timelineUnknown {
		return 0, nil
	}
	if f.timeline == 0 {
		return 1, nil
	}
	return f.timeline, nil
}

// StreamingAmong returns the names not listed in notStreaming.
func (f *fakePG) StreamingAmong(ctx context.Context, names []string) ([]string, error) {
	f.streamCalls++
	var out []string
	for _, n := range names {
		if !contains(f.notStreaming, n) {
			out = append(out, n)
		}
	}
	if f.streamErr != nil {
		if f.streamKeeps {
			return out, f.streamErr // the answer is whole, the error is still reported
		}
		return nil, f.streamErr
	}
	return out, nil
}

// EnsureSyncCommit counts the calls; commitWeak makes it fail to take effect.
func (f *fakePG) EnsureSyncCommit(ctx context.Context) error {
	f.ensureCalls++
	return f.ensureErr
}

// SyncCommitInForce: commitWeak simulates synchronous_commit off/local/remote_write.
func (f *fakePG) SyncCommitInForce(ctx context.Context) (bool, error) {
	return !f.commitWeak, f.commitErr
}

// AuditSyncCommitOverrides counts the calls.
func (f *fakePG) AuditSyncCommitOverrides(ctx context.Context) (int, error) {
	f.auditCalls++
	return f.overrides, f.auditErr
}

func record(events *[]string, e string) {
	if events != nil {
		*events = append(*events, e)
	}
}

func (f *fakePG) Role(ctx context.Context) (postgres.Role, error) {
	return f.role, f.roleErr
}
func (f *fakePG) FlushLSN(ctx context.Context) (uint64, error) {
	return f.lsn, f.flushErr
}
func (f *fakePG) PromotePrivilege(ctx context.Context) error {
	f.privCalls++
	return f.privErr
}
func (f *fakePG) Promote(ctx context.Context) error {
	record(f.events, "pg:promote")
	if f.promoteErr != nil {
		return f.promoteErr
	}
	f.promoted = true
	f.role = postgres.RolePrimary
	return nil
}
func (f *fakePG) Demote(ctx context.Context, upstream string) error {
	f.demotedTo = upstream
	return nil
}
func (f *fakePG) StopStreaming(ctx context.Context) error {
	f.stopCalls++
	return f.stopErr
}
func (f *fakePG) ConfigureSyncStandbys(ctx context.Context, standbys []string) error {
	f.configured++
	if f.configErr != nil {
		record(f.events, "pg-configure-failed")
		return f.configErr
	}
	f.syncStandbys = append([]string(nil), standbys...)
	record(f.events, fmt.Sprintf("pg:%v", standbys))
	return nil
}

// SyncStandbysInForce compares the last list that was successfully written;
// notInForce simulates a reload that has not taken effect.
func (f *fakePG) SyncStandbysInForce(ctx context.Context, standbys []string) (bool, error) {
	if f.notInForce {
		return false, nil
	}
	return equalStrings(f.syncStandbys, standbys), nil
}

// SyncStandbysSettled: a name in stillCounting keeps a walsender that counts
// toward the sync set (pg_stat_replication.sync_state <> 'async') even though
// the list no longer names it; settledErr makes the read fail.
func (f *fakePG) SyncStandbysSettled(ctx context.Context, removed []string) (bool, error) {
	f.settledCalls = append(f.settledCalls, append([]string(nil), removed...))
	if f.settledErr != nil {
		return false, f.settledErr
	}
	for _, n := range removed {
		if contains(f.stillCounting, n) {
			return false, nil
		}
	}
	return true, nil
}

// fakeDCS is a hand-rolled stub for the dcs.DCS. Stores a single leader,
// always returns the same member list, and tracks Campaign/Resign calls.
type fakeDCS struct {
	leader     dcs.Member
	hasLeader  bool
	members    []dcs.Member
	campaigned int
	resigned   int
	announced  int
	epoch      int64           // store revision, +1 per Members call
	frozen     map[string]bool // members whose announcement never advances
	membersErr map[int]error   // Members call number (1-based) -> error
	membersN   int
	leaderErr  error // Leader fails with it (not ErrNoLeader)

	rawTimelines bool                                          // Members keeps Timeline 0 instead of stamping 1 on it
	script       func(call int, out []dcs.Member) []dcs.Member // rewrites Members' answer (call is 1-based)

	sync      *dcs.SyncState
	syncRev   int64
	syncErr   error
	syncKeeps bool // ReadSync fails with syncErr and still returns the key
	writeErr  error
	writes    int
	events    *[]string

	ld lineageDCSFake // lineage tokens (lineage_test.go)
}

func (f *fakeDCS) ReadSync(ctx context.Context) (dcs.SyncState, int64, bool, error) {
	if f.syncErr != nil {
		if f.syncKeeps && f.sync != nil {
			return *f.sync, f.syncRev, true, f.syncErr // the key is whole, the error is still reported
		}
		return dcs.SyncState{}, 0, false, f.syncErr
	}
	if f.sync == nil {
		return dcs.SyncState{}, 0, false, nil
	}
	st := *f.sync
	if st.Timeline == 0 && !f.rawTimelines {
		st.Timeline = 1 // a key of the current format always names a timeline
	}
	return st, f.syncRev, true, nil
}

// withTL stamps timeline 1 on every position of snap that has none, for tests
// that compare positions and are not about timelines (0 refuses).
func withTL(snap Snapshot) Snapshot {
	if snap.Self.Timeline == 0 {
		snap.Self.Timeline = 1
	}
	ms := append([]dcs.Member(nil), snap.Members...)
	for i := range ms {
		if ms[i].Timeline == 0 {
			ms[i].Timeline = 1
		}
	}
	snap.Members = ms
	return snap
}
func (f *fakeDCS) WriteSync(ctx context.Context, st dcs.SyncState, prevRev int64) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	if prevRev != f.syncRev {
		return dcs.ErrSyncConflict
	}
	cp := st
	f.sync = &cp
	f.syncRev++
	f.writes++
	record(f.events, fmt.Sprintf("key:%v", st.Members))
	return nil
}

func (f *fakeDCS) Campaign(ctx context.Context, self dcs.Member) error {
	f.campaigned++
	f.leader = self
	f.hasLeader = true
	return nil
}
func (f *fakeDCS) Resign(ctx context.Context) error {
	f.resigned++
	f.hasLeader = false
	return nil
}
func (f *fakeDCS) Leader(ctx context.Context) (dcs.Member, bool, error) {
	if f.leaderErr != nil {
		return dcs.Member{}, false, f.leaderErr
	}
	if !f.hasLeader {
		return dcs.Member{}, false, dcs.ErrNoLeader
	}
	return f.leader, true, nil
}
func (f *fakeDCS) Observe(ctx context.Context) (<-chan dcs.Member, error) {
	return nil, nil
}

// Members models a cluster whose members re-announce between two reads: every
// call advances the store revision and stamps it on each member, except the
// names in frozen, whose announcement never moves (a member that stopped
// announcing). The returned slice is a copy.
func (f *fakeDCS) Members(ctx context.Context) ([]dcs.Member, error) {
	f.membersN++
	if err := f.membersErr[f.membersN]; err != nil {
		return nil, err
	}
	f.epoch++
	out := make([]dcs.Member, len(f.members))
	copy(out, f.members)
	for i := range out {
		if f.frozen[out[i].Name] {
			out[i].Version = 1
		} else {
			out[i].Version = f.epoch + 1
		}
		if out[i].Timeline == 0 && !f.rawTimelines {
			out[i].Timeline = 1
		}
	}
	if f.script != nil {
		out = f.script(f.membersN, out)
	}
	return out, nil
}
func (f *fakeDCS) AnnounceMember(ctx context.Context, self dcs.Member) error {
	f.announced++
	return nil
}
func (f *fakeDCS) Close() error { return nil }

// fakeFencer counts calls + lets the test choose success vs failure.
type fakeFencer struct {
	calls     int
	names     []string
	failNames map[string]bool
	onFence   func() // runs on every Fence call (a rival acting meanwhile)
}

func (f *fakeFencer) Fence(ctx context.Context, name string) error {
	f.calls++
	if f.onFence != nil {
		f.onFence()
	}
	f.names = append(f.names, name)
	if f.failNames[name] {
		return context.DeadlineExceeded
	}
	return nil
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestStepAsLeader_ConfiguresSyncStandbysFromOtherDCs(t *testing.T) {
	pg := &fakePG{role: postgres.RolePrimary}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "n1", DC: "dc-a"},
		hasLeader: true,
		members: []dcs.Member{
			{Name: "n1", DC: "dc-a"},
			{Name: "n2", DC: "dc-b"},
			{Name: "n3", DC: "dc-c"},
		},
	}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "n1", DC: "dc-a"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if len(pg.syncStandbys) != 2 {
		t.Fatalf("syncStandbys = %v, want [n2 n3]", pg.syncStandbys)
	}
	if f.calls != 0 {
		t.Errorf("leader path called fencer %d times (must be 0)", f.calls)
	}
}

func TestStepAsFollower_DemotesToLeader(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "n1", DC: "dc-a", ConnURI: "postgres://n1/db"},
		hasLeader: true,
		members:   []dcs.Member{{Name: "n1"}, {Name: "n2"}},
	}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "n2", DC: "dc-b"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.demotedTo != "postgres://n1/db" {
		t.Errorf("demotedTo = %q, want leader's ConnURI", pg.demotedTo)
	}
	if pg.promoted {
		t.Error("follower path promoted — must never")
	}
	if f.calls != 0 {
		t.Error("follower path called fencer — must never")
	}
}

func TestStepAsFollower_DemotesOnSplitBrain(t *testing.T) {
	// Local Postgres is somehow primary while DCS leader is elsewhere.
	pg := &fakePG{role: postgres.RolePrimary}
	store := &fakeDCS{
		leader:    dcs.Member{Name: "other", ConnURI: "postgres://other/db"},
		hasLeader: true,
	}
	r := New(pg, store, &fakeFencer{}, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "self"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.demotedTo == "" {
		t.Error("split-brain detection did NOT demote")
	}
}

func TestStepNoLeader_FencesAllPeersBeforePromoting(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 10}
	store := &fakeDCS{
		members: []dcs.Member{
			{Name: "a", LSN: 10},
			{Name: "b", LSN: 5},
			{Name: "c", LSN: 5},
		},
	}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "a"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if f.calls != 2 {
		t.Errorf("expected to fence 2 peers (b + c), got %d", f.calls)
	}
	if !pg.promoted {
		t.Error("did NOT promote after successful fence")
	}
	if store.campaigned != 1 {
		t.Errorf("did NOT campaign : campaigns = %d", store.campaigned)
	}
}

func TestStepNoLeader_RefusesToPromoteWhenFenceFails(t *testing.T) {
	pg := &fakePG{role: postgres.RoleReplica, lsn: 10}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "a", LSN: 10}, {Name: "b", LSN: 5}},
	}
	f := &fakeFencer{failNames: map[string]bool{"b": true}}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "a"} })

	if err := r.step(context.Background()); err == nil {
		t.Fatal("expected an error when fencing fails")
	}
	if pg.promoted {
		t.Error("PROMOTED despite fence failure — SAFETY VIOLATION")
	}
	if store.campaigned != 0 {
		t.Errorf("campaigned despite fence failure : %d", store.campaigned)
	}
}

func TestStepNoLeader_DefersToMoreAdvancedPeer(t *testing.T) {
	// We're "b" with LSN=100 ; "a" is at LSN=200 (more WAL replayed).
	// We must defer to "a" — promoting us would silently truncate 100
	// bytes of WAL. Lexical name order is irrelevant here ; LSN decides.
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "a", LSN: 200}, {Name: "b", LSN: 100}},
	}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "b"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.promoted {
		t.Error("promoted despite a more-advanced peer (LSN 200 vs our 100)")
	}
	if f.calls != 0 {
		t.Error("fenced anyone despite deferring")
	}
}

func TestStepNoLeader_DefersOnEqualLSNLexTieBreak(t *testing.T) {
	// LSNs equal — fallback to lex order. We're "b" and "a" is also at
	// the same LSN, so "a" wins the tie-break and we stay a standby.
	pg := &fakePG{role: postgres.RoleReplica, lsn: 500}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "a", LSN: 500}, {Name: "b", LSN: 500}},
	}
	f := &fakeFencer{}
	r := New(pg, store, f, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "b"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if pg.promoted {
		t.Error("promoted despite equal-LSN lex-earlier peer")
	}
	if f.calls != 0 {
		t.Error("fenced anyone despite deferring")
	}
}

func TestStepNoLeader_SingleNodeClusterPromotesItself(t *testing.T) {
	// A node that cannot vouch for a position (LSN 0) never promotes, even alone.
	pg := &fakePG{role: postgres.RoleReplica, lsn: 100}
	store := &fakeDCS{
		members: []dcs.Member{{Name: "only"}},
	}
	r := New(pg, store, &fakeFencer{}, time.Second, quietLog())
	r.SetSelfFn(func() dcs.Member { return dcs.Member{Name: "only"} })

	if err := r.step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if !pg.promoted {
		t.Error("single-node cluster did NOT promote itself")
	}
}
