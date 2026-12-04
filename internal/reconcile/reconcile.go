// Package reconcile runs the HA state machine: it observes the DCS and the
// local Postgres instance, decides what the node should be, and acts
// (promote / demote / fence). This is the safety-critical core — every
// decision is conservative: when in doubt, never promote.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/fencing"
	"github.com/openweft/weft-ha-postgresql/internal/metrics"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// Reconciler ticks the state machine for one node.
type Reconciler struct {
	pg       postgres.Controller
	store    dcs.DCS
	fencer   fencing.Fencer
	period   time.Duration
	log      *slog.Logger
	selfFn   func() dcs.Member
	stepHook func(ctx context.Context, snap Snapshot) // test seam

	keptWarned bool // strict-mode "keeping previous set" WARN already logged
}

// Snapshot is the observed state at the top of one reconcile tick. Exposed
// as a struct so tests can drive the state machine without an etcd or a
// real Postgres.
type Snapshot struct {
	LocalRole postgres.Role
	LocalLSN  uint64
	Leader    dcs.Member
	HasLeader bool
	Members   []dcs.Member
	Self      dcs.Member
}

// New builds a Reconciler. period is how often the loop runs.
func New(
	pg postgres.Controller,
	store dcs.DCS,
	fencer fencing.Fencer,
	period time.Duration,
	log *slog.Logger,
) *Reconciler {
	if period <= 0 {
		period = 5 * time.Second
	}
	return &Reconciler{
		pg:     pg,
		store:  store,
		fencer: fencer,
		period: period,
		log:    log,
	}
}

// SetSelfFn registers a callback that returns the local member's identity.
// Wired by main.go from the static Config ; tests can pass a fake.
func (r *Reconciler) SetSelfFn(fn func() dcs.Member) {
	r.selfFn = fn
}

// Run drives the loop until ctx is cancelled, returning ctx.Err().
func (r *Reconciler) Run(ctx context.Context) error {
	t := time.NewTicker(r.period)
	defer t.Stop()
	r.log.Info("reconcile loop started", "interval", r.period)
	for {
		select {
		case <-ctx.Done():
			r.log.Info("reconcile loop stopping", "reason", ctx.Err())
			return ctx.Err()
		case <-t.C:
			if err := r.step(ctx); err != nil {
				// A failing step must never crash the agent: log and retry next tick.
				r.log.Error("reconcile step failed", "err", err)
			}
		}
	}
}

// step is one pass of the state machine. The shape :
//
//  1. observe : local role + LSN, current leader + members, self identity.
//
//  2. announce self under the lease so peers discover us.
//
//  3. dispatch on (HasLeader, IsLeaderUs, LocalRole) :
//
//     a) leader exists and IS us       → keep the lease, reconcile
//     synchronous_standby_names against the live member list.
//     b) leader exists and is NOT us   → ensure we replicate from them.
//     Demote if we're somehow primary (split-brain detection).
//     c) no leader, we're the candidate → FENCE the old primaries, then
//     Promote + Campaign. Conservative : only the most-advanced
//     standby campaigns ; others stay as standbys.
//
// Step is idempotent : running it twice in succession on a converged
// cluster is a no-op.
func (r *Reconciler) step(ctx context.Context) error {
	snap, err := r.observe(ctx)
	if err != nil {
		return err
	}
	if r.stepHook != nil {
		r.stepHook(ctx, snap)
	}
	// Surface the observed role to Prometheus before deciding what to do.
	// 0=unknown, 1=primary, 2=replica — matches the metric Help text.
	metrics.NodeRole.WithLabelValues(snap.Self.Name).Set(float64(snap.LocalRole))
	// Always re-announce so the lease keeps our membership row alive.
	if err := r.store.AnnounceMember(ctx, snap.Self); err != nil {
		r.log.Warn("announce member failed", "err", err)
		// Don't abort the step — the next tick will try again.
	}

	switch {
	case snap.HasLeader && snap.Leader.Name == snap.Self.Name:
		return r.stepAsLeader(ctx, snap)
	case snap.HasLeader && snap.Leader.Name != snap.Self.Name:
		return r.stepAsFollower(ctx, snap)
	default:
		return r.stepNoLeader(ctx, snap)
	}
}

// observe collects everything the dispatcher needs. Failures on the
// HasLeader path are NORMAL — initial cluster boot has no leader.
func (r *Reconciler) observe(ctx context.Context) (Snapshot, error) {
	var snap Snapshot
	if r.selfFn != nil {
		snap.Self = r.selfFn()
	}
	role, err := r.pg.Role(ctx)
	if err != nil {
		// Postgres is unreachable — treat as unknown role. The dispatcher
		// will refuse to promote in this state.
		r.log.Warn("postgres role unreachable", "err", err)
		snap.LocalRole = postgres.RoleUnknown
	} else {
		snap.LocalRole = role
	}
	if lsn, err := r.pg.FlushLSN(ctx); err == nil {
		snap.LocalLSN = lsn
		// Stamp the LSN onto Self so AnnounceMember publishes it ; peers
		// then read it from their Members() snapshot and isMostAdvanced
		// can compare bytes-of-WAL instead of guessing by node name.
		snap.Self.LSN = lsn
	}
	leader, has, err := r.store.Leader(ctx)
	if err != nil && !errors.Is(err, dcs.ErrNoLeader) {
		return snap, err
	}
	snap.Leader = leader
	snap.HasLeader = has
	if members, err := r.store.Members(ctx); err == nil {
		snap.Members = members
	}
	return snap, nil
}

// stepAsLeader keeps the cluster running steady-state. We recompute
// synchronous_standby_names against the live member list so a new replica
// joining is included in the sync set within one tick.
func (r *Reconciler) stepAsLeader(ctx context.Context, snap Snapshot) error {
	// Defence in depth : a node shouldn't be in the leader path if Postgres
	// is in recovery. Demote ourselves rather than serve a misleading API.
	if snap.LocalRole == postgres.RoleReplica {
		r.log.Error("inconsistent : DCS says leader is us but Postgres is in recovery — resigning")
		return r.store.Resign(ctx)
	}
	return r.reconcileSyncSet(ctx, snap)
}

// configure applies a synchronous_standby_names list, logging (not failing) on
// error: the next tick retries.
func (r *Reconciler) configure(ctx context.Context, names []string) error {
	if err := r.pg.ConfigureSyncStandbys(ctx, names); err != nil {
		r.log.Warn("ConfigureSyncStandbys failed (continuing)", "err", err)
	}
	return nil
}

// reconcileSyncSet keeps synchronous_standby_names and the durable sync key
// (dcs.SyncState) consistent. Invariant: every name Postgres waits on is in
// the key's Members, so a candidate that hears from every Member holds every
// acknowledged commit (Patroni replication_modes.rst lines 44-109, 129-135).
//
//   - Growing the set writes the key FIRST, then Postgres.
//   - Shrinking is two-phase: Postgres first with the target list, and the key
//     keeps the old Members until a remaining member has caught up to the
//     primary's position captured AFTER the new list took effect (one tick
//     later; pg_reload_conf is assumed applied within one reconcile period).
//     Only then is the key shrunk; until then a candidate must still hear from
//     the removed standby.
//   - The set never shrinks to empty: with no live off-DC standby the previous
//     list stays (commits block when those standbys are really gone), unless
//     async fallback was explicitly enabled.
func (r *Reconciler) reconcileSyncSet(ctx context.Context, snap Snapshot) error {
	// synchronous_commit next to the list: off/local/remote_write would
	// acknowledge a commit before a standby flushed it. Failures are logged and
	// never stop the pass; tick B and C refuse to rely on the list until
	// SyncCommitInForce confirms it.
	if err := r.pg.EnsureSyncCommit(ctx); err != nil {
		r.log.Warn("EnsureSyncCommit failed (continuing)", "err", err)
	}
	if _, err := r.pg.AuditSyncCommitOverrides(ctx); err != nil {
		r.log.Warn("AuditSyncCommitOverrides failed (continuing)", "err", err)
	}
	self := snap.Self.Name
	desired := sortedCopy(offDCStandbys(snap))
	st, rev, ok, err := r.store.ReadSync(ctx)
	if err != nil {
		r.log.Warn("read sync state failed — leaving synchronous_standby_names untouched", "err", err)
		return nil
	}
	if !ok || st.Leader != self {
		// New leader (or first boot): keep the previous set so no standby that
		// may hold an acknowledged commit drops out, and add the live ones.
		var base []string
		if ok {
			base = without(st.Members, self)
		}
		members := union(base, desired)
		if err := r.store.WriteSync(ctx, dcs.SyncState{Leader: self, Members: members}, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
		return r.configure(ctx, members)
	}
	if add := diff(desired, st.Members); len(add) > 0 {
		next := dcs.SyncState{Leader: self, Members: union(st.Members, add)}
		if err := r.store.WriteSync(ctx, next, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
		r.keptWarned = false
		return r.configure(ctx, next.Members)
	}
	target := intersect(st.Members, desired)
	if len(target) == len(st.Members) {
		r.keptWarned = false
		if st.Pending != nil {
			st.Pending = nil
			if err := r.store.WriteSync(ctx, st, rev); err != nil {
				return fmt.Errorf("write sync state: %w", err)
			}
		}
		return r.configure(ctx, st.Members)
	}
	if len(target) == 0 {
		if r.pg.AllowAsyncFallback() {
			return r.configure(ctx, nil) // key unchanged: Members still guard failover
		}
		if !r.keptWarned {
			r.keptWarned = true
			r.log.Warn("no live off-DC standby — keeping the previous synchronous set; commits block until one returns",
				"members", st.Members)
		}
		return r.configure(ctx, st.Members)
	}
	r.keptWarned = false
	p := st.Pending
	switch {
	case p == nil || !equalStrings(p.Members, target):
		// Tick A: apply the target to Postgres; the key keeps the old Members.
		st.Pending = &dcs.SyncPending{Members: target}
		if err := r.store.WriteSync(ctx, st, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
	case p.LSN == 0:
		// Tick B (a reconcile period after A): the new list is in force, so the
		// current position bounds every commit the removed standbys could have
		// been the only ones to acknowledge.
		// The LSN is recorded only once the target list is CONFIRMED live: apply
		// it (propagating failure), read current_setting back, and take the
		// position AFTER that. Otherwise a failed tick-A ALTER SYSTEM would let
		// the old list keep acknowledging commits above the recorded LSN.
		if err := r.pg.ConfigureSyncStandbys(ctx, target); err != nil {
			return fmt.Errorf("shrink: apply sync standbys: %w", err)
		}
		if live, err := r.pg.SyncStandbysInForce(ctx, target); err != nil || !live {
			r.log.Warn("shrink: new synchronous_standby_names not in force yet — not recording the position", "err", err)
			return err
		}
		// The list only gives RPO 0 if a commit waits for a standby flush.
		if ok, err := r.pg.SyncCommitInForce(ctx); err != nil || !ok {
			r.log.Warn("shrink: synchronous_commit is not on/remote_apply — not recording the position", "err", err)
			return err
		}
		// current_setting is not enough: a walsender drops its sync priority
		// only when it handles the reload, and until then it can still release
		// a commit under the old list. The removed standbys must read async.
		if ok, err := r.pg.SyncStandbysSettled(ctx, diff(st.Members, target)); err != nil || !ok {
			r.log.Warn("shrink: a removed standby still counts as synchronous — not recording the position", "err", err)
			return err
		}
		lsn, err := r.pg.FlushLSN(ctx)
		if err != nil || lsn == 0 {
			return err
		}
		st.Pending = &dcs.SyncPending{Members: target, LSN: lsn}
		if err := r.store.WriteSync(ctx, st, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
		return nil
	default:
		// Tick C: finalise once a remaining member holds that position and the
		// target list is still in force.
		for _, m := range snap.Members {
			if contains(target, m.Name) && m.LSN >= p.LSN {
				if live, err := r.pg.SyncStandbysInForce(ctx, target); err != nil || !live {
					r.log.Warn("shrink: target list not in force — key not shrunk", "err", err)
					return r.configure(ctx, target)
				}
				if ok, err := r.pg.SyncStandbysSettled(ctx, diff(st.Members, target)); err != nil || !ok {
					r.log.Warn("shrink: a removed standby still counts as synchronous — key not shrunk", "err", err)
					return r.configure(ctx, target)
				}
				if ok, err := r.pg.SyncCommitInForce(ctx); err != nil || !ok {
					r.log.Warn("shrink: synchronous_commit is not on/remote_apply — key not shrunk", "err", err)
					return r.configure(ctx, target)
				}
				if err := r.store.WriteSync(ctx, dcs.SyncState{Leader: self, Members: target}, rev); err != nil {
					return fmt.Errorf("write sync state: %w", err)
				}
				break
			}
		}
	}
	return r.configure(ctx, target)
}

// stepAsFollower makes sure we replicate from the current leader. The
// pg.Demote call is a no-op when our primary_conninfo already matches —
// pgx submits an ALTER SYSTEM that GUC validates as identical.
//
// If Postgres claims to be primary while the DCS says otherwise, we
// surface the split-brain by demoting locally. Fencing is the leader's
// responsibility, not ours.
func (r *Reconciler) stepAsFollower(ctx context.Context, snap Snapshot) error {
	// Not the leader: the override count is no longer audited here and must
	// not keep reporting the last leader pass.
	metrics.SyncCommitOverrides.Set(0)
	switch snap.LocalRole {
	case postgres.RolePrimary:
		r.log.Error("split-brain : local Postgres is primary but DCS leader is elsewhere — demoting")
		return r.pg.Demote(ctx, snap.Leader.ConnURI)
	case postgres.RoleReplica:
		// Already a replica — nudge upstream just in case the leader's
		// ConnURI changed (e.g. an IP rotation).
		return r.pg.Demote(ctx, snap.Leader.ConnURI)
	default:
		// Postgres role unknown — wait. Never act on uncertainty.
		return nil
	}
}

// stepNoLeader is the failover hot path. We :
//
//  1. Refuse to promote if our local Postgres isn't a replica (we don't
//     know its LSN, can't compare against peers).
//  2. Check we are the most-advanced replica. If not, stay put — the
//     more-advanced peer will campaign.
//  3. FENCE every other member before we touch pg_promote(). The old
//     primary lives somewhere in the members list ; fencing them all is
//     safe because they're all standbys from our point of view.
//  4. Only on a successful fence : Promote, Campaign.
//
// Each safety check that fails leaves us as a replica. Two ticks later we
// re-evaluate ; the cluster converges.
func (r *Reconciler) stepNoLeader(ctx context.Context, snap Snapshot) error {
	if snap.LocalRole != postgres.RoleReplica {
		// We're either primary (a split-brain corner case where the lease
		// expired but our pg never demoted) or unknown. Don't campaign.
		return nil
	}
	toFence, seen, ok := r.mayPromote(ctx, snap)
	if !ok {
		return nil
	}
	// Fence every peer. If any fence fails, REFUSE to promote and try
	// again next tick — never proceed on a maybe-stopped peer.
	for _, name := range toFence {
		if err := r.fencer.Fence(ctx, name); err != nil {
			r.log.Error("fence failed — REFUSING to promote", "peer", name, "err", err)
			return err
		}
	}
	// Fencing takes time: a rival may have promoted and rewritten the key in
	// the meantime. Re-read it and abort if anything moved.
	st, rev, present, err := r.store.ReadSync(ctx)
	if err != nil {
		r.log.Warn("not promoting : cannot re-read the sync state after fencing", "err", err)
		return nil
	}
	if present != seen.present || rev != seen.rev {
		r.log.Warn("not promoting : sync state changed while fencing", "was", seen.rev, "now", rev)
		return nil
	}
	// Close the async window: BEFORE pg_promote the new primary's
	// synchronous_standby_names must already be the inherited Members minus
	// self (strict placeholder when there is no key), so no commit is ever
	// acknowledged without a member of the set.
	var inherited []string
	if present {
		inherited = without(st.Members, snap.Self.Name)
	}
	if err := r.pg.ConfigureSyncStandbys(ctx, inherited); err != nil {
		r.log.Error("not promoting : cannot set synchronous_standby_names first", "err", err)
		return err
	}
	// Same for synchronous_commit: ALTER SYSTEM is not replicated, so this node
	// may still carry a weaker value; a commit acknowledged below on would not
	// wait for the flush the shrink protocol compares.
	if err := r.pg.EnsureSyncCommit(ctx); err != nil {
		r.log.Error("not promoting : cannot make synchronous_commit on first", "err", err)
		return err
	}
	inForce, err := r.pg.SyncCommitInForce(ctx)
	if err != nil {
		r.log.Error("not promoting : cannot read synchronous_commit", "err", err)
		return err
	}
	if !inForce {
		r.log.Error("not promoting : synchronous_commit is below on, RPO 0 would not hold")
		return errors.New("synchronous_commit below on: refusing to promote")
	}
	if err := r.pg.Promote(ctx); err != nil {
		return err
	}
	// Promotion succeeded — bump the failover counter BEFORE Campaign so we
	// don't lose the signal if the etcd campaign blocks/fails ; the failover
	// has happened either way.
	metrics.FailoversTotal.Inc()
	return r.store.Campaign(ctx, snap.Self)
}

// mayPromote is the failover gate. It returns the peers to fence and whether
// this node may promote.
//
// With a durable sync key (the normal case once a leader has run), only a
// member of the key's Members may promote, and only after EVERY other Member
// is alive with a known LSN and this node holds the highest (name breaks
// ties): a down sync standby, or one not yet reporting, may hold a commit this
// node lacks, so the answer is "refuse" until it is heard from. This is
// Patroni's quorum promotion rule (replication_modes.rst lines 129-135, 224).
// A non-member — even the most advanced — can never promote.
//
// Without a key (cluster never had a leader) the legacy rule applies: most
// advanced of the live members, where a live peer with LSN 0 BLOCKS instead of
// being skipped.
//
// The fence set is every live peer plus the key's recorded leader: the old
// primary's lease is gone, so it is not among the live members, yet it may
// still be running.
func (r *Reconciler) mayPromote(ctx context.Context, snap Snapshot) ([]string, syncSeen, bool) {
	st, srev, ok, err := r.store.ReadSync(ctx)
	if err != nil {
		r.log.Warn("not campaigning : cannot read the sync state", "err", err)
		return nil, syncSeen{}, false
	}
	seen := syncSeen{rev: srev, present: ok}
	self := snap.Self.Name
	if !ok {
		if !r.isMostAdvanced(snap) {
			r.log.Info("not campaigning : not the most-advanced standby (or a peer's LSN is unknown)", "self_lsn", snap.LocalLSN)
			return nil, seen, false
		}
		return livePeers(snap), seen, true
	}
	if !contains(st.Members, self) && !(st.Leader == self && len(st.Members) == 0) {
		r.log.Info("not campaigning : not a synchronous member", "members", st.Members)
		return nil, seen, false
	}
	if snap.Self.LSN == 0 {
		r.log.Info("not campaigning : own LSN not yet observed")
		return nil, seen, false
	}
	live := make(map[string]dcs.Member, len(snap.Members))
	for _, m := range snap.Members {
		live[m.Name] = m
	}
	var missing []string
	best := snap.Self
	for _, name := range st.Members {
		if name == self {
			continue
		}
		m, up := live[name]
		if !up || m.LSN == 0 {
			missing = append(missing, name)
			continue
		}
		if m.LSN > best.LSN || (m.LSN == best.LSN && m.Name < best.Name) {
			best = m
		}
	}
	if len(missing) > 0 {
		r.log.Warn("not campaigning : synchronous members not heard from — they may hold acknowledged commits", "missing", missing)
		return nil, seen, false
	}
	if best.Name != self {
		r.log.Info("not campaigning : a synchronous member is more advanced", "best", best.Name)
		return nil, seen, false
	}
	fence := livePeers(snap)
	if st.Leader != "" && st.Leader != self && !contains(fence, st.Leader) {
		fence = append(fence, st.Leader)
	}
	return fence, seen, true
}

// syncSeen is the sync key as mayPromote read it: stepNoLeader re-reads the
// key after fencing and aborts if either field moved.
type syncSeen struct {
	rev     int64
	present bool
}

func livePeers(snap Snapshot) []string {
	var out []string
	for _, m := range snap.Members {
		if m.Name != snap.Self.Name {
			out = append(out, m.Name)
		}
	}
	return out
}

// isMostAdvanced returns true when this node's LSN is >= every other
// member's announced LSN. The membership directory carries the LSN
// (see dcs.Member.LSN), populated by postgres.FlushLSN (received-or-replayed
// on replicas, pg_current_wal_lsn on primaries).
//
// Why this matters for safety : the promotion path's whole reason for
// existing is to preserve durability across a fenced primary loss. If
// we promote a node with stale WAL while a more-advanced replica is
// online, those forward bytes are unrecoverable — replicas resync
// from the new timeline. The PRE-existing implementation tie-broke
// by lexical node name with NO LSN comparison, which meant a
// brand-new lag-behind replica named "aa-fresh" could beat a fully-
// caught-up replica named "zz-canonical" and silently truncate WAL.
//
// Algorithm :
//
//  1. Find the maximum announced LSN across this node + peers.
//  2. If our LSN < max → we are NOT the most advanced. Return false.
//  3. If our LSN == max → tie-break by lexical name (deterministic
//     so every node agrees on the same winner without a coordinator).
//  4. Otherwise our LSN > max → we win outright.
//
// Peers with LSN==0 are "not yet observed": they BLOCK promotion (return
// false), because an unobserved peer may be the most advanced one. A 0/0 LSN
// exists only during the first ticks before a reconciler has read pg_lsn, so
// the block is brief.
func (r *Reconciler) isMostAdvanced(snap Snapshot) bool {
	var (
		maxLSN     = snap.Self.LSN
		bestName   = snap.Self.Name
		peerExists bool
	)
	for _, m := range snap.Members {
		if m.Name == snap.Self.Name {
			continue
		}
		if m.LSN == 0 {
			return false
		}
		peerExists = true
		switch {
		case m.LSN > maxLSN:
			maxLSN = m.LSN
			bestName = m.Name
		case m.LSN == maxLSN && m.Name < bestName:
			// Tie-broken by name only when LSNs are equal — preserves
			// the determinism property without giving lex order
			// precedence over data freshness.
			bestName = m.Name
		}
	}
	if !peerExists {
		// Sole healthy member — we're the most advanced by definition.
		return true
	}
	// We win iff our LSN reached the top AND we hold the tie-break.
	return snap.Self.LSN == maxLSN && snap.Self.Name == bestName
}

// offDCStandbys returns the names of members in different DCs from us,
// used as the synchronous_standby_names set. ANY 1 from this set covers
// a DC-failure RPO-0 commitment.
func offDCStandbys(snap Snapshot) []string {
	out := make([]string, 0, len(snap.Members))
	for _, m := range snap.Members {
		if m.Name == snap.Self.Name {
			continue
		}
		if m.DC != snap.Self.DC {
			out = append(out, m.Name)
		}
	}
	return out
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func contains(set []string, name string) bool {
	for _, s := range set {
		if s == name {
			return true
		}
	}
	return false
}

// without returns set minus name, sorted.
func without(set []string, name string) []string {
	var out []string
	for _, s := range set {
		if s != name {
			out = append(out, s)
		}
	}
	return sortedCopy(out)
}

// union returns the sorted union of a and b without duplicates.
func union(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range append(append([]string(nil), a...), b...) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// diff returns the elements of a that are not in b.
func diff(a, b []string) []string {
	var out []string
	for _, s := range a {
		if !contains(b, s) {
			out = append(out, s)
		}
	}
	return out
}

// intersect returns the sorted elements of a that are also in b.
func intersect(a, b []string) []string {
	var out []string
	for _, s := range a {
		if contains(b, s) {
			out = append(out, s)
		}
	}
	return sortedCopy(out)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
