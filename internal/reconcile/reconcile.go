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
	stepHook func(ctx context.Context, snap Snapshot)   // test seam
	sleep    func(ctx context.Context, d time.Duration) // test seam: wait between freshness polls

	keptWarned  bool // strict-mode "keeping previous set" WARN already logged
	recordAlert int  // lineage record count above which an alert is logged

	promoteWait  time.Duration    // bound on a pending promotion with Postgres still in recovery
	pendingSince time.Time        // first tick of the current wait; zero when not waiting
	prevLeader   string           // leader this node followed at the previous follower tick; "" otherwise
	prevTLI      uint32           // the local timeline at that tick
	now          func() time.Time // test seam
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
	// LineageErr is set when the local lineage list could not be read.
	LineageErr error
	// MembersErr is set when the members could not be read: an unread list is
	// not an empty one, and a comparison over it refuses.
	MembersErr error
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
		sleep:  sleepCtx,
	}
}

// sleepCtx waits d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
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
	// A pending promotion is resolved from the data directory before anything
	// else: while it is unresolved this node neither announces nor campaigns
	// (a waiting node, still in recovery, simply continues as a standby).
	waiting, err := r.bindPending(ctx)
	if err != nil {
		return err
	}
	if err := r.boundPromoteWait(ctx, waiting); err != nil {
		return err
	}
	if waiting {
		// Nothing is announced or dispatched while the promotion waits: this
		// node holds the leader key, and stepAsLeader would resign it on seeing
		// Postgres still in recovery. The bound above ends the wait.
		return nil
	}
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
	// The timeline is announced with the LSN: a position is only comparable
	// within one timeline (PostgreSQL 17 docs, "Continuous Archiving and
	// Point-in-Time Recovery", timelines: a promotion forks the history and
	// the same LSN then names different WAL on each branch).
	if tl, err := r.pg.Timeline(ctx); err == nil {
		snap.Self.Timeline = tl
	}
	leader, has, err := r.store.Leader(ctx)
	if err != nil && !errors.Is(err, dcs.ErrNoLeader) {
		return snap, err
	}
	snap.Leader = leader
	snap.HasLeader = has
	if members, err := r.store.Members(ctx); err == nil {
		snap.Members = members
	} else {
		snap.MembersErr = err
	}
	r.observeLineage(ctx, &snap)
	return snap, nil
}

// stepAsLeader keeps the cluster running steady-state. We recompute
// synchronous_standby_names against the live member list so a new replica
// joining is included in the sync set within one tick.
func (r *Reconciler) stepAsLeader(ctx context.Context, snap Snapshot) error {
	r.prevLeader, r.prevTLI = "", 0 // not a follower tick: no live stream to vouch for a hole
	// Defence in depth : a node shouldn't be in the leader path if Postgres
	// is in recovery. Demote ourselves rather than serve a misleading API.
	if snap.LocalRole == postgres.RoleReplica {
		r.log.Error("inconsistent : DCS says leader is us but Postgres is in recovery — resigning")
		return r.store.Resign(ctx)
	}
	r.leaderLineage(ctx, snap)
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
	cands, err := r.offDCStandbys(ctx, snap)
	if err != nil {
		r.log.Warn("read pg_stat_replication failed — leaving synchronous_standby_names untouched", "err", err)
		return nil
	}
	desired := sortedCopy(cands)
	st, rev, ok, err := r.store.ReadSync(ctx)
	if err != nil {
		r.log.Warn("read sync state failed — leaving synchronous_standby_names untouched", "err", err)
		return nil
	}
	// Timeline 0 means "not read": a key written with it would disable every
	// timeline check of the failover gate, so nothing is written until it is known.
	if snap.Self.Timeline == 0 {
		r.log.Warn("own timeline unknown — leaving the sync key and synchronous_standby_names untouched")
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
		if err := r.store.WriteSync(ctx, dcs.SyncState{Leader: self, Members: members, Timeline: snap.Self.Timeline}, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
		return r.configure(ctx, members)
	}
	// A promotion moves this primary to a new timeline while the key still names
	// the one it replaced: rewrite it (Members and Pending kept), otherwise no
	// candidate could ever match the key after this primary dies.
	if st.Timeline != snap.Self.Timeline {
		st.Timeline = snap.Self.Timeline
		if err := r.store.WriteSync(ctx, st, rev); err != nil {
			return fmt.Errorf("write sync state: %w", err)
		}
		return r.configure(ctx, st.Members)
	}
	if add := diff(desired, st.Members); len(add) > 0 {
		next := dcs.SyncState{Leader: self, Members: union(st.Members, add), Timeline: snap.Self.Timeline}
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
			if contains(target, m.Name) && m.Timeline == snap.Self.Timeline && m.LSN >= p.LSN {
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
				if err := r.store.WriteSync(ctx, dcs.SyncState{Leader: self, Members: target, Timeline: snap.Self.Timeline}, rev); err != nil {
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
	// A fork of the leader's lineage refuses the stream: no Demote, no upstream.
	if err := r.followLineage(ctx, snap); err != nil {
		if snap.LocalRole == postgres.RolePrimary {
			// The refusal must not leave a primary that does not lead running
			// (the demote below would be skipped, and following the leader is
			// what the refusal forbids): it is fenced.
			name := snap.Self.Name
			r.log.Error("split-brain with a lineage refusal: local Postgres is primary, the leader is elsewhere and its lineage is not proven — fencing this node", "node", name)
			if ferr := r.fencer.Fence(ctx, name); ferr != nil {
				err = errors.Join(err, fmt.Errorf("fence a primary under a lineage refusal: %w", ferr))
			}
		}
		return err
	}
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
	r.prevLeader, r.prevTLI = "", 0 // not a follower tick: no live stream to vouch for a hole
	// Not the leader: the override count is not audited on this path and must
	// not keep reporting the last leader pass.
	metrics.SyncCommitOverrides.Set(0)
	if snap.LocalRole == postgres.RolePrimary {
		// A primary whose lease expired (or whose cluster cold-started on a
		// timeline above 1) holds the only copy of the history: it takes the
		// leadership back only on a lineage the store does not contradict.
		return r.primaryWithoutLeader(ctx, snap)
	}
	if snap.LocalRole != postgres.RoleReplica {
		// Postgres role unknown. Don't campaign.
		return nil
	}
	// Before anything is read, fenced or recorded: a role that cannot EXECUTE
	// pg_promote refuses here, with an alert on every tick (the check logs it).
	if err := r.pg.PromotePrivilege(ctx); err != nil {
		return err
	}
	if err := r.lineageProven(ctx, snap); err != nil {
		return err
	}
	toFence, seen, ok := r.mayPromote(ctx, snap)
	if !ok {
		return nil
	}
	fenced := map[string]bool{}
	if old := seen.state.Leader; seen.present && old != "" && old != snap.Self.Name {
		// Fence the old primary FIRST and alone: it is the only node that can
		// still acknowledge a commit, and stopping a standby before it would
		// destroy the one copy of a commit only that standby acknowledged.
		if err := r.fencer.Fence(ctx, old); err != nil {
			r.log.Error("fence failed — REFUSING to promote", "peer", old, "err", err)
			return err
		}
		fenced[old] = true
		// Announcements read before the fence may predate commits the old
		// primary acknowledged just before it stopped. Wait for every sync
		// member to announce AFTER the fence, then decide again on that data.
		fresh, ok := r.freshAfterFence(ctx, snap, seen.state)
		if !ok {
			return nil
		}
		snap = fresh
		if !r.keyedGate(snap, seen.state) {
			return nil
		}
		toFence = livePeers(snap)
	}
	// Fence every peer. If any fence fails, REFUSE to promote and try
	// again next tick — never proceed on a maybe-stopped peer.
	for _, name := range toFence {
		if fenced[name] {
			continue
		}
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
	// Phase 1: win the leadership and record the pending token in one store
	// transaction, then write it to the local list, BEFORE pg_promote.
	tok, err := r.store.BeginPromotion(ctx, snap.Self, snap.Self.Timeline, snap.Self.LSN)
	if err != nil {
		if errors.Is(err, dcs.ErrNotWon) {
			r.log.Info("not promoting : another member won the leadership")
			return nil
		}
		return err
	}
	if err := r.pg.RecordPending(ctx, tok, snap.Self.Timeline, snap.Self.LSN); err != nil {
		r.log.Error("not promoting : cannot record the pending token locally", "err", err)
		if cerr := r.store.CancelPromotion(ctx, tok); cerr != nil {
			r.log.Error("cancelling the pending record failed", "err", cerr)
		} else if rerr := r.store.Resign(ctx); rerr != nil {
			r.log.Warn("resign failed", "err", rerr)
		}
		return err
	}
	if err := r.pg.Promote(ctx); err != nil {
		// The outcome is read from the data directory at the next tick.
		return err
	}
	// Promotion succeeded — bump the failover counter before binding.
	metrics.FailoversTotal.Inc()
	_, err = r.bindPending(ctx)
	return err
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
	seen := syncSeen{rev: srev, present: ok, state: st}
	if !ok {
		if !r.isMostAdvanced(snap) {
			r.log.Info("not campaigning : not the most-advanced standby (or a peer's LSN is unknown)", "self_lsn", snap.LocalLSN)
			return nil, seen, false
		}
		return livePeers(snap), seen, true
	}
	if !r.keyedGate(snap, st) {
		return nil, seen, false
	}
	fence := livePeers(snap)
	if st.Leader != "" && st.Leader != snap.Self.Name && !contains(fence, st.Leader) {
		fence = append(fence, st.Leader)
	}
	return fence, seen, true
}

// keyedGate is the durable-key promotion rule, see mayPromote. It is pure over
// (snap, st) so stepNoLeader can run it again on the post-fence snapshot.
//
// Positions are compared as (timeline, LSN): an LSN means the same WAL only
// within one timeline, so the key records the timeline its leader ran on
// (dcs.SyncState.Timeline) and a node on any other timeline is refused, as
// is a member that has not announced one.
func (r *Reconciler) keyedGate(snap Snapshot, st dcs.SyncState) bool {
	self := snap.Self.Name
	if !contains(st.Members, self) && !(st.Leader == self && len(st.Members) == 0) {
		r.log.Info("not campaigning : not a synchronous member", "members", st.Members)
		return false
	}
	if snap.Self.LSN == 0 {
		r.log.Info("not campaigning : own LSN not yet observed")
		return false
	}
	// Timeline 0 is "unknown", never a value: like LSN 0 it refuses.
	if snap.Self.Timeline == 0 {
		r.log.Info("not campaigning : own timeline not yet observed")
		return false
	}
	// A key with Timeline 0 (written before the field existed) names no timeline,
	// and "no timeline" must never switch the guard off: the member's own exact
	// timeline then stands for it, so every other member must be on that same one.
	keyTL := st.Timeline
	if keyTL == 0 {
		keyTL = snap.Self.Timeline
	}
	if snap.Self.Timeline != keyTL {
		r.log.Warn("not campaigning : own timeline differs from the sync key's", "own", snap.Self.Timeline, "key", st.Timeline)
		return false
	}
	live := make(map[string]dcs.Member, len(snap.Members))
	for _, m := range snap.Members {
		live[m.Name] = m
	}
	var missing, diverged []string
	best := snap.Self
	for _, name := range st.Members {
		if name == self {
			continue
		}
		m, up := live[name]
		if !up || m.LSN == 0 || m.Timeline == 0 {
			missing = append(missing, name)
			continue
		}
		if m.Timeline != keyTL {
			diverged = append(diverged, name)
			continue
		}
		if ahead(m, best) {
			best = m
		}
	}
	if len(missing) > 0 {
		r.log.Warn("not campaigning : synchronous members not heard from — they may hold acknowledged commits", "missing", missing)
		return false
	}
	if len(diverged) > 0 {
		r.log.Warn("not campaigning : synchronous members not on the sync key's timeline — positions are not comparable", "members", diverged, "key", keyTL)
		return false
	}
	if best.Name != self {
		r.log.Info("not campaigning : a synchronous member is more advanced", "best", best.Name)
		return false
	}
	return true
}

// ahead reports whether a holds strictly more WAL than b, as (timeline, LSN),
// the name breaking exact ties so every node picks the same winner.
func ahead(a, b dcs.Member) bool {
	switch {
	case a.Timeline != b.Timeline:
		return a.Timeline > b.Timeline
	case a.LSN != b.LSN:
		return a.LSN > b.LSN
	default:
		return a.Name < b.Name
	}
}

// freshAfterFence re-reads the member list after the old primary was fenced
// and waits until every other synchronous member has announced AFTER that
// moment, for at most three reconcile periods, which ValidateTiming keeps below
// the lease TTL.
//
// "After the fence" means a SECOND etcd ModRevision bump past the post-fence
// base. observe reads the position before step announces it, so the first bump
// after the base may carry a position read before the fence (the Put was in
// flight). Steps are serial per node: the announcement after that one was read
// by an observe that started after the first Put, hence after the base read,
// hence after the fence. Only that second bump is trusted. It returns the snapshot rebuilt
// from those announcements with this node's own position re-read: once the
// old primary is stopped no commit can be acknowledged, so those positions are
// final. It returns false when some member did not announce in time.
func (r *Reconciler) freshAfterFence(ctx context.Context, snap Snapshot, st dcs.SyncState) (Snapshot, bool) {
	base := map[string]int64{}
	members, err := r.store.Members(ctx)
	if err != nil {
		r.log.Warn("not promoting : cannot read members after fencing", "err", err)
		return snap, false
	}
	for _, m := range members {
		base[m.Name] = m.Version
	}
	step := max(r.period/10, time.Millisecond)
	// The loop bound is structural (polls reads, each followed by one step of
	// sleep: about three periods in all), so no condition inside it can make the
	// wait unbounded.
	polls := int(3 * r.period / step)
	first := map[string]int64{} // first bump seen past base: still possibly stale
	var stale []string
	fresh := false
	for i := 0; i <= polls && ctx.Err() == nil; i++ {
		members, err = r.store.Members(ctx)
		if err != nil {
			r.log.Warn("not promoting : cannot read members after fencing", "err", err)
			return snap, false
		}
		stale = freshness(members, st.Members, snap.Self.Name, base, first)
		if len(stale) == 0 {
			fresh = true
			break
		}
		r.sleep(ctx, step)
	}
	if !fresh {
		r.log.Warn("not promoting : synchronous members did not announce since the old primary was fenced", "stale", stale)
		return snap, false
	}
	out := snap
	out.Members = members
	// Our own position, re-read: 0 (or an error) means the node can no longer vouch
	// for what it holds (the WAL gate closed, the timeline unknown), and a stale
	// pre-fence value must not stand in for it.
	lsn, err := r.pg.FlushLSN(ctx)
	if err != nil || lsn == 0 {
		r.log.Warn("not promoting : own LSN unreadable after fencing", "err", err)
		return snap, false
	}
	tl, err := r.pg.Timeline(ctx)
	if err != nil || tl == 0 {
		r.log.Warn("not promoting : own timeline unreadable after fencing", "err", err)
		return snap, false
	}
	out.LocalLSN = lsn
	out.Self.LSN = lsn
	out.Self.Timeline = tl
	return out, true
}

// freshness returns the members of want (except self) that are absent or whose
// announcement has not advanced twice past base. The first version above base
// is recorded in first (mutated) and still counts as stale; only a later one is
// fresh.
func freshness(members []dcs.Member, want []string, self string, base, first map[string]int64) []string {
	have := map[string]int64{}
	for _, m := range members {
		have[m.Name] = m.Version
	}
	var stale []string
	for _, n := range want {
		if n == self {
			continue
		}
		v, ok := have[n]
		switch {
		case !ok || v <= base[n]:
			stale = append(stale, n)
		case first[n] == 0:
			first[n] = v
			stale = append(stale, n)
		case v <= first[n]:
			stale = append(stale, n)
		}
	}
	return stale
}

// syncSeen is the sync key as mayPromote read it: stepNoLeader re-reads the
// key after fencing and aborts if either field moved.
type syncSeen struct {
	rev     int64
	present bool
	state   dcs.SyncState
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
	// Our own 0 is a refusal too: an LSN or timeline of 0 is "cannot vouch".
	if snap.Self.Timeline == 0 || snap.Self.LSN == 0 {
		return false
	}
	best := snap.Self
	for _, m := range snap.Members {
		if m.Name == snap.Self.Name {
			continue
		}
		if m.LSN == 0 || m.Timeline == 0 {
			return false
		}
		// No key here, so no key timeline: this node's own exact timeline stands
		// for it, as in keyedGate. A peer on another timeline holds WAL whose
		// LSN is not comparable with ours, so the node refuses instead of ranking.
		if m.Timeline != snap.Self.Timeline {
			r.log.Warn("not campaigning : a member is on another timeline — positions are not comparable", "member", m.Name, "own", snap.Self.Timeline, "member_timeline", m.Timeline)
			return false
		}
		// (timeline, LSN) order; the name breaks exact ties only, so lexical
		// order never takes precedence over data freshness.
		if ahead(m, best) {
			best = m
		}
	}
	// Sole healthy member (no peer) wins by definition; otherwise we win iff
	// nobody is ahead of us.
	return best.Name == snap.Self.Name
}

// offDCStandbys returns the names of members in different DCs from us,
// used as the synchronous_standby_names set. ANY 1 from this set covers
// a DC-failure RPO-0 commitment.
//
// Only members that are streaming from THIS primary count
// (pg_stat_replication.state = 'streaming', PostgreSQL 17 monitoring docs
// Table 27.14): a member announced in etcd may be on another timeline or
// disconnected, and naming it in synchronous_standby_names would let a commit
// wait on a node that holds none of this primary's WAL.
func (r *Reconciler) offDCStandbys(ctx context.Context, snap Snapshot) ([]string, error) {
	out := make([]string, 0, len(snap.Members))
	for _, m := range snap.Members {
		if m.Name == snap.Self.Name {
			continue
		}
		if m.DC != snap.Self.DC {
			out = append(out, m.Name)
		}
	}
	if len(out) == 0 {
		return out, nil
	}
	return r.pg.StreamingAmong(ctx, out)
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
