package reconcile

// Lineage tokens in the state machine (SUPERVISOR.md:2819-2843 @
// 0690cd189709dc39830b268e71a2a889bf9bbcc3): phase 1 before pg_promote, binding
// from the data directory after it, the bootstrap comparison, the adoptions and
// the upgrade seed.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/metrics"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
)

// SetRecordAlert sets the number of store records above which an alert is
// logged (dcs.DefaultRecordAlert when unset; 0 keeps the default).
func (r *Reconciler) SetRecordAlert(n int) { r.recordAlert = n }

// DefaultPromoteWait bounds how long a pending promotion may wait for Postgres
// to leave recovery before the node is fenced.
const DefaultPromoteWait = 2 * time.Minute

// SetPromoteWait sets the bound (DefaultPromoteWait when n <= 0).
func (r *Reconciler) SetPromoteWait(d time.Duration) { r.promoteWait = d }

func (r *Reconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// boundPromoteWait fences this node once a pending promotion has waited longer
// than the bound with Postgres up and still in recovery (SUPERVISOR.md:2819-2843
// @ 0690cd189709dc39830b268e71a2a889bf9bbcc3: the wait is bounded, then the node is
// fenced and the next tick decides from the data directory with Postgres down).
func (r *Reconciler) boundPromoteWait(ctx context.Context, waiting bool) error {
	if !waiting {
		r.pendingSince = time.Time{}
		return nil
	}
	now := r.clock()
	if r.pendingSince.IsZero() {
		r.pendingSince = now
		return nil
	}
	limit := r.promoteWait
	if limit <= 0 {
		limit = DefaultPromoteWait
	}
	if now.Sub(r.pendingSince) <= limit {
		return nil
	}
	name := ""
	if r.selfFn != nil {
		name = r.selfFn().Name
	}
	r.log.Error("lineage: the promotion stayed pending past the bound with Postgres in recovery; fencing this node", "since", r.pendingSince, "bound", limit)
	if err := r.fencer.Fence(ctx, name); err != nil {
		return fmt.Errorf("fence after the promote-wait bound: %w", err)
	}
	r.pendingSince = time.Time{}
	return nil
}

func (r *Reconciler) refuseLineage(reason, msg string, err error) error {
	metrics.LineageRefusals.WithLabelValues(reason).Inc()
	r.log.Error("lineage: "+msg, "reason", reason, "err", err)
	return fmt.Errorf("lineage %s: %s: %w", reason, msg, err)
}

func parseList(s string) (lineage.List, error) {
	if s == "" {
		return nil, nil
	}
	return lineage.Unmarshal([]byte(s))
}

// observeLineage stamps the bound list on Self so AnnounceMember publishes it.
func (r *Reconciler) observeLineage(ctx context.Context, snap *Snapshot) {
	l, err := r.pg.Lineage(ctx)
	if err != nil {
		snap.LineageErr = err
		return
	}
	if b := l.Bound(); len(b) > 0 {
		if data, err := b.Marshal(); err == nil {
			snap.Self.Lineage = string(data)
		}
	}
}

// bindPending resolves a pending entry from the data directory, in the store
// first and on the node second, so a failure of either is retried from the files
// at the next tick. waiting is true while Postgres is still recovering.
func (r *Reconciler) bindPending(ctx context.Context) (waiting bool, err error) {
	res, err := r.pg.BindLineage(ctx)
	if err != nil {
		return false, r.refuseLineage("blocked", "the outcome of the promotion is uncertain; neither announcing nor campaigning", err)
	}
	switch res.Kind {
	case postgres.BindWait:
		r.log.Info("lineage: a promotion is pending and Postgres is still in recovery; waiting")
		return true, nil
	case postgres.BindBound:
		if err := r.store.BindPromotion(ctx, res.Token, res.TLI, res.Parent, res.Switch); err != nil {
			return false, fmt.Errorf("bind the promotion in the store: %w", err)
		}
		if err := r.pg.CommitLineage(ctx, res); err != nil {
			return false, err
		}
		return false, r.fenceUnledPrimary(ctx)
	case postgres.BindCancelled:
		if err := r.store.CancelPromotion(ctx, res.Token); err != nil {
			return false, fmt.Errorf("cancel the promotion in the store: %w", err)
		}
		if err := r.pg.CommitLineage(ctx, res); err != nil {
			return false, err
		}
		if err := r.store.Resign(ctx); err != nil {
			r.log.Warn("resign after a cancelled promotion failed", "err", err)
		}
	}
	return false, nil
}

// fenceUnledPrimary fences this node when its promotion has just been bound and
// the store holds no leader: a primary nobody leads is not served by the state
// machine (stepNoLeader leaves a primary alone), and a peer that could pass the
// gate would promote a second child of the same timeline. With Postgres down
// the next tick decides from the data directory and the bound record.
func (r *Reconciler) fenceUnledPrimary(ctx context.Context) error {
	_, has, err := r.store.Leader(ctx)
	if err != nil && !errors.Is(err, dcs.ErrNoLeader) {
		return fmt.Errorf("read the leader after binding: %w", err)
	}
	if has {
		return nil
	}
	name := ""
	if r.selfFn != nil {
		name = r.selfFn().Name
	}
	r.log.Error("lineage: the promotion is bound but the leader key is gone; fencing this node", "node", name)
	if err := r.fencer.Fence(ctx, name); err != nil {
		return fmt.Errorf("fence a primary without a leader key: %w", err)
	}
	return nil
}

func (r *Reconciler) checkRecords(s dcs.Snapshot) {
	limit := r.recordAlert
	if limit <= 0 {
		limit = dcs.DefaultRecordAlert
	}
	metrics.LineageRecords.Set(float64(len(s.Records)))
	if len(s.Records) > limit {
		r.log.Error("lineage: the store holds more records than the alert threshold", "records", len(s.Records), "threshold", limit)
	}
}

// maxEpoch is the highest epoch named by the lists.
func maxEpoch(lists ...lineage.List) uint64 {
	var m uint64
	for _, l := range lists {
		for _, e := range l {
			if e.Token.Epoch > m {
				m = e.Token.Epoch
			}
		}
	}
	return m
}

// lineageProven is the gate of a candidate, before anything is fenced: the list
// is readable, no promotion is unresolved, it does not fork any member's list,
// and it proves the local timeline (adopting from the store when it does not).
func (r *Reconciler) lineageProven(ctx context.Context, snap Snapshot) error {
	if snap.LineageErr != nil {
		return r.refuseLineage("damaged", "the local list is unreadable: not campaigning", snap.LineageErr)
	}
	own, err := r.pg.Lineage(ctx)
	if err != nil {
		return r.refuseLineage("damaged", "the local list is unreadable: not campaigning", err)
	}
	if _, ok := own.Pending(); ok {
		return r.refuseLineage("pending", "the previous promotion is unresolved: not campaigning", errors.New("pending entry"))
	}
	lists := []lineage.List{own}
	for _, m := range snap.Members {
		if m.Name == snap.Self.Name {
			continue
		}
		l, err := parseList(m.Lineage)
		if err != nil {
			return r.refuseLineage("unproven", "a member's published list is unreadable: not campaigning on a comparison that cannot be made ("+m.Name+")", err)
		}
		if err := lineage.Compare(own, l); err != nil {
			return r.refuseLineage("fork", "a member holds another token for a timeline id: not campaigning", err)
		}
		lists = append(lists, l)
	}
	t := snap.Self.Timeline
	if own.Covers(t) {
		return nil
	}
	holes, err := r.pg.Holes(ctx)
	if err != nil {
		return r.refuseLineage("unproven", "cannot list the uncovered timelines", err)
	}
	sn, err := r.store.ReadLineage(ctx)
	if err != nil {
		return r.refuseLineage("unproven", "cannot read the store records", err)
	}
	r.checkRecords(sn)
	me := maxEpoch(lists...)
	for _, h := range holes {
		tok, err := sn.AdoptTimeline(h.TLI, h.Parent, h.Switch, me)
		if err != nil {
			return r.refuseLineage("unproven", fmt.Sprintf("timeline %d cannot be adopted from the store", h.TLI), err)
		}
		if err := r.pg.AdoptToken(ctx, h.TLI, tok); err != nil {
			return r.refuseLineage("fork", fmt.Sprintf("timeline %d: the token from the store is refused", h.TLI), err)
		}
	}
	if own, err = r.pg.Lineage(ctx); err != nil || !own.Covers(t) {
		return r.refuseLineage("unproven", fmt.Sprintf("the list does not cover timeline %d", t), errors.Join(err, errors.New("no proof")))
	}
	return nil
}

// followLineage is the live adoption of a standby: the leader's published list
// must not differ from the own on any shared id (a fork refuses the stream), and
// the tokens of the own uncovered timelines are taken from it.
func (r *Reconciler) followLineage(ctx context.Context, snap Snapshot) error {
	lead, err := parseList(snap.Leader.Lineage)
	if err != nil {
		if serr := r.pg.StopStreaming(ctx); serr != nil {
			err = errors.Join(err, fmt.Errorf("stop streaming: %w", serr))
		}
		return r.refuseLineage("unproven", "the leader's published list is unreadable: not streaming", err)
	}
	if len(lead) == 0 {
		return nil
	}
	own, err := r.pg.Lineage(ctx)
	if err != nil {
		return r.refuseLineage("damaged", "the local list is unreadable: not streaming", err)
	}
	if err := lineage.Compare(own, lead); err != nil {
		// The refusal is enforced, not only reported: the walreceiver is stopped.
		if serr := r.pg.StopStreaming(ctx); serr != nil {
			err = errors.Join(err, fmt.Errorf("stop streaming: %w", serr))
		}
		return r.refuseLineage("fork", "the leader holds another token for a timeline id: not streaming", err)
	}
	holes, err := r.pg.Holes(ctx)
	if err != nil {
		if serr := r.pg.StopStreaming(ctx); serr != nil {
			err = errors.Join(err, fmt.Errorf("stop streaming: %w", serr))
		}
		return r.refuseLineage("unproven", "cannot list the uncovered timelines: not streaming", err)
	}
	for _, h := range holes {
		if tok, ok := lead.Get(h.TLI); ok {
			if err := r.pg.AdoptToken(ctx, h.TLI, tok); err != nil {
				return r.refuseLineage("fork", fmt.Sprintf("timeline %d: the leader's token is refused", h.TLI), err)
			}
		}
	}
	return nil
}

// leaderLineage keeps the leader's lineage in step: the upgrade seed while its
// timeline above 1 has no bound token, the published copy otherwise.
func (r *Reconciler) leaderLineage(ctx context.Context, snap Snapshot) {
	if snap.LineageErr != nil {
		r.log.Error("lineage: the local list is unreadable", "err", snap.LineageErr)
		return
	}
	own, err := r.pg.Lineage(ctx)
	if err != nil {
		return
	}
	t := snap.Self.Timeline
	if t > 1 && !own.Covers(t) {
		r.seed(ctx, snap, t)
		return
	}
	if snap.Self.Lineage != "" && snap.Leader.Lineage != snap.Self.Lineage {
		if err := r.store.PublishLineage(ctx, snap.Self); err != nil {
			r.log.Warn("lineage: publishing the list failed", "err", err)
		}
	}
}

// seed is the upgrade seed: the leader on timeline t > 1 with no bound token,
// once every member of the sync key streams from it, continues its leadership
// into a fresh epoch and binds (τ, t) over that epoch's record.
func (r *Reconciler) seed(ctx context.Context, snap Snapshot, t uint32) {
	st, _, ok, err := r.store.ReadSync(ctx)
	if err != nil || !ok {
		r.log.Info("lineage: seed waits for the sync key", "err", err)
		return
	}
	k := without(st.Members, snap.Self.Name)
	got, err := r.pg.StreamingAmong(ctx, k)
	if err != nil || len(got) != len(k) {
		r.log.Info("lineage: seed waits until every sync member streams from the leader", "members", k, "streaming", got, "err", err)
		return
	}
	epoch, err := r.store.Continue(ctx, snap.Self, t, nil)
	if err != nil {
		r.log.Warn("lineage: seed: continuing the leadership failed", "err", err)
		return
	}
	tok, err := lineage.NewToken(snap.Self.Name, epoch)
	if err != nil {
		r.log.Warn("lineage: seed: token", "err", err)
		return
	}
	cur, parent, sw, err := r.pg.CurrentSwitch(ctx)
	if err != nil || cur != t {
		r.log.Warn("lineage: seed: cannot read the switch point of the current timeline", "timeline", cur, "err", err)
		return
	}
	if err := r.store.Seed(ctx, tok, cur, parent, sw); err != nil {
		r.log.Warn("lineage: seed refused by the store", "err", err)
		return
	}
	if err := r.pg.AdoptToken(ctx, cur, tok); err != nil {
		r.log.Warn("lineage: seed: the local list refused the token", "err", err)
		return
	}
	r.log.Info("lineage: seeded", "timeline", cur, "token", tok.String())
}
