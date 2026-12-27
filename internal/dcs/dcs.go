// Package dcs is the distributed configuration store: the single source of
// truth for cluster leadership and membership. It is backed by etcd, whose
// 3-DC quorum is what lets the cluster survive the loss of one datacenter.
package dcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sync"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// ErrNoLeader is returned by Leader when no node currently holds the lease.
var ErrNoLeader = errors.New("dcs: no leader")

// Member describes a cluster member as registered in the DCS.
type Member struct {
	// Name is the unique node name (matches config.Config.NodeName).
	Name string `json:"name"`
	// DC is the member's failure domain.
	DC string `json:"dc"`
	// APIAddr is where the member's role API can be reached.
	APIAddr string `json:"api_addr"`
	// ConnURI is the libpq URI standbys use to replicate from this member when
	// it is the leader.
	ConnURI string `json:"conn_uri"`
	// LSN is the member's last observed WAL position, in pg_lsn-diff bytes
	// from 0/0. Populated by the local reconciler (postgres.FlushLSN) from
	// GREATEST(pg_last_wal_receive_lsn, pg_last_wal_replay_lsn) on replicas
	// or pg_current_wal_lsn on primaries. Used by leader
	// election : the most-advanced replica wins promotion, with lexical
	// node-name as the tie-breaker only when LSNs are equal. Zero on
	// startup before the first observation completes.
	LSN uint64 `json:"lsn,omitempty"`
	// Timeline is the member's WAL timeline (postgres.Controller.Timeline),
	// announced together with LSN: positions on different timelines are not
	// comparable, so failover compares (Timeline, LSN). Zero means unknown.
	Timeline uint32 `json:"timeline,omitempty"`
	// Lineage is the member's BOUND lineage list in its text form
	// (lineage.List.Marshal without the pending entry): the leader publishes it
	// on its leader key, a copy for live adoption (W1e). Empty on timeline 1.
	Lineage string `json:"lineage,omitempty"`
	// Version is the etcd ModRevision of the member's record, filled by Members
	// and never written. The store revision only grows (the per-key version
	// restarts at 1 when a lease expiry deletes and re-creates the key), so a
	// larger value proves the member announced after a given moment.
	Version int64 `json:"-"`
}

// ErrSyncConflict is returned by WriteSync when the sync key changed since it
// was read (compare-and-swap lost).
var ErrSyncConflict = errors.New("dcs: sync state changed concurrently")

// ErrNotLeader is returned by WriteSync when this node does not hold the
// election (never campaigned, session rebuilt, lease lost or key replaced).
var ErrNotLeader = errors.New("dcs: not the leader — sync state not written")

// SyncPending records an in-progress removal of standbys from the sync set
// (see reconcile: two-phase shrink). LSN is zero until the primary has
// captured its WAL position after the new list took effect.
type SyncPending struct {
	Members []string `json:"members"`
	LSN     uint64   `json:"lsn,omitempty"`
}

// SyncState is the durable record of which standbys may hold acknowledged
// commits. It lives in a NON-lease key, so it survives the primary's death:
// that is what lets a candidate know which standbys it must hear from before
// it may promote (Patroni's /sync key, replication_modes.rst lines 44-109).
// Invariant maintained by the leader: every name in synchronous_standby_names
// is in Members.
type SyncState struct {
	Leader  string   `json:"leader"`
	Members []string `json:"members"`
	// Timeline is the leader's timeline when it wrote the key; a candidate on
	// another timeline cannot compare positions and refuses. Zero means unknown.
	Timeline uint32       `json:"timeline,omitempty"`
	Pending  *SyncPending `json:"pending,omitempty"`
}

// DCS abstracts the distributed store. The etcd implementation uses a lease so
// leadership is automatically lost if an agent stops renewing it (e.g. its
// micro-VM is fenced).
type DCS interface {
	// Campaign blocks until this node becomes leader or ctx is cancelled.
	Campaign(ctx context.Context, self Member) error
	// Resign voluntarily gives up leadership.
	Resign(ctx context.Context) error
	// Leader returns the current leader. Returns (Member{}, false, ErrNoLeader)
	// when no node holds the lease.
	Leader(ctx context.Context) (Member, bool, error)
	// Observe streams the current leader on every leadership change until ctx
	// is cancelled.
	Observe(ctx context.Context) (<-chan Member, error)
	// Members lists every registered member.
	Members(ctx context.Context) ([]Member, error)
	// AnnounceMember writes/refreshes the local member's metadata so peers
	// can discover its DC + ConnURI. Idempotent ; safe to call every tick.
	AnnounceMember(ctx context.Context, self Member) error
	// ReadSync returns the durable sync state and its revision. ok is false
	// when the key has never been written.
	ReadSync(ctx context.Context) (st SyncState, rev int64, ok bool, err error)
	// WriteSync replaces the sync state if its revision is still prevRev
	// (0 = create only if absent); otherwise it returns ErrSyncConflict.
	WriteSync(ctx context.Context, st SyncState, prevRev int64) error
	// Lineage tokens (W1e), SUPERVISOR.md:2819-2843 @ 0690cd189709dc39830b268e71a2a889bf9bbcc3.

	// BeginPromotion makes the caller leader and, in the same transaction,
	// writes the pending record (τ, parent, P): phase 1. ErrNotWon when another
	// node holds the election (the record is then cancelled).
	BeginPromotion(ctx context.Context, self Member, parent uint32, p uint64) (lineage.Token, error)
	// BindPromotion adds (t, switch point) to the record: phase 2. Idempotent.
	BindPromotion(ctx context.Context, tok lineage.Token, t, parent uint32, switchPoint uint64) error
	// CancelPromotion cancels a pending record (outcome b). Idempotent.
	CancelPromotion(ctx context.Context, tok lineage.Token) error
	// Continue is the leadership of a member that does not promote.
	// It returns the epoch of the leadership.
	Continue(ctx context.Context, self Member, t uint32, tok *lineage.Token) (uint64, error)
	// Seed writes the upgrade seed over the leader's own continued record.
	Seed(ctx context.Context, tok lineage.Token, t, parent uint32, switchPoint uint64) error
	// SetAdoptionOff writes the marker a human sets after a restore.
	SetAdoptionOff(ctx context.Context, reason string) error
	// PublishLineage republishes the leader key with self.Lineage.
	PublishLineage(ctx context.Context, self Member) error
	// ReadLineage reads the counter, the records and the marker.
	ReadLineage(ctx context.Context) (Snapshot, error)
	// Close releases the etcd client + concurrency.Session (drops the lease).
	Close() error
}

// newEtcdClient dials etcd; a test replaces it to watch the clients it makes.
var newEtcdClient = clientv3.New

// EtcdDCS is the etcd-backed DCS using concurrency.Election for lease-based
// leader election. The session's TTL is the failover window — a fenced
// primary's lease expires automatically after TTL seconds even if it never
// resigns cleanly (the etcd server drops the key).
type EtcdDCS struct {
	endpoints  []string
	cluster    string
	log        *slog.Logger
	sessionTTL int
	// maxRecords overrides the record bound (0 keeps it); a test lowers it.
	maxRecords int
	// alert is the configured record alert (0 = default); the bound derives from it.
	alert int
	// floor overrides MaxLeadershipRecords as the floor of the bound (0 keeps
	// it); a test lowers it so that the alert alone sets the bound.
	floor int

	mu     sync.Mutex
	client *clientv3.Client
	// recvCap is the MaxCallRecvMsgSize the client was dialled with: tooLarge
	// compares a refusal's limit against it, not against recvLimit(), which moves
	// if the record bound changes after the dial.
	recvCap  int
	session  *concurrency.Session
	election *concurrency.Election
	// orphans are pending records whose cancellation failed (the store was
	// unreachable): retried at every announcement, so a record no node owns does
	// not stay pending and block the adoption of its parent timeline.
	orphans []lineage.Token
}

// NewEtcdDCS returns a DCS backed by the given etcd endpoints for one cluster.
// sessionTTL is the lease TTL in seconds ; pick a value between 10 (snappy
// failover, but tight on network jitter) and 30 (safe under WAN flapping).
func NewEtcdDCS(endpoints []string, cluster string, sessionTTL int, log *slog.Logger) *EtcdDCS {
	if sessionTTL <= 0 {
		sessionTTL = 20 // above 3 x the default 5 s reconcile interval
	}
	return &EtcdDCS{
		endpoints:  endpoints,
		cluster:    cluster,
		log:        log,
		sessionTTL: sessionTTL,
	}
}

// connect lazily opens the etcd client + session. The session owns the lease
// that all leader-election keys hang off — losing the session means losing
// leadership automatically (which is what we want when the node is fenced).
//
// connect also detects a DEAD session (network partition, lease expiry) and
// rebuilds it transparently. Without this check the session struct would stay
// cached forever even after etcd dropped the lease, which means a recovered
// agent would never re-campaign : it would just keep talking to a corpse.
// The reconcile loop interprets the rebuilt session as "we lost leadership",
// promotes nobody, and waits for a peer to win the new election.
func (d *EtcdDCS) connect(ctx context.Context) (*concurrency.Session, *concurrency.Election, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.session != nil && d.election != nil {
		// Cheap liveness check : the session's Done() channel is closed
		// when the lease expires or KeepAlive can no longer reach etcd.
		select {
		case <-d.session.Done():
			d.log.Warn("etcd session lost (lease expired or partitioned) — rebuilding")
			d.session = nil
			d.election = nil
		default:
			return d.session, d.election, nil
		}
	}
	if d.client == nil {
		limit := d.recvLimit()
		cli, err := newEtcdClient(clientv3.Config{
			Endpoints:   d.endpoints,
			DialTimeout: 5 * time.Second,
			// A byte cap on every response: the count bound alone would let a few
			// huge records through (see recvLimit).
			MaxCallRecvMsgSize: limit,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("etcd client: %w", err)
		}
		// A --max-txn-ops under MinTxnOps would stall every leadership commit
		// silently. The probe runs on every connection until one succeeds: a
		// refusal fails the DCS call, closes the client and keeps none, so the
		// next call probes again (connect is lazy, nothing fails at startup).
		if err := d.probeMaxTxnOps(ctx, cli); err != nil {
			_ = cli.Close()
			return nil, nil, err
		}
		d.client = cli
		d.recvCap = limit
	}
	sess, err := concurrency.NewSession(d.client,
		concurrency.WithTTL(d.sessionTTL),
		concurrency.WithContext(ctx),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("etcd session: %w", err)
	}
	d.session = sess
	d.election = concurrency.NewElection(sess, d.electionPrefix())
	return sess, d.election, nil
}

func (d *EtcdDCS) electionPrefix() string {
	return path.Join("/weft-ha-postgresql", d.cluster, "leader")
}

func (d *EtcdDCS) membersPrefix() string {
	return path.Join("/weft-ha-postgresql", d.cluster, "members") + "/"
}

// Campaign blocks until this node wins the lease. Returns nil on success,
// ctx.Err() on cancellation. Caller MUST AnnounceMember separately so peers
// can discover the leader's ConnURI from the members directory.
func (d *EtcdDCS) Campaign(ctx context.Context, self Member) error {
	_, elec, err := d.connect(ctx)
	if err != nil {
		return err
	}
	val, err := json.Marshal(self)
	if err != nil {
		return fmt.Errorf("marshal self: %w", err)
	}
	if err := elec.Campaign(ctx, string(val)); err != nil {
		return fmt.Errorf("campaign: %w", err)
	}
	d.log.Info("won election", "name", self.Name, "dc", self.DC)
	return nil
}

// Resign voluntarily gives up the lease. Idempotent — calling Resign without
// holding leadership is a no-op.
func (d *EtcdDCS) Resign(ctx context.Context) error {
	d.mu.Lock()
	elec, sess, cli := d.election, d.session, d.client
	d.mu.Unlock()
	if elec == nil || sess == nil {
		return nil
	}
	if key := elec.Key(); key != "" {
		// The key is deleted only while it is still this process's: a takeover
		// keeps the creation revision and moves the key to the new process's
		// lease, so the old process's Resign must not remove it.
		tx, err := cli.Txn(ctx).If(
			clientv3.Compare(clientv3.CreateRevision(key), "=", elec.Rev()),
			clientv3.Compare(clientv3.LeaseValue(key), "=", int64(leaseOf(sess))),
		).Then(clientv3.OpDelete(key)).Commit()
		if err != nil {
			return fmt.Errorf("resign: %w", err)
		}
		if !tx.Succeeded {
			d.log.Info("resign skipped: the leader key is no longer this process's")
			return nil
		}
	}
	if err := elec.Resign(ctx); err != nil {
		return fmt.Errorf("resign: %w", err)
	}
	d.log.Info("resigned leadership")
	return nil
}

// Leader returns the current leader by reading the election key. Returns
// (Member{}, false, ErrNoLeader) when no lease holder exists.
func (d *EtcdDCS) Leader(ctx context.Context) (Member, bool, error) {
	_, elec, err := d.connect(ctx)
	if err != nil {
		return Member{}, false, err
	}
	resp, err := elec.Leader(ctx)
	if err != nil {
		if errors.Is(err, concurrency.ErrElectionNoLeader) {
			return Member{}, false, ErrNoLeader
		}
		return Member{}, false, fmt.Errorf("leader: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return Member{}, false, ErrNoLeader
	}
	var m Member
	if err := json.Unmarshal(resp.Kvs[0].Value, &m); err != nil {
		return Member{}, false, fmt.Errorf("decode leader: %w", err)
	}
	return m, true, nil
}

// Observe streams the current leader on every election change. The channel
// closes when ctx is cancelled or the underlying session expires.
func (d *EtcdDCS) Observe(ctx context.Context) (<-chan Member, error) {
	_, elec, err := d.connect(ctx)
	if err != nil {
		return nil, err
	}
	raw := elec.Observe(ctx)
	out := make(chan Member, 4)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-raw:
				if !ok {
					return
				}
				if len(ev.Kvs) == 0 {
					continue
				}
				var m Member
				if err := json.Unmarshal(ev.Kvs[0].Value, &m); err != nil {
					d.log.Warn("observe: decode leader", "err", err)
					continue
				}
				select {
				case out <- m:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

// AnnounceMember writes the local member's metadata under the members
// directory with the session's lease. The key vanishes automatically when
// the session expires (e.g. the node is fenced), so Members() naturally
// surfaces only live members.
func (d *EtcdDCS) AnnounceMember(ctx context.Context, self Member) error {
	d.retryOrphans(ctx)
	sess, _, err := d.connect(ctx)
	if err != nil {
		return err
	}
	val, err := json.Marshal(self)
	if err != nil {
		return fmt.Errorf("marshal member: %w", err)
	}
	key := d.membersPrefix() + self.Name
	if _, err := d.client.Put(ctx, key, string(val), clientv3.WithLease(sess.Lease())); err != nil {
		return fmt.Errorf("put member: %w", err)
	}
	return nil
}

// Members lists every registered member by scanning the members prefix.
// Lease-bound keys mean disappearing nodes drop out automatically.
func (d *EtcdDCS) Members(ctx context.Context) ([]Member, error) {
	if _, _, err := d.connect(ctx); err != nil {
		return nil, err
	}
	resp, err := d.client.Get(ctx, d.membersPrefix(), clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("list members: %w", err)
	}
	out := make([]Member, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var m Member
		if err := json.Unmarshal(kv.Value, &m); err != nil {
			d.log.Warn("decode member", "key", string(kv.Key), "err", err)
			continue
		}
		m.Version = kv.ModRevision
		out = append(out, m)
	}
	return out, nil
}

// marshalSync is a seam so a test can force the (otherwise unreachable)
// encoding failure and prove WriteSync does not write on it.
var marshalSync = json.Marshal

func (d *EtcdDCS) syncKey() string {
	return path.Join("/weft-ha-postgresql", d.cluster, "sync")
}

// ReadSync reads the non-lease sync key.
func (d *EtcdDCS) ReadSync(ctx context.Context) (SyncState, int64, bool, error) {
	if _, _, err := d.connect(ctx); err != nil {
		return SyncState{}, 0, false, err
	}
	resp, err := d.client.Get(ctx, d.syncKey())
	if err != nil {
		return SyncState{}, 0, false, fmt.Errorf("read sync: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return SyncState{}, 0, false, nil
	}
	var st SyncState
	if err := json.Unmarshal(resp.Kvs[0].Value, &st); err != nil {
		return SyncState{}, 0, false, fmt.Errorf("decode sync: %w", err)
	}
	return st, resp.Kvs[0].ModRevision, true, nil
}

// WriteSync is a compare-and-swap on the key's mod revision (0 = absent),
// guarded in the SAME transaction by leadership: the election key this node
// campaigned with must still exist at the revision it was created. A deposed
// leader (lease expired, key deleted) therefore cannot write, and a node that
// never campaigned (or whose session was rebuilt, which has an empty key)
// gets ErrNotLeader.
func (d *EtcdDCS) WriteSync(ctx context.Context, st SyncState, prevRev int64) error {
	sess, elec, err := d.connect(ctx)
	if err != nil {
		return err
	}
	if elec.Key() == "" {
		return ErrNotLeader
	}
	val, err := marshalSync(st)
	if err != nil {
		return fmt.Errorf("marshal sync: %w", err)
	}
	key := d.syncKey()
	resp, err := d.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.CreateRevision(elec.Key()), "=", elec.Rev()),
			// A takeover keeps the creation revision on the new process's lease.
			clientv3.Compare(clientv3.LeaseValue(elec.Key()), "=", int64(leaseOf(sess))),
			clientv3.Compare(clientv3.ModRevision(key), "=", prevRev),
		).
		Then(clientv3.OpPut(key, string(val))).
		Else(clientv3.OpGet(elec.Key())).
		Commit()
	if err != nil {
		return fmt.Errorf("write sync: %w", err)
	}
	if !resp.Succeeded {
		// The Else branch read the election key: gone or recreated means we
		// are no longer the leader; otherwise the sync key moved.
		if g := resp.Responses[0].GetResponseRange(); g == nil || len(g.Kvs) == 0 || g.Kvs[0].CreateRevision != elec.Rev() || g.Kvs[0].Lease != int64(leaseOf(sess)) {
			return ErrNotLeader
		}
		return ErrSyncConflict
	}
	return nil
}

// Close releases the session (which drops the lease) and the etcd client.
// Safe to call multiple times.
func (d *EtcdDCS) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.session != nil {
		_ = d.session.Close()
		d.session = nil
		d.election = nil
	}
	if d.client != nil {
		_ = d.client.Close()
		d.client = nil
	}
	return nil
}
