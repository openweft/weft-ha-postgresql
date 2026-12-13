// Package postgres controls and inspects the local Postgres instance: its
// replication role and LSN, promotion and demotion, and the management of
// synchronous_standby_names.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	lin "github.com/openweft/weft-ha-postgresql/internal/lineage"
	"github.com/openweft/weft-ha-postgresql/internal/metrics"
)

// ErrNotConnected is returned when the connection pool cannot be opened.
var ErrNotConnected = errors.New("postgres controller: not connected")

// Role is the replication role of a Postgres instance.
type Role int

const (
	// RoleUnknown means the role could not be determined (treat as not-primary).
	RoleUnknown Role = iota
	// RolePrimary is a read-write primary (pg_is_in_recovery() = false).
	RolePrimary
	// RoleReplica is a read-only standby (pg_is_in_recovery() = true).
	RoleReplica
)

// String renders the role for the API and logs.
func (r Role) String() string {
	switch r {
	case RolePrimary:
		return "primary"
	case RoleReplica:
		return "replica"
	default:
		return "unknown"
	}
}

// Controller manages a single local Postgres instance.
type Controller interface {
	// Role reports whether the instance is currently primary or replica.
	Role(ctx context.Context) (Role, error)
	// FlushLSN reports the latest durably received (or replayed, if greater)
	// WAL position, used to pick the most-advanced standby during failover.
	FlushLSN(ctx context.Context) (uint64, error)
	// Timeline reports the WAL timeline (0 = unknown), announced with FlushLSN.
	Timeline(ctx context.Context) (uint32, error)
	// StreamingAmong returns the names, among the given ones, that are
	// streaming from this primary per pg_stat_replication.
	StreamingAmong(ctx context.Context, names []string) ([]string, error)
	// PromotePrivilege checks, before any fence, that the role may EXECUTE
	// pg_promote; a missing privilege is an ErrPrivileges refusal and an alert at
	// every call.
	PromotePrivilege(ctx context.Context) error
	// Promote turns a standby into the primary.
	Promote(ctx context.Context) error
	// Demote reconfigures the instance to follow leaderConnURI as a standby.
	Demote(ctx context.Context, leaderConnURI string) error
	// StopStreaming clears primary_conninfo: the node stops streaming from an
	// upstream whose lineage token differs from its own.
	StopStreaming(ctx context.Context) error
	// ConfigureSyncStandbys sets synchronous_standby_names so commits wait for
	// at least one standby in another DC (RPO 0 on failover). An empty list
	// makes commits block (strict placeholder) unless async fallback is on.
	ConfigureSyncStandbys(ctx context.Context, standbys []string) error
	// AllowAsyncFallback reports whether an empty standby list may be written
	// as an asynchronous setting (RPO 0 given up) instead of blocking commits.
	AllowAsyncFallback() bool

	// EnsureSyncCommit makes the server-wide synchronous_commit on (or keeps
	// remote_apply); SyncCommitInForce reads it back (on/remote_apply only).
	// AuditSyncCommitOverrides counts role/database settings below on.
	EnsureSyncCommit(ctx context.Context) error
	SyncCommitInForce(ctx context.Context) (bool, error)
	AuditSyncCommitOverrides(ctx context.Context) (int, error)
	// SyncStandbysInForce reports whether the running synchronous_standby_names
	// equals what ConfigureSyncStandbys writes for standbys (read back).
	SyncStandbysInForce(ctx context.Context, standbys []string) (bool, error)
	// SyncStandbysSettled reports whether pg_stat_replication agrees with the
	// list: every connected walsender named in removed has sync_state async.
	SyncStandbysSettled(ctx context.Context, removed []string) (bool, error)

	// Lineage tokens (bind.go). Lineage reads the node's list; RecordPending is
	// phase 1 before Promote; BindLineage decides the pending entry from the data
	// directory; Holes lists the own timelines the list does not cover;
	// CurrentSwitch gives the current timeline, its parent and switch point;
	// AdoptToken and AdoptLineage add to the list.
	Lineage(ctx context.Context) (lin.List, error)
	RecordPending(ctx context.Context, tok lin.Token, parent uint32, p uint64) error
	BindLineage(ctx context.Context) (BindResult, error)
	CommitLineage(ctx context.Context, res BindResult) error
	Holes(ctx context.Context) ([]Hole, error)
	CurrentSwitch(ctx context.Context) (t, parent uint32, sw uint64, err error)
	AdoptToken(ctx context.Context, t uint32, tok lin.Token) error
	AdoptLineage(ctx context.Context, leader lin.List) (lin.List, error)
}

// LocalController drives Postgres over pgx. The pool is lazily created on
// first use so the reconcile loop survives a momentarily-down Postgres
// without crashing — the connection comes back on its own through the
// pool's reconnect logic.
type LocalController struct {
	connURI string
	log     *slog.Logger

	allowAsync bool

	mu          sync.Mutex
	pool        *pgxpool.Pool
	lastSetting *string // last synchronous_standby_names written; logs fire on change only
	lastTLI     uint32  // last timeline seen from a running receiver or a primary's WAL position

	tliPath      string        // persisted-timeline file (see tlistate.go); "" until resolved
	persistedTLI uint32        // timeline this process last wrote to it
	seenFacts    *controlFacts // cluster identity and checkpoint last read while announcing lastTLI
	gateClosed   bool          // last gate state logged, so each transition is logged once

	dataDirPath string                                                 // WithDataDir; "" = ask Postgres
	stateFn     func(context.Context) (up, recovering bool, err error) // test seam for pgState
}

// AllowAsyncFallback reports whether WithAllowAsyncFallback was set.
func (c *LocalController) AllowAsyncFallback() bool { return c.allowAsync }

// settingChanged records setting and reports whether it differs from the last
// one written, so the strict/async warnings fire once per activation (Patroni
// replication_modes.rst line 103) rather than on every reconcile tick.
func (c *LocalController) settingChanged(setting string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	changed := c.lastSetting == nil || *c.lastSetting != setting
	c.lastSetting = &setting
	return changed
}

// forgetSetting clears the recorded setting after a failed write, so the retry
// logs the strict/async warning again (the write never took effect).
func (c *LocalController) forgetSetting() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastSetting = nil
}

// Option configures a LocalController.
type Option func(*LocalController)

// WithAllowAsyncFallback lets ConfigureSyncStandbys write an empty
// synchronous_standby_names when no standby is available. Default false:
// commits block instead. Enabling it gives up RPO 0.
func WithAllowAsyncFallback(allow bool) Option {
	return func(c *LocalController) { c.allowAsync = allow }
}

// NewLocalController returns a Controller for the Postgres reachable at connURI.
func NewLocalController(connURI string, log *slog.Logger, opts ...Option) *LocalController {
	c := &LocalController{connURI: connURI, log: log}
	for _, o := range opts {
		o(c)
	}
	return c
}

// connect lazily creates a pgxpool. Pool config is intentionally small —
// the reconcile loop only opens 1-2 connections at a time, and we don't
// want stale-pool surprises after a Postgres restart.
func (c *LocalController) connect(ctx context.Context) (*pgxpool.Pool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pool != nil {
		return c.pool, nil
	}
	cfg, err := pgxpool.ParseConfig(c.connURI)
	if err != nil {
		return nil, fmt.Errorf("parse postgres uri: %w", err)
	}
	cfg.MaxConns = 4
	cfg.MinConns = 0
	// Every new physical connection (the first one and each reconnect after a
	// restart) re-checks the pg_promote privilege and alerts when it is missing.
	// It never fails the connection: the refusal is made by PromotePrivilege.
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		c.promoteGranted(ctx, conn)
		return nil
	}
	pool, err := newPoolFn(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotConnected, err)
	}
	c.pool = pool
	return pool, nil
}

// newPoolFn is the seam of pool creation: pgxpool refuses a config only when it
// was not made by ParseConfig, which connect never passes, so a test makes it fail.
var newPoolFn = pgxpool.NewWithConfig

// Close releases the connection pool. Safe to call multiple times.
func (c *LocalController) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pool != nil {
		c.pool.Close()
		c.pool = nil
	}
}

func (c *LocalController) Role(ctx context.Context) (Role, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return RoleUnknown, err
	}
	var inRecovery bool
	if err := pool.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return RoleUnknown, fmt.Errorf("pg_is_in_recovery: %w", err)
	}
	if inRecovery {
		return RoleReplica, nil
	}
	return RolePrimary, nil
}

// FlushLSN returns the LSN as a uint64 by converting pg_lsn → numeric via
// pg_wal_lsn_diff. A standby reports the greater of its received (flushed to
// disk by the walreceiver) and replayed positions: a standby that flushed an
// acknowledged commit but replays slowly must not lose the election, and
// replay can exceed receive when WAL came from an archive. The primary
// reports its current write LSN, so callers compare uniformly across roles.
//
// A standby still replaying its LOCAL pg_wal announces 0 (a refusal): it has
// not yet reached the end of its own WAL, so its replay position is below what
// the node holds (see walEnded).
//
// A standby's answer is further raised to walpos (see filePosition), the end of
// the WAL held by ALL the timelines in pg_wal (a superset of "T and every
// descendant"). This is for ranking only. Each call costs a CRC walk over up to
// one segment.
func (c *LocalController) FlushLSN(ctx context.Context) (uint64, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return 0, err
	}
	// The gate is read BEFORE the position: both only grow, so a position read
	// after an open gate is at least the one the gate vouched for.
	ended, err := walEnded(ctx, pool)
	if err != nil {
		return 0, err
	}
	c.noteGate(ended)
	if !ended {
		return 0, nil
	}
	const q = `
		SELECT COALESCE(
			pg_wal_lsn_diff(
				CASE WHEN pg_is_in_recovery()
					THEN GREATEST(
						COALESCE(pg_last_wal_receive_lsn(), '0/0'::pg_lsn),
						COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn))
					ELSE pg_current_wal_lsn()
				END,
				'0/0'::pg_lsn
			),
			0
		)::bigint
	`
	var lsn int64
	if err := pool.QueryRow(ctx, q).Scan(&lsn); err != nil {
		return 0, fmt.Errorf("flush lsn: %w", err)
	}
	if lsn < 0 {
		return 0, fmt.Errorf("flush lsn negative: %d", lsn)
	}
	return max(uint64(lsn), c.filePosition(ctx, pool)), nil
}

// filePosition is walpos, the third term of E = max(flushed_lsn, replay, walpos),
// which RANKS members and never admits one (admission is lineage.admits alone):
// the end of the WAL the files of pg_wal hold, for a standby only. A standby that
// restarted can hold WAL its flushed and replay positions do not show, and WAL of
// a later timeline sits in the files of that timeline. 0 on a primary and on any
// failure: the SQL positions then stand alone.
func (c *LocalController) filePosition(ctx context.Context, pool rowQuerier) uint64 {
	var inRecovery bool
	if err := pool.QueryRow(ctx, `SELECT pg_is_in_recovery()`).Scan(&inRecovery); err != nil || !inRecovery {
		return 0
	}
	dd, err := dataDir(ctx, pool)
	var g walGeom
	if err == nil {
		g, err = readWalGeometry(ctx, pool, dd)
	}
	var pos uint64 // walEndPosition returns 0 with any error
	if err == nil {
		pos, err = walEndPosition(filepath.Join(dd, "pg_wal"), g)
	}
	if err != nil {
		c.log.Debug("no file position for the ranking: the SQL positions stand", "err", err)
	}
	return pos
}

// walEndedQuery is true on a primary, on a standby that has ever received WAL
// (pg_last_wal_receive_lsn() is not NULL), and on a standby whose startup
// process waits in RecoveryRetrieveRetryInterval, i.e. has found no more WAL in
// pg_wal, the archive or a stream. It is false on a standby still replaying
// local WAL: WaitForWALToBecomeAvailable tries pg_wal/archive first and starts
// the walreceiver only when they fail (PostgreSQL xlogrecovery.c l.3584-3670;
// the wait is WAIT_EVENT_RECOVERY_RETRIEVE_RETRY_INTERVAL, l.3761, named
// "RecoveryRetrieveRetryInterval", wait_event_names.txt:187; the startup
// process is backend_type "startup", proctypelist.h:49). Reading other
// sessions' wait_event needs superuser or pg_read_all_stats
// (monitoring.sgml:294); without it the gate reads false, which refuses.
const walEndedQuery = `SELECT CASE
	WHEN NOT pg_is_in_recovery() THEN 't'
	WHEN pg_last_wal_receive_lsn() IS NOT NULL THEN 't'
	WHEN EXISTS (SELECT 1 FROM pg_stat_activity
		WHERE backend_type = 'startup' AND wait_event = 'RecoveryRetrieveRetryInterval') THEN 't'
	ELSE 'f' END`

// noteGate gives the closed-gate state its own log line (on each transition) and
// metric. The gate can also read false when the role lacks pg_read_all_stats
// (wait_event is hidden); CheckPrivileges refuses that at startup.
func (c *LocalController) noteGate(ended bool) {
	c.mu.Lock()
	changed := c.gateClosed == ended // gateClosed is the previous state: closed == !ended
	c.gateClosed = !ended
	c.mu.Unlock()
	if ended {
		metrics.WALGateClosed.Set(0)
	} else {
		metrics.WALGateClosed.Set(1)
	}
	if !changed {
		return
	}
	if ended {
		c.log.Info("WAL gate open: this standby has reached the end of the WAL it holds and announces its position")
	} else {
		c.log.Warn("WAL gate closed: this standby is still replaying local WAL (or cannot read the startup process's wait event); announcing LSN 0, not electable yet")
	}
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func walEnded(ctx context.Context, pool rowQuerier) (bool, error) {
	var ans string
	if err := pool.QueryRow(ctx, walEndedQuery).Scan(&ans); err != nil {
		return false, fmt.Errorf("wal exhausted gate: %w", err)
	}
	return ans == "t", nil
}

// restoreCommandQuery reads restore_command as the running server holds it
// (PGC_SIGHUP, guc_tables.c REL_17_STABLE, group WAL_ARCHIVE_RECOVERY: a reload
// changes it, so it is read each time, never cached). current_setting with
// missing_ok=true answers NULL for a server that lacks the setting.
const restoreCommandQuery = `SELECT COALESCE(current_setting('restore_command', true), '')`

// ErrRestoreCommand marks a refusal: the standby may fetch WAL from an archive
// behind the operator's back, so the position it announces no longer bounds
// what it can replay, and it must not be promoted on the strength of it.
var ErrRestoreCommand = errors.New("restore_command is set or unreadable")

// restoreCommandClear reports whether the effective restore_command is empty.
// A setting that cannot be read counts as not clear: an answer we could not
// get is not a negative. The failure is alerted on the operator channel the
// codebase already uses (slog Error on the controller's logger).
func (c *LocalController) restoreCommandClear(ctx context.Context, pool rowQuerier, what string) bool {
	var rc string
	if err := pool.QueryRow(ctx, restoreCommandQuery).Scan(&rc); err != nil {
		c.log.Error("restore_command cannot be read: treating this standby as not fresh", "while", what, "err", err)
		return false
	}
	if rc != "" {
		c.log.Error("restore_command is set on this standby: it can fetch WAL (including WAL newer than its announced position) from an archive, so its position is not trustworthy; clear restore_command and reload", "while", what)
		return false
	}
	return true
}

// ErrPrivileges marks an answer that is final: the agent's role lacks what the
// election needs. A connection error is not one (Postgres may still be starting).
var ErrPrivileges = errors.New("insufficient privileges")

const statsRoleQuery = `SELECT CASE WHEN pg_has_role(current_user, 'pg_read_all_stats', 'USAGE') ` +
	`OR COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false) THEN 't' ELSE 'f' END`

// CheckPrivileges verifies, before the first election, that the agent's role can
// read what the election is built on, instead of letting a node silently stay
// unpromotable. Without pg_read_all_stats (or superuser) the receiver columns of
// pg_stat_wal_receiver are NULL for a role that does not own the walreceiver
// (walreceiver.c, pg_stat_get_wal_receiver: nulls unless has_privs_of_role(
// GetUserId(), ROLE_PG_READ_ALL_STATS)), so a standby would announce LSN 0 and
// timeline 0 forever; the control query needs pg_control_* and pg_ls_waldir (the
// pg_monitor role grants the last), and the data directory path needs
// pg_read_all_settings. Each is exercised by running it, not inferred from role
// names. A failure that is a refusal wraps ErrPrivileges.
func (c *LocalController) CheckPrivileges(ctx context.Context) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	var ans string
	if err := pool.QueryRow(ctx, statsRoleQuery).Scan(&ans); err != nil {
		return privErr("read role membership", err)
	}
	if ans != "t" {
		return fmt.Errorf("%w: the role needs pg_read_all_stats (or superuser): without it pg_stat_wal_receiver hides the receive position and a standby is never promotable (GRANT pg_monitor TO <role>)", ErrPrivileges)
	}
	if _, err := readControl(ctx, pool); err != nil {
		return privErr("pg_control_*/pg_ls_waldir (GRANT pg_monitor TO <role>)", err)
	}
	if _, err := c.timelinePath(ctx, pool); err != nil {
		return privErr("data_directory (GRANT pg_read_all_settings TO <role>, or set a timeline file path)", err)
	}
	return nil
}

func privErr(what string, err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == "42501" {
		return fmt.Errorf("%w: %s: %v", ErrPrivileges, what, err)
	}
	return fmt.Errorf("%s: %w", what, err)
}

// WaitPrivileges runs CheckPrivileges until it answers: a refusal is returned at
// once, any other error (Postgres still starting) is retried every interval
// until ctx ends.
func WaitPrivileges(ctx context.Context, check func(context.Context) error, interval time.Duration, log *slog.Logger) error {
	for {
		err := check(ctx)
		if err == nil || errors.Is(err, ErrPrivileges) {
			return err
		}
		log.Warn("waiting for postgres to verify the agent's privileges", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

// Timeline returns the CURRENT WAL timeline of this server, announced next to
// FlushLSN because byte positions on different timelines are not comparable.
//   - A primary: the first 8 hex digits of pg_walfile_name(pg_current_wal_lsn()),
//     the timeline ID of the segment holding its write position (PostgreSQL 17
//     docs, continuous-archiving 25.3.6, "timelines"; functions-admin 9.28.3 for
//     the two functions). pg_control_checkpoint() is NOT used here: it still
//     names the old timeline after a promotion until the next checkpoint.
//   - A standby whose receiver is 'streaming': pg_stat_wal_receiver.received_tli
//     ("Timeline number of last write-ahead log location received and flushed
//     to disk", monitoring-stats, Table 27.16).
//   - A standby without one: if the WAL gate (walEnded) is open, the last
//     timeline seen by this process, else the PERSISTED one (tlistate.go: a file
//     beside the data directory, bound to the cluster's system identifier and a
//     checkpoint location, refused on any mismatch or when pg_control or pg_wal
//     prove it too low); else 0, and 0 BLOCKS
//     the election until the member is heard from or an operator runs
//     OverrideTimeline. On PostgreSQL 19 the view
//     pg_stat_recovery.last_replayed_tli exists, but it is the REPLAY timeline,
//     which under-states when received WAL on the next timeline is not yet
//     replayed: it is used ONLY to refuse (crossCheckReplayed), never announced
//     and never persisted. SQL exposes no other exact timeline of the WAL held in
//     the versions we target: pg_last_wal_replay_lsn() drops the TLI
//     (xlogfuncs.c:391), pg_control_recovery() returns only
//     min_recovery_end_timeline (pg_proc.dat:12458-12462), and the checkpoint
//     timeline can be older than the replayed one, so none is ever announced.
//
// A timeline is persisted whenever it is announced from a receiver or as a
// primary, so a full-cluster cold start (no receiver anywhere) still has one.
// 0 means unknown, and callers refuse on it.
func (c *LocalController) Timeline(ctx context.Context) (uint32, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return 0, err
	}
	// One tagged text answer: w<8 hex digits> (primary), r<decimal> (receiver),
	// n (standby without a receiver), or '' (nothing known). CASE evaluates only the
	// arm it needs (docs, functions-conditional), so the WAL-position functions,
	// which cannot run during recovery (functions-admin, 9.28.3), are not
	// reached on a standby.
	// 'u': a receiver row exists (pid not NULL) whose privileged column status is
	// NULL, which is what pg_stat_wal_receiver returns to a role without
	// pg_read_all_stats (walreceiver.c:1553-1563, as cited by the coordinator): the
	// view is UNREADABLE, never "no receiver". Zero rows stay 'n'.
	// 'x': status is readable but receive_start_lsn or flushed_lsn is NULL (the
	// WAITING state clears receiveStart): a receiver with no position yet, not
	// fresh and NOT a privilege problem. Defensive: a just-started receiver cannot
	// show NULL positions (walreceiverfuncs.c:307-313, as cited by the coordinator).
	const q = `SELECT COALESCE(CASE WHEN pg_is_in_recovery() THEN ` +
		`CASE WHEN EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE pid IS NOT NULL AND status IS NULL) THEN 'u' ` +
		`WHEN EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status IS NOT NULL AND (receive_start_lsn IS NULL OR flushed_lsn IS NULL)) THEN 'x' ELSE ` +
		`COALESCE('r' || (SELECT received_tli FROM pg_stat_wal_receiver WHERE status = 'streaming'), 'n') END ` +
		`ELSE 'w' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END, '')`
	var ans string
	if err := pool.QueryRow(ctx, q).Scan(&ans); err != nil {
		return 0, fmt.Errorf("timeline: %w", err)
	}
	if ans == "" {
		return 0, nil
	}
	if ans == "u" {
		c.log.Error("pg_stat_wal_receiver shows a receiver whose status is hidden: the role lacks pg_read_all_stats (GRANT pg_monitor TO <role>); this standby's receiver cannot be read, treating it as not fresh")
		return 0, nil
	}
	if ans == "x" {
		c.log.Warn("pg_stat_wal_receiver shows a receiver with no receive position yet (status readable, receive_start_lsn or flushed_lsn NULL): not fresh, announcing nothing")
		return 0, nil
	}
	if ans[0] != 'w' && !c.restoreCommandClear(ctx, pool, "announce") {
		// Not fresh: TLI 0 becomes `missing` through the existing path.
		return 0, nil
	}
	base := 10
	if ans[0] == 'w' {
		base = 16
	} else if ans[0] == 'n' && len(ans) == 1 {
		// A standby with no receiver (the old primary just died, or a cold
		// start): only a recorded timeline is usable, and only once local WAL
		// is exhausted.
		ended, err := walEnded(ctx, pool)
		if err != nil {
			return 0, err
		}
		c.noteGate(ended)
		if !ended {
			return 0, nil
		}
		return c.recoverTimeline(ctx, pool)
	} else if ans[0] != 'r' {
		return 0, fmt.Errorf("timeline: unexpected answer %q", ans)
	}
	tli, err := strconv.ParseUint(ans[1:], base, 32)
	if err != nil {
		return 0, fmt.Errorf("timeline: %w", err)
	}
	if tli != 0 {
		// Durable before it is announced: write, fsync, rename, fsync the directory.
		c.persistTimeline(ctx, pool, uint32(tli))
		c.mu.Lock()
		c.lastTLI = uint32(tli)
		c.mu.Unlock()
	}
	return uint32(tli), nil
}

// StreamingAmong returns those of names that currently have a walsender on THIS
// primary in state 'streaming' (pg_stat_replication.state: "streaming: This
// WAL sender is streaming changes after its connected standby server has caught
// up with the primary"; startup, catchup, backup and stopping are not). A name
// absent from the view is not streaming from this primary, whatever the member
// directory says. Names match with ASCII-only folding like SyncStandbysSettled.
func (c *LocalController) StreamingAmong(ctx context.Context, names []string) ([]string, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return nil, err
	}
	const q = `SELECT COALESCE(string_agg(lower(application_name COLLATE "C"), chr(1)), '') ` +
		`FROM pg_stat_replication WHERE state = 'streaming'`
	var agg string
	if err := pool.QueryRow(ctx, q).Scan(&agg); err != nil {
		return nil, fmt.Errorf("read pg_stat_replication: %w", err)
	}
	streaming := map[string]bool{}
	for s := range strings.SplitSeq(agg, "\x01") {
		if s != "" {
			streaming[s] = true
		}
	}
	var out []string
	for _, n := range names {
		if streaming[asciiLower(n)] {
			out = append(out, n)
		}
	}
	return out, nil
}

// promotePrivilegeQuery asks whether the agent's role may EXECUTE pg_promote:
// the function is revoked from PUBLIC (system_functions.sql:635 on 16, :670 on 17,
// as cited by the coordinator, not opened here).
// The name is schema-qualified so a search_path cannot make it resolve elsewhere.
const promotePrivilegeQuery = `/* weft-promote-priv */ SELECT has_function_privilege(current_user, 'pg_catalog.pg_promote(boolean,integer)', 'EXECUTE')`

// PromotePrivilege is the check the election runs BEFORE phase 1 (before any
// peer is fenced): nil when the role may EXECUTE pg_promote, otherwise an
// ErrPrivileges refusal and an Error alert, logged at EVERY call (one per tick).
// It never waits: a promotion that cannot happen is refused, not retried inside.
func (c *LocalController) PromotePrivilege(ctx context.Context) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	if !c.promoteGranted(ctx, pool) {
		return fmt.Errorf("pg_promote refused: %w", ErrPrivileges)
	}
	// The other refusal of Promote is also decided here, before any fence and
	// before the store record is written: a refused promotion leaves no record.
	if !c.restoreCommandClear(ctx, pool, "promote") {
		return fmt.Errorf("promotion refused: %w", ErrRestoreCommand)
	}
	return nil
}

// promoteGranted reports whether pg_promote may be called. A false answer or a
// failed check is an Error alert and a refusal: a promotion that would fail on
// permissions must not be attempted after the old primary was fenced.
func (c *LocalController) promoteGranted(ctx context.Context, pool rowQuerier) bool {
	var granted bool
	if err := pool.QueryRow(ctx, promotePrivilegeQuery).Scan(&granted); err != nil {
		c.log.Error("the EXECUTE privilege on pg_promote cannot be checked: promotion refused", "err", err)
		return false
	}
	if !granted {
		c.log.Error("the agent's role lacks EXECUTE on pg_promote(boolean,integer) (revoked from PUBLIC): promotion refused; GRANT EXECUTE ON FUNCTION pg_promote(boolean,integer) TO <role>")
		return false
	}
	return true
}

// Promote calls pg_promote() with wait=true so the function only returns once
// Postgres has finished WAL recovery and switched out of standby mode. A 60 s
// internal timeout caps the wait — beyond that, the caller's ctx takes over.
func (c *LocalController) Promote(ctx context.Context) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	if !c.restoreCommandClear(ctx, pool, "promote") {
		return fmt.Errorf("pg_promote refused: %w", ErrRestoreCommand)
	}
	if !c.promoteGranted(ctx, pool) {
		return fmt.Errorf("pg_promote refused: %w", ErrPrivileges)
	}
	var ok bool
	if err := pool.QueryRow(ctx, "SELECT pg_promote(wait => true, wait_seconds => 60)").Scan(&ok); err != nil {
		return fmt.Errorf("pg_promote: %w", err)
	}
	if !ok {
		// False is not a failure: the promotion may still go on (SUPERVISOR.md:2830).
		// The outcome is read from the data directory by BindLineage.
		c.log.Warn("pg_promote returned false (timeout or non-standby state): the outcome is decided from the data directory")
		return nil
	}
	c.log.Info("postgres promoted to primary")
	return nil
}

// Demote points the local instance at leaderConnURI as a streaming-replication
// source. The image's entrypoint owns the cold-start standby.signal dance ;
// for an already-running standby we just ALTER SYSTEM the connection so the
// next walreceiver reconnect picks up the new upstream.
//
// We don't restart Postgres here — the openweft postgres-ha image's entrypoint
// owns the lifecycle. The signal to restart is the next reconcile tick
// noticing a misaligned primary_conninfo.
func (c *LocalController) Demote(ctx context.Context, leaderConnURI string) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	// Escape single quotes in the conninfo so the SQL stays well-formed
	// even when the operator's password contains them.
	safe := strings.ReplaceAll(leaderConnURI, "'", "''")
	// The node is about to follow another lineage: what it remembered of its own
	// timeline must not be announced again (in memory or after a restart).
	c.forgetTimeline(ctx, pool)
	stmt := fmt.Sprintf("ALTER SYSTEM SET primary_conninfo = '%s'", safe)
	if _, err := pool.Exec(ctx, stmt); err != nil {
		return fmt.Errorf("alter system primary_conninfo: %w", err)
	}
	if _, err := pool.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("pg_reload_conf: %w", err)
	}
	c.log.Info("postgres demoted to replica", "upstream", leaderConnURI)
	return nil
}

// StopStreaming clears primary_conninfo and reloads, so the walreceiver stops
// pulling WAL from an upstream whose lineage forks from the own (SUPERVISOR.md:2819-2843
// @ 0690cd189709dc39830b268e71a2a889bf9bbcc3: refuse to stream from a different token).
func (c *LocalController) StopStreaming(ctx context.Context) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, "ALTER SYSTEM RESET primary_conninfo"); err != nil {
		return fmt.Errorf("alter system reset primary_conninfo: %w", err)
	}
	if _, err := pool.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("pg_reload_conf: %w", err)
	}
	c.log.Warn("postgres stopped streaming: the upstream lineage forks from the own")
	return nil
}

// StrictPlaceholder is the name written when the standby list is empty: no
// standby carries it, so commits BLOCK instead of silently turning async
// (Patroni's synchronous_mode_strict behaviour).
const StrictPlaceholder = "__weft_strict_sync_placeholder__"

// quoteIdent renders name as a double-quoted identifier, doubling any `"`.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// ConfigureSyncStandbys updates synchronous_standby_names atomically. We use
// "ANY 1 (s1,s2,...)" semantics so a commit waits for ACK from any one of the
// listed standbys — the safest minimum that gives RPO 0 on failure of the
// primary's local DC. Each name is written as a quoted identifier so a hostile
// member name cannot change the list's meaning. An empty list writes the strict
// placeholder (commits block) unless the controller was built with
// WithAllowAsyncFallback, in which case it writes ” (asynchronous).
func (c *LocalController) ConfigureSyncStandbys(ctx context.Context, standbys []string) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	setting, n := c.renderSyncSetting(standbys, true)
	safe := strings.ReplaceAll(setting, "'", "''")
	stmt := fmt.Sprintf("ALTER SYSTEM SET synchronous_standby_names = '%s'", safe)
	if _, err := pool.Exec(ctx, stmt); err != nil {
		c.forgetSetting()
		return fmt.Errorf("alter system synchronous_standby_names: %w", err)
	}
	if _, err := pool.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		c.forgetSetting()
		return fmt.Errorf("pg_reload_conf: %w", err)
	}
	c.log.Debug("synchronous_standby_names applied", "count", n, "value", setting)
	return nil
}

// SyncStandbysInForce reports whether the RUNNING synchronous_standby_names
// (current_setting, read on a pooled connection after the reload) equals what
// ConfigureSyncStandbys would write for standbys. ALTER SYSTEM + pg_reload_conf
// can succeed while the new value is not yet in force; a caller that must not
// rely on it (the shrink of the durable sync set) reads it back here.
func (c *LocalController) SyncStandbysInForce(ctx context.Context, standbys []string) (bool, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return false, err
	}
	want, _ := c.renderSyncSetting(standbys, false)
	var got string
	if err := pool.QueryRow(ctx, "SELECT current_setting('synchronous_standby_names')").Scan(&got); err != nil {
		return false, fmt.Errorf("read synchronous_standby_names: %w", err)
	}
	return got == want, nil
}

// commitRPO0 reports whether a synchronous_commit value makes a commit wait for
// a standby to FLUSH it: on (the standby's flush) and remote_apply (its apply,
// which follows the flush). off and local do not wait for a standby at all, and
// remote_write acknowledges before the standby flushes (PG 17 docs, 19.5.1),
// whereas promotion compares flush positions.
func commitRPO0(v string) bool {
	switch asciiLower(strings.TrimSpace(v)) {
	case "on", "remote_apply", "true", "yes", "1":
		return true
	}
	return false
}

// fileSyncCommitQuery reads the server-wide value from the configuration
// files, not from current_setting: current_setting answers for the agent's own
// session, where an ALTER ROLE / ALTER DATABASE default (which override the
// files, PG 17 19.1.2-19.1.3) can mask the server value in either direction.
// pg_file_settings (PG 17 52.7, superuser by default) lists every file entry;
// the applied one with the highest seqno wins (postgresql.auto.conf is read
// last). With no entry the compiled-in boot_val holds. Known limit: a
// command-line -c override is not visible here.
const fileSyncCommitQuery = `SELECT coalesce(` +
	`(SELECT setting FROM pg_file_settings WHERE name = 'synchronous_commit' AND applied ORDER BY seqno DESC LIMIT 1), ` +
	`(SELECT boot_val FROM pg_settings WHERE name = 'synchronous_commit'), '')`

func (c *LocalController) fileSyncCommit(ctx context.Context) (*pgxpool.Pool, string, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return nil, "", err
	}
	var got string
	if err := pool.QueryRow(ctx, fileSyncCommitQuery).Scan(&got); err != nil {
		return nil, "", fmt.Errorf("read synchronous_commit: %w", err)
	}
	return pool, got, nil
}

// SyncCommitInForce reports whether the server-wide synchronous_commit (the
// configuration-file value, see fileSyncCommitQuery) is on or remote_apply, the
// only values under which RPO 0 holds.
func (c *LocalController) SyncCommitInForce(ctx context.Context) (bool, error) {
	_, got, err := c.fileSyncCommit(ctx)
	if err != nil {
		return false, err
	}
	return commitRPO0(got), nil
}

// EnsureSyncCommit makes the server-wide synchronous_commit on, with ALTER
// SYSTEM next to synchronous_standby_names, unless it already is on or
// remote_apply (an operator's stricter choice is kept). Callers still confirm
// with SyncCommitInForce before relying on it.
func (c *LocalController) EnsureSyncCommit(ctx context.Context) error {
	pool, got, err := c.fileSyncCommit(ctx)
	if err != nil {
		return err
	}
	if commitRPO0(got) {
		return nil
	}
	if _, err := pool.Exec(ctx, "ALTER SYSTEM SET synchronous_commit = 'on'"); err != nil {
		return fmt.Errorf("alter system synchronous_commit: %w", err)
	}
	if _, err := pool.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("pg_reload_conf: %w", err)
	}
	c.log.Warn("synchronous_commit was below on — set to on", "was", got)
	return nil
}

// AuditSyncCommitOverrides counts the per-role and per-database settings in
// pg_db_role_setting that lower synchronous_commit below on/remote_apply. A
// session can also lower it with SET, and no server setting forbids that; this
// only reports what is configured. It logs loudly and exports the count, and
// never refuses.
func (c *LocalController) AuditSyncCommitOverrides(ctx context.Context) (int, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return 0, err
	}
	// One row: the candidate "name=value" strings joined by newlines. The
	// key match and the value test are done in Go (parseSetting, commitRPO0).
	const q = `SELECT coalesce(string_agg(s, E'\n'), '') FROM pg_db_role_setting, unnest(setconfig) AS s ` +
		`WHERE s LIKE 'synchronous\_commit=%'`
	var joined string
	if err := pool.QueryRow(ctx, q).Scan(&joined); err != nil {
		// A stale gauge would keep reporting a count that is no longer read.
		metrics.SyncCommitOverrides.Set(0)
		return 0, fmt.Errorf("read pg_db_role_setting: %w", err)
	}
	n := countWeakOverrides(joined)
	metrics.SyncCommitOverrides.Set(float64(n))
	if n > 0 {
		c.log.Error("RPO 0 NOT covered: role/database settings lower synchronous_commit below on — commits under them are acknowledged without a synchronous standby",
			"overrides", n)
	}
	return int(n), nil
}

// parseSetting splits a pg_db_role_setting "name=value" string at the first
// '='. ok is false when there is no '='.
func parseSetting(s string) (key, val string, ok bool) {
	return strings.Cut(s, "=")
}

// countWeakOverrides counts, in newline-separated "name=value" strings, the
// synchronous_commit entries whose value is below on/remote_apply. The key
// must match exactly and the value is everything after the first '='.
func countWeakOverrides(joined string) int {
	n := 0
	for _, s := range strings.Split(joined, "\n") {
		key, val, ok := parseSetting(s)
		if ok && key == "synchronous_commit" && !commitRPO0(val) {
			n++
		}
	}
	return n
}

// asciiLower folds A-Z only. syncrep.c matches application_name with
// pg_strcasecmp, which folds ASCII only, whereas strings.ToLower folds all of
// Unicode: a name such as "Nœud-É" must not be rewritten.
func asciiLower(s string) string {
	b := []byte(s)
	for i, ch := range b {
		if ch >= 'A' && ch <= 'Z' {
			b[i] = ch + 'a' - 'A'
		}
	}
	return string(b)
}

// SyncStandbysSettled reads pg_stat_replication and reports whether no
// connected walsender named in removed still counts. current_setting only shows
// the GUC; each walsender recomputes its sync_standby_priority when it handles
// the reload (syncrep.c, SyncRepInitConfig), and SyncRepReleaseWaiters trusts
// that stored value, so a removed standby can keep releasing commits until its
// sync_state reads async. Kept standbys are deliberately not checked: a kept
// standby that is catching up reads potential, which is no safety risk and
// would stall the shrink. Names are matched with ASCII-only folding on both
// sides (lower(... COLLATE "C"), asciiLower), like pg_strcasecmp. A standby
// that is not connected is absent and cannot count.
func (c *LocalController) SyncStandbysSettled(ctx context.Context, removed []string) (bool, error) {
	pool, err := c.connect(ctx)
	if err != nil {
		return false, err
	}
	names := make([]string, len(removed))
	for i, s := range removed {
		names[i] = asciiLower(s)
	}
	var bad int64
	const q = `SELECT count(*) FROM pg_stat_replication WHERE ` +
		`lower(application_name COLLATE "C") = ANY($1::text[]) AND sync_state <> 'async'`
	if err := pool.QueryRow(ctx, q, names).Scan(&bad); err != nil {
		return false, fmt.Errorf("read pg_stat_replication: %w", err)
	}
	return bad == 0, nil
}

// renderSyncSetting returns the synchronous_standby_names value for standbys
// and how many names survived filtering. loud=false is the read-only use: no
// log line, no change tracking.
func (c *LocalController) renderSyncSetting(standbys []string, loud bool) (string, int) {
	// "*" matches every standby even when quoted (PostgreSQL strips the quotes
	// before matching), which would let a same-DC standby acknowledge commits.
	kept := make([]string, 0, len(standbys))
	for _, s := range standbys {
		if s == "*" {
			if loud {
				c.log.Error("ignoring standby named \"*\": it is a wildcard in synchronous_standby_names")
			}
			continue
		}
		if strings.IndexFunc(s, unicode.IsControl) >= 0 {
			if loud {
				c.log.Error("ignoring standby whose name contains a control character", "name", fmt.Sprintf("%q", s))
			}
			continue
		}
		kept = append(kept, s)
	}
	standbys = kept
	var setting string
	switch {
	case len(standbys) > 0:
		quoted := make([]string, len(standbys))
		for i, s := range standbys {
			quoted[i] = quoteIdent(s)
		}
		setting = fmt.Sprintf("ANY 1 (%s)", strings.Join(quoted, ","))
		if loud {
			c.settingChanged(setting) // re-arms the strict/async warnings
		}
	case c.allowAsync:
		setting = ""
		if loud && c.settingChanged(setting) {
			c.log.Error("no synchronous standby available and async fallback is enabled — RPO 0 is NO LONGER guaranteed")
		}
	default:
		setting = fmt.Sprintf("ANY 1 (%s)", quoteIdent(StrictPlaceholder))
		if loud && c.settingChanged(setting) {
			c.log.Warn("no synchronous standby available — commits will BLOCK until one is back (strict mode)")
		}
	}
	return setting, len(standbys)
}
