<p align="center"><img src="https://raw.githubusercontent.com/openweft/brand/main/social/openweft.png" alt="openweft" width="720"></p>

# weft-ha-postgresql

Go-native PostgreSQL high-availability operator for openweft. Runs as a
per-node agent (one alongside each Postgres micro-VM), elects a leader through
etcd, drives synchronous replication, and performs **fenced** failover so a
whole datacenter can be lost without data loss.

**Status: operational.** The four packages that were scaffold returns
in v0.1 now ship a complete implementation :

- `internal/postgres.LocalController` drives Postgres over **pgx v5** :
  `pg_is_in_recovery()` for role, `pg_wal_lsn_diff` for LSN,
  `pg_promote(wait=>true)` for failover, ALTER SYSTEM + `pg_reload_conf()`
  for `primary_conninfo` and `synchronous_standby_names`.
- `internal/dcs.EtcdDCS` uses `concurrency.NewSession` +
  `concurrency.NewElection` for lease-based leader election ; members
  announce under the session's lease so a fenced node drops out of
  `Members()` automatically.
- `internal/fencing.VMFencer` calls `weft-agent.StopVM` via gRPC, then
  polls `VMStatus` until the agent reports a confirmed-stopped state
  (STOPPED / NOT_CREATED / ERROR). A timeout **blocks promotion** —
  never invents "probably stopped".
- `internal/reconcile.Reconciler.step()` implements the safe state
  machine : observe → announce → dispatch on (HasLeader, IsLeaderUs,
  LocalRole). Leader branch reconciles `synchronous_standby_names`
  against off-DC members ; follower branch nudges `primary_conninfo`
  and demotes on split-brain ; no-leader branch **fences every peer
  before promoting** and refuses to promote if any fence fails.

12 tests across the four packages + 5 integration tests against an
embedded etcd (`internal/dcs/dcs_integration_test.go`) all pass. See
the CHANGELOG `[Unreleased]` block for the per-component details.

## Why this exists

openweft's datastore decision is **PostgreSQL + synchronous replication +
etcd** for HA that survives the loss of a whole DC (RPO 0). The NewSQL options
(CockroachDB, TiKV/TiDB) were rejected: they refuse to build from source in the
pkgx pantry (embedded C++ storage engine + Bazel/Cargo), and CockroachDB's
licence forbids offering it as a service.

The established orchestrator for this topology is Patroni — but it is Python,
and there is no maintained, Go-native, non-Kubernetes equivalent (Stolon is
dormant; CloudNativePG is Kubernetes-only). So openweft grows its own, in Go,
with one structural advantage no general-purpose tool has:

> **Real fencing.** weft owns the substrate, so it can *hard-stop the
> micro-VM* of a misbehaving node (true STONITH) instead of trusting a
> cooperative watchdog. Reliable fencing is exactly the hard part of safe
> failover, and it is the part weft is uniquely positioned to get right.

## How it fits in

```
                    etcd (3-DC quorum, leader lease + membership)
                              ▲           ▲
                  Campaign /  │           │  Observe
                  Resign      │           │
        +---------------------┴--+   +-----┴------------------+
        |  weft-ha-postgresql    |   |  weft-ha-postgresql    |   ... one per node
        |  agent  (DC1, primary) |   |  agent  (DC2, replica) |
        |   ├─ postgres ctrl     |   |   ├─ postgres ctrl     |
        |   ├─ role API :8008    |   |   ├─ role API :8008    |
        |   └─ fencer (weft API) |   |   └─ fencer (weft API) |
        +-----------┬------------+   +------------------------+
                    │ GET /primary -> 200 only on the leader
                    ▼
            +-----------------+
            |  SQL router     |   Caddy (caddy-l4) + an HTTP active health
            |  (caddy-l4)     |   check against /primary; routes clients to
            +-----------------+   the single current primary.
```

The role API contract mirrors Patroni so existing tooling and the router work
unchanged:

| Endpoint    | 200 when…        | otherwise |
| ----------- | ---------------- | --------- |
| `GET /primary` | node is the primary | 503 |
| `GET /replica` | node is a replica   | 503 |
| `GET /health`  | always (reports role) | — |

The companion routing change lives in
[`tannevaled/caddy-l4`](https://github.com/tannevaled/caddy-l4): an active HTTP
health check (`path` + `expected_status`) so caddy-l4 can follow `/primary`
natively, upstreamed to [`mholt/caddy-l4`](https://github.com/mholt/caddy-l4).

## Layout

```
cmd/weft-ha-postgresql/   cobra root + `agent` subcommand
internal/config/          bootstrap config + validation
internal/dcs/             distributed config store (etcd): leader election, membership
internal/postgres/        local Postgres control: role, LSN, promote/demote, sync standbys
internal/lineage/         lineage tokens: weft.lineage file format, compare/merge
internal/fencing/         STONITH: hard-stop the node's micro-VM via the weft API
internal/reconcile/       the HA state machine (observe → decide → act)
internal/api/             role API the SQL router probes (/primary, /replica, /health)
internal/metrics/         Prometheus /metrics on a dedicated port
```

## Build

```sh
# Host build (dev)
pkgx task build

# Cross-build the binaries the micro-VM runs (linux/arm64 + linux/amd64)
pkgx task build-linux
```

## Run

```sh
weft-ha-postgresql agent \
    --node-name pg-dc1-0 \
    --cluster-name tenant-acme \
    --dc dc1 \
    --etcd https://etcd-dc1:2379,https://etcd-dc2:2379,https://etcd-dc3:2379 \
    --postgres-uri "postgres:///postgres?host=/var/run/postgresql" \
    --api-addr :8008 \
    --metrics-addr :9101
```

Since v0.6.0 the agent refuses to start when `--etcd-session-ttl` (seconds,
default 20 from the release after v0.6.0, which shipped 15 and so needs the flag
set explicitly) is not strictly greater than three times `--reconcile-interval`
(default 5s): a TTL that short lets a candidate see "no leader" before a
standby has announced its last position. The values above leave the defaults
valid; with a longer interval, raise the TTL with it.

`--cluster-name` is one etcd key segment, `[A-Za-z0-9._-]+` of at most 253
bytes, and not `.` or `..`; the agent refuses to start otherwise. The name is joined into the key
paths with `path.Join`, which cleans its result, so `a/../b`, `b/` and `./b`
would share the keyspace of `b` (one election, one lineage store, one sync
key) and a name of `..` segments would climb above the prefix. Before this rule
only an empty name was refused; a name outside the set must be renamed, and its
keys migrated, before upgrading.

### Lineage tokens

`--data-dir` is required (Postgres cannot be asked for its path while it is
down). Each promotion carries a token (`member/epoch/random`)
written as pending to `<data-dir>/weft.lineage` before `pg_promote` and bound to
the new timeline afterwards, in the store and on the node (spec:
`SUPERVISOR.md:2819-2843 @ 0690cd189709dc39830b268e71a2a889bf9bbcc3`,
go-supervise/supervisor). A node whose timeline is not on a known lineage does
not campaign and does not stream; a fork among members is refused. After a
crash the pending entry is resolved offline from `pg_wal`, the `*.history`
files and `postmaster.pid`; an unproven segment is moved to
`<data-dir>.weft-quarantine/`, never deleted. `--lineage-record-alert` sets the
store record count that triggers an alert (0 means the default, otherwise 1 to
4194304, `dcs.MaxRecordAlert`; anything else is refused at start). Records are
never compacted and never deleted: a store missing its oldest records is torn,
and the adoption, `Continue` and gap checks refuse it (the standbys stop). A
leadership transaction reads at most max(40000, 4 times the alert) records,
capped at 16777216 (`ReadLineage` the same); past that bound the store is
refused with `ErrLineageTooLarge`, no node can take leadership, the standbys
also stop streaming, and nothing is written. The recovery is to restart the
agents with a higher `--lineage-record-alert`, which raises the bound (tested
by `TestAHigherAlertAcceptsTheStoreTheBoundRefused`); do not delete `rec/`
keys. The reads are bounded in bytes too: the etcd client refuses any response
above (bound + 1 keys) x (4096 bytes + longest key + 40 bytes of revisions and
the length fields) + two values of 1.5 MiB (the two election keys, at etcd's
default `--max-request-bytes`) + a slack derived from the counter, election and marker
key lengths (they grow with `--cluster-name`) and 323 bytes of headers (clamped to 2 GiB - 1), from its
length prefix and before reading the body, and that refusal is
`ErrLineageTooLarge` as well (`TestLineageReadsRefuseAByteBombWithoutReadingIt`,
`TestRecvLimitCoversTheLargestLegitimateResponses`). The cap is fixed when the
client is dialled: a later `SetRecordAlert` does not change it. Raise the alert before the store gets there. Keep `restore_command` empty; a hand
promotion must set the adoption-off marker. A standby that sees another token
for a timeline id also stops its walreceiver, and a promotion stuck in
recovery for more than two minutes fences the node.

Operations: the leadership transaction compares the newest 64 records one by one
plus three more keys, so etcd's `--max-txn-ops` (default 128) must be at least
`dcs.MinTxnOps` = 67; below it every leadership transaction over a store of 64
records or more is refused by etcd (`TestMinTxnOpsIsTheSmallestMaxTxnOpsThatWorks`
asserts 67 works and 66 fails). The setting is checked on connection, which is
lazy (the first DCS call, not startup): it begins with a read-only probe
transaction of exactly 67 compares on the counter key. A refusal fails that DCS
call with `dcs.ErrMaxTxnOpsTooLow`, naming `--max-txn-ops` and the minimum; the
client is closed and not kept, so every later call probes again, and the
agent recovers once the setting is raised. A store under 64 records would have
committed below 67, but the probe refuses it too. A leadership commit that etcd
still refuses for the same reason returns the same error. The commit is atomic with the gap check except for
the deletion of a record older than the newest 64, inside the read-to-commit
interval; the next `Continue`, adoption or `mayContinue` refuses that store.

Limits (spec lines above): the `unfence` pre-hook belongs to the supervisor
repository and is not implemented here; a sibling fork that predates the
upgrade is not detected by the seed. See the CHANGELOG for the rest.

### Synchronous replication and RPO 0

The leader writes `synchronous_standby_names = 'ANY 1 ("a","b",...)'` over the
standbys in other DCs; every name is a double-quoted identifier (`"` doubled),
so a hostile member name cannot alter the list.

- **Strict by default.** With no off-DC standby the agent writes
  `ANY 1 ("__weft_strict_sync_placeholder__")` (Patroni's strict mode,
  `replication_modes.rst`): commits **block** rather than silently becoming
  asynchronous, and a WARN is logged. A lone primary therefore stops
  accepting writes.
- **Opt-in async.** `--allow-async-fallback` (default off) writes `''` instead
  and logs an ERROR each time: RPO 0 is then **not** guaranteed.
- **Election LSN.** Each node announces
  `GREATEST(pg_last_wal_receive_lsn, pg_last_wal_replay_lsn)` (`pg_current_wal_lsn`
  on a primary), so a standby that flushed an acknowledged commit but replays
  slowly is not outvoted. A standby still replaying its local WAL (cold start)
  announces 0, a refusal, until it has received WAL or its startup process waits
  in `RecoveryRetrieveRetryInterval`; reading that wait event needs superuser or
  `pg_read_all_stats`. The agent REFUSES TO START when its role cannot read what
  the election needs (`pg_read_all_stats` or superuser, `pg_control_*`,
  `pg_ls_waldir`, `data_directory`): without them the receiver columns are NULL
  and failover would stall silently. Grant `pg_monitor` (which includes
  `pg_read_all_stats` and `pg_read_all_settings`).
  The timeline a member announces is exact or it is not fresh. A standby whose
  receiver is `streaming` announces `received_tli` and records it (fsynced
  before it is announced) every period. With no receiver (a full-cluster cold
  start) the exact sources are, in order: the timeline this agent persisted in
  `<data_directory>.weft-timeline.json` (Go option `WithTimelineFile` overrides
  the path; written atomically and fsynced), then an operator override
  (`weft-ha-postgresql timeline-override`, logged). PostgreSQL 19's
  `pg_stat_recovery.last_replayed_tli` is never an announcing source: it only
  refuses a recorded timeline whose lineage it falls outside of (verified on
  the PG19 CI lane). Verified majors: 16, 17, 19. The file is bound to
  `pg_control`'s `system_identifier` and checkpoint location and is refused if
  the cluster differs, the checkpoint went back, or the value is below the
  checkpoint timeline, `min_recovery_end_timeline` or the highest timeline
  named by a `pg_wal` file (a segment on T+1 with no `T+1.history` counts as
  T+1 and is refused, never announced as T+1). If no exact source answers, the
  member announces timeline 0: not fresh. A not-fresh member goes into the
  missing set and blocks the decision; it is never excluded and never announces
  a lower timeline. A checkpoint-plus-`pg_wal` source is not used: it cannot be
  proven never to under-state the timeline.
  Ancestor admission, local to one member: a member recorded on timeline T is
  still admitted when `<data_directory>/pg_wal/<T+1>.history` (read from disk,
  so the agent must run beside the data directory, like the timeline file)
  lists T as a parent and the member's end of WAL, `max(received, replayed)`,
  is at or before that switch point (`readTimeLineHistory`, `timeline.c`) and
  the member's own `pg_wal` holds no WAL of T at or after the switch point S
  (after a restart received and replayed alone can under-state what was
  flushed). That is read from the files (rules of go-supervise#10 at 9f853b4,
  `xlog.c:5288-5312` at 9ae6f45): (0) a file or `.partial` of a descendant U
  of T (the history's timelines above T) past seg(S) with a valid first page
  (magic, page address, `xlp_tli` in (T,U] AND in the history lineage), and a
  CRC-checked walk of U's file for seg(S) that refuses on a record at or after
  MAXALIGN(S) or crossing S, stopping at a page whose timeline is outside the
  lineage or lower than the page before; (1) a file or `.partial` of T past
  seg(S) with a valid first page; (2) the same walk over T's file AND T's
  `.partial` for seg(S). Stale bytes of a recycled file are not mistaken for
  WAL. Admission rests on these rules alone. The announced position of a
  standby (`FlushLSN`) is raised, for ranking only, to the end of the WAL held
  in `pg_wal` for the timelines of the lineage (a superset of T and its
  descendants; a missing file of a descendant means no records, never not
  fresh); each call costs a CRC walk over up to one segment. A history
  that cannot be read, an unknown end of WAL, or a scan that cannot decide
  (no record ends at S, a record continues over S, an invalid page, a short
  file, more than 65536 directory entries) leaves it refused. The scan reads
  one segment per check and keeps nothing between checks.
  Verified majors are PostgreSQL 16, 17 and 19, and CI runs the real-WAL tests
  on all three (lanes `pgintegration (PG16)`, `(PG17)` and `(PG19)`). PostgreSQL
  18 is refused (unknown major: an alert, no file is scanned): its `pg_control`
  version, WAL page magic and `xlp_info` mask are not verified here (no source
  reading recorded, no 18 `pg_control` sample, no 18 lane). The page magic
  is derived once per scan from the major in `PG_VERSION` and the WAL geometry
  (segment size, block size) from `pg_controldata`, both read offline: nothing
  needs a running server. `pg_controldata` is the source because pg_control is
  the file the server itself trusts for the geometry, and it is readable while
  the server is down. Its layout moves between majors, so `pg_controldata` (not
  a hand parse) reads it, and the `pg_control version number` it reports must be
  the major's (1300 for 16, 1700 for 17), else the member is not fresh with an
  ERROR. The checks run in this order: the layout from `PG_VERSION`, the
  version number, its byte order (so a file written with the other byte order
  is reported as such, not as a version error), its exact value, and only then
  the CRC. The first three are judged on the first read and never retried; a
  CRC warning (a torn read) is retried up to 10 times, 10 ms apart (the same on
  16 and 17), stopping early when the same bad read comes twice in a row (a
  stable corruption). All of these offline readings send no SQL.
  Promotion also needs `EXECUTE` on `pg_catalog.pg_promote(boolean,integer)`
  (revoked from PUBLIC): checked at every connection and reconnection and before
  phase 1 of every election tick. If it is missing the node logs an ERROR on
  EVERY tick, fences nothing, writes nothing, never calls `pg_promote` and
  refuses the promotion (it never waits). A `pg_stat_wal_receiver` row with a pid
  whose `status` is NULL (no `pg_read_all_stats`) is an unreadable receiver, not
  "no receiver": the member is not fresh and the privilege ERROR is logged. A
  readable row whose `receive_start_lsn` or `flushed_lsn` is NULL (a WAITING
  receiver) is not fresh either, with no privilege alert; zero rows keep the
  no-receiver path.
  When a live server answers, its major must agree with
  `PG_VERSION`. The magic is 0xD113 for 16 and 0xD116 for 17, and a page
  carrying the other major's magic is not a page. An unknown or unreadable
  major, or unreadable geometry, is "cannot read": the member is not fresh, an
  ERROR is logged, and no file is scanned.
  Rule 0' (off-lineage refusal), quoted from go-supervise/supervisor
  `docs/design/SUPERVISOR.md` lines 2697-2698 at 7b0bfc0: « The rule therefore
  keys on segments with a valid first page. [...] A healthy member holds no
  segment named for a timeline outside its own lineage, with one exception: a
  member just rewound by `pg_rewind` (round 25, A-L1). [...] If a failover makes
  h > T inside that window, rule 0' refuses this healthy member: "not fresh"
  with an alert. That fails safe, and no WAL is lost. » Implemented as: a file
  or `.partial` named for a timeline V that is not T and not in the lineage
  (the ids of `h.history` and h), at any segment number, whose first page is
  valid (magic of the server major, `xlp_pageaddr` = the segment start,
  whatever its `xlp_tli`), refuses; a V below T counts too; a foreign
  `.history` alone does not refuse. A first page that cannot be read leaves the
  member not fresh. The real-WAL post-`pg_rewind` case is not drivable (two
  promotions without an archive both take T+1) and is skipped explicitly; the
  layout is tested on crafted files.
  This is not a cross-member rule: admitting a member of another timeline than
  the sync key's (ancestor of the key's timeline) needs lineage data that the
  DCS records do not carry, is not implemented, and stays refused.
  Failover effect, deliberate: a member that is not streaming and has no valid
  record blocks the decision until a human acts (or the override is used); a
  full-cluster cold start with a refused or absent timeline on the most
  advanced member blocks the same way. Blocking is safe, under-ranking is not;
  it is a liveness cost. Refusals are logged and counted in
  `timeline_refusals_total{reason}`; the WAL gate
  closing and opening is logged and exported as `wal_gate_closed`. `Demote`
  deletes the file; an image that re-clones or rewinds the data directory MUST
  delete it too. A legacy key with timeline 0 uses the member's own exact
  timeline as the guard. **`restore_command` gate.** A standby whose effective
  `restore_command` is non-empty can fetch WAL, newer WAL included, from an
  archive behind the operator's back, so its announced position bounds nothing.
  The setting (`PGC_SIGHUP`: a reload changes it) is read from the running
  server before every announcement of a standby and before `pg_promote`; if it
  is non-empty, or cannot be read, the member announces timeline 0 (not fresh,
  so `missing`) and `Promote` is refused (`ErrRestoreCommand`), each with an
  ERROR log line on the agent's logger. Clear it and reload to be electable. A
  primary is not gated. The in-memory timeline is dropped, like the file, when
  `system_identifier` differs or the checkpoint went back under a running agent.
  The WAL gate's third arm (the startup process waiting in
  `RecoveryRetrieveRetryInterval`) can flap while a slow `restore_command` runs
  (`xlogrecovery.c`), which only delays the announcement. A receive LSN stays
  non-NULL after the walreceiver dies; a node that forked off while its receiver
  was down is out of scope here.
- **Durable sync set.** The members Postgres may be waiting on are kept in the
  etcd key `/weft-ha-postgresql/<cluster>/sync` (`{leader, members, pending}`,
  written by compare-and-swap on the key's revision). Growing the set writes the
  key BEFORE Postgres; shrinking is two-phase (Postgres first, the key keeps the
  removed name until a remaining member's LSN reaches the position captured
  after the change). The change is confirmed by reading
  `current_setting('synchronous_standby_names')` back AND by checking
  `pg_stat_replication.sync_state` (a walsender drops its priority only when it
  handles the reload): every removed standby must read `async` (kept standbys are
  not constrained: a catching-up one reads `potential`); until then nothing is
  recorded. `WriteSync` is guarded by leadership in the same etcd transaction.
- **Who may promote.** With the key present, only a node in `members` may
  promote, and only when every other member is live with a known LSN and none
  holds more WAL (lower name wins a tie). The old leader named in the key is
  fenced too, every live peer is fenced (sync standbys included), and the key
  is re-read after fencing: if it moved or cannot be read, nobody promotes. The
  sync list (members minus self) is set BEFORE `pg_promote`. A leader never
  writes an empty list: with no live off-DC standby it keeps the previous
  members (commits block) unless `--allow-async-fallback`. The takeover keeps
  the previous members, which may be in the new leader's own DC. With async
  fallback or an empty members list, automatic failover stops.
- **Limits, by design.** Losing the primary plus any sync member blocks
  automatic failover until that member returns (Patroni `replication_modes.rst`
  line 109). Same-DC standbys are never candidates. A lone primary that lost its
  lease while `members` is non-empty cannot re-promote itself. `pg_control` is
  read through `pg_controldata` of the matching major; weft parses no
  `pg_control` bytes.
- **What RPO 0 covers.** Only transactions that commit at `synchronous_commit`
  `on` or `remote_apply`. The leader sets the server-wide value to `on` next to
  `synchronous_standby_names` and, before it records a position or shrinks the
  durable set, confirms that the server-wide value is `on` or `remote_apply`.
  That value is read from the configuration files (`pg_file_settings`, applied
  entry with the highest `seqno`, so `postgresql.auto.conf` wins; `boot_val`
  when no file sets it), never from the agent's own session, where a role or
  database default would mask it (PostgreSQL 17 docs 19.1.2, 19.1.3, 52.7); the
  agent's role must be able to read `pg_file_settings`, and a command-line
  `-c synchronous_commit=...` override is not seen. A node also makes it `on`
  and verifies it before it promotes, since `ALTER SYSTEM` is not replicated
  (`remote_apply` is kept if the operator chose it; `off`, `local` and
  `remote_write` are not RPO 0, because `remote_write` acknowledges before the
  standby flushed and promotion compares flush positions; PostgreSQL 17 docs
  19.5.1 and 26.2.8). A client that lowers it per session or transaction
  (`SET LOCAL synchronous_commit TO off`) is outside the contract, and no
  server setting can forbid that. Role and database defaults found in
  `pg_db_role_setting` below `on` are logged at ERROR and exported as the gauge
  `weft_ha_postgresql_sync_commit_overrides`; they never block the leader.
- **The B/C gate is a policy check.** The `synchronous_commit` gate before
  tick B and tick C proves the server-wide setting is `on` or `remote_apply`; it
  is not proof that a given commit waited for a standby.
- **Failover decision (RPO 0, 5/5).** The old primary (the key's leader) is
  fenced first and alone; the candidate then requires a fresh announcement from
  every sync member (a second announcement after the first one past the fence,
  waiting at most 3 x the reconcile interval), re-reads its
  own position and re-runs the best-member rule on that final data. Positions
  are compared as (timeline, LSN): a member on a different timeline than the
  key's, or the candidate itself, refuses the promotion; timeline 0 is unknown
  and refuses. The leader keeps the key on its current timeline. Only off-DC members
  whose walsender is `streaming` in `pg_stat_replication` enter the synchronous
  set (PostgreSQL 17 docs, monitoring, `pg_stat_replication`). At start-up the
  agent refuses an etcd session TTL that is not above 3 x the reconcile
  interval.
- Patroni's caveat applies too: a backend cancelled while waiting for the
  standby makes its not-yet-replicated commit visible locally.

## License

BSD 3-Clause — see [LICENSE](LICENSE). Same license as the rest of openweft.
