# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to adhere to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- A too-low etcd `--max-txn-ops` is diagnosed (#42). Below 67, every leadership
  commit on a store of 64 records or more failed with a generic error. Each
  connection to etcd now starts with a read-only probe transaction of 67
  compares on the counter key, a key the leadership commit already compares.
  A refusal fails the DCS call with `dcs.ErrMaxTxnOpsTooLow`, which names the
  setting and the minimum; the client is closed and none is kept, so the next
  call probes again (the connection is lazy: nothing fails at startup). The
  leadership commit maps etcd's "too many operations" refusal to the same error.
  **Upgrade note:** a cluster running with `--max-txn-ops` below 67 and a small
  store (under 64 records) used to work; now every DCS operation is refused.
  Raise `--max-txn-ops` to 67 or more (the default is 128) before upgrading.
- A refusal of the receive cap is classified against the cap the etcd client
  was dialled with (#40). It was compared with the cap recomputed from the
  current record bound, so a bound changed after the dial would make an
  oversized store read as an etcd configuration error instead of
  `dcs.ErrLineageTooLarge`. Latent: the binary sets the bound once, before the
  first dial, so no released build could reach it.

### Security

- The leadership transaction's gap check is atomic with its commit (#30). It
  compared only the counter's revision and the last record's, so a record
  deleted from the middle of the store between the read and the commit went
  unseen and the leader continued onto a gapped store. The commit now compares
  the ModRevision of the newest 64 records (a deletion or rewrite fails it) and
  adds one range compare over `rec/`, always (a rewrite or insert anywhere in
  it fails the commit). etcd caps a transaction at `--max-txn-ops` (128) compares
  (the largest of its compares, success ops and failure ops), below the record
  bound, so every record cannot be compared; only the deletion of a record older
  than the window, inside the read-to-commit interval, is not seen, and the
  next Continue, adopt or mayContinue refuses that store. Operators: etcd's
  `--max-txn-ops` must be at least 67 (the default 128 is fine).

- The receive-cap slack follows the cluster name (#34). It was a fixed 4 KiB,
  while the counter key and the election keys grow with `--cluster-name`, so
  the leadership transaction margin went negative past about 1200 characters.
  The slack is now derived from the actual key lengths plus a 323-byte allowance
  for the response headers, and the margin stays at 14-16 bytes at any name
  length. The test runs with names of 200, 20000 and 200000 characters (the name
  is now bounded, see below; the cap is still held beyond the bound).
- **Possibly breaking config change:** `--cluster-name` is now refused unless it
  is `[A-Za-z0-9._-]+` and not `.` or `..` (#36). The name is joined into the
  etcd keys with `path.Join`, which cleans its result, so `a/../b`, `b/` and
  `./b` aliased the keyspace of `b` (one election, one lineage store, one sync
  key) and a name of `..` segments climbed above the prefix. Only an empty name
  was refused. Names such as `tenant-acme`, `pg.prod.eu-west` or `Tenant_Acme`
  stay valid, and every name the rule accepts is one path segment that
  `path.Join` leaves unchanged. A deployment whose name used `/`, a space,
  a non-ASCII character or any other character now fails at start-up and must be
  renamed, with its etcd keys migrated. The validator has a fuzz target with a
  committed corpus, and a test shows two accepted names never share a key.
  The name is also limited to 253 bytes (#37): it is in every etcd key, and
  above about 349000 bytes the leadership transaction's request no longer fits
  etcd's request limit. A name of 254 bytes or more now fails at start-up too.
  The refusal echoes at most the first 40 bytes of the name.
- Follow-ups of the reviews of #34 and #36 (#37). etcd's SERVER refusing a
  request above its own limit (same gRPC text as the client's receive cap,
  "received message larger than max") is no longer reported as
  `ErrLineageTooLarge`: the limit in the message tells them apart, and the
  server's is a configuration error that names it, proved on an embedded etcd
  with a lowered `--max-request-bytes`. The receive cap's margin is now
  asserted exactly (14 or 16 bytes), so losing a term of the model (`more`,
  `succeeded`, a byte of the header, a hex digit of the lease) turns the test
  red; it was "at most 20". The dead `marker` term of the slack is gone, with a
  test that two election frames are never smaller than it. `cfg.Validate()` in
  the `agent` command is held by a CLI test. The resumed election uses the same
  `.../leader/` key prefix as `concurrency.NewElection`.
- The receive cap of the lineage reads is tight (#32). It budgets two values of
  1.5 MiB, not three (ReadLineage carries one, the marker; the leadership
  transaction two, the election lineages), computes the framing of a record
  exactly (four 9-byte revisions plus the length fields) and leaves 4 KiB of
  slack, where it left 664 KB at the minimum bound.
  `TestRecvLimitCoversTheLargestLegitimateResponses` models the four ops of the
  leadership transaction, including the counter, and goes red when the `+1` on
  the record count, the slack, the key length, the framing or a value allowance
  is removed. `ErrLineageTooLarge` now reads "larger than a leadership
  transaction reads", true of both a record count and a byte refusal.
- Lineage store reads are bounded in bytes, not only in record count (#29).
  The etcd client is dialled with `MaxCallRecvMsgSize` = (bound + 3 keys) x
  (`MaxRecordBytes` + longest key + 64 bytes of framing) + three values of
  1.5 MiB (the adoption-off marker and the two election keys, etcd's default
  `--max-request-bytes`) + 64 KiB, clamped to `math.MaxInt32` (the first
  version budgeted 256 KiB for all of those and left 97 KB of margin at the
  minimum bound; `TestRecvLimitCoversTheLargestLegitimateResponses` now holds
  the cap against real protobuf sizes). gRPC refuses a larger response from its
  length prefix, and `ReadLineage` and the leadership transaction report it as
  `ErrLineageTooLarge`, with the cause wrapped; only the client receive-size
  refusal counts, not a send-size or `ENHANCE_YOUR_CALM` `ResourceExhausted`. Before, a few
  huge records were read whole (the client default is about 2 GiB) before
  `DecodeRecord` refused them. A single capped response, not paged reads, so
  the `Gap()` and `resp.More` checks still see one consistent snapshot. At the
  largest alerts the clamp equals etcd's own default (no protection there); the
  cap is fixed at dial time, so `SetRecordAlert` must precede the first use.

### Added

- PostgreSQL 19 (replaces the v0.8.0 refusal of PG19 members). WAL page magic
  `0xD122` (page flags: `0x0008` is refused on 19, accepted on 17), `pg_control`
  version 1905, one more verified major in the version-keyed checks over
  `pg_controldata`'s output (weft never parses `pg_control` by hand, so the
  three layouts are three version-keyed checks: a 17 or 16 file under
  `PG_VERSION` 19, and the reverse, is not fresh with the version alert; a
  byte-swapped 1905 is the byte-order alert). History-file LSNs are parsed
  strictly (padded or not; a non-hex half or a value over 32 bits is refused).
  A PG19 `pgintegration` lane is added beside 16 and 17.
  PostgreSQL 18 stays refused (unknown major: an alert, no file is scanned): its
  `pg_control` version, WAL page magic and `xlp_info` mask are not verified here
  (no source reading is recorded, no 18 `pg_control` sample is in
  `testdata/pgcontrol`, no 18 lane runs), so the version-keyed checks have no
  verified value for it, and a guessed one would accept a layout nobody read.
  Spec: SUPERVISOR.md at
  `12462b76c4fc8447fd23b286d0c987fb2e21445b`, lines 2783-2790 and 2806.

### Changed

- `pg_stat_recovery.last_replayed_tli` (PostgreSQL 19) is refuse-only: it
  never announces a timeline and is never persisted. A recorded timeline T is
  refused when the view's R lies outside the lineage of the highest `pg_wal`
  history timeline h* (re-listing `pg_wal` once when R > h*, a race with a
  promotion); an absent view, no row or a NULL value is no cross-check, but a
  view, listing or history that cannot be read once R is known is a refusal
  (`replayed-unreadable`), never a skip.
  The fallback that announced it is removed.
- Tests: `TestMain` moves the package to an empty directory, so the committed
  `testdata/fuzz` corpus was never read by plain `go test`; every fuzz target
  now points at it, and seeds pin the LSN 32-bit bound and the history
  ordering and child bound. The no-receiver refusal tests assert their own
  reason (the mocks answer an absent view, so nothing earlier refuses).
  A missing or empty `testdata/fuzz/<Target>` directory now fails the target
  (`internal/fuzzcorpus`, which the testing package would read as empty), a
  test enumerates every `Fuzz*` function to check it calls the guard, and
  `FuzzScanDescendant` has a committed corpus.

### Fixed (follow-ups of #25 and #26)

- A pending or cancelled lineage record that names a timeline is refused as a
  bad record (`Record.validate`, TLI must be 0): `Continue(n1, t)` no longer
  accepts a store whose cancelled record says TLI > t.
- The leadership transaction reads at most the record bound, newest first; a
  larger store is refused with `ErrLineageTooLarge` and nothing is written,
  instead of reading every record in the transaction. The bound is derived from
  the configured `--lineage-record-alert`: max(`dcs.MaxLeadershipRecords`, four
  times the alert), capped at `dcs.MaxRecordBound` (16777216) so that bound + k
  never wraps to a negative etcd limit (which etcd reads as unlimited); the flag
  is range-checked at start (0, or 1 to `dcs.MaxRecordAlert`) and the agent
  wires it to the store (`newStore`, tested). `ReadLineage` (used by the
  reconcile paths) is bounded the same way and refuses a larger store with
  `ErrLineageTooLarge`; a read truncated at the limit is caught by `resp.More`.
  Tests count the keys the store returns (bound + 1 for the transaction, bound +
  2 for `ReadLineage`: counter, marker and the records).
- README: the "delete the oldest `rec/` keys" recovery is removed: it tears the
  store (`Snapshot.Gap`, adoption and `Continue` refuse it). The recovery is a
  restart with a higher `--lineage-record-alert`, covered by a test; a store
  without its oldest records is refused, covered by a test. Past the bound the
  standbys also stop streaming.
- Wording corrected: the earlier note that an operator "was told long before"
  the bound holds only at the default alert. Records are never compacted, so a
  store past the bound refuses leadership permanently; the alert fires at the
  alert count, which an operator may have raised, and no tool prunes the store.
  The recovery is a restart with a higher alert (see the README). Known gap, not fixed here:
  `MaxRecordBytes` is checked after a response arrives and the etcd client's
  default receive limit is about 2 GiB, so a store of huge records is still read
  whole by the client before it is refused.
- Tests: the fuzz-corpus guard is checked on the syntax tree (one rule: a
  top-level `Require(f, ...)` call, with no earlier statement that returns,
  jumps or names the `*testing.F` other than a bare `f.Helper()`; decoys
  refused, six more added), found by
  walking the module instead of a per-package list, and a
  `testdata/fuzz/<Name>` directory with no target is reported; the cold-start
  refusal test asserts that the WAL gate stopped the recovery, not only the
  value; `FuzzScanDescendant` asserts a property and its duplicate empty corpus
  entry is gone; `lowerBound` has a test of its timeline-0 case; the superseded
  rows of `round4_test.go` assert the refusal kind of the gate they target.
- Tests: `fuzzcorpus.Unguarded` also refuses a `f.Fuzz` inside an `if` before
  the check, a helper that calls `f.Fuzz` or returns before its check, and a
  helper defined in more than one file or under a build constraint; the
  module-wide test asserts the postgres, lineage and dcs packages each hold
  targets; `Require` has a test of its failure and its message.

## [v0.8.0] — 2026-12-13

### Fixed (W1e review round 5)

- `Continue`'s in-transaction check decides on every lineage record it reads
  (`Snapshot.Superseded`), not on the last one: a cancelled record (TLI 0) behind
  a bound child of the timeline no longer lets a superseded primary lead.
- `Resign` and `WriteSync` are guarded by the election key's lease (with its
  creation revision): after a takeover the replaced process neither deletes the
  new holder's leader key nor writes the sync key.
- Tests: `TestReviewH_SupersededPrimaryMustNotCampaign` has rows where the
  `Last()` gate does not fire, so `mayContinue`'s `Superseded` gate is tested on
  its own.
- Known limit, not fixed (liveness, fail-closed): a pending record that is never
  resolved blocks the primary of its parent timeline until a human steps in. Two
  ways to get one: a crash between `BeginPromotion` and `RecordPending`
  (`reconcile.go:568-576`), and a failed cancellation lost on restart
  (`dcs/lineage.go`, orphans are in memory only). `Superseded` reads a pending
  record as leaving its parent (`dcs/lineage.go:228-230`), and a candidate that
  never returns is "missing" to `keyedGate` (`reconcile.go:693-695`). An
  orphaned pending record of an OLDER parent does not refuse `Continue`, but the
  cold-start gate (`reconcile/lineage.go:274`, last non-cancelled record must be
  the own token) still refuses on it: it is kept, because such a record may be a
  promotion in flight that forks the timeline, and refusing is the safe answer.

### Fixed (W1e review round 4)

- A primary without a leader key no longer leads a timeline the store, a live
  member or the sync key says was left (`ErrSuperseded`, `Snapshot.Superseded`),
  on every cold-start `Continue` path.
- A rolled-back or torn store is not taken for an empty one; an unreadable
  member list proves nothing.
- `Record.Member` (continued records only): a partial seed is taken back by its
  writer only. Older releases cannot read records carrying `member`
  (`DisallowUnknownFields`), and legacy records without it are not taken back.
- `Seed` and `PublishLineage` are guarded by the election key's lease, so a
  replaced process cannot write.
- `Proves` counts bound records only: a continued record cannot vouch for a
  loser that committed it before learning it lost.

### Added

- Lineage tokens (W1e), after `SUPERVISOR.md:2819-2843 @ 0690cd189709dc39830b268e71a2a889bf9bbcc3`
  (go-supervise/supervisor). Every promotion draws a token `member/epoch/random`
  from the store (`BeginPromotion`, refused with `ErrNotWon` unless the caller
  still wins), records it as pending in `weft.lineage` in the data directory
  BEFORE `pg_promote`, then binds it to the new timeline in the store and the
  node. A node that cannot prove its timeline is on a known lineage refuses to
  campaign or to stream; a fork among members is refused, never merged. The
  bind decision after a crash is an offline function over the data directory
  (`pg_wal`, `*.history`, `postmaster.pid`); a segment of an unproven timeline is
  quarantined, never deleted. New flags: `--data-dir`, `--lineage-record-alert`.
  New metrics: `lineage_refusals_total{reason}`, `lineage_records`.
  A standby that finds the leader's token differs from its own for a timeline
  id stops the walreceiver (`ALTER SYSTEM RESET primary_conninfo` and a reload),
  so the fork is refused in effect, not only in the log. A pending promotion
  that stays in recovery past `DefaultPromoteWait` (2 minutes) fences the node;
  the next tick decides from the data directory with Postgres down. A false
  `pg_promote` is not an error: `bindNode`'s outcome (a) (history file present,
  bound) or (b) (segment without history, cancelled) decides, and tests run the
  false answer and the decision together.
- Round 3 of the review of the W1e change (spec `SUPERVISOR.md:2849-2873 @
  12462b76c4fc8447fd23b286d0c987fb2e21445b`):
  a restarted leader takes over its own member's election key in place, so the
  upgrade seed runs across a restart and on timeline 2 or more; a hole is adopted
  from the leader's list only after a follower tick behind the same leader on an
  earlier timeline, otherwise the store must prove it; a lineage refusal stops
  the walreceiver and fences a node whose Postgres is still primary; a seed retry
  adopts the store's own bound record instead of writing a second one; a failed
  cancellation of a pending record is kept in memory only, retried by the next
  `BeginPromotion` and by every `AnnounceMember` (`dcs/dcs.go:347`) and lost on
  restart, and is not retried after it loses its
  compare-and-swap; `--data-dir` is
  required; `promote` is refused under a `restore_command` before any record.
  Known limits, not fixed: a candidate that loses the election after its
  transaction committed has burned an epoch (a bounded liveness cost, one per lost
  attempt); the promote-wait bound restarts with the process (`pendingSince` is in
  memory); two live processes of one member steal the election key from each
  other. A local primary that finds no leader key on timeline 2 or more (lease
  expired before the restart) campaigns through the same seeded leadership
  transaction as a takeover, only when the store holds no record or proves its own
  token; a lineage that conflicts with the store or a member (fork) refuses and
  alerts, and an unprovable one refuses as unproven.
  Limits: a hand promotion must set the adoption-off marker; a sibling fork
  pre-dating the upgrade is not detected by the seed; `restore_command` must
  stay empty; the `unfence` pre-hook lives in the supervisor repository and is
  not implemented here; live adoption is a per-tick compare and merge of the
  leader's published list; `Continue` is used only by the seed (no
  non-promoting leadership path exists); a pending entry on a node that is up
  in recovery waits and is not cancelled until Postgres is down.
  PostgreSQL 19 is refused: v0.8.0 fails closed on PG19 members until v0.9.0.
  PG19 has a new pg_control layout (PG_CONTROL_VERSION 1905), so rule 3 reads
  every PG19 member as "cannot read"; nothing for PG19 is implemented here.

### Fixed

- `Promote` no longer returns an error when `pg_promote` returns false (the
  server may still be promoting): it logs a WARNING and the lineage bind decides.

- `restore_command` gate. A standby with a non-empty effective `restore_command`
  (read from the running server before each announcement and before
  `pg_promote`) announces timeline 0, and `Promote` is refused with
  `ErrRestoreCommand`; an unreadable setting counts the same. Alerts are ERROR
  lines on the agent's logger. The cached in-memory timeline is dropped when the
  system identifier changes or the checkpoint goes back under a running agent.
  A test artifact `internal/postgres/.weft-timeline.json` is removed and ignored.
- RPO 0 hole at cold start. A standby replays its local `pg_wal` before its
  walreceiver starts (PostgreSQL `xlogrecovery.c`, `WaitForWALToBecomeAvailable`),
  yet it accepts connections once consistent, so it announced its replay position,
  below the end of its own WAL, and could be promoted over a node holding more.
  A server in recovery now announces LSN 0 (a refusal) unless
  `pg_last_wal_receive_lsn()` is not NULL or the startup process waits in
  `RecoveryRetrieveRetryInterval` (`pg_stat_activity`, `backend_type = 'startup'`).
  The agent's role needs superuser or `pg_read_all_stats` to see that wait event;
  without it the agent now refuses to start (see Changed).
- The timeline is exact or the member is not fresh. A standby with no running
  receiver announces the timeline persisted in
  `<data_directory>.weft-timeline.json` (written on every receiver or primary
  announcement, atomic and fsynced, bound to `system_identifier` and the
  checkpoint location, deleted by `Demote`), else
  `pg_stat_recovery.last_replayed_tli` where it exists (absent in PostgreSQL 17;
  mock-tested only), else a logged `timeline-override`. A streaming receiver's
  `received_tli` is recorded (fsynced) before it is announced. When no exact
  source answers, or the file is refused (system identifier differs, checkpoint
  went back, value below `pg_control` or `pg_wal`, a `pg_wal` segment on T+1
  with no `T+1.history`), the member announces timeline 0: it blocks the
  decision, is never excluded and never announces a lower timeline. The old
  fallback to the `pg_control` floor is removed. A legacy key with timeline 0
  uses the member's own exact timeline as the guard in `isMostAdvanced` and
  `keyedGate`.
- Failover effect (deliberate): a member that is not streaming and has no valid
  record blocks the decision until a human acts; a full-cluster cold start with
  a refused or absent timeline on the most advanced member blocks until the
  override is used. Blocking is safe, under-ranking is not: a liveness cost.
- Ancestor admission, local to one member: a member recorded on timeline T is
  admitted if `<data_directory>/pg_wal/<T+1>.history` names T as a parent and
  its end of WAL (`max(received, replayed)`) is at or before the switch point
  and a scan of the member's own `pg_wal` finds no WAL of T or of a descendant
  at or after it (go-supervise#10 at 9f853b4: valid first pages of later
  segments of T and of descendants, whose `xlp_tli` must be in the history
  lineage; a CRC-checked walk of T's file and `.partial`, and of each
  descendant's file, for the switch segment, so recycled files with stale bytes
  are ignored). The announced position of a standby is raised to the end of the
  WAL held in `pg_wal` (ranking only; admission is unchanged by it). An unreadable
  history, or a scan that cannot decide (no record ends at the switch point, a
  record continues over it, an invalid page, a short file), leaves it refused.
- The WAL page magic is derived from the major in `PG_VERSION` and the WAL
  geometry from `pg_controldata`, both read offline (a live server's major must
  agree; 16 and 17 verified), not accepted from either: an unknown major refuses with an
  alert before any file is scanned, and the other major's magic is invalid. Rule
  0' refuses a member whose `pg_wal` holds a valid segment of a timeline outside
  the lineage. CI runs the real-WAL tests on PostgreSQL 16 and 17.
- pg_control checks run in order: layout from `PG_VERSION`, version number, byte
  order (a byte-swapped file is a byte-order alert), exact version (1300 on 16,
  1700 on 17), then the CRC; only the CRC is retried (10 times, 10 ms apart,
  stopping on a repeated identical bad read). Every offline reading uses no SQL.
- `EXECUTE` on `pg_catalog.pg_promote(boolean,integer)` is checked at every
  connect and reconnect and before phase 1 of each election tick; when missing
  there is an ERROR on every tick, no fence, no write, no `pg_promote`, and the
  promotion is refused without waiting.
- A `pg_stat_wal_receiver` row with a pid and a NULL status (no
  `pg_read_all_stats`) is unreadable and fails closed with the privilege alert;
  a readable row with a NULL `receive_start_lsn` or `flushed_lsn` is not fresh
  with no privilege alert; zero rows keep the no-receiver path.
- A standby whose own LSN or timeline cannot be read after fencing no longer
  promotes on its pre-fence values, and `isMostAdvanced` refuses own LSN 0.

### Changed

- The agent's PostgreSQL role must be able to read `pg_read_all_stats` (or be a
  superuser), `pg_control_*`, `pg_ls_waldir()` and `data_directory`; grant
  `pg_monitor`. The agent exits at startup with an explanation otherwise, instead
  of running with an election that cannot work.
- New metrics: `wal_gate_closed`, `timeline_refusals_total{reason}`.
- Not changed: a member whose timeline differs from the sync key's still refuses
  the promotion; admitting a member of another timeline than the key's (the
  cross-member case) needs lineage data that the DCS records do not carry and
  is not part of this release.

## [v0.6.1] — 2026-12-05

### Fixed

- The default `--etcd-session-ttl` is now 20 s (was 15 s). v0.6.0 refuses a TTL
  not above three times `--reconcile-interval`, and 15 s is exactly 3 x the 5 s
  default, so an agent started without timing flags refused to start. Guard:
  `TestAgentDefaultTimingIsValid`. Set the flag explicitly on v0.6.0.

## [v0.6.0] — 2026-12-05

RPO 0 for the synchronous set, in five steps (#13, #14, #16, #17, #18). User
visible:

- The agent refuses to start when `--etcd-session-ttl` is not above three times
  `--reconcile-interval` (it was two times in the first cut of 5/5).
- `synchronous_commit` is enforced server-wide (`on`, or `remote_apply` when the
  operator chose it); failover refuses until it is in force. The check is a
  policy check, not proof that a given commit waited (#17).
- Failover compares (timeline, LSN); a member on another timeline, or whose
  timeline is unknown, refuses the promotion.
- Metric `weft_ha_postgresql_sync_commit_overrides` (gauge) counts roles and
  databases that lower `synchronous_commit` below `on`.

## [v0.3.0 – v0.6.0] — entries not split per tag

These entries were written under one Unreleased heading while v0.3.0 to v0.5.0
were tagged without sections, so they cannot be attributed to one tag. The
health vocabulary, session rebuild and metrics wiring entries at the end are in
v0.3.0; RPO 0 (5/5) is v0.6.0.

### Changed

- `isMostAdvanced` now refuses to promote while any
  peer's LSN is 0 (unknown); `TestIsMostAdvanced_PeerWithZeroLSNBlocks` and
  `TestIsMostAdvanced_AllPeersUnobserved` replace the tests that encoded the
  old behaviour.

### Fixed

- RPO 0 (5/5). The failover decision was taken on announcements older than the
  fence. The old primary is now fenced first and alone, every sync member must
  announce twice after it (the first announcement may carry a position read
  before the fence; bounded wait of 3 x the reconcile interval; etcd
  `ModRevision` of the announcement is the witness), the candidate re-reads its
  own position, and the best-member rule re-runs on that data. Members announce
  their timeline, the key records the leader's, and positions compare as
  (timeline, LSN); a different timeline refuses, and timeline 0 means unknown and
  refuses. The leader rewrites the key when the current timeline differs (after
  a promotion). Only members streaming per
  `pg_stat_replication` enter the sync set. The agent refuses an etcd session
  TTL not above 3 x the reconcile interval. `stepNoLeader` resets the overrides
  gauge. The B/C `synchronous_commit` gate is documented as a policy check, not
  proof that a given commit waited. `TestStepNoLeader_FencesKeyLeader` is
  flipped to the new order.
- RPO 0 (4/4). The list was trusted without checking `synchronous_commit`:
  `off`, `local` and `remote_write` acknowledge a commit before a standby has
  flushed it (PostgreSQL 17 docs 19.5.1), while promotion compares flush
  positions. The leader now sets the server-wide value to `on` (keeping
  `remote_apply`), reading it from `pg_file_settings` rather than the agent's
  session (a role or database default masked it), requires `on`/`remote_apply`
  in force before tick B records the position and tick C shrinks the key, and a
  failover refuses to promote until it is in force (`ALTER SYSTEM` is not
  replicated). The override audit parses `pg_db_role_setting` in Go with an
  exact key match (an off-by-one `substr` counted every override, `on`
  included), resets its gauge off-leader and on read errors, and audits
  overrides below `on` (ERROR log and gauge
  `weft_ha_postgresql_sync_commit_overrides`, no refusal), and the README states
  that per-session lowering is outside the contract.
- RPO 0 (3/3). `current_setting` does not prove a removed standby stopped
  counting: a walsender recomputes its sync priority only on its own reload
  (`SyncRepInitConfig`), and `SyncRepReleaseWaiters` trusts it. Shrinking now
  also requires `pg_stat_replication.sync_state` to read `async` for every
  removed standby (`SyncStandbysSettled`; kept standbys are not constrained, a
  catching-up one reads `potential`; names fold ASCII only like
  `pg_strcasecmp`), before the position is recorded (tick B) and before
  the key shrinks (tick C). Guards: `internal/reconcile/settled_test.go`,
  `internal/postgres/settled_test.go`.
- RPO 0 (review fixes on 2/2). Shrinking the sync set records its position only
  after `current_setting('synchronous_standby_names')` shows the new list
  (`SyncStandbysInForce`), and the final shrink needs it too; `WriteSync` is
  guarded by the election key in the same etcd transaction (`ErrNotLeader`);
  a candidate re-reads the sync key after fencing and aborts if it moved or is
  unreadable; the inherited list is set BEFORE `pg_promote`, and a failure
  aborts the promotion. Guards: `internal/reconcile/review_fixes_test.go`,
  `TestEtcdDCS_WriteSyncRequiresLeadership`.
- RPO 0 (election, 2/2). A durable sync key in etcd (`dcs.SyncState`,
  `ReadSync`/`WriteSync` with CAS) records the members Postgres may wait on.
  Only a member that is live with every other member, and holds the most WAL,
  may promote; the key's old leader is fenced; an unreadable key refuses
  promotion; the leader never shrinks the set to empty, grows it key-first and
  shrinks it in two phases. The strict WARN is logged once per activation and
  names with control characters are dropped. Guards: `internal/reconcile/sync_set_test.go`,
  `TestEtcdDCS_SyncStateCAS`, `TestConfigureSyncStandbys_ControlCharacterNameDropped`,
  `TestConfigureSyncStandbys_StrictWarnOnlyOnStateChange`.
- RPO 0 (postgres layer). `Controller.ReplayLSN` is renamed `FlushLSN` and on a
  standby reports `GREATEST(pg_last_wal_receive_lsn, pg_last_wal_replay_lsn)`,
  so a standby that flushed an acknowledged commit but replays slowly can win
  the election. `ConfigureSyncStandbys` with an empty list now writes the strict
  placeholder (commits block) instead of `''`; the new opt-in
  `--allow-async-fallback` / `Config.AllowAsyncFallback` restores `''` with an
  ERROR log. Standby names are quoted identifiers (injection through an etcd
  member name); `Config.Validate` rejects control characters in the node name.
  A member named `*` is dropped from the list (PostgreSQL treats it as a
  wildcard even quoted) and rejected as a node name
  (`TestConfigureSyncStandbys_WildcardNameDropped`).
  Guards: `TestFlushLSN_UsesReceiveLSNOnStandby`,
  `TestConfigureSyncStandbys_EmptyIsStrictPlaceholder`,
  `TestConfigureSyncStandbys_QuotesHostileNames`, config control-char cases.

- `internal/api.handleHealth` now emits the IETF Health Check Response Format
  vocabulary (`status: pass | fail`) alongside the openweft `role` extension.
  Previously the endpoint only emitted `{role}`, which forced router /
  dashboard code to special-case postgres-ha against the forgejo-ha and
  irods-ha siblings. Regression guard : `TestHealthIETFVocabulary`.
- `internal/dcs.EtcdDCS.connect` detects a dead `concurrency.Session`
  (lease expired or partitioned away from the etcd quorum) and rebuilds it.
  Before, a cached corpse-session would persist across the partition and
  the agent never re-campaigned after recovery.
- `internal/reconcile.Reconciler.step` now updates
  `metrics.NodeRole{node}` every tick and bumps `metrics.FailoversTotal`
  on a successful promotion. The metrics package previously registered both
  vectors with `prometheus.MustRegister` but no code ever wrote to them.

## [v0.2.0-rc1] — 2026-06-07

### Added

- **Real HA reconcile loop** (replaces the previous scaffold that returned
  `ErrNotImplemented` everywhere). The agent is now operationally complete :
  - `internal/postgres.LocalController` drives Postgres over pgx v5 :
    `pg_is_in_recovery()` for role detection, `pg_wal_lsn_diff` for
    LSN comparison, `pg_promote(wait=>true)` for failover, ALTER SYSTEM
    + `pg_reload_conf()` for `primary_conninfo` and
    `synchronous_standby_names`.
  - `internal/dcs.EtcdDCS` implements the DCS interface via
    `concurrency.NewSession` + `concurrency.NewElection`. Members
    announce themselves under the session's lease so a fenced node
    drops out automatically. Configurable lease TTL (default 15 s).
  - `internal/fencing.VMFencer` calls `weft-agent.StopVM` via gRPC,
    then polls `VMStatus` until the agent reports a stopped state
    (STOPPED / NOT_CREATED / ERROR). A timeout MUST block promotion
    — never invents "probably stopped". `NoopFencer` available for
    unit tests only ; loud warning when used at runtime.
  - `internal/reconcile.Reconciler.step()` implements the safe state
    machine : observe → announce → dispatch on (HasLeader, IsLeaderUs,
    LocalRole). leader branch reconciles `synchronous_standby_names`
    against off-DC members ; follower branch nudges `primary_conninfo`
    and demotes on split-brain ; no-leader branch fences every peer
    before promoting, refuses to promote if any fence fails.
  - 7 reconcile_test cases covering leader-path sync standbys,
    follower-demote-on-split-brain, no-leader-fences-then-promotes,
    fence-failure-blocks-promotion, lex-tie-break, single-node cluster.

### Changed

- `Config` gains `WeftEndpoint`, `WeftProject`, `EtcdSessionTTLSec`,
  `FenceTimeout`. Defaults : 30 s fence timeout, 15 s lease TTL.
- `postgres.ErrNotImplemented` → `postgres.ErrNotConnected` (the new
  pool-creation failure path).

### Removed

- All `ErrNotImplemented` returns. The package previously shipped as a
  bare scaffold ; this release implements the contract end-to-end.

### Wired by

- New consumer : `weft/catalogue/postgres-ha/plugin.hcl` v2 (replaces
  the Patroni v1 layout). The catalogue plugin ships
  `ghcr.io/openweft/postgres-ha:v0.2.0` which bundles Postgres + this
  agent in one rootfs. Caddy in `weft-agent` active-health-checks each
  replica's `:8008/primary` and routes 5432 traffic to whichever returns
  200 — automatic failover with zero operator intervention.
