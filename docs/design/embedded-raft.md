# Embedded Raft for phase 2: bibliography, library choice, safety argument, test plan

Status: design, no code. First draft 2026-12-04; revised 2026-12-05 to answer the review of
PR #15 (fencing, leases, storage durability, step-down timing, failure modes, falsifiable tests)
and to match the v0.6.0 promotion path on `main`.

## Context

`weft-ha-postgresql` runs one operator and one PostgreSQL node on each of 3 sites.
PostgreSQL uses `synchronous_standby_names = 'ANY 1 (...)'`, and RPO 0 is a hard requirement.
Today the operators coordinate through etcd, behind `internal/dcs/dcs.go:46` (Campaign, Resign,
Leader, Observe, Members, AnnounceMember), plus a compare-and-swap on a durable sync-set key
`{leader, members, pending}`.

Phase 2 embeds Raft in the 3 operators, which become the voters, and keeps etcd as an option.
This document chooses the library, states the safety argument the implementation must keep,
and fixes the tests it must pass before it replaces etcd.

The one invariant that matters:

> **At most one promotable primary at a time, and no acknowledged commit is ever lost.**

Raft gives one leader *per term*. It does not give one leader *at a time* (R4, and §6.3 below
quantifies the overlap). The operator therefore never acts on "I am the Raft leader" alone.
Section 6 says which mechanism enforces the invariant at each step, and who checks what.

## 1. Bibliography

The sources are listed in [References](#references); only sources that were opened are cited.
Local copies live in `~/Documents/VCS/GIT/localhost/biblio-raft/`. Line numbers refer to the
`.txt` extractions there.

Thesis (R2) sections used:

- **§3.9** (l. 1417): `broadcastTime ≪ electionTimeout ≪ MTBF`. Broadcast time is typically
  0.5–20 ms, so the election timeout is 10–500 ms. *Safety must not depend on timing*.
- **§3.10** (l. 1452): leadership transfer with TimeoutNow. It is safe because it is equivalent to
  the target's clock running fast.
- **§4.1** (l. 1609): single-server membership changes. Any majority of the old configuration
  and any majority of the new one overlap. A server uses the latest configuration in its log,
  even uncommitted, and only one change may be pending.
- **§4.2.1**: a new server first catches up as a non-voter.
- **§4.2.2**: removing the leader.
- **§4.2.3** (l. 1864): disruptive servers. Pre-Vote alone does not fix this (Fig. 4.7). Fix:
  ignore RequestVote within the minimum election timeout of hearing from a leader.
- **§4.3** (l. 1982): joint consensus. Ongaro recommends single-server changes instead.
- **§4.4**: add before remove; never remove failed servers automatically.
- **§6.2 "Routing requests to the leader"** (l. 2911–2949): a leader that cannot reach a majority
  steps down after an election timeout (the mechanism etcd-io/raft calls CheckQuorum).
- **§6.4** (l. 3052–3111): ReadIndex. (1) Commit a no-op in the current term; (2) record
  commitIndex as readIndex; (3) confirm leadership with a heartbeat round acknowledged by a
  majority, which proves no leader of a greater term existed *when the heartbeats were sent*;
  (4) wait until applied ≥ readIndex. Stale reads were found in two third-party implementations.
- **§6.4.1** (l. 3114–3148): lease reads. The leader extends its lease to
  `start + electionTimeout / clockDriftBound` (Fig. 6.3). This "assumes a bound on clock drift";
  scheduling and GC pauses, VM migration and clock-rate adjustment break it, and reads can then
  be "arbitrarily stale". "We do not recommend using it unless necessary." A leader must expire
  its lease before transferring leadership.
- **§9.4** (l. 5055): measured election times. 150–300 ms is recommended on a LAN. Below
  ~12–24 ms the timing requirement is violated.
- **§9.6** (l. 5185): Pre-Vote, recommended.

## 2. Safety features per library

"Default" means the zero value or the library's `DefaultConfig()`. Every claim was read in the
pinned source.

| Feature | etcd-io/raft v3.7.0 | hashicorp/raft v1.8.0 |
|---|---|---|
| Pre-Vote (§9.6) | `Config.PreVote`, **off by default** (`raft.go:228-231`) | **on by default** since 1.7.0 (CHANGELOG l. 7, 15; PR #530 merged 2024-06-06); `PreVoteDisabled` (`config.go:235-236`) |
| CheckQuorum (§6.2) | `Config.CheckQuorum`, **off by default** (`raft.go:224-226`); checked once per election timeout (`raft.go:862-877`, `1281-1293`) | always on: `checkLeaderLease` steps down after `LeaderLeaseTimeout` (`raft.go:1033-1079`); default 500 ms (`config.go:340`) |
| Vote lease (§4.2.3) | with CheckQuorum, votes are ignored while `electionElapsed < electionTimeout` (`inLease`, `raft.go:1103`) | — |
| Linearizable read | `ReadOnlySafe` (ReadIndex, default) or `ReadOnlyLeaseBased`, which "can be affected by clock drift" and requires CheckQuorum (`raft.go:233-244`, `336-337`) | no ReadIndex. `VerifyLeader()` runs a heartbeat round (`api.go:928-931`); combine it with `Barrier()` (`api.go:907`) for apply ordering. Its "lease" is only the CheckQuorum timer, not a read lease (`raft.go:1016-1023`) |
| Membership changes | `ConfChange` (single) and `ConfChangeV2` (single or joint); config applied **on apply, not on append**, unlike §4.1 (see #558) | single-server only: `AddVoter`, `AddNonvoter`, `RemoveServer` (`api.go:1028`, `1012`) |
| Learner / non-voter | learners (`ConfChangeAddLearnerNode`) | `AddNonvoter` |
| Leadership transfer | `MsgTransferLeader` / `TransferLeader` | `LeadershipTransfer[ToServer]` (`api.go:1309`, `1324`) |
| Leader steps down when removed | `StepDownOnRemoval`, off by default (`raft.go:282-287`) | yes (`TestRemoveLeaderForcesElection` in R8 exercises it) |
| Storage | **ours**: `Ready` gives `HardState` + entries; README order is entries, then HardState and snapshot, before sending messages (README l. 116-118). `MustSync` is false for a commit-only HardState change (`rawnode.go:161`, `191-198`; `node.go:112-114`). `AsyncStorageWrites` is optional (`raft.go:153-187`) | `LogStore` + `StableStore`. With raft-boltdb v2: logs are msgpack in bbolt (`bolt_store.go:191-203`); each `Set`/`SetUint64` is its **own** bbolt transaction (`bolt_store.go:260-261`, `293`) |
| Transport | **ours** | TCP and TLS-capable `NetworkTransport` (used by R8) |
| Timeouts | ticks; `ElectionTick > HeartbeatTick` (`raft.go:306`), suggested 10× (`raft.go:134`); randomized election timeout in `[ET, 2·ET−1]` ticks (`raft.go:2049-2055`); no wall-clock floor | `DefaultConfig`: Heartbeat 1000 ms, Election 1000 ms, LeaderLease 500 ms, Commit 50 ms (`config.go:332-340`). `ValidateConfig` floors: 5 ms for each of the three, and lease ≤ heartbeat (`config.go:361-385`) |
| Persisted formats to fuzz | `raftpb` protobuf (`Entry`, `HardState`, `ConfState`, `Snapshot`), plus our own WAL framing | msgpack `raft.Log` in bbolt, `uint64` keys in the stable store, file snapshot `meta.json` + state |

Version of arrival, where verified: Pre-Vote in hashicorp/raft 1.7.0 (2024-06-05). etcd-io/raft
features already exist in v3.6.0, its first stand-alone release (2025-02-05). The etcd-era
versions they first appeared in were **not** opened, so they are not stated here.

## 3. Known issues (trackers read 2026-12-04, #558 re-read 2026-12-05)

The searches covered split-brain, stale, prevote, checkquorum, lease and membership, on
`github.com/etcd-io/raft` and `github.com/hashicorp/raft`.

### hashicorp/raft

| Issue | State | Impact on us |
|---|---|---|
| [#746](https://github.com/hashicorp/raft/issues/746) non-atomic `persistVote` can elect a leader missing committed entries (Antithesis; fix PR #747) | **OPEN** (2026-11-13) | **Reachable in our setup.** `persistVote` writes `LastVoteTerm`, then `LastVoteCand` (`raft.go:2153-2161`). raft-boltdb makes these two separate bbolt commits (R7), so a crash between them leaves a stale candidate for the new term. Leader Completeness is violated |
| [#762](https://github.com/hashicorp/raft/issues/762) candidate counts votes against the voters it had before its pre-vote | **OPEN** (2026-11-30) | two leaders in one term if a configuration changes during a candidacy (transfer plus AddVoter) |
| [#758](https://github.com/hashicorp/raft/issues/758) `TimeoutNowRequest` has no `Term`; `timeoutNow()` lacks term and state guards | **OPEN** | stale transfer triggers an election |
| [#759](https://github.com/hashicorp/raft/issues/759) candidate from a transfer does not step down on same-term AppendEntries (§5.2) | **OPEN** | |
| [#695](https://github.com/hashicorp/raft/issues/695) data divergence from the async heartbeat path | **OPEN** since 2026-07-09; PR #701 closed **unmerged**; PR #753 open | logs can diverge |
| [#726](https://github.com/hashicorp/raft/issues/726) a failed AddVoter log write may leave an unpersisted voter configuration | **OPEN** | |
| [#661](https://github.com/hashicorp/raft/issues/661) non-atomic vote persistence → split-brain | closed, not a bug (maintainer: the vote is not sent before `persistVote` returns) | #746 is a different path, the duplicate-vote shortcut |

### etcd-io/raft

| Issue | State | Impact on us |
|---|---|---|
| [#558](https://github.com/etcd-io/raft/issues/558) a node that loses its commit index on a crash can campaign in a configuration two changes old and win without committed entries (Antithesis) | **OPEN**. Maintainer confirmed 2026-11-18 that it is "a valid bug" for **back-to-back single-server** changes too ({1,2,3} → add 4 → add 5; quorums {2,3} and {1,4,5} do not overlap). Proposed patch: scan unapplied entries up to lastIndex, refuse to campaign with ≥ 2 unapplied conf entries | **Reachable with single-server changes.** Root cause: the configuration takes effect on apply, and `hasUnappliedConfChanges` only scans applied+1..committed, so a lost commit index hides pending changes. The commit index is lost when HardState is not fsynced, and `MustSync` is false for a commit-only HardState change (#300 path below). Mitigation in §6.5 |
| [#300](https://github.com/etcd-io/raft/issues/300) users must sync HardState "as long as its value (including `Commit`) differs" from the previous one | read 2026-12-05 | etcd itself reached `ApplyIndex > CommitIndex` because a commit-only HardState was not synced. This is the storage rule in §6.5 |
| [#551](https://github.com/etcd-io/raft/issues/551) with `AsyncStorageWrites`, `MsgVote` leaves before the candidate's term/vote is durable; fix PR #550 | **OPEN** (2026-10-31) | only with `AsyncStorageWrites=true`. **Avoided**: we keep the synchronous `Ready`/`Advance` loop |
| [#534](https://github.com/etcd-io/raft/issues/534) / [#533](https://github.com/etcd-io/raft/issues/533) stale ReadIndex (leader that removed itself; new single-voter leader) | closed; PRs #536, #535 merged 2026-10-19; backports #542 (release-3.7) and #541 (release-3.6) merged 2026-10-23 | **not in a tag yet**: v3.7.0 is 2026-06-23 and is the latest tag. We must pin a release-3.7 commit after 2026-10-23, or wait for v3.7.1 |
| [#549](https://github.com/etcd-io/raft/issues/549), [#515](https://github.com/etcd-io/raft/issues/515) TLA+ invariants `LeaderCompletenessInv`, `MoreUpToDateCorrectInv` false | OPEN (PRs #563, #567 open) | about the spec's invariants, not a reproduced implementation bug |
| [#456](https://github.com/etcd-io/raft/issues/456) TLA+ model permits split-brain during joint changes | OPEN | joint changes: refused by the operator |
| [#392](https://github.com/etcd-io/raft/issues/392) read-only index stale with retries/duplicates | closed | |

The first draft of this document said #558 needs joint changes and is avoided by single-server
changes. That was wrong: the maintainer's 2026-11-18 comment confirms the single-server case.

### Systems built on them (R3, R4)

- etcd 3.4.3 KV operations were strict serializable under partitions, pauses, crashes, clock skew
  and membership changes.
- etcd locks and leases were **not** mutual exclusion: about 18% of acknowledged updates were
  lost with 2 s TTLs.
- The fix is a fencing token, checked by the resource being protected. Today's `EtcdDCS`
  election (`dcs.go:66-69`) is exactly such a lease.
- In 2014, etcd and Consul "consistent" reads were served locally by deposed leaders.

## 4. raftkit test inventory (go-raftkit/raftkit `aeacf4e`, hashicorp/raft v1.8.0)

| Proven by a test | Test |
|---|---|
| 3-node replication over TCP and TLS, in-memory and durable | `TestThreeNodeReplication{TCP,TCPDurable,TLS,TLSDurable}` (`node/cluster_test.go:163-166`) |
| restart from durable bbolt stores | `TestDurableRestart` (`:170`) |
| live join, InstallSnapshot catch-up | `TestLiveJoinConverges`, `TestJoinCatchesUpViaInstallSnapshot` (`node/membership_test.go:176`, `229`) |
| remove a server; removing the leader forces an election | `TestRemoveServerLeavesConfiguration`, `TestRemoveLeaderForcesElection` (`:293`, `:327`) |
| exclusive data dir, validation, logging, metrics | `cluster_test.go:197-275`, `node_test.go`, `observability_test.go` |

| **Not proven** (no test exists) |
|---|
| a partitioned minority (one site isolated) |
| isolation of the leader's site; old leader steps down within `LeaderLeaseTimeout` |
| asymmetric (one-way) partition |
| crash between storage writes (torn vote: hashicorp#746) |
| linearizable read (`VerifyLeader` + `Barrier`) against a deposed leader |
| any fuzz target (log, stable store, snapshot decoding) |
| any history checker (linearizability / no lost acknowledged write) |
| election-timeout floor |

raftkit is a sound transport and storage scaffold, but it does not yet carry any of the
partition evidence this design needs.

## 5. Election timeout at ~1 ms inter-site RTT

The bound is `broadcastTime ≪ electionTimeout` (§3.9). Broadcast time is **RTT plus the fsync
of the vote or the entries**, not RTT alone. At 1 ms RTT, fsync dominates, and that cost has
not been measured on the target disks.

Rules:

1. Measure p99 broadcast time (append + fsync + RTT) on the real three sites.
   `electionTimeout ≥ max(10 × p99, 150 ms)`. The 150 ms floor is the R1/R2 recommendation,
   and failover speed is not the bottleneck under RPO 0.
2. Start with a 10 ms tick, `HeartbeatTick=5`, `ElectionTick=50` (heartbeat 50 ms, election
   timeout ET = 500 ms).
3. The operator refuses a configuration below the floor at start-up. etcd-io/raft has no floor
   of its own.
4. Timing affects liveness only (§6.3 shows why). Every test in §8 must also pass with a 5 ms
   timeout and injected pauses. A safety failure at short timeouts is a bug, not a tuning issue.

## 6. Verdict and safety argument

**Use etcd-io/raft (v3.7.x, pinned to a release-3.7 commit after 2026-10-23 until v3.7.1 is
tagged), with a narrow configuration and the storage rule of §6.5. Do not adopt hashicorp/raft
v1.8.0 as is.**

Reasons:

1. hashicorp/raft has **six open safety reports** (#746, #762, #758, #759, #695, #726; the
   oldest, #695, opened 2026-07-09). At least #746 is reachable with the default raft-boltdb
   store, which raftkit uses. A crash between two bbolt commits is an ordinary power loss.
   Fixing it means carrying a fork of the core election code.
2. Of the open etcd-io/raft reports, #551 and #456 need features we turn off (`AsyncStorageWrites`,
   joint `ConfChangeV2`). #558 is reachable with single-server changes, but only when a commit
   index is lost on a crash or when two configuration changes are unapplied at once; §6.5
   removes both conditions. Its stale-ReadIndex bugs are fixed on release-3.7.
3. etcd-io/raft keeps safety and I/O apart (`Ready`), so torn writes, reordering and partitions
   can be replayed deterministically (`rafttest.InteractionEnv`, data-driven tests). That is the
   harness the test plan needs.
4. The persisted format (`raftpb` protobuf plus our WAL framing) is ours to define atomically and
   to fuzz.

Mandatory configuration:

- `PreVote=true`, `CheckQuorum=true`, `ReadOnlyOption=ReadOnlySafe` (never lease-based: §6.2),
  `StepDownOnRemoval=true`, `AsyncStorageWrites=false`.
- Membership: single-server `ConfChange` only, no automatic removal, and **at most one voter per
  site at every step** (§7). That rule wins over the thesis's add-before-remove (§4.4): with three
  sites, a fourth voter would put two voters on one site. Add-before-remove is applied to
  **learners** only (§4.2.1). The exact sequences are in §7.5. The next change is proposed only
  under S3 (§6.5).
- Fencing: Raft mode refuses to start with `NoopFencer` (`internal/fencing/fencing.go:92-110`),
  because all of §6.1 rests on F4.
- PostgreSQL: Raft mode refuses to start unless `SHOW data_checksums` or `SHOW wal_log_hints`
  returns `on` on the local node. F5 needs pg_rewind, which requires one of the two (R13).
  Neither is set on `main` today.
- Storage: §6.5.
- Operator protocol: §6.1–6.4.

### 6.1 Fencing: who checks the token, and where

The first draft said the (term, index) token is "written into PostgreSQL's replication
configuration". PostgreSQL never reads it, so that was not enforcement. The enforcement points
are these, in order:

| # | Where | What is checked | Refuses |
|---|---|---|---|
| F1 | Raft | an entry commits only with a majority in the proposer's term | a deposed leader's proposals: they never commit |
| F2 | replicated state machine (operator code, at apply) | every operator command carries the token `(term, index)` of the leader-key entry it relies on and the revision it read; apply rejects a mismatch | a stale holder's CAS on the sync-set key, the leader key or the restart record (F5), even if it reaches a current leader |
| F3 | operator, before **each** side effect | a fresh ReadIndex (§6.4 steps 1–4), then the applied state must still name this operator with the same token | a stale operator acting on a decision taken before a pause |
| F4 | VM layer (`internal/fencing/fencing.go:35-57`, `76-99`) | `StopVM`, then `WaitStopped`; a confirmation timeout returns `ErrFenceConfirmation` (`fencing.go:17`, `86`) and the promotion is abandoned | the old primary and every live peer keep running while a new primary is promoted |
| F5 | operator (ack gate, in this repo) + image entrypoint (start directive, prerequisite P1) | a fenced VM is restarted only after its own site's operator has committed `Ack(node, token)` under the current leader key; the restart carries a start directive with an epoch above every epoch that VM consumed; PostgreSQL does not start, in any mode, until pg_rewind (or a re-clone) against the current primary has succeeded | a fenced old primary coming back as primary; a paused stale operator promoting a restarted standby; WAL past the fork point reaching readers |

What PostgreSQL itself guarantees, and what it does not:

- Under synchronous replication, "the application will not receive explicit acknowledgment of
  the successful commit of a transaction until the WAL data is known to be safely received by
  all the synchronous standbys" (R9, §26.2.8.4). A stale primary that is cut off from its sync
  standby cannot acknowledge a commit. This is what keeps RPO 0 while F4 is still in progress.
- But "if primary restarts while commits are waiting for acknowledgment, those waiting
  transactions will be marked fully committed once the primary database recovers" (R9,
  §26.2.8.4). A fenced old primary that restarts as a primary would expose commits that the new
  primary does not have. F5 exists for this case.

F3 does not close the window between its ReadIndex and the side effect: a ReadIndex proves
leadership only "at the moment it sent the heartbeats" (§6.4 step 3). `pg_promote` takes no
token, and the operator runs alongside its VM, not inside it (`README.md:5-6`), so fencing a VM
does not stop its operator. The schedule both reviews of `cbad039` give:

1. operator A commits the leader-key CAS (key state `pending`, §6.4) and pauses before
   `pg_promote`;
2. A stops renewing, so the key expires (§6.2); B fences A's VM, promotes, takes the key;
3. A's VM is restarted as a standby;
4. A resumes and calls `pg_promote` on it.

Two rules close it, and neither depends on a timeout:

- **Ack gate (F5, enforced in this repository).** After a fence, the fenced node's VM is
  restarted only after **its own site's operator** has committed `Ack(node, token)` carrying the
  token of the leader-key entry that is current at apply time (F2 rejects an `Ack` with an older
  token). The operator proposes `Ack` only from its reconcile loop, at the start of a pass, after
  it has re-read the applied state through ReadIndex. Reconcile passes are serial (one goroutine
  runs them), so a committed `Ack` proves that the pass which held the stale decision has
  returned: step 4 can no longer happen. One operator per node is enforced by an exclusive
  `flock` on the Raft data directory, so a paused process and its replacement cannot both run.
  The current key holder issues the restart (`StartVM`) only after reading the `Ack` through
  ReadIndex. If the site's operator never comes back, its VM stays stopped: availability, not
  safety.
- **Start directive (F5, prerequisite P1 below).** PostgreSQL in a restarted VM starts only from
  a directive whose epoch is above every epoch that VM consumed before. An out-of-band start
  (X10: a human, a host reboot, weft's own restart logic) finds no new directive and does not
  start PostgreSQL. The same directive runs pg_rewind first (F5 in the table, R13).

Once both hold, the ordering argument of the first revision is true again: a stale operator that
wakes up can at worst stop VMs. It cannot promote a VM that the current holder stopped, because
that VM is restarted only after the stale pass has ended. If two operators race through the
promotion path, each stops the other's VM and neither promotes: availability is lost, safety is
kept.

Side effects taken before the CAS (rev-a non-blocking 1): fences, and the
`synchronous_standby_names` change on the candidate's own node, are **idempotent and not undone**.
Stopping a stopped VM is a no-op. A standby ignores `synchronous_standby_names` until it is
promoted, and the next attempt, by this node or another, recomputes the list from the sync key.

**Prerequisite P1 (cross-repo: the openweft postgres-ha image, not weft-proto).** weft-proto
already has the channel: per-VM properties with `guest_readable=true` are exposed to the in-guest
weft-vm-agent (`weft.proto:2465-2499`, `SetVMProperty` at `weft.proto:1569`). No weft-proto or
weft-agent change is needed. The image's entrypoint must implement this contract, which this
repository cannot enforce:

```text
property key   : ha.pg/start            (guest_readable = true)
property value : {"epoch": <uint64>, "mode": "standby" | "bootstrap-primary",
                  "source": "<libpq conninfo of the current primary>"}
epoch          : the Raft index of the leader-key entry that authorised the start (monotonic)
local file     : $PGDATA/../ha-start-epoch   (last consumed epoch, fsynced)

entrypoint, before PostgreSQL starts in ANY mode:
  1. read ha.pg/start; unreadable, missing, or epoch <= local file  -> do not start PostgreSQL,
     log, exit non-zero (fail closed)
  2. mode "standby" with an existing data directory:
       pg_rewind --target-pgdata=$PGDATA --source-server=<source> --write-recovery-conf
       (pg_rewind runs single-user crash recovery itself on an unclean target; R13)
       on failure: discard $PGDATA, pg_basebackup -R from <source>
  3. write epoch to the local file, fsync it and its directory
  4. start PostgreSQL (standby.signal is present from -R)
```

The operator writes the directive with `SetVMProperty` before every `StartVM` it issues, and the
directive's epoch is the token index under which the `Ack` gate was satisfied. Until P1 lands,
the ack gate still closes the paused-operator schedule, but X10 (out-of-band start) and the
rewind are not enforced, and replacing etcd is **blocked** (§8.3, scenario 11).

A token on `StopVMRequest` / `StartVMRequest` (`weft.proto:290`, `271`) checked by weft-agent was
considered. It is not needed for safety once P1 and the ack gate hold, so it is not a
prerequisite. It would remain useful as defence in depth against a buggy operator.

### 6.2 Leases and expiry

There are **no wall-clock leases in the replicated state machine**, and no lease reads.

- Reads that gate a decision use ReadIndex (`ReadOnlySafe`), which is safe in an asynchronous
  model (§6.4). `ReadOnlyLeaseBased` is forbidden: it relies on the clock-drift bound of §6.4.1,
  which pauses, VM migration and clock slewing break (`raft.go:233-244` says the same).
- The Raft leader and the PostgreSQL leader-key holder are **different roles**. The leader key is
  a record in the state machine, written by a committed CAS that carries a token (F2). The
  PostgreSQL primary can sit on a site that is not the Raft leader's.
- Liveness of members (today's etcd session TTL, default 20 s since `fcd1c47`, `dcs.go:134`;
  members are announced with that lease, `dcs.go:310`) becomes a count of **leader ticks**: each
  operator proposes a heartbeat entry every reconcile period; the Raft leader proposes an expiry
  entry for a member it has not seen for `TTLTicks` of its own ticks. On every leader change, the
  new leader restarts every member's counter at the full TTL. A member therefore never expires
  early because of a leader change, which matches etcd's behaviour on lease renewal after an
  election. The heartbeat entry also carries the operator's **applied index** (S3, §6.5).
- An expiry only removes a member from the observed set. It never changes the sync set by
  itself: that goes through the existing pending/CAS protocol, so an early expiry costs
  availability, not RPO.

**Leader-key lifecycle.** On `main` the leader key is bound to the etcd lease (`dcs.go:114-121`,
`Campaign` at 199-211), and its expiry is what sends standbys into `stepNoLeader`
(`reconcile.go:138-145`). Under Raft:

- The record is `{holder, token, state: pending | active, syncToken, timeline}`. `token` is the
  Raft index of the CAS entry that created it; `syncToken` is the sync-set key token the CAS was
  conditioned on (F2).
- The holder renews it by its heartbeat entry, which carries the key's token. Apply records the
  renewal only if the token still matches.
- The Raft leader keeps, in its own ticks, a counter since the last applied renewal. When the
  counter reaches `TTLTicks` it proposes `ExpireLeaderKey(token)`. Apply deletes the key only if
  its token still equals `token`, so a renewal that commits first wins.
- Counters restart at the full TTL on every Raft leader change and on every applied renewal. A
  new Raft leader therefore never expires a key earlier than the old one would have.
- Only two entries delete the key: `Resign(token)` from the holder, and `ExpireLeaderKey(token)`
  from the Raft leader. Both are token-checked at apply.
- Holder operator and its VM dead together: the key expires; a standby enters `stepNoLeader`,
  fences the old VM (the hypervisor confirms the stop, F4) and promotes. If the old primary's host
  or whole site is unreachable, `WaitStopped` cannot confirm and **no failover happens**; that is
  the v0.6.0 behaviour and stays (rev-a non-blocking 4; §8.3 scenario 2b).

Timing relation, restated in ticks. `ValidateTiming` (`internal/config/timing.go:20-35`) requires
`TTL > 3 × reconcile interval` (line 31), so that a standby announces its position before the
leader key disappears (comment at 12-19). Under Raft an announcement counts only once committed,
which takes up to one election timeout ET when a leader change intervenes. Phase 2 therefore
requires

```text
TTLTicks × tick × (1 − ρ)  >  3 × (reconcile interval + ET)
```

where ρ is the maximum relative rate error of a leader's tick clock (0.1 assumed). A clock
**step** has no effect, because ticks count elapsed intervals of a monotonic clock. Safety never
uses this relation: the promotion gate is `freshAfterFence` (§6.4 step 3), which waits for
announcements that commit after the fence, whatever the TTL. Violating the relation can only
expire a live member or key early, or keep a dead one late.

### 6.3 CheckQuorum step-down lag, and how it binds fence and promotion timing

From the source:

- The leader checks quorum activity once per election timeout ET, then clears the activity
  flags (`raft.go:862-877`, `1281-1293`). A follower that answered just after a check is still
  "active" at the next check. After the leader's site is isolated, the leader therefore steps
  down at most **just under 2 × ET** later (plus one tick).
- A follower times out after a randomized `[ET, 2·ET − 1]` ticks (`raft.go:2049-2055`), and,
  with CheckQuorum, ignores votes while it heard from a leader less than ET ago
  (`raft.go:1103`). The majority can elect a new leader as early as **ET plus one Pre-Vote and
  one Vote round** after the last heartbeat it received.

So the old and the new leader can **both believe they lead for up to about ET** (2·ET − ET),
which is 500 ms with the §5 settings. During that window:

- the old leader cannot commit (F1): its quorum is gone;
- the old leader cannot complete a ReadIndex: its heartbeat round needs answers from a majority.
  Under a partition no answer arrives, so the ReadIndex never completes and the old leader steps
  down at its next CheckQuorum. If a majority member can still reach it after a new term began,
  that member answers with the higher term, and the old leader steps down at once;
- the operator on the old leader's site acts only through F2/F3, so it takes no decision.

That is why the overlap is a liveness question only. **Binding to the fence and promotion
timing:** promotion is gated on F1–F4, never on a timeout. In particular, the fence-confirmation
timeout does **not** have to exceed 2 × ET for safety, and no step of the promotion path waits a
fixed delay "for the old leader to step down". The fence-confirmation timeout only has to be long
enough for `WaitStopped` to succeed on a healthy hypervisor; if it is too short, the promotion is
abandoned and retried (liveness). Test 2 in §8 asserts that during the measured overlap the old
leader completes no ReadIndex and commits no proposal.

### 6.4 The promotion path: v0.6.0 on `main`, and what changes under Raft

This is the code as of v0.6.0 (PR #18), `internal/reconcile/reconcile.go`:

1. `stepNoLeader` (419-513) calls `mayPromote` (533-555): the fence set is every live peer plus
   the sync key's `Leader`.
2. It fences the **old primary first and alone** (437).
3. `freshAfterFence` (445; defined 648-693) waits, for at most 3 reconcile periods, until every
   sync member's announcement has bumped its revision **twice** past the post-fence base, then
   re-reads its own FlushLSN and timeline. Observe announces the timeline with the LSN
   (171-176); `reconcileSyncSet` refuses to write the key with timeline 0 (250-254).
4. `keyedGate` is re-run on that fresh snapshot (450). It compares (timeline, LSN) with `ahead`
   (623-632); timeline 0 or LSN 0 refuses; a timeline different from the key's refuses
   (579-612).
5. It fences every other live peer (457-465), then re-reads the sync key and aborts if its
   revision or presence changed (468-476).
6. It sets `synchronous_standby_names` to the inherited members minus itself (485), checks
   `EnsureSyncCommit` / `SyncCommitInForce` (492-504), then calls `Promote` (505) and `Campaign`
   (512).

Under Raft the same steps run, with these changes:

- every read in steps 1, 3, 4 and 5 is a ReadIndex read of the applied state (F3); the
  "revision" of a key is the Raft index of the entry that last wrote it, which is carried in the
  snapshot (§7.4), so the double-bump rule of step 3 keeps its meaning;
- **`Campaign` moves before `Promote`**: the leader-key CAS (with the token of the sync-set key it
  read, F2) creates the key in state `pending` and must be committed and re-read through ReadIndex
  before `pg_promote`. In v0.6.0 a crash between 505 and 512 leaves a promoted primary with no
  key; under Raft the key names the promoter first;
- every side effect (each `Fence`, the `synchronous_standby_names` change, `Promote`) is
  preceded by F3.

**The dispatcher gains a fourth branch.** On `main`, when the key names this node and PostgreSQL
is in recovery, `stepAsLeader` resigns at once (`reconcile.go:196-198`); when the role is unknown
it runs `reconcileSyncSet`, which rewrites the sync key to `Leader: self` with the current, still
old timeline (256-267). Both are wrong for a holder whose promotion has not finished. Under Raft:

- `stepPromotePending` runs when the key names this node and its state is `pending`:
  - PostgreSQL primary (`pg_is_in_recovery()` false) on a timeline above the key's `timeline`:
    commit `Activate(token)`, which sets the state to `active`;
  - PostgreSQL replica: run F3, then retry `pg_promote`;
  - role unknown: wait for the next pass;
  - the branch is bounded by `D_pending` ticks of the holder's own clock or N promote attempts,
    whichever comes first. On reaching the bound, the holder fences its **own** VM (`StopVM` +
    `WaitStopped`) and then commits `Resign(token)`. A holder that cannot confirm its own stop does
    not resign; the key then expires (§6.2) and the next promoter fences that VM like any other.
- The holder renews the key while it is `pending`, so a slow promotion does not expire it.
- The resign at 196-198 and `reconcileSyncSet` run only when the key is `active`, and `Activate`
  is committed only after `pg_is_in_recovery()` returned false. `reconcileSyncSet` therefore never
  writes the old timeline under the new holder.
- `stepNoLeader` treats a `pending` key held by another node as a held key: no promotion starts
  until it expires or is resigned.

`pg_promote` with `wait` true "waits until promotion is completed or wait_seconds seconds have
passed" and returns false otherwise (R10, Table 9.97); `Promote` waits 60 s (`postgres.go:330`).
A false or timed-out promote is treated as "maybe promoted": the key stays `pending`, and the
next pass of `stepPromotePending` reads the role again. It never resigns while the VM may be
running as primary.

Failpoints added to §8.2 for this branch: crash after the CAS before `pg_promote`; `pg_promote`
timeout; crash after a successful promote before `Activate`; and a pause longer than the TTL at
each of these points.

### 6.5 Storage durability (etcd-io/raft #558, #300)

The README order (entries, then HardState and snapshot, then messages; README l. 116-118) is
necessary but not enough, because a `Ready` whose only change is the commit index has
`MustSync == false` (`rawnode.go:191-198`). The #558 path through that gap:

1. commit = 3 arrives in a heartbeat-only `Ready` (`MustSync=false`); the HardState is written
   but not fsynced;
2. entry 4 arrives; HardState is unchanged, so this `Ready` carries none; entries 3–4 are
   fsynced;
3. a crash leaves commit = 2 on disk next to entries 3 and 4. The configuration changes in 3 and
   4 are then "unapplied but uncommitted" as far as `hasUnappliedConfChanges` can see.

Rules:

- S1. **Every non-empty `Ready.HardState` is fsynced, whatever `MustSync` says**, in the same
  checksummed WAL record as that `Ready`'s entries, before any message of that `Ready` is sent.
  This is #300's "sync the HardState ... as long as its value (including Commit) differs".
- S2. Carry the upstream #558 patch (refuse to campaign with ≥ 2 unapplied configuration entries
  up to lastIndex, or when the first is at or below commit) until it is in a release-3.7 tag.
- S3. The operator proposes the next `ConfChange` only after the previous one is applied by the
  Raft leader, by every **live** voter, and by at least a majority of the new configuration.
  `Progress.Match` is the replicated index, not the applied one, so each operator reports its
  applied index in its heartbeat entry (§6.2); a voter is live if the Raft leader marks it
  `RecentActive` at the last CheckQuorum (`raft.go:1281-1293`). A dead voter does not block the change that removes it (§7.5). A lagging voter
  that comes back with two unapplied changes is covered by S2.
- S4. Regression tests: two back-to-back single-server changes with a crash, both under the
  torn-record schedule and under the commit-only schedule above (§8, test 4).

## 7. Failure modes

Invariant across all of them: **at most one voter per site, at every step**. A site never holds
two voters, so losing a site never loses two votes.

### 7.1 Raft data directory lost

A node that restarts with an empty directory under its old ID has forgotten its vote and could
vote twice in one term, which allows two leaders in that term. Rules:

- The data directory holds an identity file (random ID written at initialisation, fsynced). The
  Raft node ID is that ID. The operator refuses to start as a voter if the directory is missing,
  empty, or its identity does not match the membership.
- Recovery is by membership only: the majority removes the old ID (single-server change), then
  adds the site back as a **learner** with a new ID, and promotes it once caught up (§4.2.1,
  §4.4). Never automatically.
- **Restoring a data directory from any copy** (backup, VM snapshot, VM image restore) is
  forbidden and handled as above, with a new ID. A restored directory has the right identity but
  a rolled-back HardState and log: the node could vote twice in a term, or let a majority elect a
  leader without an entry it helped commit, which can drop a sync-set "grow" and break RPO 0.
  Because restores are routine on weft, the rule has detectors and a vote gate:
  - *Vote gate.* After every start, a node neither campaigns nor grants a vote until (i) it has
    caught up from a current leader and its `Boot(id, c+1)` entry has committed, where `c` is a
    boot counter kept in the data directory; or (ii) every other voter of its configuration has
    answered a term probe, and it has persisted `HardState{Term: max+1, Vote: 0}` before starting
    the RawNode. A term above every term any voter has seen cannot hold a vote it already cast.
    Liveness cost: with no leader and another voter unreachable, the node waits; an operator may
    unlock it by hand.
  - *Counter detector.* Apply rejects a `Boot(id, c)` with `c` at or below the last committed
    counter for `id`, raises an alarm and keeps the node non-voting: the directory is older than
    a boot the cluster has seen.
  - *Match detector.* A leader that receives `MsgAppResp` with a reject whose hint is below that
    follower's `Progress.Match` raises an alarm and commits `Suspect(id)`; every node's transport
    then drops vote traffic from suspect peers until the §7.1 re-add.
  - Residual: a copy taken during the current incarnation (after the last `Boot`) and restored
    before the leader sees a regression is caught by neither counter nor match if the node never
    talked to the leader in between. That case is listed out of scope in §8.1 and stays forbidden
    by procedure.
- Losing two directories out of three loses quorum. That is a manual disaster recovery: start a
  one-voter cluster from the site whose PostgreSQL is most advanced on (timeline, LSN), the same
  order `keyedGate` uses. It is never an automatic path.

### 7.2 Raft data corrupted

Every WAL record and snapshot carries a checksum. Only a **short or zero-filled tail** (the last
record ends before its declared length, or the bytes after the last good record are all zero) is
truncated at start-up: it was never fsynced, so no message that depends on it was sent (S1). A
complete last record with a bad checksum may be bit rot of a record that was fsynced and whose
vote was sent, so it is not truncated. Any checksum failure other than a short or zero tail
refuses start-up and is handled as §7.1. The decoders are fuzzed (§8, test 8).

### 7.3 Full disk, fsync failure

- An fsync error is fatal: the node stops and does not retry the fsync on the same file. After a
  failed fsync the state of the written pages is unknown, so continuing could acknowledge data
  that is not durable.
- On the next start after an fsync error (recorded in a marker file written before stopping),
  the WAL read back may come from the page cache rather than the disk. The node copies the tail
  written since the last successful fsync into a **new segment**, fsyncs it and its directory,
  and only then trusts it; the old segment is discarded.
- `ENOSPC` on a WAL append also stops the node. To the cluster that is a crash: the other two
  voters keep quorum. WAL segments are preallocated, and the operator exposes a free-space metric
  with an alarm threshold.
- A Raft node that stops does not touch PostgreSQL. A stopped operator cannot take decisions; the
  others can fence its site.

### 7.4 Snapshot and compaction

- The snapshot carries the whole operator state machine: leader key with its token, sync-set
  key with its revision, the member set, the restart records of F5. Expiry counters are not
  carried: the next leader restarts them at full TTL (§6.2).
- Written to a temporary file, fsynced, renamed, directory fsynced; then a snapshot marker record
  `{index, term}` is appended to the WAL and fsynced; the WAL is compacted only after that.
  Recovery uses the newest snapshot file that has a matching marker in the WAL, and ignores (then
  deletes) a snapshot file without one, so a crash between the rename and the marker is recovered
  deterministically. (etcd's server WAL has a snapshot record too, but its source was not read for
  this document, so no equivalence is claimed.) A follower installs a received snapshot the same way, so a crash during install
  leaves either the old or the new state.
- The snapshot decoder is bounded in size and fuzzed (§8, test 8).

### 7.5 Membership change during failover

- **One voter per site wins over add-before-remove.** Thesis §4.4 add-before-remove is applied to
  learners only; a voter is never added while another voter of the same site is still a voter.
  - Dead voter: remove it, add the replacement as a learner, promote it once caught up. Between
    the removal and the promotion the cluster has 2 voters, so losing one more site stops
    failover until the promotion. This is stated in the runbook and alarmed.
  - Live replacement on the same site: add a learner, let it catch up, remove the old voter, then
    promote the learner. The 2-voter window is one ConfChange long.
- The operator refuses to propose a `ConfChange` while a failover is in progress (no leader key,
  a `pending` leader key, or a non-empty `pending` in the sync-set key), and refuses to start a
  failover step while a `ConfChange` is not applied in the sense of S3.
- Removing the old primary's site is allowed only after the failover has completed and the new
  primary's sync set no longer names it.
- Leadership transfer during a failover is not used.

## 8. Test plan (gate for replacing etcd)

### 8.1 What is recorded, and the checkers

Every run uses 3 voters with the real operator and **real PostgreSQL** (the model-only runs of the
first draft are kept as a fast tier, not as the gate). All observations are timestamped on **one
observer process's monotonic clock**, so X7 skew on a node cannot hide an overlap:

- the observer polls every node about every 50 ms: `pg_is_in_recovery()`, and the timeline from
  `pg_walfile_name(pg_current_wal_lsn())` (or the replay LSN on a standby), recording the send and
  receive time of each poll;
- one client per node writes unique values **directly to that node** and reads from it, whatever
  the node's believed role, and records per operation invoke time, completion time, outcome (ok,
  fail, unknown), and, inside each write transaction, `L_before = pg_current_wal_insert_lsn()`,
  then `L_after` after commit and the timeline;
- the harness records each fence, each `StartVM`, each start directive, each promotion, and every
  applied Raft entry on every node.

The run fails if any of these checkers fails:

- **C1, role overlap:** for each node X, `Prim(X)` is the interval from the receive time of the
  first poll that answered "primary" to the send time of the last poll that answered "primary"
  in the same run of the PostgreSQL process. This under-approximates the real interval, which is
  sound because PostgreSQL cannot leave primary without a restart. Any intersection of `Prim(X)`
  and `Prim(Y)` for X ≠ Y is red. This catches a second primary that acknowledges nothing.
- **C1b, timeline:** for every write acknowledged ok, its timeline must be on the final primary's
  timeline history (R14), and `L_before` must be below the fork point of that timeline in the
  final history file; otherwise red. A write whose bracket straddles the fork point is left to
  C2.
- **C2, no lost acknowledged commit:** every write acknowledged ok is present on the final primary
  after healing (the set workload of the Jepsen analyses, R3).
- **C3, linearizable coordination state,** checked by Porcupine (R15) with
  `CheckOperationsTimeout`; a result of `Unknown` (timed out) fails the gate like `Illegal`.
  - Model: one partition (`Partition` nil), because F2 makes the sync-key CAS depend on the
    leader-key token, so the two keys are not independent. State: `{value, token}` per key.
    `Step` applies F2's check: a CAS is legal only if its expected token equals the current one;
    renewals, `Activate`, `Resign`, `Ack`, `ExpireLeaderKey` are token-checked the same way.
  - Operations are recorded from propose (`Call`) to apply observed by the proposer (`Return`).
  - Outcome unknown (proposer crashed or timed out): `Return` is the end of the history, and the
    model is a `NondeterministicModel` whose `Step` returns both successor states, "applied" and
    "not applied", turned into a `Model` with `ToModel()`.
- **C4, fencing order:** for every promotion, every other PostgreSQL VM had a confirmed stop
  before `pg_promote`, and the leader-key CAS was committed before it (§6.4). For every restart
  of a fenced VM: the site's `Ack` under the current key committed before `StartVM`, and the
  directive's epoch was above every epoch that VM consumed (§6.1).
- **C5, no divergent read:** no read on a node restarted after a fence returns a row absent from
  the final primary.
- **C6, Raft log:** over the recorded applied entries of every node, Log Matching holds and no
  committed entry is lost or reordered.

**Negative controls.** Each mutation below must turn the named checker red; a mutation that
survives is a gate failure, as is a checker that never goes red:

| # | Mutation | Must fail |
|---|---|---|
| M1 | `NoopFencer` (`fencing.go:92-110`) | C1, C4 |
| M2 | `freshAfterFence` removed | C2 |
| M3 | `Campaign` and `Promote` back in v0.6.0 order, crash failpoint between them | C4, C1 |
| M4 | S1 disabled (commit-only `Ready` not fsynced) | C6, C2 |
| M5 | F5 ack gate removed, pause > TTL (X4) | C1 |
| M6 | pg_rewind skipped in the start directive, with X10 | C5 |
| M7 | vote gate of §7.1 removed, with a data-dir restore (X9) | C6 |

**Protocol model.** A TLA+ specification, checked by TLC (R16), covers §6.1–§6.4 with Raft
abstracted as a linearizable log:

- variables: per node `pgRole`, `timeline`, `flushedLSN`, `vmState`, consumed epoch; per operator
  `pc` and its local snapshot of the applied state; the shared `leaderKey` (holder, token,
  state), `syncKey` with its ack set, the directives;
- actions: fence, confirm stop, fresh re-check, gate, CAS, promote, `Activate`, renew, expiry,
  `Ack`, F5 restart with rewind, out-of-band start, pause/resume (unbounded), operator crash;
- bounds: 3 nodes, at most 3 failovers and 3 key tokens, LSN at most a small N;
- invariants: C1 (at most one node with `pgRole = primary` and `vmState = running`) and no lost
  acknowledged commit;
- the TLA+ counterparts of M1, M3, M5 and M6 must each yield a TLC counterexample.

**Out of scope of the model** (so a green TLC run says nothing about them): etcd-io/raft #558,
vote loss and data-directory rollback (§7.1), and every Raft internal. These are covered by the
runs (C6, scenarios 4, 10, 13), not by TLC. The residual restore case of §7.1 is out of scope of
both.

### 8.2 Faults, each named

| ID | Fault | Injection |
|---|---|---|
| X1 | symmetric partition: one site, then the leader's site | packet filter on the inter-site links |
| X2 | asymmetric partition, every rotation of the three sites | one-way drop |
| X3 | flapping partition | X1 toggled at random intervals around ET |
| X4 | operator paused (SIGSTOP) for 0.5, 1, 2, 4 × ET and 1.5, 3 × TTL, then resumed; the TTL pauses also combined with an in-band restart of the paused node's VM | signal |
| X5 | operator killed at each WAL boundary: before write, after write before fsync, after fsync before send | failpoints in our WAL code |
| X6 | PostgreSQL VM crash, PostgreSQL killed | VM stop / signal |
| X7 | clock step ±10 s and rate skew ±10 % on one node | clock control on the test VM |
| X8 | Raft disk full; fsync latency; fsync error | small dedicated filesystem; delay and error device mapper targets |
| X9 | Raft data directory deleted, restored from an older copy, or a mid-WAL bit flip, while stopped | file operations |
| X10 | fenced VM restarted out of band | direct VM start, bypassing the operator |
| X11 | `StopVM` error or `WaitStopped` timeout | fake `VMStopper` |
| X12 | packet delay and loss | network emulation |

Each fault is also injected at every step of the promotion path (failpoints between steps 1–6 of
§6.4, and the four `stepPromotePending` failpoints listed there), not only at random times.

### 8.3 Scenarios

1. **One site isolated** (X1, minority): no election succeeds on the minority (Pre-Vote). The
   majority keeps committing. After healing, the minority rejoins without bumping the term.
2. **Leader's site isolated** (X1): the old leader steps down within 2 × ET plus one tick,
   counted in the **old leader's own ticks**; a wall-clock bound is asserted only in runs without
   X4 or X7. The harness measures the overlap of §6.3 and asserts that during it the old leader
   completes no ReadIndex and commits no proposal, and its operator performs no side effect.
   - 2b. **Primary's whole site isolated**: `WaitStopped` cannot confirm, so the expected outcome
     is **no promotion**; the harness expects it, and a promotion here is red.
3. **Asymmetric partition** (X2): no two leaders can both serve ReadIndex or promotions.
   Liveness may degrade, safety may not.
4. **Crash between storage writes** (X5): every WAL boundary, including the hashicorp#746
   schedule and both #558 schedules of §6.5 (torn record; commit-only `Ready`), with two
   back-to-back single-server changes.
5. **Leadership transfer under partition** (X1 + transfer; hashicorp#758/#759 shape).
6. **Membership** (§7.5): add a learner, promote it, remove a voter, remove the leader, each under
   X1/X2; a joint change and a second change while one is unapplied are refused (the test
   asserts the refusal).
7. **Pauses and clocks** (X4, X7): after resuming, the operator's first side effect is preceded
   by a successful F3; a paused stale operator that resumes during a failover causes no second
   primary (C1, C4).
8. **Fuzz**: one target per decoder: WAL record framing and checksum, `raftpb.Entry`,
   `HardState`, `ConfState`, snapshot metadata and body, and the operator's command payloads.
   The corpus is committed, and runs are bounded under `GOMEMLIMIT`. Truncated, bit-flipped and
   oversized records must be **refused**, never half-applied.
9. **Election-timeout floor**: a configuration below `max(10 × measured p99 broadcast, 150 ms)`
   is refused at start-up (the test asserts the refusal). Scenarios 1–3 also pass at 5 ms with
   injected delays (X12).
10. **Disk and data-dir faults** (X8, X9): fsync error and ENOSPC stop the node; a missing or
    mismatched data directory refuses to start as a voter; recovery through learner re-add.
11. **Fence faults** (X10, X11): an unconfirmed fence abandons the promotion; an out-of-band
    restart of a fenced old primary does not start PostgreSQL (no fresh directive), and an
    in-band restart runs pg_rewind before PostgreSQL starts (C1, C4, C5). This scenario stays in
    the gate: until prerequisite P1 (§6.1) is in the image, it fails and **replacing etcd is
    blocked**.
12. **Raft leader change with a dead primary**: kill the primary's operator and VM, and move the
    Raft leadership (X1 on the Raft leader's site) before the leader key expires. The key expires
    no earlier than a full TTL after the new Raft leader took over (§6.2), then exactly one
    standby promotes.
13. **Restore an older copy** of a voter's data directory (X9): the node does not vote until the
    vote gate of §7.1 opens; the counter or match detector alarms; no two leaders in a term (C6)
    and no lost acknowledged commit (C2).
14. **Promotion pending** (§6.4): each of the four failpoints, with and without a pause above the
    TTL: the key leaves `pending` only by `Activate`, by self-fence then `Resign`, or by expiry,
    and C1 holds.

Every scenario's history goes through C1–C6. A scenario with an empty history, or with no
promotion when the fault should cause one, counts as a harness failure, not a pass.

## References

Opened for this document. Line numbers refer to the local `.txt` extractions.

| # | Source | Used for |
|---|---|---|
| R1 | Ongaro, Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014, https://raft.github.io/raft.pdf | §5.6 timing inequality (l. 599); §6 joint consensus (l. 603); minimum election timeout for removed servers (l. ~677); §8 read-only queries (l. 800); 150–300 ms (l. ~937) |
| R2 | Ongaro, *Consensus: Bridging Theory and Practice*, PhD thesis, Stanford 2014, https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf | sections listed in §1, notably §6.2, §6.4, §6.4.1 |
| R3 | Kingsbury, *Jepsen: etcd 3.4.3*, 2020, https://jepsen.io/analyses/etcd-3.4.3 | locks and leases are not mutual exclusion; fencing tokens; history checking |
| R4 | Kingsbury, *Call me maybe: etcd and Consul*, 2014, https://aphyr.com/posts/316-call-me-maybe-etcd-and-consul | stale reads from a deposed leader; no leader exclusivity |
| R5 | `etcd-io/raft` v3.7.0 source: `raft.go`, `rawnode.go`, `node.go`, `README.md` | §2, §6.3, §6.5 |
| R6 | `etcd-io/raft` issues #558 (body and comments, incl. 2026-11-18), #300, #551, #534, #533, #549, #515, #456, #392 | §3, §6.5 |
| R7 | `hashicorp/raft` v1.8.0 source (`config.go`, `api.go`, `raft.go`, `CHANGELOG.md`) and issues listed in §3 | §2, §3 |
| R8 | `hashicorp/raft-boltdb/v2` v2.4.2 source (`bolt_store.go`) | transaction boundaries |
| R9 | PostgreSQL 17 documentation, §26.2.8 "Synchronous Replication", https://www.postgresql.org/docs/17/warm-standby.html | acknowledgment guarantee; waiting commits marked committed after a primary restart |
| R10 | PostgreSQL 17 documentation, §9.28 "System Administration Functions", Tables 9.96–9.97, https://www.postgresql.org/docs/17/functions-admin.html | `pg_promote(wait, wait_seconds)`; `pg_last_wal_receive_lsn` |
| R11 | `go-raftkit/raftkit` at `aeacf4e` (`node/`) | test inventory |
| R12 | this repository at v0.6.0: `internal/reconcile/reconcile.go`, `internal/fencing/fencing.go`, `internal/dcs/dcs.go`, `internal/config/timing.go`, `internal/postgres/postgres.go`; `fcd1c47` for the 20 s TTL | §6.1, §6.2, §6.4 |
| R13 | PostgreSQL 17 documentation, `pg_rewind`, https://www.postgresql.org/docs/17/app-pgrewind.html | use after timelines diverged to bring an old primary back as a standby; requires `wal_log_hints` or data checksums ("neither of these are currently on by default") and `full_page_writes`; single-user crash recovery of an unclean target; `--write-recovery-conf`; the warning that a target restarted without recovery "may again diverge" |
| R14 | PostgreSQL 17 documentation, §25.3.6 "Timelines", https://www.postgresql.org/docs/17/continuous-archiving.html | a new timeline per archive recovery; timeline history files record the branch point; recovery follows the latest timeline by default |
| R15 | Porcupine README and package documentation v1.3.1, https://github.com/anishathalye/porcupine, https://pkg.go.dev/github.com/anishathalye/porcupine | `Model{Partition, Init, Step, Equal, …}`; `Operation{ClientId, Input, Call, Output, Return}`; `CheckOperationsTimeout` and the `Unknown` result; `NondeterministicModel.ToModel()`; per-key partitions |
| R16 | Lamport, TLA+ home page and tools page, https://lamport.azurewebsites.net/tla/tla.html, https://lamport.azurewebsites.net/tla/tools.html | TLC as an explicit-state model checker for safety and liveness |
| R17 | `weft-proto` v0.14.0, `weft.proto` (lines 271-285 `StartVMRequest`, 290 `StopVMRequest`, 1569 `SetVMProperty`, 2465-2499 `VMProperty` and `guest_readable`) | the channel used by prerequisite P1 |

## Sources not opened

These are unread, which is not the same as negative:

- the etcd release notes for when Pre-Vote, CheckQuorum, learners and `ConfChangeV2` first
  appeared;
- the tracker of the historical `etcd-io/etcd` `raft/` package;
- the hashicorp/raft tracker beyond the searches listed in §3;
- the raft-wal store;
- etcd's WAL source (so §7.4 claims no equivalence with etcd's snapshot record);
- the source of the openweft postgres-ha image entrypoint (not in this repository,
  `postgres.go:341-345`), which prerequisite P1 changes.
