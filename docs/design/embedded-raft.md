# Embedded Raft for phase 2: bibliography, library choice, test plan

Status: design, no code. Date: 2026-12-04.

## Context

`weft-ha-postgresql` runs one operator and one PostgreSQL node on each of 3 sites.
PostgreSQL uses `synchronous_standby_names = 'ANY 1 (...)'`, and RPO 0 is a hard requirement.
Today the operators coordinate through etcd, behind `internal/dcs/dcs.go:46` (Campaign, Resign,
Leader, Observe, Members, AnnounceMember). v0.6.0 adds a compare-and-swap on a durable sync-set
key `{leader, members, pending}`.

Phase 2 embeds Raft in the 3 operators, which become the voters, and keeps etcd as an option.
This document chooses the library and fixes the tests the implementation must pass before it
replaces etcd.

The one invariant that matters:

> **At most one promotable primary at a time, and no acknowledged commit is ever lost.**

Raft gives one leader *per term*. It does not give one leader *at a time* (aphyr 2014, below).
The operator therefore must never act on "I am the Raft leader" alone. Promotion and sync-set
changes must go through a log entry committed in the leader's current term, and every external
side effect is fenced by that entry's (term, index).

## 1. Bibliography (sources opened)

Local copies live in `~/Documents/VCS/GIT/localhost/biblio-raft/`. Line numbers refer to the
`.txt` extractions there.

| # | Source | What it is used for here |
|---|---|---|
| R1 | Ongaro, Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014, https://raft.github.io/raft.pdf | §5.6 timing inequality (l. 599); §6 joint consensus (l. 603); the minimum-election-timeout rule for removed servers (l. ~677); §8 read-only queries need a no-op plus a heartbeat round (l. 800); 150–300 ms recommendation (l. ~937) |
| R2 | Ongaro, *Consensus: Bridging Theory and Practice*, PhD thesis, Stanford 2014, https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf | see below |
| R3 | Kingsbury, *Jepsen: etcd 3.4.3*, 2020, https://jepsen.io/analyses/etcd-3.4.3 | the KV store is strict serializable; locks and leases are **not** mutual exclusion; fencing tokens |
| R4 | Kingsbury, *Call me maybe: etcd and Consul*, 2014, https://aphyr.com/posts/316-call-me-maybe-etcd-and-consul | stale "consistent" reads from a deposed leader; "Raft says nothing about guaranteeing leader exclusivity" |
| R5 | `etcd-io/raft` v3.7.0 source (`raft.go`), module cache, plus its tracker | feature inventory; open issues |
| R6 | `hashicorp/raft` v1.8.0 source (`config.go`, `api.go`, `raft.go`, `CHANGELOG.md`), plus its tracker | feature inventory; open issues |
| R7 | `hashicorp/raft-boltdb/v2` v2.4.2 source (`bolt_store.go`) | persistence and transaction boundaries |
| R8 | `go-raftkit/raftkit` at `aeacf4e` (`node/`) | test inventory |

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
- **§6.2** (l. 2949): CheckQuorum. A leader steps down after an election timeout without a
  successful heartbeat round to a majority.
- **§6.4** (l. 3052): ReadIndex. Commit a no-op in the current term, record commitIndex, confirm
  leadership with a heartbeat round, wait until applied. Stale reads were found in two
  third-party implementations.
- **§6.4.1** (l. 3114): lease reads assume bounded clock drift. GC pauses, VM migration and clock
  slewing break that, and the reads can be "arbitrarily stale". "We do not recommend using it
  unless necessary."
- **§9.4** (l. 5055): measured election times. 150–300 ms is recommended on a LAN. Below
  ~12–24 ms the timing requirement is violated.
- **§9.6** (l. 5185): Pre-Vote, recommended.

## 2. Safety features per library

"Default" means the zero value or the library's `DefaultConfig()`. Every claim was read in the
pinned source.

| Feature | etcd-io/raft v3.7.0 | hashicorp/raft v1.8.0 |
|---|---|---|
| Pre-Vote (§9.6) | `Config.PreVote`, **off by default** (`raft.go:228-231`) | **on by default** since 1.7.0 (CHANGELOG l. 7, 15; PR #530 merged 2024-06-06); `PreVoteDisabled` (`config.go:235-236`) |
| CheckQuorum (§6.2) | `Config.CheckQuorum`, **off by default** (`raft.go:224-226`) | always on: `checkLeaderLease` steps down after `LeaderLeaseTimeout` (`raft.go:1033-1079`); default 500 ms (`config.go:340`) |
| Linearizable read | `ReadOnlySafe` (ReadIndex, default) or `ReadOnlyLeaseBased`, which requires CheckQuorum (`raft.go:233-244`, `336-337`) | no ReadIndex. `VerifyLeader()` runs a heartbeat round (`api.go:928-931`); combine it with `Barrier()` (`api.go:907`) for apply ordering. Its "lease" is only the CheckQuorum timer, not a read lease (`raft.go:1016-1023`) |
| Membership changes | `ConfChange` (single) and `ConfChangeV2` (single or joint); config applied **on apply, not on append**, unlike §4.1 (see #558) | single-server only: `AddVoter`, `AddNonvoter`, `RemoveServer` (`api.go:994`, `1012`) |
| Learner / non-voter | learners (`ConfChangeAddLearnerNode`) | `AddNonvoter` |
| Leadership transfer | `MsgTransferLeader` / `TransferLeader` | `LeadershipTransfer[ToServer]` (`api.go:1309`, `1324`) |
| Leader steps down when removed | `StepDownOnRemoval`, off by default (`raft.go:282-287`) | yes (`TestRemoveLeaderForcesElection` in R8 exercises it) |
| Storage | **ours**: `Ready` gives `HardState` + entries; README order is entries, then HardState. `AsyncStorageWrites` is optional (`raft.go:153-187`) | `LogStore` + `StableStore`. With raft-boltdb v2: logs are msgpack in bbolt (`bolt_store.go:191-203`); each `Set`/`SetUint64` is its **own** bbolt transaction (`bolt_store.go:260-261`, `293`) |
| Transport | **ours** | TCP and TLS-capable `NetworkTransport` (used by R8) |
| Timeouts | ticks; `ElectionTick > HeartbeatTick` (`raft.go:306`), suggested 10× (`raft.go:134`); no wall-clock floor | `DefaultConfig`: Heartbeat 1000 ms, Election 1000 ms, LeaderLease 500 ms, Commit 50 ms (`config.go:332-340`). `ValidateConfig` floors: 5 ms for each of the three, and lease ≤ heartbeat (`config.go:361-385`) |
| Persisted formats to fuzz | `raftpb` protobuf (`Entry`, `HardState`, `ConfState`, `Snapshot`), plus our own WAL framing | msgpack `raft.Log` in bbolt, `uint64` keys in the stable store, file snapshot `meta.json` + state |

Version of arrival, where verified: Pre-Vote in hashicorp/raft 1.7.0 (2024-06-05). etcd-io/raft
features already exist in v3.6.0, its first stand-alone release (2025-02-05). The etcd-era
versions they first appeared in were **not** opened, so they are not stated here.

## 3. Known issues (trackers read 2026-12-04)

The searches covered split-brain, stale, prevote, checkquorum, lease and membership, on
`github.com/etcd-io/raft` and `github.com/hashicorp/raft`.

### hashicorp/raft

| Issue | State | Impact on us |
|---|---|---|
| [#746](https://github.com/hashicorp/raft/issues/746) non-atomic `persistVote` can elect a leader missing committed entries (Antithesis; fix PR #747) | **OPEN** (2026-11-13) | **Reachable in our setup.** `persistVote` writes `LastVoteTerm`, then `LastVoteCand` (`raft.go:2153-2161`). raft-boltdb makes these two separate bbolt commits (R7), so a crash between them leaves a stale candidate for the new term. Leader Completeness is violated |
| [#762](https://github.com/hashicorp/raft/issues/762) candidate counts votes against the voters it had before its pre-vote | **OPEN** (2026-11-30) | two leaders in one term if a configuration changes during a candidacy (transfer plus AddVoter) |
| [#758](https://github.com/hashicorp/raft/issues/758) `TimeoutNowRequest` has no `Term`; `timeoutNow()` lacks term and state guards | **OPEN** | stale transfer triggers an election |
| [#759](https://github.com/hashicorp/raft/issues/759) candidate from a transfer does not step down on same-term AppendEntries (§5.2) | **OPEN** | |
| [#695](https://github.com/hashicorp/raft/issues/695) data divergence from the async heartbeat path | **OPEN**; PR #701 closed **unmerged**; PR #753 open | logs can diverge |
| [#726](https://github.com/hashicorp/raft/issues/726) a failed AddVoter log write may leave an unpersisted voter configuration | **OPEN** | |
| [#661](https://github.com/hashicorp/raft/issues/661) non-atomic vote persistence → split-brain | closed, not a bug (maintainer: the vote is not sent before `persistVote` returns) | #746 is a different path, the duplicate-vote shortcut |

### etcd-io/raft

| Issue | State | Impact on us |
|---|---|---|
| [#558](https://github.com/etcd-io/raft/issues/558) follower crash during a **joint** change elects a leader missing committed entries (Antithesis) | **OPEN** (2026-11-17) | requires `ConfChangeV2` joint changes **and** entries/HardState persisted non-atomically. **Avoided** by using single-server changes only and writing entries + HardState in one atomic, fsynced batch |
| [#551](https://github.com/etcd-io/raft/issues/551) with `AsyncStorageWrites`, `MsgVote` leaves before the candidate's term/vote is durable; fix PR #550 | **OPEN** (2026-10-31) | only with `AsyncStorageWrites=true`. **Avoided**: we keep the synchronous `Ready`/`Advance` loop |
| [#534](https://github.com/etcd-io/raft/issues/534) / [#533](https://github.com/etcd-io/raft/issues/533) stale ReadIndex (leader that removed itself; new single-voter leader) | closed; PRs #536, #535 merged 2026-10-19; backports #542 (release-3.7) and #541 (release-3.6) merged 2026-10-23 | **not in a tag yet**: v3.7.0 is 2026-06-23 and is the latest tag. We must pin a release-3.7 commit after 2026-10-23, or wait for v3.7.1 |
| [#549](https://github.com/etcd-io/raft/issues/549), [#515](https://github.com/etcd-io/raft/issues/515) TLA+ invariants `LeaderCompletenessInv`, `MoreUpToDateCorrectInv` false | OPEN (PRs #563, #567 open) | about the spec's invariants, not a reproduced implementation bug |
| [#456](https://github.com/etcd-io/raft/issues/456) TLA+ model permits split-brain during joint changes | OPEN | joint changes again: avoided |
| [#392](https://github.com/etcd-io/raft/issues/392) read-only index stale with retries/duplicates | closed | |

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
of the vote or the entries**, not RTT alone. At 1 ms RTT, fsync dominates. A bbolt commit costs
one or more fsyncs, and that cost has not been measured on the target disks.

Rules:

1. Measure p99 broadcast time (append + fsync + RTT) on the real three sites.
   `electionTimeout ≥ max(10 × p99, 150 ms)`. The 150 ms floor is the R1/R2 recommendation,
   and failover speed is not the bottleneck under RPO 0.
2. Start with: heartbeat 50 ms, election timeout 500 ms. With hashicorp/raft, also set
   `LeaderLeaseTimeout` ≤ heartbeat timeout (`config.go:382`). With etcd-io/raft, use a 10 ms tick,
   `HeartbeatTick=5`, `ElectionTick=50`.
3. The operator refuses a configuration below the floor at start-up. The libraries' own floors
   (5 ms in hashicorp, none in etcd-io/raft) are far below what is safe for liveness.
4. Timing affects liveness only. Every test in §7 must also pass with a 5 ms timeout and injected
   pauses. A safety failure at short timeouts is a bug, not a tuning issue.

## 6. Verdict

**Use etcd-io/raft (v3.7.x, pinned to a release-3.7 commit after 2026-10-23 until v3.7.1 is
tagged), with a narrow configuration. Do not adopt hashicorp/raft v1.8.0 as is.**

Reasons:

1. hashicorp/raft has **six open safety reports from Oct–Nov 2026** (#746, #762, #758, #759,
   #695, #726). At least #746 is reachable with the default raft-boltdb store, which raftkit
   uses. A crash between two bbolt commits is an ordinary power loss. Fixing it means carrying a
   fork of the core election code.
2. The open etcd-io/raft reports (#558, #551, #456) all need features we can **turn off by
   configuration**: joint `ConfChangeV2`, `AsyncStorageWrites`, and non-atomic
   entries/HardState persistence. Its stale-ReadIndex bugs are fixed on release-3.7.
3. etcd-io/raft keeps safety and I/O apart (`Ready`), so torn writes, reordering and partitions
   can be replayed deterministically (`rafttest.InteractionEnv`, data-driven tests). That is the
   harness the test plan needs.
4. The persisted format (`raftpb` protobuf plus our WAL framing) is ours to define atomically and
   to fuzz.

Mandatory configuration:

- `PreVote=true`, `CheckQuorum=true`, `ReadOnlyOption=ReadOnlySafe` (never lease-based: §6.4.1,
  R4), `StepDownOnRemoval=true`, `AsyncStorageWrites=false`.
- Membership: single-server `ConfChange` only, one in flight. Add as a learner first (§4.2.1),
  add before remove (§4.4), no automatic removal.
- Storage: entries + HardState in **one** checksummed record and one fsync, before any message
  of that `Ready` is sent.
- Operator protocol: the sync-set CAS and every promotion are log entries. The operator acts
  only after the entry is applied in the term it was proposed in. The (term, index) of that
  entry is the fencing token written into PostgreSQL's replication configuration (R3). Reads
  that gate a decision use ReadIndex.

Residual risks:

- We own the transport, WAL and snapshot code, which is the place a new bug is most likely.
  Mitigation: the fuzz and crash tests in §7, and reuse of etcd's WAL design.
- etcd-io/raft applies a configuration **on apply**, not on append (the root cause of #558).
  This stays safe only with single-server changes and atomic persistence; a test must pin it.
- etcd-io/raft's own TLA+ invariants are disputed (#549, #515). We do not rely on the spec as
  proof.
- raftkit is built on hashicorp/raft. Reusing it means a second backend there, or a new package.
  That decision belongs to the raftkit owners, and this document does not make it.
- If hashicorp/raft lands fixes for #746/#762/#758/#759/#695 in a tagged release, re-run this
  comparison. Its batteries-included transport would then weigh in its favour.

## 7. Test plan (gate for replacing etcd)

Every scenario runs on 3 voters with a model of the operator and PostgreSQL. A checker records
every acknowledged sync-set write and promotion. Each scenario passes only if both hold:
**(a)** at no instant are two nodes promotable for overlapping fencing tokens; **(b)** every
acknowledged commit is present after healing.

1. **One site isolated** (the minority, not the leader): no election succeeds on the minority
   (Pre-Vote). The majority keeps committing. After healing, the minority rejoins without
   bumping the term.
2. **Leader's site isolated**: the old leader steps down within one election timeout
   (CheckQuorum). It refuses ReadIndex and proposals. The majority elects a new leader with a
   higher term. A write the old leader accepted but did not commit is never acknowledged.
3. **Asymmetric partition** (leader → follower works, follower → leader is cut, plus every
   rotation of the three sites): no two leaders can both serve linearizable reads or
   promotions. Liveness may degrade, safety may not.
4. **Crash between storage writes**: kill at each fsync boundary, including the hashicorp#746
   and etcd-io/raft#558 schedules. Both are replayed as regression tests.
5. **Leadership transfer under partition** (hashicorp#758/#759 shape).
6. **Membership**: add a learner, promote it, remove a voter, remove the leader, each under
   partitions. A joint change must be refused by the operator.
7. **Pauses and clock faults**: SIGSTOP the leader for 2× the election timeout, then resume. Its
   first action must not be a promotion or an acknowledged read. Clock steps forward and
   backward.
8. **Fuzz**: one target per decoder: WAL record framing and checksum, `raftpb.Entry`,
   `HardState`, `ConfState`, snapshot metadata, and the operator's sync-set payload. The corpus
   is committed, and runs are bounded under `GOMEMLIMIT`. Truncated, bit-flipped and oversized
   records must be **refused**, never half-applied.
9. **Election-timeout floor**: a configuration below `max(10 × measured p99 broadcast, 150 ms)`
   is refused at start-up (test asserts the refusal). §1–3 also pass at 5 ms with injected
   delays, which proves that safety does not depend on timing.
10. **History check**: every scenario's history goes through a linearizability checker
    (Porcupine-style model of the sync-set register).

## Sources not opened

These are unread, which is not the same as negative:

- the etcd release notes for when Pre-Vote, CheckQuorum, learners and `ConfChangeV2` first
  appeared;
- the tracker of the historical `etcd-io/etcd` `raft/` package;
- the hashicorp/raft tracker beyond the searches listed in §3;
- the raft-wal store;
- etcd's WAL source.
