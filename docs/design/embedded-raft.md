# Embedded Raft for phase 2: bibliography, library choice, safety argument, test plan

Status: design, no code. First draft 2026-12-04; revised 2026-12-05 to answer the review of
PR #15 (fencing, leases, storage durability, step-down timing, failure modes, falsifiable tests)
and to match the v0.6.0 promotion path on `main`. Round 5 (reviews rev-a-15 and rev-b-15 of
`018b9d5`): VM fence/start records and the restart-grant lifecycle, loss of an active holder's
VM, the order in which `lastHolder` is fenced, the fork point of a partial promotion, timing
defaults that pass their own check, and three negative controls made to bite. Round 6 (reviews
of `8ee6131`): rule P (fence `lastHolder`'s unchanged incarnation before the gate), rule K, the
cover also lifts the freshness wait, `GrantDone(booted)` and a grant deadline that survives
flapping, the down signal of an active holder, `D_down > W + interval`, and M2/M4/M12/M13.
Round 7 (reviews of `5b54dd2`): `Evict` clears `lastHolder` and has a defined check when no key
exists; rule P's F3 predicate and the paused-actor race; rule K reads through ReadIndex; a late
`booted` only for an expired grant; `Campaign` refused for a fenced or stale incarnation.
Round 8 (reviews of `6e6edff`): `Init`/`Migrate`/`Restart` clear `fenced`, so a standby restarted
through `Ack` can campaign (scenario 17); `Evict` refuses the sync key's `Leader` and always bumps
the sync-key revision; an expired active holder with an unreachable hypervisor has no in-band
exit, stated as such; scenario 15h run 3 lifts X11; the pg_rewind equal-switchpoint question is
open.
Round 9 (reviews of `a8b38bb`): run 3 keeps X11 on every stopper of H and claims C1e (a stated
post-`Evict` exception to C1, §8.2) with C2; the TLA+ C1 excludes evicted nodes; pg_rewind's
"no rewind required" is never proof of convergence (`pg_rewind.c:380-385`, opened at
`a775ff7`), so a `reclone` flag forces a re-clone of a forked or evicted node (§6.4), with 15h run 4
and control M15; a late `booted` needs `index > generation`; the vm-record table lists each
entry's preconditions.
Round 10 (reviews of `00a32e6`): the `reclone` flag gets one definition, "this node's WAL may
hold a history the sync key does not record" (§6.4): set when any key ends before its holder's
sync-key write (rev-b B1) and on `Evict`, checked by `Campaign` as well as `Restart` (rev-a
D3), cleared only by a committed `RecloneDone` after a `started` result or by the holder's own
sync-key write (rev-b B2); 15h runs 4-5, scenario 16 run 5 and controls M15-M18 test it.
Round 11 (reviews of `748ba87`): a history also spreads by replication and by cloning, not
only by `pg_promote` (rev-a D4, rev-b B3). A **source rule** now makes the holder's key
`historyRecorded` a precondition of every transfer: apply refuses `Restart` before it, a
follower points `primary_conninfo` at a holder only after reading it through ReadIndex, and
the directive carries the recorded timeline that the entrypoint checks ("source"). So the
holder is again the only node that can hold an unrecorded history, and set rule 1 is exact
(§6.4). Scenario 16 runs 6-7 and controls M19-M20 test it. `RecloneDone` also needs the
flag's set index below `g`, and hold now reads the startup process's wait event instead of
"replay stopped advancing".
Round 12 (reviews of `48df325`): source rule 2 is enforced by the follower's operator, but
PostgreSQL's walreceiver keeps reconnecting with the last `primary_conninfo` written even while
that operator is paused (rev-b B3'). Source rule 4 therefore enforces the rule at the source:
a promoted node admits no replication connection until its own operator has applied the sync-key
write, and only that operator's next `configure` opens it (§6.4). The PostgreSQL behaviours this
relies on are now cited from source, not recall (R19, R20). Scenario 16 run 8 and control M21
test it; the TLA+ model gains a `Reconnect` action that is independent of the operator.
Round 13 (non-blocking notes of both MERGE-OK reviews of `0fcf1e9`, applied before landing):
rule 4 now names the invariant it rests on, the per-start deletion and the absence of an
in-place demotion, not the reload. It becomes the TLA+ invariant `ReplAdmission`, with a guard
that refuses any future demotion or restart path bypassing the entrypoint (control M22). The
file is written by the operator process, not by `COPY ... TO`, and its contents are specified
and validated. PostgreSQL 16 is the stated minimum. The C2 argument names its
`--allow-async-fallback` exception. The write is idempotent on every `configure` and re-reads
the key token first. The entrypoint's per-start deletion (P1) is tracked in #22.
Round 14 (both reviews DEFECT at `1156ed4`): an operator that runs alongside the VM survives a
fence, so a write paused after its key re-read could land on the node's next incarnation
(rev-a D1). Each start now draws a nonce `N`, passes it as `weft.incarnation`, and includes
only `pg_hba_replication.<N>.conf`. The write reads `N` on its connection and names that
file, so a later start never includes it. The hold path truncates and ends walsenders before
`pg_promote` too. TLA+ splits the write into `ReadIncarnation`, `ReadToken` and `WriteFile`,
over an `inc` variable, and control M23 (scenario 16 run 9) must go red without both. The
version check reads `postgres -V`, because `-C` needs a configuration file (rev-b D1, exit
20). Replication admission uses a new `--replication-address` IP literal recorded as
`repl_addr`, because the recorded `ConnURI` is the local socket URI (rev-b D2). The notes
cover `ssl = on`, `Unmap()` and NAT, and ending walsenders after a shrink.

Round 15 (both reviews DEFECT at `a3b7809`): the connecting side of replication is specified
(rev-b D3). One builder gives every client of the holder `host=<repl_addr> port=<repl_port>
user=weft_replication sslmode=verify-full`, a CA file in the guest, and a 0600 passfile the
entrypoint writes from a secretsource reference (exit 21 "secret"), never a `password=` key.
`pg_basebackup -R` and `pg_rewind --write-recovery-conf` are dropped. `bootstrap-primary`
creates the role idempotently from a client-computed SCRAM verifier. A rolling upgrade
order is given. F5 is now the primary reason a paused write cannot cross a start, and the
incarnation binding is defense in depth (rev-a D2, which retracts its round-13 schedule).
M23 injects a start without `Ack` so the control can go red, keeps the hold truncate (only
the nonce is necessary, rev-b N2), and TLA+ adds `openedInc[x] = inc[x]` to `ReplAdmission`
(rev-b N1). The operator reads the nonce from `postmaster.opts` through `pg_read_file`, so no
session setting can override it (rev-a non-blocking).

Round 16 (both reviews DEFECT at `73f86eb`): `pg_rewind` gets its own least-privilege role
`weft_rewind`, `EXECUTE` on exactly four file functions, a `hostssl postgres` line in the same
incarnation file, and its own `dbname=postgres` string (rev-b D4). The holder ensures both
roles on every `configure` pass (CREATE if missing, then ALTER), which covers §7.1 adoption
and an upgrade from `main`, then sets `roles_ready`; until a member reads it, it uses
`main`'s legacy string with a WARNING, ended by `--require-replication-roles`; scenario 18
(rev-b D5, rev-a D3). The role statements run after `SET LOCAL` of the three logging GUCs
(rev-b NB1). The passfile pins host and port per member, escapes `:` and `\`, is written
before any source is contacted, and rewritten by the operator on every pass, which orders a
rotation (rev-b NB2, rev-a N1). The operator checks it is a superuser at start;
certificates carry the exact `repl_addr` or an optional `--replication-host` name; exit 21
looks only at `primary_conninfo`; the `postmaster.opts` parser accepts both spellings (rev-a).

Round 17 (both reviews DEFECT at `d3b4e61`): the role transaction commits under
`SET LOCAL synchronous_commit = local`, so a strict holder with no admitted standby no longer
waits on its own first pass, and a pass whose catalog already matches writes nothing (both
D6). The upgrade from `main` is stop-the-world: the legacy fallback over `main`'s local
`ConnURI`, `roles_ready` and `--require-replication-roles` are removed (rev-a D4, rev-b
NB-b, and with them rev-a N-a, rev-b NB-a). Both `pg_hba` files gain `reject` lines for the
two roles after the incarnation include and before any client line, for ordinary and
replication sessions, local, IPv4 and IPv6 (rev-a D5). The rotation
window is bounded at two `configure` intervals (rev-a N-b), the threats of the two roles are
stated (rev-a N-c, rev-b NB-d), and the list of `pg_rewind` statements is complete (rev-b
NB-c). Scenario 18 has five runs.

Round 18 (rev-a DEFECT, rev-b MERGE-OK at `fb8eb44`): two leftovers of `main` could still
stream outside the incarnation file (rev-a D7, rev-b NB-f). Every start now removes
`primary_conninfo` and `primary_slot_name` from `postgresql.auto.conf`, checks with
`postgres -C` that no file sets them (exit 23), and repeats the removal after a copy, before
its own string and the exit-21 check. A deployment `pg_hba.conf` line admitting
`replication`, or an include record, refuses the start (exit 22) rather than being stripped.
The upgrade promotes by (timeline, LSN) through holder-less recovery (rev-a N1), and the
holder issues `Restart` only after its own step 4 (rev-a N3). Source checks run as
`weft_rewind` (rev-a N2). Step 3 revokes excess memberships and function grants, so passes
converge (rev-b NB-e). The steady-state check asserts that no transaction ID is assigned
(rev-b NB-g). Scenario 18 has six runs.

Round 19 (rev-a DEFECT, rev-b MERGE-OK at `4abda5e`): `hba_file` could point PostgreSQL at a
file the entrypoint never writes (rev-a D8). The entrypoint now checks it with `postgres -C`
and refuses "hba" (exit 22) unless it is `$PGDATA/pg_hba.conf`; `ident_file` is left
unchecked, because a user map cannot make a line match. The deployment's client lines come
only from `$PGDATA/../ha-hba-clients.conf` (rev-a N4). The `-C` check runs again after a copy
(rev-a N5). A runtime `ALTER SYSTEM` is a stated residual with an alarm (rev-a N6). Revokes
name their grantor with `GRANTED BY` (rev-b NB-h), and step 0's steady state is "no xid
assigned", not "no WAL" (rev-b NB-i).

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
  Neither is set on `main` today. The same check runs again **before every `pg_promote` and
  before every start directive that rewinds**, not only at operator start: an `ALTER SYSTEM`
  or a restored PGDATA can turn `wal_log_hints` off later (rev-b R6 at 92c150b). A failed check
  abandons that step; it never skips the rewind.
- No resume-as-primary: a restarted PostgreSQL VM always comes back through a start directive
  (P1, §6.1), and no directive mode starts a primary on existing data. A reboot of a healthy
  primary's VM is therefore a failover, and it is counted in the availability budget like any
  other primary loss (rev-b R7 at 92c150b). The holder whose own VM restarted is the one that
  starts that failover, by resigning (§6.4, "Loss of an active holder's VM"; rev-a B at 018b9d5).
- One operator per node identity: the `flock` of §6.1 is taken on the Raft data directory, which
  must be on a **local** filesystem of the operator's host. A node identity runs on one host
  only; running it on two hosts at once (shared or copied directory) is a configuration error
  that no lock in this design detects (rev-a non-blocking 5 at 92c150b).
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
| F5 | operator (ack gate and restart grant, in this repo) + image entrypoint (start directive, prerequisite P1) | a fenced VM is restarted only after its own site's operator has committed, from the start of a reconcile pass, either `Ack(node, token)` under the current leader key or, when no key exists, `RestartGrant(node)` (§6.4); each restart carries a start directive whose epoch is the Raft index of the entry that authorised **that** restart, above every epoch the VM consumed; PostgreSQL does not start as a writable or readable server until pg_rewind (or, mandatorily for a node whose `reclone` flag is set, §6.4, a re-clone) against a verified primary has succeeded, or, with no primary, only in `hold` mode (P1) | a fenced old primary coming back as primary; a paused stale operator promoting a restarted standby; WAL past the fork point reaching readers |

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

Step 2 is **not** what `main` does (rev-a B1 caveat at 92c150b). On `main` the fence set is the
live peers plus the sync key's `Leader` (`reconcile.go:530-553`, `livePeers` at 731-739). A
pending holder whose operator is paused is not live and is not the sync key's `Leader`, so B does
not fence A's VM. What stops B on `main` is `keyedGate` (`reconcile.go:564-618`, the missing
member test at l.594): A is a sync member whose announcement is missing, and the gate requires
every other sync member alive with a known LSN. Safety therefore rested on `keyedGate`, not on a
fence. Phase 2 makes step 2 real: **the fence set also contains the `holder` of the last leader
key that was deleted by `ExpireLeaderKey` or `Resign`**, recorded beside the sync key as
`lastHolder{node, token, timeline, lsn, generation}` by the same apply (rev-a non-blocking 4,
rev-b R4 at 92c150b; `lsn` is the position its CAS carried, §6.2; `generation` is the VM
generation of §6.4 at that apply). The record is part of the applied state, not a field of the
sync-key value, so it exists even when the key expired before the first sync-key write (rev-b
at 8ee6131). B fences A's VM before it promotes, whatever A's operator is doing, and `keyedGate`
stays as the second guard.

*Where in the promotion path* (rev-b B1 at 018b9d5 and N1 at 8ee6131, settled in §6.4 "Order of
the fences"). Two cases, told apart by the VM record:

- `lastHolder`'s VM still runs the incarnation that took the key (`vm.generation ==
  lastHolder.generation` and `fenced` clear): it is fenced at the **start** of `stepNoLeader`,
  before `mayPromote`, like an old primary (§6.4 "Order of the fences", rule P).
- `lastHolder`'s VM was fenced, or restarted since under a grant: it is fenced at the peer-fence
  step, after `freshAfterFence` and the re-run of `keyedGate` (`reconcile.go:445-465`). Phase 2
  computes `toFence = livePeers(snap) ∪ {lastHolder}` at the point where `main` assigns
  `toFence = livePeers(snap)` (l.453), so the overwrite there cannot drop it, and adds
  `lastHolder` to both fence sets `mayPromote` returns: the keyed one (l.550-553) and the
  no-key one (`!ok`, l.540-545), which `stepNoLeader` uses as is when there is no old primary
  to fence (l.433).

The promotion step (l.505) still comes after every fence, so step 4 above is still impossible.

Two rules close it, and neither depends on a timeout:

- **Ack gate (F5, enforced in this repository).** After a fence, the fenced node's VM is
  restarted only after **its own site's operator** has committed `Ack(node, token)` carrying the
  token of the leader-key entry that is current at apply time (F2 rejects an `Ack` with an older
  token). The operator proposes `Ack` only from its reconcile loop, at the start of a pass, after
  it has re-read the applied state through ReadIndex. Reconcile passes are serial (one goroutine
  runs them), so a committed `Ack` proves that the pass which held the stale decision has
  returned: step 4 can no longer happen. One operator per node is enforced by an exclusive
  `flock` on the Raft data directory, so a paused process and its replacement cannot both run.
  The current key holder then commits `Restart(node, mode, keyToken)` and issues `StartVM` only
  after reading both entries through ReadIndex. If the site's operator never comes back, its VM
  stays stopped: availability, not safety. When **no** key exists, nobody holds the authority
  above; the restart then goes through `RestartGrant` (§6.4, holder-less recovery), which the
  site's own operator proposes for its own VM from the start of a pass, so the same argument
  holds without an `Ack`.
- **Start directive (F5, prerequisite P1 below).** PostgreSQL in a restarted VM starts only from
  a directive whose epoch is above every epoch that VM consumed before. An out-of-band start
  (X10: a human, a host reboot, weft's own restart logic) finds no new directive and does not
  start PostgreSQL. The same directive runs pg_rewind first (F5 in the table, R13), or a re-clone
when the directive's mode is `reclone`; the mode is forced to `reclone` for a node that may have
forked (the `reclone` flag, §6.4), because pg_rewind's "no rewind required" does not prove that
the target has converged (R18).

Once both hold, the ordering argument of the first revision is true again: a stale operator that
wakes up can at worst stop VMs. It cannot promote a VM that the current holder stopped, because
that VM is restarted only after the stale pass has ended. If two operators race through the
promotion path, each stops the other's VM and neither promotes. Safety is kept, and the cluster
does not stay there: the one that won the CAS holds a `pending` key over a stopped VM, reaches
the `D_pending` bound, self-fences (a no-op) and resigns; the cluster is then in the holder-less
state that §6.4 recovers from (rev-a NB1, rev-b R3 at 92c150b; §8.3 scenario 15).

Side effects taken before the CAS (rev-a non-blocking 1): fences, and the
`synchronous_standby_names` change on the candidate's own node, are **idempotent and not undone**.
Stopping a stopped VM is a no-op. A standby ignores `synchronous_standby_names` until it is
promoted, and the next attempt, by this node or another, recomputes the list from the sync key.

**Prerequisite P1 (cross-repo: the openweft postgres-ha image, not weft-proto).** weft-proto
already has the channel: per-VM properties with `guest_readable=true` are exposed to the in-guest
weft-vm-agent (`weft.proto:2465-2499`, `SetVMProperty` at `weft.proto:1590-1591`). No weft-proto or
weft-agent change is needed for the directive itself. The image's entrypoint must implement the
contract below, which this repository cannot enforce. It is written so that the image repository
can implement and test it without reading this one (rev-a NB2, rev-b R2 at 92c150b).

*Epoch.* The epoch of a directive is the Raft index of the committed entry that authorised
**that one** start: `Restart(node, mode, keyToken)` (key holder, after the site's `Ack`),
`RestartGrant(node, vmGeneration)` (holder-less recovery, §6.4), `Migrate(node)` (one-time
adoption of a v0.6.0 node, below) or `Init(clusterID)` (first bootstrap). It is
**not** the leader-key token: a second start under the same key (a crash of the VM, a host
reboot, a `StartVM` retry, a crash between steps 4 and 5 below) needs a new entry and gets a new,
higher epoch. Re-running a start with an already consumed directive is refused, and that refusal
is intended: it is what stops X10.

*Cluster identity.* `Init` generates a random `clusterID`. The manual disaster recovery of §7.1
(one-voter re-bootstrap) generates a new one, because Raft indexes restart there. Every directive
carries the `clusterID`, and the local epoch file stores `(clusterID, epoch)`.

*Delivery: write only to a stopped VM* (rev-b non-blocking at 018b9d5). The guest receives its
readable properties once, at boot, in `GuestHelloAck` (`guest.proto:42`, 192-199); a property
written to a running VM is not delivered until the next boot. The operator therefore writes
`ha.pg/start` only after `StopVM` and a confirmed stopped state, and the order is always
StopVM, wait stopped, commit `Fenced` (§6.4), commit the authorising entry, `SetVMProperty`,
`StartVM`. Nothing in the guest re-reads the property while it runs.

*Single-use bootstrap* (rev-b non-blocking, rev-a non-blocking 4 at 018b9d5). The local epoch
file lives on the data volume, next to `$PGDATA`, so a replaced or wiped volume loses both and
the guest alone cannot tell a first boot from a lost volume. The guard is therefore in the Raft
log, not in the guest: the state machine records `bootstrapUsed` in the same apply as the first
`Restart`/`RestartGrant` after `Init`, or as the first leader-key creation, whichever comes
first, and from then on refuses to authorise a `bootstrap-primary` start (F2 rejects it). A
cluster re-initialised by disaster recovery (§7.1, `adoptFrom` set) has `bootstrapUsed = true`
from its `Init`, and the guest also refuses `bootstrap-primary` in a directive that carries
`adoptFrom` (step 2). The residual, stated: a human who wipes a volume **and** hand-writes a
`bootstrap-primary` directive with `SetVMProperty` bypasses both; the directive property is
writable only with weft credentials, which are outside this design's adversary (X1-X12 are
faults, not a malicious operator).

*Migration from v0.6.0* (rev-b non-blocking at 018b9d5). A v0.6.0 node has data and no epoch
file, so step 1 refuses it with `no-epoch`. Migration is a planned outage run by one human
command: stop every v0.6.0 operator; `Init` the Raft cluster with `bootstrapUsed = true`; then
for each node, StopVM, wait stopped, commit `Migrate(node)`, write a `hold` directive with
`"migrate": true`, StartVM. `Migrate` is single-use per node (the state machine records the node
as migrated and F2 rejects a second one). Step 1 accepts a missing local file with a non-empty
`$PGDATA` only in such a directive, and only in `standby` or `hold` mode; once the file is
written, that node never accepts `migrate` again. Every node is then in hold under no key, the
holder-less state of §6.4: the best node promotes itself and the new holder restarts the others
as standbys.

```text
property key   : ha.pg/start            (guest_readable = true; written by the operator only,
                                         only while the VM is stopped)
property value : {"clusterID": "<id>", "epoch": <uint64>, "node": "<node id>",
                  "mode": "standby" | "hold" | "reclone" | "bootstrap-primary",
                  "source": "<libpq conninfo of the current primary>",   (standby, reclone)
                  "recordedTimeline": <sync key's Timeline at the Restart>, (standby, reclone)
                  "adoptFrom": "<previous clusterID>",                   (DR only, optional)
                  "migrate": true}                                       (v0.6.0 adoption only)
local file     : $PGDATA/../ha-start-epoch   {"clusterID", "epoch"}, written by rename, fsynced
aside dir      : $PGDATA/../aside/<epoch>/   (data directories moved aside, never deleted here)

image: PostgreSQL is never started by the image's init system (unit disabled, no autostart);
       only the entrypoint below starts it. A VM booted without the entrypoint running serves no
       PostgreSQL connection.

entrypoint, before PostgreSQL starts in ANY mode:
  1. read ha.pg/start. Refuse (do not start PostgreSQL) if it is unreadable, missing, empty,
     not for this node, or:
       - local file present, same clusterID, epoch <= local epoch          -> refuse "stale"
       - local file present, other clusterID, adoptFrom != local clusterID -> refuse "cluster"
         (adoptFrom == local clusterID: accept; this is the DR reset, the only way the
          consumed epoch is ever lowered)
       - local file missing and $PGDATA non-empty, mode != reclone, and not
         (migrate = true and mode in {standby, hold})                       -> refuse "no-epoch"
         (lost or restored file: fail closed, never re-apply an old directive)
       - local file present and migrate = true                              -> refuse "stale"
  2. by mode:
     bootstrap-primary: only if $PGDATA is empty AND no local file exists AND adoptFrom is
       absent; otherwise refuse "bootstrap". initdb (with --data-checksums), start as primary.
       The operator proposes this mode only from the `Init` entry while `bootstrapUsed` is false
       (single-use, above).
     every mode with existing data (standby, hold, reclone's source check excepted): read
       pg_controldata; if "Data page checksum version" is 0 and postgresql.conf does not set
       wal_log_hints = on, refuse "checksums" (pg_rewind needs one of them; R13). Run before
       anything touches $PGDATA.
     every mode, right after the checks above (round 18, rev-a D7 and rev-b NB-f at
       fb8eb44): two leftovers of `main` would let a node stream outside the incarnation file
       (B3'), and both are removed or refused here, before any source is contacted.
       (a) *No inherited source.* `main`'s `Demote` writes `primary_conninfo` with
       `ALTER SYSTEM` (`postgres.go:340-365` on `main`), which lands in
       `postgresql.auto.conf` and survives restarts and promotion. With existing data, the
       entrypoint rewrites `postgresql.auto.conf` without any `primary_conninfo` or
       `primary_slot_name` line (parsed in Go, temp file 0600, fsync, rename, fsync of the
       directory; every other line is kept as is). It then runs
       `postgres -D $PGDATA -C primary_conninfo` and `-C primary_slot_name`
       (`postmaster.c:792-819`: `-C` prints the value from every configuration file and
       exits, without starting the server) and refuses "conninfo" (exit 23) unless both are
       empty, so a value set in `postgresql.conf` or an included file is caught too. In
       standby and reclone the same rewrite runs again after the copy, because `pg_rewind`
       and `pg_basebackup` bring the source's `postgresql.auto.conf`, and only then does the
       entrypoint append its own `primary_conninfo` (§6.4 "Connecting side") to that file.
       Then the `-C` check runs again (round 19, rev-a N5 at 4abda5e), because the copy also
       brings the source's `postgresql.conf` when it lives in `$PGDATA`: it refuses
       "conninfo" (exit 23) unless `primary_conninfo` equals the string the entrypoint just
       wrote and `primary_slot_name` is empty, so a copied slot name cannot leave the
       walreceiver waiting on a slot that does not exist. The exit-21 check of §6.4 runs
       last, on the file as the server will read it. In hold the file is left with no
       source, which is what "no primary_conninfo" below means.
       Residual (round 19, rev-a N6): `primary_conninfo` is `PGC_SIGHUP` (R20), so a
       superuser's `ALTER SYSTEM` followed by a reload takes effect at once, between starts.
       Only a superuser can do this, and the operator is the only superuser of the threat
       model; the next start strips the value. The configure pass of §6.4 raises an alarm
       when `pg_file_settings` shows a `primary_conninfo` from `postgresql.auto.conf` whose
       value differs from the entrypoint's string (or any value on the primary).
       (b) *No deployment replication line.* `main` streams as the `--postgres-uri` user,
       so a cluster run on `main` has a deployment `pg_hba.conf` line with database
       `replication`; the reject lines below exclude only the two weft roles, so that line
       would still admit a walreceiver. The deployment's client lines come from one input
       only (round 19, rev-a N4 at 4abda5e): the file `$PGDATA/../ha-hba-clients.conf`,
       supplied by the deployment and never written by the entrypoint. The entrypoint never
       reads them back from `$PGDATA/pg_hba.conf`, which it regenerates in full on every
       start, so its own `include_if_exists` line is never in the parsed input. It parses that
       file and refuses "hba" (exit 22) when any
       line's database field contains the keyword `replication`, a quoted `"replication"`,
       an `@file` reference, or when the input holds an `include`, `include_if_exists` or
       `include_dir` record; the refusal names the line. Refusing is chosen over stripping
       because a stripped line silently changes what the deployment asked for and hides a
       configuration that still expects `main`'s replication path; a refusal is visible,
       closed, and fixed once by deleting the line, which the upgrade procedure of §6.4
       does in its step 2. `all` needs no check: a physical walsender matches only
       `replication` (`hba.c:997-1003`), and ordinary sessions of the weft roles meet the
       reject lines first.
       (c) *The generated `pg_hba.conf` is the one loaded* (round 19, rev-a D8 at 4abda5e).
       `hba_file` is `PGC_POSTMASTER` and may be set in `postgresql.conf`
       (`guc_parameters.dat:1237`); a Debian-style layout points it under `/etc`, and then
       PostgreSQL never reads the hold or normal file, their reject lines or the include,
       and a `main` replication line left in that other file admits a walreceiver. The
       entrypoint runs `postgres -D $PGDATA -C hba_file` (same mechanism as (a)) and refuses
       "hba" (exit 22) unless the value, made absolute and cleaned (`filepath.Clean`, no
       symlink resolution), equals `$PGDATA/pg_hba.conf`, and unless that path is a regular
       file and not a symlink (`Lstat`) after the entrypoint writes it. `ident_file` is not
       checked, and the reason is stated: a user map is consulted only during the
       authentication of the line that has already matched (`check_usermap`, `hba.c:2791`,
       called from `auth.c` with `port->hba->usermap`), after a `reject` line has ended the
       connection (`auth.c:430`). A map can narrow who logs in under a matched line; it
       cannot make a line match, so it cannot admit a role or a `replication` request the
       loaded `pg_hba.conf` does not.
     standby and reclone, before the source is contacted (round 16, rev-a at 73f86eb): write
       the passfile of §6.4 "Connecting side" (temp file 0600, fsync, rename), because the
       source check, pg_rewind and pg_basebackup all read it. A secretsource reference that
       cannot be resolved, or a password holding a newline or NUL, refuses "secret" (exit 21)
       with $PGDATA untouched. There is no legacy source string (round 17: the upgrade from
       `main` is stop-the-world, §6.4 "Upgrade from `main`").
     standby: verify the source first: connect with the rewind string (role `weft_rewind`,
       database `postgres`; round 18, rev-a N2 at fb8eb44: an ordinary session as
       `weft_replication` now meets the reject lines, so that role cannot run SQL). The
       checks use `pg_is_in_recovery()` and `pg_control_checkpoint()`, both without `proacl`
       and so executable by `PUBLIC` (`pg_proc.dat:6915-6917`, `12447-12454`; no `REVOKE` of either under
       `src/backend/catalog/`), and read the
       history file with `pg_read_binary_file`, one of the four granted functions. Require pg_is_in_recovery() = false, a
       timeline >= the local timeline, and a timeline equal to the directive's
       `recordedTimeline` (the sync key's `Timeline` when the authorising `Restart` was
       applied, which apply accepts only once the holder's key is `historyRecorded`, §6.4
       source rule; rev-a D4, rev-b B3 at 748ba87); otherwise refuse "source" and leave
       $PGDATA untouched.
       If the local timeline equals the source's timeline and is above 1, compare the local
       timeline history file with the source's for that timeline (fetch mechanism: Sources not
       opened): if it is missing on either side or differs, refuse "diverged" and leave $PGDATA
       untouched. Timeline 1 is exempt (rev-b non-blocking 1 at 00a32e6): PostgreSQL writes no
       history file for it (pg_rewind fakes one, `pg_rewind.c:1003-1008`), and every switch
       creates a timeline above 1, so two nodes both on timeline 1 have never forked.
       Then pg_rewind --target-pgdata=$PGDATA --source-server=<rewind-conninfo> (it runs
       single-user crash recovery on an unclean target; R13), without --write-recovery-conf:
       the entrypoint writes standby.signal and the primary_conninfo of §6.4 "Connecting side"
       itself (round 15, rev-b D3 at a3b7809). <rewind-conninfo> is the rewind string of that
       section (role `weft_rewind`, database `postgres`; round 16, rev-b D4 at 73f86eb:
       pg_rewind opens an ordinary session, `pg_rewind.c:315`, never a walsender); <conninfo>
       and <source> below are the replication string. On failure refuse "rewind" and leave
       $PGDATA untouched. No automatic re-clone in this mode.
       pg_rewind's "no rewind required" (exit 0) is NOT proof of convergence: pg_rewind
       compares only the two timeline IDs, max(minRecoveryPointTLI, checkpoint TLI) of each
       side (`pg_rewind.c:367-372`), declares no rewind needed when they are equal
       (`pg_rewind.c:380-385`) and then exits 0 after writing the recovery configuration
       (`pg_rewind.c:462-469`); the histories are compared only when the IDs differ
       (`pg_rewind.c:396-401`) (R18). Two forks that both reached T+1 from the same switchpoint
       have equal IDs and identical history files, so the check above cannot see them either;
       the guard for that case is the Raft-side `reclone` flag (§6.4), which makes apply refuse
       a `standby` directive to, and a `Campaign` from, any node whose history the sync key
       may not record, until a `RecloneDone` proves its data was replaced.
     reclone: verify the source, over the rewind string as in standby, with
       pg_is_in_recovery() = false and a timeline equal to the
       directive's `recordedTimeline` only, otherwise refuse "source"; neither the comparison
       with the local timeline nor the "diverged" check of standby applies (rev-b non-blocking
       3 at 00a32e6), because the local data is discarded and a forked node may sit on a
       higher or a differently-forked timeline than the source; move $PGDATA to aside/<epoch>/ (rename,
       fsync the parent); pg_basebackup -d <source> (no -R; the entrypoint writes
       standby.signal and primary_conninfo, as in standby). If the aside area already holds K = 2 entries,
       refuse "aside-full" (a human prunes it).
     hold: no source and no rewind. Start with standby.signal and no primary_conninfo, so the
       server replays local WAL and stays in recovery; install the hold pg_hba.conf that admits
       only the operator's monitoring role, so no client reads diverged data. The switch to the
       normal pg_hba.conf is made by a resident watcher, `ha-hold-watch`, that the entrypoint
       starts in hold mode and that keeps running in the guest (rev-a NB3, rev-b non-blocking
       at 018b9d5): it polls pg_is_in_recovery() over the local socket every second and, the
       first time it reads false (the node was promoted by its own operator, §6.4), installs
       the normal pg_hba.conf, runs pg_reload_conf() and exits. It reads nothing from weft,
       because a running guest receives no property (above). The normal pg_hba.conf has **no
       replication entry** of its own (round 12, rev-b B3' at 48df325): its only replication
       line is `include_if_exists pg_hba_replication.<N>.conf` (`hba.c:869`), a file that only
       the holder's operator writes, after its sync-key write (§6.4 source rule 4). `<N>` is
       the incarnation nonce of this start (round 14, below); the entrypoint passes it to the
       watcher on its command line, and the hold `pg_hba.conf` has no include. So the watcher
       opens the node to clients, never to standbys.
       *Exclusion lines* (round 17, rev-a D5 at d3b4e61). `pg_hba.conf` is first-match and has
       no negation, so the incarnation binding holds for the two weft roles only if no other
       line can admit them. Both files therefore carry, right after the include (normal) or
       the monitoring line (hold), and before any deployment client line:
       `local all weft_replication,weft_rewind reject`,
       `host all weft_replication,weft_rewind 0.0.0.0/0 reject`,
       `host all weft_replication,weft_rewind ::/0 reject`, and the same three with database
       `replication`. `host` matches SSL and non-SSL connections alike (`hba.c:2363-2373`
       return false only for `hostssl`/`hostnossl` mismatches), `all` covers every ordinary
       session, and `replication` is needed separately because a physical walsender matches
       only that keyword (`hba.c:997-1003`). A peer outside the incarnation file therefore
       meets `reject` whatever client lines the deployment adds after them. The entrypoint
       writes these lines itself; they are not configuration. An `include_if_exists` record in
       `pg_hba.conf` requires **PostgreSQL 16 or later** (round 13, rev-a NB1, rev-b N2 at
       0fcf1e9: the PostgreSQL 16 `pg_hba.conf` documentation lists `include`,
       `include_if_exists` and `include_dir`, the PostgreSQL 15 page none; the release is
       inferred from those two pages, the shallow clone carries no history). On 15 the line
       is an invalid record, which fails closed but as an outage.
     every mode, first: refuse to start (exit 19, "unsupported: PostgreSQL <version> is older
       than 16; pg_hba.conf include_if_exists needs 16 or later") when the major version that
       `postgres -V` prints is below 16. Round 14 (rev-b D1 at 1156ed4): `-V` needs no data
       directory. It is handled first in `main` and prints the compile-time
       `PG_BACKEND_VERSIONSTR`, "postgres (PostgreSQL) " followed by `PG_VERSION`
       (`main.c:161-172`, `port.h:145`), so the check reads the binary that will run.
       Round 13's `postgres -D $PGDATA -C server_version_num` could not run in
       `bootstrap-primary`: the postmaster loads `postgresql.conf` before it handles `-C`
       (`postmaster.c:789-792`, `guc.c:1721-1725`), and that mode starts from an empty `$PGDATA`.
       The entrypoint parses the output in Go. It requires exactly one line with the
       prefix "postgres (PostgreSQL) " followed by one or more ASCII digits, and takes those
       digits as the major version, which also covers "17devel", "18beta1" and a packager's
       " (Debian ...)" suffix. A probe that fails is a refusal, closed, on every mode, with
       its own code (exit 20, "probe: cannot read the PostgreSQL version: <reason>"). Failing
       means a non-zero exit, a timeout of 10 s, output that does not match, or a number
       that does not fit an int32. There is no mode where the version is already known.
     every mode, before step 4: delete every `$PGDATA/pg_hba_replication*` file (unlink each,
       fsync the directory), so no node starts with replication admitted, whatever role it
       held before. Then draw the incarnation nonce `N`: 128 bits from `crypto/rand`, written
       as 32 lowercase hex digits. Write this start's `pg_hba.conf` (hold, or normal with
       `include_if_exists pg_hba_replication.<N>.conf`) by temp file, fsync, rename and fsync
       of the directory, and start PostgreSQL with `-c weft.incarnation=<N>`, a custom
       placeholder setting (`guc.c:957-979`, `1058-1079`). Round 14, rev-a D1 at 1156ed4:
       a file named for an earlier start's nonce is never included again (§6.4 rule 4).
       This deletion is leg (a) of the invariant source rule 4 rests on (§6.4); it is
       tracked in #22 as its own change, and this section is the reference for it.
  3. write {clusterID, epoch} to the local file (write temp, fsync, rename, fsync directory)
  4. start PostgreSQL (standby.signal written by the entrypoint in standby, reclone and hold)
  5. report the result (below)

refusal and result reporting:
  - exit code: 0 started; 10 stale; 11 cluster; 12 no-epoch; 13 bootstrap; 14 source;
    15 rewind; 16 aside-full; 17 checksums (data_checksums and wal_log_hints both off);
    18 diverged (rev-b non-blocking 2 at 00a32e6); 19 unsupported (PostgreSQL older than 16,
    round 13); 20 probe (the version probe failed or its output did not parse, round 14);
    21 secret (a replication or rewind password's secretsource reference cannot be
    resolved, the password holds a newline or NUL, or the `primary_conninfo` in
    `postgresql.auto.conf` holds a `password=` key after a copy; round 15, narrowed in
    round 16 so `password_encryption` does not match, rev-a non-blocking at 73f86eb; §6.4);
    22 hba (a deployment client line admits `replication`, or an include record, round 18;
    or `hba_file` does not resolve to `$PGDATA/pg_hba.conf`, round 19);
    23 conninfo (`primary_conninfo` or `primary_slot_name` still set after the reset;
    round 18)
  - one line on the serial console:
    ha.pg/start-result {"clusterID", "epoch", "outcome": "started"|"refused", "reason": <name>}
    The guest cannot write a property back (below), so the console is the only channel.
```

The operator writes the directive with `SetVMProperty` while the VM is stopped, before every
`StartVM` it issues. After it has read a `started` result for an epoch (from the console line
when P2 below is available, otherwise by seeing PostgreSQL answer with the expected role), it
stops nothing and does not rewrite the property: the consumed epoch in the local file already
makes the directive stale, and a rewrite would not reach the running guest anyway. A refusal
raises an alarm naming the reason. Only `source` is retried automatically,
with a new authorising entry. `rewind` is followed by an automatic `reclone` directive only for
a node that is **not** in the sync key's `Members`, because its data is not needed for RPO 0. For
a member, or for any other reason, a human decides, because the directory may hold the only copy
of an acknowledged commit.

**Prerequisite P2 (gated, weft side): a start-result channel the operator can read** (rev-a NB7,
rev-b non-blocking at 018b9d5). Verified by rev-b: the guest cannot write a property (the guest
frames at `guest.proto:161-171` carry none, and `guest_readable` at `weft.proto:2495-2498` is
read-only). The serial console is the only channel. Whether the operator can read a VM's console
output through the weft API is **not verified**. Until P2 is shown, the operator sees a refusal
only as "VM running, PostgreSQL not answering after `D_start`", with no reason, and treats it as
an unknown refusal: an alarm, no automatic retry. The grant lifecycle of §6.4 does not need P2
(it reads VM state and PostgreSQL, not the console). The safety of P1 does not depend on the
report; the automatic `source` retry and `rewind`→`reclone` do, and stay off until P2 lands.

*Timeline of a node in hold* (rev-b non-blocking at 018b9d5). `main` reads the timeline from
`pg_control_checkpoint()` (`postgres.go:253`) and the position as GREATEST(receive, replay)
(197-209). In hold the server replays local WAL only, and the checkpoint timeline can stay one
timeline behind the WAL it replayed: after a promotion the first checkpoint on the new timeline
may never have been written. A restartpoint cannot fix that, because it happens only at a
replayed checkpoint record. So in hold the operator announces the timeline and fork point from
the **highest `*.history` file in `pg_wal`** (§6.4, "Fork point"), and the position from
`pg_last_wal_replay_lsn()` once the startup process has reported that no source has more WAL;
it announces LSN 0 (missing, `keyedGate` l.594) until then. Round 10 used "replay stopped
advancing for two reconcile periods", which a slow replay can satisfy early (finding of the
go-authn Phase 1 cold-start work, relayed by the coordinator). The definitive signal, opened
in PostgreSQL at `a775ff7`: the startup process tries the archive and `pg_wal`, and only
after both fail in standby mode does it move to streaming and request a walreceiver
(`xlogrecovery.c:3640-3670`); when streaming fails too, it re-scans for a newer timeline
(3725-3732) and, if the last failure was recent, sleeps with the wait event
`WAIT_EVENT_RECOVERY_RETRIEVE_RETRY_INTERVAL` (3742-3761), documented as "Waiting during
recovery when WAL data is not available from any source (pg_wal, archive or stream)"
(`wait_event_names.txt:187`). In hold there is no `primary_conninfo` and no
`restore_command`, so the operator samples `pg_stat_activity` for the startup process and
announces the replay LSN once its `wait_event` reads `RecoveryRetrieveRetryInterval`. The
sleep is entered only when the previous failure is less than `wal_retrieve_retry_interval`
old (3743-3744), so a sample can miss it; the operator keeps sampling every reconcile pass
until it sees it. How the walreceiver request fails without a `primary_conninfo` was not
opened.

Until P1 lands, the ack gate still closes the paused-operator schedule, but X10 (out-of-band
start), the rewind and `hold` mode are not enforced, and replacing etcd is **blocked** (§8.3,
scenarios 11 and 15).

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
- Flapping bound (rev-a non-blocking 3 at 92c150b; rev-a NB5 at 018b9d5). The record carries
  `missedRenew`, a count of **missed renew opportunities**, not of terms. A Raft leader that has
  held its term for `renew period + ET` ticks without applying a renewal of the key proposes
  `MissedRenew(token, term)`; apply increments `missedRenew` at most once per term and only if
  the token matches; an applied renewal resets it to 0. When `missedRenew` reaches K = 3 the
  leader proposes `ExpireLeaderKey(token)` at once, without waiting for its counter. A term too
  short to offer one full renew opportunity counts for nothing, so a burst of short elections
  cannot expire a healthy key (the defect of counting terms, rev-a NB5); a holder that missed
  three full opportunities in three terms is dead or cut off, and expiring it early costs
  availability only (its VM is fenced before anyone promotes). Flapping with terms longer than
  one opportunity postpones an expiry by at most K terms; flapping with shorter terms does not
  expire anything early and leaves the ordinary counter, restarted per term, as the bound, which
  is the etcd behaviour this replaces. Scenario 12 covers both.
- The apply of `ExpireLeaderKey` or `Resign` writes `lastHolder{node, token, timeline, lsn,
  generation}` beside the sync key, where `(timeline, lsn)` is the position the holder's CAS
  entry carried (the position it passed `keyedGate` with) and `generation` is the holder's
  recorded VM generation at that apply. No grant can change that generation while the key
  lives (a grant needs no key, §6.4), so it is the incarnation that held the key. The next
  promoter fences that node's VM (§6.1), and
  `keyedGate` can recognise a promotion that went part of the way (§6.4).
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
  key; under Raft the key names the promoter first. The CAS also carries the proposer's VM
  `generation` as its operator observed it, and apply refuses it unless the proposer's
  `vm.fenced` is clear and `vm.generation` equals the carried value (rev-a non-blocking 2 at
  5b54dd2). A fenced incarnation, or one replaced by a later grant, therefore never takes a
  key, so the `lastHolder.generation` a deletion records is always an incarnation that was
  allowed to run, and rule P's "fenced clear" test (§6.4) cannot skip a running holder. An
  **accepted** `Campaign` apply also increments `keysCreated`, a counter in the applied state
  that rule K reads; a refused one (fenced, stale generation, F2 mismatch) leaves it unchanged,
  so it cannot arm rule K (rev-b non-blocking 2 at 6e6edff);
- every side effect (each `Fence`, the `synchronous_standby_names` change, `Promote`) is
  preceded by F3.

**The dispatcher gains a fourth branch.** On `main`, when the key names this node and PostgreSQL
is in recovery, `stepAsLeader` resigns at once (`reconcile.go:196-198`); when the role is unknown
it runs `reconcileSyncSet`, which rewrites the sync key to `Leader: self` with the current, still
old timeline (256-267). Both are wrong for a holder whose promotion has not finished. Under Raft:

- `stepPromotePending` runs when the key names this node and its state is `pending`:
  - PostgreSQL primary (`pg_is_in_recovery()` false) on a timeline above the key's `timeline`:
    commit `Activate(token)`, which sets the state to `active`;
  - PostgreSQL primary on a timeline at or below the key's `timeline`: not a promotion this
    holder made; fence its own VM and resign (below) (rev-b R4 at 92c150b);
  - PostgreSQL replica: run F3, re-read the sync key and abort the retry if its revision or
    presence changed since the CAS (the step-5 check, rev-b R4 at 92c150b), re-run the checksum
    check of §6, then retry `pg_promote`;
  - role unknown: wait for the next pass;
  - the branch is bounded by `D_pending` ticks of the holder's own clock or N promote attempts,
    whichever comes first. On reaching the bound, the holder **stops renewing**, fences its
    **own** VM (`StopVM` + `WaitStopped`) and then commits `Resign(token)`. A holder that cannot
    confirm its own stop does not resign; since it no longer renews, the key expires (§6.2), and
    every standby's next `stepNoLeader` pass fences that VM by rule P ("Order of the fences"
    below), before its gate, because it is `lastHolder` and still the incarnation that took the
    key (rev-b N1 at 8ee6131: at 8ee6131 that fence came only at step 5, which a standby behind
    a primary `lastHolder` never reaches). The holder's own operator keeps retrying the stop by
    rule K (below).
- Renewal source (rev-a non-blocking 1 and 2 at 92c150b). Renewals are sent by a separate renew
  goroutine, not by the reconcile pass, every **renew period**, and it renews only while (a) the
  current reconcile pass started less than `W` ticks ago (a watchdog on a hung pass), (b) for a
  `pending` key, the `D_pending` bound has not been reached, and (c) for an `active` key, no
  **down signal** holds (below). In Raft mode `Promote` passes `wait_seconds = Wp` instead of
  the fixed 60 s of `postgres.go:330`, and `ValidateTiming` gains
  `Wp + reconcile interval < W < TTL − 2 × renew period` and `D_down > W + reconcile interval`
  next to its existing `TTL > 3 × reconcile interval` (`timing.go:31`).
- Down signal of rule (c) (rev-a majors 2 and 3 at 8ee6131). It holds when either:
  - a **positive** signal was observed by the last completed pass: PostgreSQL answered and
    `pg_is_in_recovery()` is true, or the hypervisor reports a boot of the VM newer than the one
    the holder activated on (where the `VMStopper` exposes a boot counter or start time;
    otherwise only the recovery signal exists). Rule (c) acts on it at once;
  - **or** no completed pass has seen PostgreSQL answer as primary for `D_down` ticks of the
    holder's own clock, which covers connection errors and timeouts alone. `D_down` is at least
    one TTL, so a transient connection error shorter than that costs nothing, and
    `D_down > W + reconcile interval`, so a healthy holder whose pass is slow but within the
    watchdog `W`, followed by one interval before the next pass, never trips it (at 8ee6131
    `D_down` = 10 s was below `W + interval` = 17 s, rev-a major 3).
  The price is availability: a holder whose VM died without a positive signal is failed over
  only after `D_down` plus one TTL (40 s with the defaults). Scenario 16 measures both paths.
  A second price (rev-b non-blocking 4 at 5b54dd2): once an active holder's key has expired,
  rule P (§6.4, "Order of the fences") stops its VM from any replica, even while H still has
  its sync standby, so a partition that cuts H and that standby off from the Raft majority
  leaves the cluster with no primary until it heals, where `main` would have left H running.
- Defaults, checked against every inequality (rev-a NB1 at 018b9d5: the round-4 values, Wp 10 s
  and W 15 s with a 5 s renew period, failed both): reconcile interval 5 s, **renew period 2 s**,
  TTL 20 s (`dcs.go:134`), Wp = 5 s, W = 12 s, `D_down` = 20 s (one TTL).
  `5 + 5 = 10 < 12 < 20 − 2 × 2 = 16`; `20 > 12 + 5 = 17`; and `20 > 3 × 5 = 15`. The tick
  relation of §6.2 with ET = 500 ms (§5) and ρ = 0.1: `20 × 0.9 = 18 > 3 × (5 + 0.5) = 16.5`.
  A slow `pg_promote` then neither expires the key nor keeps a hung pass renewing it.
  `ValidateTiming` rejects any configuration that breaks one of the four, and a unit test runs
  it on the defaults.
- **Loss of an active holder's VM** (rev-a B at 018b9d5). On `main` a holder whose PostgreSQL
  VM restarts keeps its key: the key stays alive with its lease, `reconcileSyncSet` only logs
  "own timeline unknown" (`reconcile.go:252-255`), and under P1 the restarted VM does not start
  PostgreSQL (no new directive), so nobody fails over. Under Raft, rule (c) above stops the
  renewals once a down signal holds. The holder's pass then fences its **own** VM (`StopVM` +
  `WaitStopped`), commits `Fenced(self, vmGeneration)` and `Resign(token)`, in that order. If
  the stop cannot be confirmed it does not resign, and the key expires one TTL after the last
  renewal; the old primary fence of every standby's next pass (l.437; the holder is the sync
  key's `Leader`) finds the hypervisor's answer (F4). Either way the cluster reaches
  `stepNoLeader` on the standbys, which is the failover §6 promises for a reboot of the
  primary's VM. Why the resign is safe for RPO 0 (corrected, rev-a major 2 at 8ee6131: round 5
  said the holder stays in `Members`, but an active holder is the sync key's `Leader` and is not
  a member): every acknowledged commit was acknowledged by at least one member (the `ANY 1`
  rule of `synchronous_standby_names`), the old primary is fenced first and alone at l.437,
  before `freshAfterFence`, and the fresh re-check and `keyedGate` then promote only the most
  advanced member, with every member announced. §8.3 scenario 16 kills only the primary's VM
  and keeps its operator alive.
- **Rule K, a primary with no key** (rev-b N1 option (b) at 8ee6131, defence in depth). On
  `main`, `stepNoLeader` returns at once when the local role is not replica (l.423-427), so a
  node whose PostgreSQL is primary while no key names it does nothing. Under Raft that state is
  never legitimate once a first key was committed (`Campaign` precedes `Promote`). Rule K is
  checked in `stepNoLeader` **before** the role return at l.423, and in the dispatcher when a
  key names another node (rev-a non-blocking 3 and rev-b non-blocking 3 at 5b54dd2):
  - *What it reads.* On each pass, a ReadIndex read (F3) of the applied state. Only a
    **positive** read counts: the read succeeded and shows no key, or a key held by another
    node, while the node's PostgreSQL answered as primary in that same pass. A failed or
    timed-out ReadIndex is no answer; it neither advances nor resets the count, and it never
    triggers the rule. An apply stuck behind a snapshot install, or a Raft election storm longer
    than `D_down`, therefore cannot stop a healthy holder: the holder's ReadIndex fails during
    the storm, and once it succeeds it shows the holder's own key.
  - *When it fires.* When the positive reads span `D_down` ticks of the node's own clock, with
    no positive read in between that showed this node's key. The node's operator then stops its
    own VM (`StopVM` + `WaitStopped`) and commits `Fenced(self, generation)`; on an unconfirmed
    stop it retries every pass.
  - *Before the first key.* "A first key was committed" is `keysCreated > 0` in the applied
    state (incremented by each `Campaign` apply, above). Before that (`Init`, bootstrap) the rule
    does not apply.
  - *Where it does nothing.* In a minority partition the ReadIndex fails, so rule K never fires
    for a stray primary cut off with a minority; that case is the old-primary fence at l.437 on
    the majority side, as on `main`.
  Rule K needs no other node's operator, so it also stops a stray primary when every other
  operator is down but a majority of Raft voters answers; it is not what makes scenario 15h
  terminate (rule P is), because a stopper that failed for the holder's own operator may keep
  failing for it.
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

**Holder-less recovery (rev-a NB1, rev-b R3 at 92c150b).** Three paths end with no leader key and
every PostgreSQL VM stopped: the self-fence and `Resign` above after `stepNoLeader` had fenced
every live peer (`reconcile.go:437`, `457-465`); the promotion race of §6.1; and an expired
`pending` key whose holder's VM was then fenced. Under the rules so far nobody may restart a VM
in that state (restarts need a key holder), and `keyedGate` needs every sync member alive with a
known LSN. Without the rule below this is a permanent outage.

- *What is recorded* (rev-a A, rev-b non-blocking at 018b9d5). Per node, the state machine keeps
  `vm{generation, fenced, grant}`:
  - `generation` is the Raft index of the entry that authorised the VM's last start (`Init`,
    `Migrate`, `Restart`, or a consumed `RestartGrant`), i.e. the epoch of the directive it
    booted with. The apply of `Init`, `Migrate` and `Restart` sets `generation = index` **and
    clears `fenced`**, as `GrantDone(booted)` does (rev-a D1 at 6e6edff: at 6e6edff only
    `GrantDone(booted)` cleared it, so every standby brought back through `Ack` + `Restart` kept
    `fenced` set and the `Campaign` precondition refused it at the next failover). The full list
    of entries that change the pair, what each does, and when apply accepts it (rev-b N2 at
    a8b38bb: at a8b38bb the table said what `Restart` does but not what it requires; F2 rejects
    an entry whose precondition fails, and a rejected entry changes nothing):

    | Entry | `generation` | `fenced` | Accepted only if |
    |---|---|---|---|
    | `Init(clusterID)` | set to the entry's index | cleared | no `Init` applied before; a `bootstrap-primary` start only while `bootstrapUsed` is false, or §7.1 with `adoptFrom` (§6.1 single-use bootstrap) |
    | `Migrate(node)` | set to the entry's index | cleared | `node` not yet migrated (single-use per node), inside the migration procedure of §6.1 |
    | `Restart(node, mode, keyToken)` | set to the entry's index | cleared | `keyToken` is the token of the current leader-key entry (F2); `node` is not that key's holder; `vm[node].fenced` is set; `Ack(node, keyToken)` is committed; **that key is `historyRecorded`** (source rule, below; rev-a D4 at 748ba87); `mode = reclone` if `reclone[node]` is set (below); the record keeps `mode` and the directive's `recordedTimeline` |
    | `RecloneDone(node, g)` | unchanged | unchanged | `g` equals `generation`, the entry that set it was `Restart(node, reclone, …)`, and `recloneSetIndex[node] < g` (the flag was set before that restart; rev-b round-10 non-blocking 1); committed by `node`'s operator after a `started` result for epoch `g`; clears `reclone[node]` (below), otherwise a no-op |
    | `GrantDone(index, booted)` | set to `index` | cleared | the grant `index` is outstanding |
    | late `GrantDone(index, booted)` | set to `index` | cleared | `index == lastGrant.index`, `lastGrant.ended == expired` **and** `index > generation` (below) |
    | `Fenced(node, g)` | unchanged | set | `g` equals the recorded `generation` (otherwise a no-op) |
    | `RestartGrant(node, g)` | unchanged | unchanged | no leader key, `g` current, `fenced` set, no grant outstanding (below) |
    | `GrantDone(failed)`, `ExpireGrant`, `MissedGrant` | unchanged | unchanged | the grant `index` is outstanding |

    So a node may campaign exactly when its last recorded event is a start authorised by a
    committed entry, no stop of that incarnation was confirmed since, and its `reclone` flag is
    clear or the fork-rule exception applies (below; rev-a D3 at `00a32e6`). A late
    `Fenced(node, g)` of the incarnation before a `Restart` stays a no-op (generation check). A
    `Restart` whose `StartVM` then fails leaves `fenced` clear on a stopped VM; under a key the
    holder fences it again before its next restart, and with no key the own-VM rule below
    commits `Fenced(self, generation)` as soon as `WaitStopped` confirms, which re-enables a
    grant. Neither state lets a stopped VM campaign: it announces nothing, so `keyedGate`
    refuses it;
  - `Fenced(node, generation)` is committed by whichever operator stopped that VM, after
    `WaitStopped` confirmed the stop (F4). Apply sets `fenced` only if `generation` equals the
    recorded one, so a fence of an older incarnation is a no-op and a duplicate is idempotent;
  - `grant` is `none | outstanding{index, deadline}`. `RestartGrant(node, generation)` is
    accepted only if no leader key exists, `generation` is current, `fenced` is set and no grant
    is outstanding. Its `deadline` is `G` leader ticks (G = 3 × TTLTicks), restarted at every
    Raft leader change, **and** counted in missed opportunities like `MissedRenew` (§6.2, rev-b
    at 8ee6131: a deadline that only restarts never fires under X3): a Raft term held for at
    least one opportunity, `reconcile interval + ET`, with no `GrantDone` for the grant commits
    `MissedGrant(index)`, and the third one expires the grant. The grant then ends
    after G ticks in one term or three missed opportunities across terms, whichever comes first;
  - the grant ends by one of three entries. `GrantDone(index, booted)`, committed by the node's
    operator as soon as `StartVM` returned success (rev-a major 1 at 8ee6131: at 8ee6131 the
    entry waited for PostgreSQL to answer in recovery, so a replay longer than G expired the
    grant mid-start, the next grant stopped the VM, and the restart looped): apply sets
    `generation = index`, clears `fenced` and the grant, and records how the grant ended
    (`lastGrant{index, ended: booted | failed | expired}`). A late `GrantDone(index, booted)` is
    still accepted when `index == lastGrant.index`, `lastGrant.ended == expired` (the grant
    ended by `ExpireGrant` or the third `MissedGrant`) **and** `index > generation`, because the
    VM it reports did boot with that directive; the accept sets `ended = booted`. The third
    condition (rev-b N1 at a8b38bb) rejects a late `booted` applied after a `Restart`, `Init` or
    `Migrate` that came after the expiry: those entries set `generation` to their own, larger
    index without touching `lastGrant`, and at a8b38bb the late accept then moved `generation`
    back to the grant's index and cleared `fenced` for an incarnation that no longer exists. In
    every other case it is a no-op: a
    newer grant exists (and stops that VM first), or the grant already ended by a `GrantDone`
    (rev-a non-blocking 1 at 5b54dd2: at 5b54dd2 a Raft retry of an already applied
    `GrantDone(g, booted)`, applied after rule P's `Fenced(H, g)`, cleared `fenced` on a
    stopped VM). PostgreSQL failing to reach consistency is then handled by
    the own-VM rule below after `D_start`, and `D_start` must exceed the time to reach
    consistency measured on the largest replay the deployment expects (a configuration value;
    scenario 15f measures it, and it is not yet measured). `GrantDone(index, failed)`,
    committed when `StartVM` returned an error or the VM is seen stopped again: apply clears the
    grant and keeps `fenced`, so the next pass may propose a new grant. `ExpireGrant(index)`,
    proposed by the Raft leader when the deadline passes with no `GrantDone`: same effect as
    `failed`. With `booted`, the deadline only bounds an operator that died between the grant
    and `StartVM`'s return.
  These records are in the snapshot (§7.4) and in the C3 command list (§8.1).
- *Who may restart.* Only the **node's own site operator**, for **its own VM**. From the start of
  a reconcile pass, after a ReadIndex, it proposes `RestartGrant(node, generation)`. The grant's
  Raft index is the directive epoch. The operator then runs StopVM and `WaitStopped` (a no-op on
  a stopped VM; it also stops a VM that an expired grant's late `StartVM` did start), writes the
  `hold` directive (P1, write only to a stopped VM) and issues `StartVM`, after an F3 that shows
  the grant applied, still outstanding, and still no key. If a key exists by then, it abandons
  the grant (`GrantDone(failed)`) and waits for the `Ack` path.
- *Its own VM, fenced by itself* (rev-a A). The site operator may fence its own VM when no key
  exists: if the VM is running and PostgreSQL has not answered for `D_start` (a host reboot or an
  X10 restart while in `hold` boots with an already consumed directive, so PostgreSQL stays
  down, P1 step 1), it calls `StopVM`, then `WaitStopped`, and only after `WaitStopped`
  confirmed the stop (F4) commits `Fenced(self, generation)`; an unconfirmed stop commits
  nothing and is retried on the next pass (rev-b at 8ee6131). If the VM is seen stopped,
  `WaitStopped` confirms at once and it commits `Fenced(self, generation)`. Either way it
  proposes a new grant on its next pass. This is what keeps the two schedules below from
  stalling.
- *A key that appears between the F3 and `StartVM`* (rev-a NB3). The node then runs `hold` under
  a live key, with `generation` from its grant and `fenced` clear. The holder treats a member in
  that state like any live peer that does not stream from it: it fences it (`Fenced`), the node's
  own operator commits `Ack`, and the holder restarts it through `Restart(node, standby,
  keyToken)` with a rewind against the new primary (§6.1), or `Restart(node, reclone,
  keyToken)` when `reclone[node]` is set (below). A `hold` VM accepts no write and
  serves no client read in the meantime.
- *Why that is safe.* `hold` mode runs PostgreSQL in recovery with no primary connection and
  admits only the monitoring role: it cannot accept a write and serves no client read. Only the
  node's own operator ever calls `pg_promote` on it. Because that operator proposed the grant at
  the start of a pass, any stale pass of the same operator has ended (the `Ack` argument of §6.1).
  A grant needs no other node, so the step cannot wait on itself.
- *Then.* Each restarted member's operator observes its node and announces `(timeline, LSN)`
  (in hold, from the history file and the replay position, §6.1 "Timeline of a node in hold").
  Once every sync member is announced, `stepNoLeader` runs in the order below, and promotes the
  winner from `hold`. The fenced members then come back through `Ack` and a `standby` directive
  with a rewind against the new primary, or a `reclone` directive for a member whose `reclone`
  flag is set (below).
- *Order of the fences* (rev-b B1 at 018b9d5, settled). Round 4 fenced `lastHolder` together with
  the old primary, before `freshAfterFence`. rev-a held that this cannot livelock because a
  `lastHolder` that is best makes every other candidate refuse before any fence; rev-b showed a
  livelock when `lastHolder` is not best. I checked rev-b's schedule against `stepNoLeader` on
  `main` and could not show it impossible:
  1. `Members = {H, C}`; H is `lastHolder`, restarted in `hold` by a grant; C's announced
     position is ahead of H's in `ahead` order (623-632). Nothing bounds a hold announcement from
     below by the position H's CAS carried: with round 4's announcement source the timeline came
     from `pg_control_checkpoint()` (`postgres.go:253`), which lags after a promotion (rev-b
     non-blocking at 018b9d5), and any under-report puts C ahead.
  2. C passes `mayPromote`'s `keyedGate` (533-555), so C fences the old primary **and H**.
  3. `freshAfterFence` (648-693) waits for every entry of `st.Members` except C to bump its
     revision twice (`freshness`, 699-721). H is in `Members` and now stopped, so it never bumps:
     the wait times out after three periods and C abandons the attempt. This step fails for
     **every** member fenced before the freshness wait, whatever the positions.
  4. H's VM is fenced and not restarted since, so its site operator gets a new grant and
     restarts it in `hold`; C's next pass goes back to step 2.
  The adopted order is rev-b's. The old primary (the sync key's `Leader`, not a member) is fenced
  first and alone, as on `main` (437). `lastHolder` is fenced at the peer-fence step, after
  `freshAfterFence` (445) and the re-run of `keyedGate` (450): Phase 2 assigns
  `toFence = livePeers(snap) ∪ {lastHolder}` where `main` assigns `toFence = livePeers(snap)`
  (453), so that overwrite cannot drop it. A `lastHolder` whose VM was restarted under a later
  grant is announced like any member and fenced only there, never before the freshness wait.
  Re-fence churn is bounded the same way for the old primary and for `lastHolder`: a fence of a
  given incarnation is recorded once (`Fenced(node, generation)`). A VM whose recorded
  generation is already fenced may skip `StopVM` in the same attempt only after a `WaitStopped`
  issued in that attempt confirms it stopped: the skip consults the hypervisor (F4), never the
  record alone, because an X10 out-of-band start leaves the record `fenced` while the VM runs
  (rev-a major 4 and rev-b at 8ee6131). `WaitStopped` is never skipped. The promotion (505)
  still comes after every fence, so §6.1 step 4 stays impossible. §8.3 scenario 15e runs the
  schedule above, and negative control M11 restores the round-4 order to show it red.

  **Rule P, the incarnation that took the key** (rev-b N1 at 8ee6131). The B1 order alone left
  one schedule stalled: a `pending` holder H switched to T+1, reached its bound, and its own
  stop timed out (X11), so it stopped renewing and its key expired with H's VM still running as
  primary on T+1. Every standby C then refused in `mayPromote`'s `keyedGate` (l.547, the
  `ahead` refusal at 614-618, since H's fork announcement is ahead of C), before step 2; H's own
  operator returned at l.423 (primary, not replica); nobody fenced H, its VM never became
  `fenced`, no grant was possible, and nothing changed again. Rule P: at the start of
  `stepNoLeader`, after the role check at l.423 and before `mayPromote` (l.428), if
  `lastHolder` exists, `vm[lastHolder].generation == lastHolder.generation`
  and `fenced` is clear, the operator runs F3, then `StopVM` + `WaitStopped` on that VM, and
  commits `Fenced(lastHolder, generation)` once the stop is confirmed. An unconfirmed stop ends
  the pass with no promotion, the 2b outcome. A confirmed one ends the pass too; the next pass
  runs the ordinary path. Rule P applies whoever runs it, including `lastHolder`'s own operator
  when its PostgreSQL is a replica.

  Rule P's F3 (rev-b non-blocking 1 at 5b54dd2). A standby running rule P holds no token, so the
  F3 of the table in §6.1 ("the applied state still names this operator with the same token")
  is replaced by this predicate, re-read through ReadIndex immediately before `StopVM`: no
  leader key exists; `lastHolder` is the same record (same `node` and `token`) as the one the
  pass's trigger read; `vm[lastHolder].generation == lastHolder.generation`; and
  `vm[lastHolder].fenced` is clear. Any change ends the pass with no side effect.

  Cost, and the window F3 leaves (rev-b non-blocking 1, rev-a non-blocking 4 at 5b54dd2). A stop
  never loses a committed entry and never makes a second primary, so rule P is safe. Its costs:
  - one restart of a VM that may have been usable;
  - the window of §6.1 (l.253): `StopVM` names a VM, not an incarnation, so a rule-P actor
    paused between its F3 and `StopVM` can stop H's **next** incarnation, booted under a
    later grant, even the primary H became after winning from `hold`. The `Fenced(H, g)` that
    follows is a no-op (generation mismatch). That costs one more restart, which the own-VM rule
    repairs, or one more failover through the down signal; no commit is lost. It is the same
    race the fences at `reconcile.go:437` and 457-465 have on `main`. A generation-conditional
    `StopVM` (stop only if the hypervisor's boot counter still equals the one recorded with
    `generation`) would close it where the `VMStopper` offers a boot counter; it is not assumed;
  - an expired **active** holder is stopped by rule P from any replica, even when no candidate
    can pass the gate yet (rev-b non-blocking 4 at 5b54dd2). On a partition that leaves H with
    its sync standby but cut off from the Raft majority, `main` keeps H running (the gate
    refuses before l.437), while rule P stops it, if H's hypervisor is reachable, and the
    cluster has **no primary** until the partition heals and the grant path runs. That is the
    "no key, no primary" choice rule K already makes, and it is part of the availability cost
    stated with `D_down` (§6.4, down signal).

  Why rule P terminates and does not bring back the B1 livelock:
  1. Rule P fires only for the incarnation recorded at the key's deletion. After a confirmed
     stop, `Fenced(H, g)` sets `fenced`, and rule P's condition is false. A grant then sets
     `generation` to the grant's index, which differs from `lastHolder.generation` for ever
     (indexes only grow). So rule P stops H **at most once per deleted key** once a stop is
     confirmed; while no stop can be confirmed it repeats, and no promotion happens, which is
     correct because that VM may be primary.
  2. The B1 livelock needed a re-granted H fenced before the freshness wait on **every** round
     (step 4 of the schedule above). A re-granted H fails rule P's generation test, so after
     its one stop H is fenced only at the peer-fence step, after the freshness wait, exactly as
     in rev-b's order.
  3. After rule P, H is `fenced` with no key, so its own operator takes a grant and restarts it
     in `hold`; it announces its fork (`forkTimeline`, `forkLSN`, below) and the ordinary path
     picks the winner: H itself, promoted from `hold`, or C if C covers H (`CoverLastHolder`).
     Before H's operator announces from `hold`, C's gate refuses on H's missing or zero
     announcement at most for the passes the grant takes (G at worst), never in a loop.
  4. New keys reset the argument: each deleted key records one incarnation, and a new key needs
     a promotion, which is the progress L1 asks for.
  Scenario 15h runs the schedule; negative control M13 removes rule P.
- *Fork point of a promotion that went part of the way* (rev-a NB2 at 018b9d5). If `lastHolder`
  had already switched to a new timeline, `keyedGate`'s timeline rule (`reconcile.go:579-612`)
  would refuse every candidate. `Member` on `main` carries only `LSN` and `Timeline`; Phase 2 adds
  `forkTimeline` and `forkLSN`, read by the operator from the node's highest `*.history` file in
  `pg_wal` (each line is `parentTLI switchpoint reason`). `keyedGate` then accepts a timeline
  above the sync key's timeline T for exactly one node, `lastHolder`, and only if its history
  contains a switch **out of T** whose switchpoint `forkLSN_T` is at or above every other
  member's announced LSN, every other member announces timeline T, and `forkLSN_T` is at or
  above the `lsn` its CAS carried (a fork below that position contradicts the record and
  refuses). The history file lists every
  ancestor, so a double partial promotion (T+1, then T+2 after a second attempt from `hold`) is
  not ambiguous: the rule reads the one switch out of T and ignores later ones, which were
  made on WAL that had already diverged and that no running sync standby received. Why the
  other members cannot be past `forkLSN_T`: the holder passed `keyedGate` (450) on a snapshot
  taken after the old primary was fenced (437), then fenced the peers (457-465). Between 450 and
  the peer fences no peer can advance, because their only WAL source, the old primary, was
  already stopped (round 4 wrongly said the gate ran after the peer fences; on `main` it runs
  before them, rev-a NB2). The WAL after the fork holds no acknowledged commit, because every
  sync standby was stopped before `pg_promote`. Any other timeline mismatch still refuses.
- *Re-clone of a node that may have forked* (rev-b P1 at a8b38bb, settled by reading the source;
  R18). pg_rewind decides whether to rewind from the two timeline IDs alone: each side's is
  `max(minRecoveryPointTLI, checkpoint TLI)` (`pg_rewind.c:367-372`); when they are equal it
  logs "source and target cluster are on the same timeline" and sets `rewind_needed = false`
  (380-385); the timeline histories and the common ancestor are read only when they differ
  (396-401); and with no rewind needed it writes the recovery configuration and exits 0
  (462-469). A forked `pending` holder H on T+1 restarted against a new primary C on T+1 is
  therefore declared converged, keeps its own WAL past the fork, and streams from C as if it
  were C's history: C5 fails on H. So "no rewind required" is never taken as proof of
  convergence, and the state machine keeps a per-node flag `reclone[node]`. Round 9 set it for
  two causes and cleared it on two events, and both reviews of `00a32e6` found a path around
  each half (rev-a D3, rev-b B1 and B2). Round 10 replaces it with one definition, and every
  rule below is derived from it: **`reclone[node]` is set exactly when `node`'s WAL may contain
  a history that the sync key does not record**, that is, a switch out of the sync key's
  timeline that no other node can be shown to descend from. A node with the flag set is never
  trusted on a timeline number; it is trusted again only once a committed entry proves that its
  data directory was replaced by a copy of the reference, or that its own history became the
  reference. The proof that a history is the reference is the sync key: once a primary has
  written `Leader: self, Timeline: <its new timeline>` (`reconcile.go:264` or `272-277` on
  `main`), every later candidate must announce that timeline (`keyedGate`'s timeline rule,
  `reconcile.go:579-612`) and its own promotion lands one timeline higher, so the timeline IDs
  of a stale copy differ from the new primary's and pg_rewind compares histories (396-401).
  - *Proof of a recorded history.* Phase 2 makes the sync-key write a Raft entry that carries
    the writer's leader-key token (F2), as `WriteSync` is already guarded by leadership in the
    same transaction on `main` (`dcs_integration_test.go:341-374`). Apply marks the current key
    `historyRecorded` when such an entry carries that key's token, `Leader` = the key's holder,
    and a `Timeline` above the timeline in the sync key that the key's CAS read. This is per
    key, not per node: `reconcile.go:272-277` exists because a holder can find the sync key
    still naming **itself** from an earlier tenure with the old timeline, so "the sync key's
    `Leader` is H" would wrongly prove a second tenure of H (rev-b B1's fix as worded).
  - *Set* by two kinds of entry:
    1. the apply of **every** entry that ends a leader key, in either state (the `D_pending`
       resign, `Resign`, a TTL expiry), for that key's holder, **unless the key is
       `historyRecorded`**. Every key needs a promotion (a key without one would not be
       needed), and only a node's own operator calls `pg_promote`, under a key it holds (§6.1)
       or from `hold` after its own `Campaign` won, which creates a key. So every node that can
       hold a switch the sync key does not record held a key that ended before it was
       `historyRecorded`: a `pending` holder (round 9's case) and also an **active** holder
       partitioned between `Activate` and its first sync-key write (rev-b B1 at `00a32e6`:
       round 9 assumed that an active holder's timeline was already in the sync key, which is
       true only after that write). A holder that never called `pg_promote` is flagged too;
       that costs one full copy and loses nothing;
    2. the apply of `Evict(node)`, for `node` (a human removed it without any proof about its
       history).
    Each set also records `recloneSetIndex[node]` = the index of the entry that set it, which
    the clear rule below compares with the generation of a `RecloneDone`.
    Only `pg_promote` **creates** a switch, but replication and cloning **copy** one: a standby
    that streams from H receives H's `.history` file and follows H onto its new timeline, and
    a `pg_basebackup` from H copies H's whole history (rev-b B3 and rev-a D4 at `748ba87`:
    round 10 said "a standby only replays", and replaying is how the switch is copied; every
    follower re-points `primary_conninfo` at the key holder on every pass, `stepAsFollower`,
    `reconcile.go:396-399` on `main`). Set rule 1 flags only holders, so it is exact only if
    no other node can receive a history before it is recorded. The source rule below makes
    that true; with it, the holder of a key that ends without `historyRecorded` is the only
    node that can hold that history, and `hold` starts with `standby.signal` and no source
    (P1). The one exception is a human running `pg_promote`
    out of band (X10 applied to PostgreSQL rather than to the VM); no entry records it, so
    no flag can be set. It is outside the design and listed as a residual in §7.6; the entrypoint's
    history check below still catches it whenever the switchpoints differ. I still do not set
    the flag from announcements: a standby that follows the new primary announces the same
    timeline number as a forked H, which is the very ambiguity above.
  - *Checked* by apply at both places where a node is trusted on its timeline number:
    1. `Restart(node, mode, keyToken)` is refused unless `mode = reclone` while `reclone[node]`
       is set (vm-record table, §6.4 holder-less recovery). `hold` starts through a grant stay
       allowed, since `hold` has no source and runs no rewind;
    2. `Campaign(node)` is refused while `reclone[node]` is set (rev-a D3 at `00a32e6`: round 9
       did not gate it, so a flagged H announcing the same timeline number as C's T+1 was
       ordered by LSN against C as if both were one history, won, and lost C's acknowledged
       commits), **except** under the fork rule above: `node` is `lastHolder.node`, its history
       holds the switch out of the sync key's timeline T at `forkLSN_T`, every other member
       announces T, and `forkLSN_T` is at or above every other member's LSN and the `lsn` of
       its CAS. That rule needs no proof about `node`'s later WAL, because every other member
       is on T below `forkLSN_T`, a prefix of `node`'s history. Of rev-a's two options I take
       this one rather than ordering candidates by `(forkTimeline, forkLSN)`: ordering by
       switchpoint still cannot tell two forks with the same switchpoint apart, which is the
       case the flag exists for. `Evict` clears `lastHolder`, so an evicted node never meets
       the exception (it answers rev-a N3: whether a grant re-adds an evicted node to `Members`
       no longer matters for safety; it does not, `Members` changes only by the sync-set CAS
       and `Evict`).
  - *Cleared* only by a committed proof of convergence, never by an entry that merely
    authorises an attempt (rev-b B2 at `00a32e6`: round 9 cleared it when `Restart(reclone)`
    was applied, so a reclone refused as "aside-full" or "source", or a `StartVM` that failed,
    left the forked data in place with no flag, and the next `Restart(standby)` was accepted):
    1. `RecloneDone(node, g)`, committed by `node`'s own operator after it has read a `started`
       result (P1 result reporting, below the directive) for the `reclone` directive whose
       epoch is `g`. Apply accepts it only if `g` equals `vm[node].generation` and the entry
       that set that generation was a `Restart(node, reclone, …)` (the vm record keeps the
       mode), and only if `recloneSetIndex[node]`, the index of the entry that last set the
       flag, is below `g` (rev-b round-10 non-blocking 1: the generation does not change when
       the node later campaigns, promotes and loses its key without a VM restart, so without
       the index a late `RecloneDone(node, g)` would clear that newer flag); otherwise it is a
       no-op, so a result of an older incarnation cannot clear the flag of a newer one. A refused or never-consumed directive produces no `started`
       result, so the flag stays set and the next `Restart` must again be a `reclone`. An
       operator that crashes after the start and before `RecloneDone` leaves the flag set; the
       cost is one more copy at the next restart, not a loss;
    2. the apply of the sync-key write that makes a key `historyRecorded`, for that key's
       holder: its history is now the reference (the case of H promoted from `hold` onto T+2
       under the fork-rule exception). An accepted `Campaign` no longer clears it.
  - *Source rule* (round 11, rev-a D4 and rev-b B3 at `748ba87`). A node takes a holder as its
    streaming or `pg_basebackup` source only once that holder's current key is
    `historyRecorded`:
    1. apply refuses `Restart(node, standby|reclone, keyToken)` unless the key with that
       token is `historyRecorded` (vm-record table). The directive carries the sync key's
       `Timeline` read at that apply as `recordedTimeline`, and the entrypoint refuses
       "source" unless the source announces exactly that timeline (P1). A holder therefore
       restarts no node, by rewind or by copy, between `Activate` and its first sync-key
       write;
    2. a follower's operator writes a `primary_conninfo` naming a holder only after a
       ReadIndex read (F3) shows that holder's current key `historyRecorded`, and while the
       current key is not, **or when the ReadIndex read fails** (round 12, rev-b), it writes an
       empty `primary_conninfo` instead of re-pointing. This replaces both places where `main`
       points a node at the holder (`reconcile.go:393-399`, rev-a N1 at 48df325): the
       split-brain branch, `Demote(ctx, snap.Leader.ConnURI)` at 395, and the replica nudge at
       396-399. An empty value does stop streaming, as opened in the source (R20): a changed
       `primary_conninfo` makes the startup process request a walreceiver restart while it
       streams (`xlogrecovery.c:4425-4433`), the walreceiver is shut down (3850-3852), it is
       launched again only if `primary_conninfo` is non-empty (3875-3876), and without one the
       server only polls `pg_wal` (1090-1097). This acts only while the follower's operator
       runs; a paused operator writes nothing, which source rule 4 covers. A stale read
       is harmless: `historyRecorded` never goes back to false for a key, and once a
       timeline is in the sync key the next promotion lands one timeline higher (above), so
       a node that streamed more of a recorded timeline than the next primary kept has a
       different timeline ID from it, and pg_rewind compares histories (396-401) instead of
       skipping;
    3. so the holder's first active pass writes the sync key before any node can stream from
       it; `main` already orders the leader's pass that way (the sync-key write at
       `reconcile.go:256-268` precedes `configure`). Until that write H has no streaming
       standby (rule 4), so under `synchronous_standby_names = 'ANY 1 (...)'` it acknowledges no
       commit: a key that ends unrecorded has lost nothing acknowledged;
    4. *enforcement at the source* (round 12, rev-b B3' at 48df325). Rules 1-2 are checks made
       by an operator, but the walreceiver of a standby whose operator is paused or cut off
       from Raft keeps reconnecting with the last `primary_conninfo` written (a lost
       connection marks the source failed, `xlogrecovery.c:3912-3915`, and the standby loop
       comes back to streaming and requests a walreceiver again, 3640-3670), so a standby that pointed at H
       under a recorded key K1 would reconnect to H after H is promoted again under K2 and
       copy the unrecorded T+2. The holder itself therefore refuses replication until the
       history is recorded: a node's replication admission is the file
       `pg_hba_replication.<N>.conf`, included by the normal `pg_hba.conf` (P1), where `N` is
       the nonce of the node's current start; the entrypoint deletes every such file at every
       start, so no node starts admitting replication. On **both** the standby path and the
       `hold` path (round 14, rev-a D1 fix (b) at 1156ed4; round 13 named the standby path
       only), the promoting operator also unlinks `pg_hba_replication.<N>.conf`, runs
       `pg_reload_conf()` and terminates walsenders (the guard below) before `pg_promote`,
       after setting `synchronous_standby_names` (`reconcile.go:477-488`). On the `hold` path
       this runs before the watcher can install the normal `pg_hba.conf`, which happens only
       after the promotion. The only writer of a non-empty file is the holder's own operator. It writes on
       **every** `configure` it runs as the holder of a key that is `historyRecorded`, and the
       write is idempotent (same bytes, no reload when the file already holds them), so an
       operator that restarts after the sync-key write reopens replication on its next pass
       (round 13, rev-a NB4: the previous "first `configure`" read as one-shot). Each write
       is four ordered steps on one connection (round 14, rev-a D1 at 1156ed4; step 3 added
       in round 16, outside the TLA+ model, whose safety property does not depend on role
       state):
       1. *ReadIncarnation.* `SELECT pg_read_file('postmaster.opts'),
          pg_is_in_recovery()`. It goes on only if the node is out of recovery and the
          file's single incarnation argument parses. `postmaster.opts` quotes each argument,
          so the parser accepts exactly two spellings, `"-c" "weft.incarnation=<32 hex>"` and
          `"--weft.incarnation=<32 hex>"`, and refuses the pass when both or neither appear
          (round 16, rev-a non-blocking at 73f86eb; the entrypoint itself always emits the
          first). That value is `N`. Round 15 (rev-a non-blocking at a3b7809): round 14 read
          `current_setting('weft.incarnation')`, a `PGC_USERSET` placeholder (`guc.c:1058-1079`)
          that any SQL user can read and that `ALTER ROLE ... SET`, `ALTER DATABASE ... SET`
          or a connection's `options` overrides for the operator's own session. That failed
          closed (a wrong `N` names a file nobody includes) but was an outage any login could
          cause. `postmaster.opts` is written by the postmaster itself at each start with its
          command line (`postmaster.c:1301`, `4155-4179`), so it belongs to the running start
          and no session setting changes it. `pg_read_file` is executable only by the
          bootstrap superuser unless granted (`pg_proc.dat:6993-7006`, `proacl
          {POSTGRES=X}`); the operator must be a superuser, which §6.4 "Role" makes a
          checked requirement (round 16, rev-a at 73f86eb). The operator also reads `current_setting('weft.incarnation',
          true)` and, if it differs, logs a WARNING naming the override and goes on with the
          file's value. The nonce is still not a secret: `ps` in the guest shows it. It needs
          no secrecy, only uniqueness per start.
       2. *ReadToken.* A ReadIndex read of the leader key. It goes on only if the holder is
          self, the key is `historyRecorded`, and the read succeeds (round 13, rev-b N5).
       3. *EnsureRoles.* It creates `weft_replication` and `weft_rewind` if missing, then
          sets their attributes, verifiers and grants, as §6.4 "Role" specifies (round 16,
          rev-b D5 and rev-a D3 at 73f86eb: on every pass, not only at bootstrap, so an
          adopted or upgraded cluster gets the roles too). When the catalog already matches
          it writes nothing; when it writes, it commits with `synchronous_commit = local`, so
          the commit never waits for a standby that only step 4 can admit (round 17, D6 of
          both reviews at d3b4e61).
       4. *WriteFile.* It writes `pg_hba_replication.<N>.conf`, always with the `N` read in
          step 1, then runs `pg_reload_conf()`. Any connection error aborts the pass.
       Round 16's step 5 (`roles_ready`) is removed with the legacy fallback it served
       (round 17, §6.4 "Upgrade from `main`").

       *Why no interleaving defeats it.* The primary reason is F5 (round 15, rev-a D2 at
       a3b7809, which retracts its round-13 schedule): a fenced VM restarts only after its
       own site operator's `Ack` or a `RestartGrant`, both proposed only at the start of a
       pass, passes are serial, and the `flock` stops a replacement process (§6.4 F5). An
       operator paused mid-pass therefore keeps its node stopped, and its stale write cannot
       cross a start. The incarnation binding below is defense in depth against a start that
       bypasses F5 (an out-of-band start, a human `virsh start`, a future restart path, or
       an F5 bug). Control M23 injects exactly such a start, so the binding is tested.
       Round 13 assumed the write landed on the node it
       had checked, but fencing does not stop the operator (§6.1), so a write made after a
       pause can land on a later start if F5 is bypassed. Call I the start the operator read
       `N` from. A file
       named for `N` admits anyone only while I runs, because every other start drew a
       different `N` (128 random bits) and deleted every `pg_hba_replication*` file first.
       - If I stopped at any time before the write, the file is inert. No running server
         includes it, and the next start deletes it. That is rev-a's schedule (pause,
         fence, restart, then write).
       - If I still runs when the file is written, I was primary at step 1, and a running
         primary stays primary until it stops (leg (b) below).
       - In that case, step 2 shows that I's node held a recorded key after step 1.
       - Between step 2 and the write, a rival can promote only after this node is fenced,
         which stops I, and that is the first bullet.

       The order matters. If the key were read before the nonce, a pause between the two
       could pair a valid key with a later start's nonce. A wrong `N` fails closed: it names
       a file nobody includes.

       Of the two bindings, only the nonce is necessary (round 15, rev-b N2 at a3b7809).
       The truncate the hold path runs before `pg_promote` does not close the hole alone:
       a stale write that lands after that truncate and the promotion still names a file
       the new start includes, if the name is fixed. The nonce makes the name per start, so
       the write is inert whenever it lands.

       This replaces rev-a's alternative of comparing `pg_postmaster_start_time()` inside
       one statement. That comparison binds only the `COPY` fallback. The nonce binds the
       local write as well, and needs no lock shared with the entrypoint. How it writes is
       below.
       `pg_hba.conf` is consulted when a connection authenticates, so a
       walreceiver that reconnects to H in the window is refused and retries. This holds
       whether H leaves `hold` or leaves standby mode, and whatever any follower's operator
       is doing. If K2 ends unrecorded, no standby holds T+2 or its `.history`; that matters
       because a walreceiver fetches only the history files it lacks
       (`walreceiver.c:419-429` calls the fetch on every connection, and 825-860 skip a
       timeline whose file exists), so a T+2 `.history` copied from H would be kept when the
       standby later streams from a C that promoted onto its own T+2. In the window
       `synchronous_standby_names` is non-empty, so commits block rather than going
       asynchronous.

       *The invariant rule 4 rests on* (round 13, rev-a NB2, rev-b N1 at 0fcf1e9). A reload
       does **not** end established walsenders: on SIGHUP the postmaster re-reads the files,
       signals its children and runs `load_hba()`, and terminates no connection
       (`postmaster.c:2033-2040`); `pg_hba.conf` gates only new authentications. A cascading
       walsender also survives its server's promotion: it notices `!RecoveryInProgress()`,
       becomes a non-cascading walsender and goes on streaming (`walsender.c:3458-3463`), and
       the walreceiver at the other end fetches the new timeline's history on the same
       connection (`walreceiver.c:694-701`), with no new authentication. So the truncate and
       reload before `pg_promote` cannot close a stream that already exists; it is
       belt-and-braces. What makes rule 4 hold is this invariant:

       > **ReplAdmission.** A replication connection to node X can exist only if X has been
       > primary since its last start and, during that start, its operator wrote
       > `pg_hba_replication.<N>.conf` for that start's nonce `N`, after the apply of its own
       > `historyRecorded` write.

       It rests on two legs, not on the reload: (a) the entrypoint deletes every
       `pg_hba_replication*` file at every start and draws a fresh nonce (P1, tracked in
       #22), so a node starts with no admitted replication, every stream to it is opened
       after that start, and a write aimed at an earlier start is inert (round 14); (b) no in-place demotion exists: `Demote`
       only runs `ALTER SYSTEM SET primary_conninfo` and `pg_reload_conf()`, and its comment
       says it does not restart (`postgres.go:340-365` on `main`), so a primary becomes a
       standby only through a stop and an entrypoint start, which is leg (a). A standby
       therefore has had an empty file since its start, admits no stream, and carries none
       into its promotion. The normal and hold `pg_hba.conf` have no replication line, and
       `all` does not match a physical replication connection (`hba.c:997-1003`).

       *Guard (requirement on future code).* Any new demotion or restart path that does not go
       through the entrypoint (a `pg_ctl restart` or `pg_ctl promote`-and-back issued by the
       operator, a `pg_rewind` followed by a restart that bypasses the entrypoint, a
       `standby.signal` written into a running data directory) breaks leg (a) or (b). Such a
       path must be refused, or it must, before the node becomes a standby, terminate every
       walsender listed in `pg_stat_replication` (`pg_terminate_backend(pid)`), delete
       `pg_hba_replication.<N>.conf` (unlink, fsync the directory), reload, and re-read
       `pg_stat_replication` as empty. Failure scenario without the guard: such a path keeps
       a former holder's file and its streams while it runs as a standby, B3' reopens, and no
       rule in this section is visibly broken. Control M22 (§8.1) drops leg (a) and must
       turn C5 red. In the same spirit both promotion paths, standby and `hold`, after the
       unlink and reload, also
       terminates every walsender listed in `pg_stat_replication` and re-reads that view as
       empty before `pg_promote`. Under ReplAdmission it terminates nothing; if it finds one,
       the invariant is broken, so it logs at ERROR, counts it in
       `weft_ha_postgresql_repl_invariant_breaks_total`, and promotes only after the re-read
       is empty.

       *Forward reference: lineage tokens* (round 13, coordinator; go-supervise#10
       requirement W1e). A weft minor release that lands before embedded Raft adds lineage
       tokens. Before `pg_promote`, the promoting member writes (member, epoch) to the store.
       Each member keeps the list in a file inside `PGDATA`, so `pg_rewind` and
       `pg_basebackup` carry it and it survives `Demote`. At a cold start, members whose
       lists disagree are blocked. Embedded Raft reuses that mechanism as is, with the Raft
       term as the epoch. This document does not design it further.

       *How the file is written* (round 13, rev-a NB3, rev-b N3 at 0fcf1e9; this replaces
       round 12's `COPY ... TO`, which needs `pg_write_server_files`, `copy.c:103`, a role
       that can overwrite any file the postgres OS user owns, `postgresql.auto.conf` and
       `pg_hba.conf` included, so superuser-equivalent):
       - *Contents.* Two lines per node of the cluster's membership other than self, and
         nothing else: `hostssl replication weft_replication <address>/<32|128>
         scram-sha-256` and `hostssl postgres weft_rewind <address>/<32|128> scram-sha-256`.
         The second admits `pg_rewind`, which opens an ordinary session (`pg_rewind.c:315`, a
         plain `PQconnectdb`), and a `replication` database keyword matches only a walsender
         (`hba.c:1019-1020`, "never match this if not walsender"; round 16, rev-b D4 at
         73f86eb). Both lines sit in the same incarnation file, so the nonce, the
         holder-only rule and F5 govern them alike. Role and database names are fixed
         constants, not configuration. The order is sorted, so the same membership gives
         the same bytes (the idempotence above).
         `hostssl` needs `ssl = on`. With SSL off, the record is reported as a configuration
         error and cannot match (`hba.c:1376-1387`; rev-a NB-b at 1156ed4). That fails
         closed, but it is an outage. So the deployment must set `ssl = on` with a server
         certificate, and the operator checks `current_setting('ssl') = 'on'` in step 1. When
         SSL is off it writes nothing, logs an ERROR and raises the same alarm as a refused
         address (below).
       - *Address source* (round 14, rev-b D2 at 1156ed4). The address is **not** taken from
         the member's recorded connection URI. On `main` that URI is the local `--postgres-uri`
         (`cmd/weft-ha-postgresql/main.go:87`, `175-181`), and the README sets it to a Unix
         socket (`README.md:121`), so it names no host another node can be admitted by. Each
         member instead gets a new field, its replication address:
         - It comes from a new flag, `--replication-address`, required in every mode. The
           value must be an IP literal: no host name, so admission does not depend on DNS,
           and no zone, unspecified, loopback or multicast address.
         - The operator refuses to start when the value does not pass that check, so a bad
           value never reaches the store.
         - It is recorded in the store as a new `repl_addr` field of the member record, next
           to `conn_uri` (`internal/dcs/dcs.go:24-33`). It is written by the same idempotent
           registration on every tick.
         - The same address is the host of the `primary_conninfo` a standby builds for the
           holder. On `main`, `Demote` points standbys at the holder's `ConnURI`
           (`reconcile.go:395-399`, `dcs.go:31-33`), the local URI above. So one address
           serves both directions, and the local URI stays local.
         - An optional `--replication-host` (round 16, rev-a at 73f86eb) records a DNS name
           as `repl_host`, for deployments whose certificates carry DNS names. It never
           changes admission, which stays on `repl_addr`: the client string becomes
           `host=<repl_host> hostaddr=<repl_addr>`, libpq connects to `hostaddr` and checks
           the certificate against `host` (`fe-secure-common.c:93`, `164`, `254`, which read
           `connhost[whichhost].host`; `fe-secure-openssl.c:621`). The value must be a
           syntactically valid DNS name (letters, digits, `-` and `.`, at most 253 bytes),
           checked at start and re-checked by every reader of the record.

         `hostssl` matches the **source** address of the connecting walreceiver, as the
         holder sees it. On a multi-homed VM that need not be the address its own server
         listens on, and behind NAT it is the translated address. So the advertised address
         must be the address the holder sees the peer's connection come from (rev-a NB-c at
         1156ed4). The deployment must route replication traffic out of that address (one
         replication interface, or a source-address route) and must not NAT it, or it must
         advertise the translated address. When it does neither, the holder
         refuses the connection. That fails closed, but it is an outage: no standby streams,
         strict commits block, and the C1 standby-count alarm (§8) fires.
       - *Connecting side* (round 15, rev-b D3 at a3b7809). The holder admits only
         `weft_replication` and `weft_rewind` over SSL with a SCRAM password, so every client
         of the holder must present exactly that. One Go function builds both strings, and
         every path uses it. The *replication string* serves `Demote`'s `primary_conninfo`,
         a follower's re-point (source rule 2) and the `reclone` mode's `pg_basebackup -d`:

         `host=<repl_host|repl_addr> [hostaddr=<repl_addr>] port=<repl_port>
         user=weft_replication dbname=replication sslmode=verify-full
         sslrootcert=/etc/weft/pg-ca.pem passfile=/etc/weft/pgpass-replication
         application_name=<node name>`

         The *rewind string* serves only the `standby` mode's `pg_rewind --source-server`
         (round 16, rev-b D4 at 73f86eb). It differs in two keys, `user=weft_rewind
         dbname=postgres`: `dbname=replication` names no real database, so an ordinary
         session would fail on it.
         - `host` and `port` are the holder's recorded `repl_addr` (validated as above) and a
           new `repl_port`. That comes from a new flag `--replication-port`, default 5432,
           range 1-65535, recorded next to `repl_addr`. When the holder recorded a
           `repl_host`, `host` is that name and `hostaddr` is `repl_addr`. A member's
           `ConnURI` (its local `--postgres-uri`, `main.go:87`, `180`) is never used for
           replication, `pg_basebackup` or `pg_rewind`, with no exception
           (`reconcile.go:395-399` changes accordingly; round 17, rev-b NB-b, see "Upgrade
           from `main`" below).
         - `sslmode=verify-full` checks the chain and the host. With no `repl_host`, `host` is
           an IP literal, so each server certificate must carry its exact recorded
           `repl_addr` as an IP subjectAltName. libpq matches `iPAddress` names
           (`fe-secure-openssl.c:584-690`). A re-addressed VM therefore needs a new
           certificate, and a VM behind NAT, whose recorded address is the translated one,
           needs that translated address in its certificate (round 16, rev-a at 73f86eb).
           With `repl_host`, the certificate needs that DNS name instead. The operator
           checks this at start: it loads its own server certificate (`ssl_cert_file`) and
           refuses to start, exit 1 with an ERROR naming the mismatch, when no SAN matches
           its `repl_host` or, without one, its `repl_addr`. The CA file is provisioned into
           the guest by the deployment with the server certificate, from the same CA. It is
           public material, mode 0644.
         - The passwords are never in a string. They sit in one passfile with one line per
           other member and per role, host and port pinned (round 16, rev-b NB2 at 73f86eb):
           `<host>:<repl_port>:*:weft_replication:<password>` and
           `<host>:<repl_port>:postgres:weft_rewind:<rewind password>`, where `<host>` is
           the same value the string puts in `host`, since libpq looks the line up by
           `connhost.host` (`fe-connect.c:1459-1466`) and matches host, port, database and
           user in that order (`fe-connect.c:8057-8060`). In each field, `\` is written `\\`
           and `:` is written `\:`, the escapes libpq undoes (`fe-connect.c:7913-7940`,
           `8070`); a password holding a newline or NUL cannot be written and refuses exit
           21. Each password comes from its own secretsource reference.
         - Who writes it, and when. The entrypoint writes it at every start before any
           source is contacted (step 2 above), and the operator rewrites it on every
           `configure` pass from the current membership and secretsource, so a membership
           change or a rotation reaches it without a restart (round 16, rev-a N1 at
           73f86eb). Every write is a temp file in the same directory, mode 0600, owned by
           the postgres OS user, fsync, then `rename`, so a reader sees the old or the new
           file whole. It lives outside `$PGDATA`, so neither `pg_basebackup` nor the aside
           area copies it. libpq warns about a group- or world-readable passfile
           (`fe-connect.c:8010-8013`), and the entrypoint refuses one. The plaintext exists
           only in the guest's memory and that file. It is never in the store, the
           directives, a command line, an environment variable or `postgresql.auto.conf`.
           A missing or unreadable reference is a closed refusal: exit 21 "secret" in the
           entrypoint, an ERROR and no rewrite (the previous file stays) in the operator.
         - Leak paths. `primary_conninfo` holds no password, and it is `GUC_SUPERUSER_ONLY`
           (`guc_parameters.dat:2429-2431`). `pg_stat_wal_receiver.conninfo` is rebuilt
           with every `*`-display option, the password among them (`fe-connect.c:209-211`),
           shown as `********` (`libpqwalreceiver.c:412-424`), and it holds only the passfile
           path anyway.
         - `pg_basebackup` runs **without** `-R`, and `pg_rewind` **without**
           `--write-recovery-conf`. Both would write a `primary_conninfo` regenerated from
           the live connection's options (`recovery_gen.c:55-99`). Whether that carries a
           password libpq read from the passfile was not opened, so the design does not
           depend on it. The entrypoint writes `standby.signal` and the string above itself.
           After every copy it parses the `primary_conninfo` setting of
           `postgresql.auto.conf` as a conninfo and refuses (exit 21) when it holds a
           `password` key. Other settings are not inspected, so `password_encryption` does
           not match (round 16, rev-a non-blocking at 73f86eb).

         *Role* (round 16, rev-b D5 and rev-a D3 at 73f86eb: round 15 created the role in
         `bootstrap-primary` only, so a cluster adopted under §7.1 or upgraded from `main`
         never had it and its standbys could not connect). The holder's operator ensures
         both roles in step 3 of every `configure` pass above, on its connection:
         0. *Compare first, write only on a difference* (round 17, rev-b D6 at d3b4e61). A
            read-only query fetches, for each role, its `pg_authid` row (`rolcanlogin`,
            `rolreplication`, `rolsuper`, `rolcreatedb`, `rolcreaterole`, `rolinherit`,
            `rolbypassrls`, `rolpassword`) and, for `weft_rewind`,
            `has_function_privilege` on each of the four functions below; for both roles,
            every `pg_auth_members` row whose `member` is the role, and every function ACL
            entry naming the role (`aclexplode(proacl)` over `pg_proc`), each of which
            must be absent except the four grants (round 18, rev-b NB-e at fb8eb44: a
            membership such as `pg_read_server_files` lifts the `genfile.c:66` limit). Each
            excess row is read with its grantor (`pg_auth_members.grantor`,
            `aclexplode(proacl).grantor`; round 19, rev-b NB-h at 4abda5e), which step 3
            needs. Any
            other object grant naming a weft role is not compared and not written: it is
            out of the operator's scope, stated as a residual. The operator checks `rolpassword` against the
            current password in Go (SCRAM `StoredKey` and `ServerKey` derived with the
            stored salt and iteration count). When everything matches, the step ends with no
            transaction ID assigned, which is the steady state and the precondition of the
            sync-rep wait (`xact.c:1608-1609`). It is not "no WAL": a read can still write
            hint-bit full-page images or prune a page without an xid (round 19, rev-b NB-i at
            4abda5e), and those records never wait for a standby.
         1. Otherwise `BEGIN`, then four separate statements, `SET LOCAL synchronous_commit
            = local`, `SET LOCAL log_statement = 'none'`, `SET LOCAL
            log_min_duration_statement = -1` and `SET LOCAL log_min_error_statement = panic`.
            *Why `local`* (round 17, D6 of rev-a and rev-b at d3b4e61): a commit waits for a
            synchronous standby whenever `max_wal_senders > 0` and `synchronous_commit` is
            above `local` (`syncrep.h:19`; the wait is `SyncRepWaitForLSN` at
            `xact.c:1609`), and `synchronous_standby_names` is set before `pg_promote`
            (§6.4). On a holder's first pass no standby is admitted yet, because only step
            4 admits one, so a default commit would wait forever and step 4 would never run.
            `synchronous_commit` is `PGC_USERSET` (`guc_parameters.dat:2983`). Losing a
            locally committed role change at a failover is harmless: the next holder's
            step 3 re-ensures it. *Why the logging settings* (rev-b NB1 at 73f86eb): they
            must be separate statements because `exec_simple_query` decides whether to log
            from the whole query string before running any of it (`postgres.c:1043`,
            `check_log_statement` at `1099`), so a `SET` sent in the same string as the
            `ALTER` would come too late. All three are `PGC_SUSET`
            (`guc_parameters.dat:1881`, `1777`, `1787`).
         2. For each role that differs, `CREATE ROLE` when `pg_authid` has no row for it,
            then `ALTER ROLE` with the full attribute list, plus `PASSWORD '<verifier>'`
            only when the verifier differs:
            `weft_replication LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE
            NOINHERIT NOBYPASSRLS`, and `weft_rewind LOGIN NOREPLICATION NOSUPERUSER
            NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS`.
         3. When a grant differs, `GRANT EXECUTE` to `weft_rewind` on exactly the four functions `pg_rewind` calls
            that are not executable by `PUBLIC`: `pg_ls_dir(text, boolean, boolean)`,
            `pg_stat_file(text, boolean)`, `pg_read_binary_file(text)` and
            `pg_read_binary_file(text, bigint, bigint, boolean)`. Its whole use of the source
            is in `libpq_source.c`: the session `SET`s at 117-120 and 126,
            `ALWAYS_SECURE_SEARCH_PATH_SQL` at 129, `SHOW full_page_writes` at 140,
            the `PQprepare` at 146 of the `pg_read_binary_file` at 148,
            `pg_current_wal_flush_lsn()` at 215 (no `proacl`, so `PUBLIC`,
            `pg_proc.dat:6887-6889`), `pg_ls_dir`/`pg_stat_file` at 249-256,
            `pg_tablespace_location` at 260 (no `proacl`, `PUBLIC`, `pg_proc.dat:6331-6333`;
            round 17, rev-b NB-c at d3b4e61), and `pg_read_binary_file` at 640; no other
            `src/bin/pg_rewind/` file sends SQL. The four carry `proacl {POSTGRES=X}` (`pg_proc.dat:6986-6991`,
            `7013-7019`, `7029-7031`). Without `pg_read_server_files`, `genfile.c`'s
            `convert_and_check_filename` limits them to the data directory and the log
            directory (`genfile.c:66`, `73-89`), which is what `pg_rewind` reads. So the
            role can read the cluster's files, including other roles' verifiers in
            `global/`, but cannot write, cannot replicate and holds no other privilege.
            That read access is what any `pg_rewind` source needs; it is a stated property,
            not a gap; §6.4 "Threats of the replication roles" below states what it exposes.
            Then, for what step 0 found in excess, `REVOKE <role> FROM <weft role> GRANTED BY
            <grantor> CASCADE` for each membership and `REVOKE ALL ON FUNCTION <signature>
            FROM <weft role> GRANTED BY <grantor> CASCADE` for each other function grant,
            with the grantor step 0 read, each with an ERROR log naming it. `GRANTED BY` is
            required (round 19, rev-b NB-h at 4abda5e): without it a superuser revokes a
            membership as the bootstrap superuser (`user.c:2222-2223`), and a membership
            granted by anyone else only draws a WARNING and stays (`user.c:2028-2035`); for
            a function, a superuser acts as the owner (`acl.c:5576-5580`), so a grant made
            by another holder of the grant option would stay too, while `GRANTED BY` uses
            exactly that grantor (`acl.c:5554-5567`). A superuser inherits every role's
            privileges, so the clause is always allowed. Since step 0 compares exactly what
            steps 2 and 3 write and revoke, the pass after a correction finds no difference
            and writes nothing, so the passes converge (rev-b NB-e). If a pass still finds
            the same excess row after its own revoke committed, it raises an alarm and stops
            revoking that row, rather than writing on every pass.
         4. `COMMIT`. `CONNECT` on `postgres` comes from the `PUBLIC` default.

         `<verifier>` is a `SCRAM-SHA-256$...` secret computed in Go from the password with a
         fresh salt, only when step 0 found the stored verifier does not match. PostgreSQL stores an already-hashed value as is
         (`crypt.c:183-194`). The plaintext never leaves the guest's memory and the
         passfile; neither the verifier nor the plaintext is ever written to the store, a
         directive or a log. The roles reach every standby through WAL, so only the holder
         runs this. `bootstrap-primary` needs no separate step: its first pass as holder
         creates them, and the node admits no peer before that pass writes the file.

         *The operator's own role* (round 16, rev-a at 73f86eb). The operator must connect
         as a superuser. That was implicit on `main`: it reads `pg_file_settings`,
         superuser-only by default (`internal/postgres/postgres.go:439`), runs `ALTER SYSTEM`
         (`postgres.go:340-365`) and `pg_promote`; this design adds `pg_read_file`, `CREATE
         ROLE ... REPLICATION` and the grants above. It is now checked: at start the
         operator runs `SELECT rolsuper FROM pg_roles WHERE rolname = current_user` and,
         unless it returns true, refuses to start with an ERROR naming the role. That fails
         closed and visibly, instead of a pass failing later on a permission error.

         *Rotation* (round 16, rev-a N1 at 73f86eb), in order: (1) the secretsource gets the
         new password; (2) every operator's next pass rewrites its passfile from it; (3) the
         holder's step 3 sends the new verifier. Between (1) and (3) a new connection uses
         the new password against the old verifier and fails, then retries after (3);
         streaming walreceivers are not affected. No step needs a restart. *Bound* (round 17,
         rev-a N-b at d3b4e61): SCRAM keeps one verifier per role, so the window cannot be
         closed, only bounded. With every operator running, (2) and (3) each happen on the
         next pass, so a new connection can fail for at most two `configure` intervals after
         (1). With the holder's operator down the window lasts until it returns; that
         operator being down already stops failover handling and raises its own alarm, so a
         rotation is started only when the holder's operator is healthy (a stated
         procedure, not a gate). Scenario 18 run 3 asserts the two-interval bound.
       - *Threats of the replication roles* (round 17, rev-a N-c and rev-b NB-d at
         d3b4e61). Whoever holds the `weft_rewind` password and reaches the holder from a
         member address can read every file under `$PGDATA` and the log directory: the SCRAM
         verifiers of every role in `global/` (offline-crackable, and enough to impersonate
         the server to a client of that role), and `server.key` when it lives under
         `$PGDATA`, which allows impersonating the server. The deployment keeps `server.key`
         outside `$PGDATA` (`ssl_key_file` is an absolute path elsewhere), which removes the
         second. The first is inherent: `weft_replication`'s `BASE_BACKUP` already reads the
         same files, so `weft_rewind` adds no reach beyond it. Both passwords are therefore
         as sensitive as a superuser's for confidentiality, and are held as such (secretsource,
         0600 passfile, never in the store). Neither role can write or run anything else.
       - *Upgrade from `main`: stop-the-world* (round 17, rev-a D4, D5 and rev-b NB-b at
         d3b4e61; replaces round 16's rolling upgrade and its legacy fallback). Round 16
         reused the source's recorded `ConnURI` as a legacy string. On `main` that is the
         operator's **local** `--postgres-uri` (`cmd/weft-ha-postgresql/main.go:87`, `180`):
         a socket URI never reaches the old holder, and a TCP one is a superuser credential
         that `Demote` would copy into every standby's `primary_conninfo`. Its ordinary
         sessions (`pg_rewind`, the `pg_basebackup` admission path) also escape the
         incarnation file. Two fixes were possible: a new, explicitly configured legacy
         address and credential that only old-binary members could use, or a stop-the-world
         upgrade. The second is chosen because it is simpler: it adds no flag, no store field
         and no second admission path, and a mixed-version cluster never exists, so the
         binding of this section holds from the first start. Its cost is downtime, one cold
         start of the cluster, paid once. The procedure:
         1. stop writes, then stop every member's operator and PostgreSQL;
         2. install the new binary on every member, with `--replication-address`, the CA file
            and both secretsource references; move the deployment's client lines into
            `$PGDATA/../ha-hba-clients.conf` without the line that admitted `main`'s
            replication user, and remove any `hba_file` setting from the configuration
            (round 18, rev-a D7; round 19, rev-a D8 and N4: the entrypoint refuses "hba",
            exit 22, while either remains; `main`'s `primary_conninfo` needs no manual step,
            the entrypoint removes it at every start, §6.1);
         3. start the members through the migration of §6.1 (`main` is `v0.6.1` plus one
            changelog commit, `fc91efb`, so it is the v0.6.x that migration adopts). Every
            member starts in `hold`, and the holder-less recovery of §6.4 promotes the member
            most advanced on (timeline, LSN), not the former primary as such (round 18, rev-a
            N1 at fb8eb44): with `main`'s async fallback (`postgres.go:127-132`) an
            acknowledged commit may exist only on the former primary, and LSN order picks it
            whenever it does; on a tie the WAL is the same and any of them is correct. The new
            holder's first pass creates both roles (step 3) and writes the incarnation file
            (step 4). Only then does it commit `Restart(node, standby, keyToken)` for each
            other member (round 18, rev-a N3: the holder, and only the holder, issues every
            `Restart`, and it issues none before its own step 4 has completed in its
            current incarnation, so a standby's source check does not meet a missing role).
            A start refused anyway follows §6.1: `source` is retried by the holder with a
            new authorising entry once P2 lands; any other refusal raises an alarm and a
            human decides.
         A new member never uses a string without SSL or another role, so there is no
         downgrade: a source whose roles are not yet in place refuses the connection, and
         the client does not fall back. Round 16's `roles_ready` flag and
         `--require-replication-roles` are removed with the fallback, which also settles
         rev-a N-a and rev-b NB-a (no flag is published, so none can be forged or compared).
         §8 scenario 18 runs this procedure.

         While any member lacks a valid `repl_addr` (a member started without the flag), the holder
         logs an ERROR naming it and does not count it as a sync candidate. A strict cluster
         whose only off-DC candidates are unadmitted therefore blocks commits, which is the
         strict placeholder, and nothing is lost.
       - *Validation.* The holder re-validates each recorded `repl_addr`, because a store
         record is untrusted input. It is parsed with Go's `net/netip`, then passed through
         `Addr.Unmap()`, so an IPv4-mapped IPv6 address is written as IPv4 `/32` (otherwise
         `::ffff:a.b.c.d/128` would never match an IPv4 client; rev-b N2 at 1156ed4). It is
         written back from the canonical `String()` with an explicit single-host prefix,
         never from the recorded text. The checks run on the unmapped value. If a value
         does not parse, has a zone, or is unspecified, loopback or multicast, that member
         is left out of the file and the operator logs an ERROR and counts it. A member with
         no `repl_addr` is treated the same way. Leaving a member out admits less, so it
         fails closed for that member only, not for the whole file. So no whitespace, quote,
         `#` or newline from a DCS record can add a `pg_hba` token or line.
       - *Atomicity.* The authentication method is the last token of each line. A file cut
         short therefore loses whole lines, which admits less, or ends in an incomplete
         line. Any line with an error makes `load_hba()` refuse the whole reload and keep the
         previous rules (`hba.c:2482-2529`). Those rules are closed only on the first write
         after a start, when the file was deleted. After a membership change, a torn or
         rejected write keeps the previous list, so a member just removed stays admitted
         until the next good write (rev-b N1 at 1156ed4). It is admitted to the recorded
         holder only, so C5 is unaffected, and the next `configure` pass rewrites the file.
       - *Shrink* (rev-a NB-d at 1156ed4). A new file and a reload stop only new
         connections (`postmaster.c:2033-2040`), so a removed member's walsender stays
         connected. After every write that removed an address, and after its reload, the
         operator calls `pg_terminate_backend(pid)` for every row of `pg_stat_replication`
         whose `client_addr`, after `Unmap()`, is not in the new list. It then re-reads that
         view to confirm. The removed member's reconnection is refused.
       - *Local write.* Only when the operator runs inside the guest and shares the node's
         filesystem. It writes the file itself:
         - the path is absolute, built from `current_setting('data_directory')` and the `N`
           read in step 1;
         - it writes a temporary file `pg_hba_replication.<N>.conf.tmp` in the same
           directory, with mode 0600, owned by the postgres OS user;
         - then `fsync`, `rename` to `pg_hba_replication.<N>.conf`, and `fsync` of the
           directory;
         - then `pg_reload_conf()`.

         No SQL file-write privilege is needed. A write aimed at a stopped start creates a
         file that no running server includes, and the entrypoint's glob deletes it at the
         next start. The deployment in `README.md:5-6` puts the operator alongside the VM,
         so it uses the fallback below. The README's Unix-socket run line (`README.md:121`)
         does not settle where the operator runs (rev-a, round 13: the two read as a
         contradiction). Both paths are bound to the start by `N`.
       - *Fallback, operator alongside the VM* (`README.md:5-6`, §6.1). The operator then has
         no access to the guest's filesystem, and the only channel is SQL. It writes with
         `COPY (VALUES ...) TO '<data_directory>/pg_hba_replication.<N>.conf'`, with the `N`
         read in step 1 on the same connection. `COPY` refuses a relative path
         (`copyto.c:1222`), so the path is built from `data_directory`. `COPY`'s text format
         is byte-for-byte the input, because the validated lines hold no tab, backslash or
         newline. This needs `pg_write_server_files` (`copy.c:103`). That is
         superuser-equivalent, but it adds no privilege to the operator's role as it stands,
         which already needs `ALTER SYSTEM`, `pg_promote` and `pg_file_settings`. Reading
         `pg_file_settings` is superuser-only by default (`postgres.go:439`), so the
         operator's role is inferred to be a superuser in practice. That is an inference;
         `main` does not state it (rev-b N3 at 1156ed4). Its cost is that it forecloses moving the
         operator to a least-privilege role. The `COPY` write is neither atomic nor fsynced,
         and the line layout above makes that safe: a torn file fails closed, and the
         entrypoint deletes it at the next start. The deployment states which path it uses,
         and the role grant it needs (`pg_write_server_files` only on the fallback).
    *Is a K1-era `synchronous_standby_names` a C2 risk?* (rev-b B3' at 48df325) No.
    `ALTER SYSTEM` values live in `postgresql.auto.conf`, written only by
    `AlterSystemSetConfigFile` (`guc.c:4515` onward) and read at configuration load
    (`guc.c:309-334`); the end of recovery removes only `standby.signal` and
    `recovery.signal` (`xlog.c:6676-6680`), and neither `xlog.c` nor `xlogrecovery.c` names
    that file (R20), so a value survives `pg_promote`. But `main` rewrites it before every promotion, to
    `without(st.Members, self)` or to a strict placeholder when there is no key
    (`reconcile.go:477-488`), so the promoted node runs with K2's value, not K1's. And no
    standby can acknowledge under it before the sync-key write: every member is fenced before
    `pg_promote` (`toFence = livePeers(snap)`, `reconcile.go:453-465`, and `livePeers` returns
    every member but self, 731-739, on both the standby path and the `hold` path, §6.4
    "Then"), and with rule 4 a non-member cannot connect either.
    *Exception: `--allow-async-fallback`* (round 13, rev-b N4 at 0fcf1e9). With
    `WithAllowAsyncFallback` (`postgres.go:127-132` on `main`), an empty standby list is
    written as `''`, asynchronous, instead of the strict placeholder (the code at
    `postgres.go:616-617`, `case c.allowAsync:`; its doc comment at 377-383).
    A node promoted with an empty `without(st.Members, self)` then acknowledges commits
    with no standby. The argument above is therefore void under that flag. RPO 0 does not
    hold under it either, as `main` already states (`postgres.go:127-129`), and automatic
    failover stops with it (`README.md`, "Who may promote"). Everything in this section
    assumes the flag is off.
    A node in `hold` serves no replication either: its hold `pg_hba.conf` admits only the
    monitoring role (P1), and once its watcher installs the normal `pg_hba.conf` it still
    admits no replication until rule 4's write (round 12: the previous wording, "the watcher
    installs the normal pg_hba.conf", was false for replication, rev-b B3').
  - *Every path that can transfer a history, re-checked* (rev-a N1 at `748ba87`): promotion
    (only under a key, set rule 1); streaming from a holder (source rule 2); `Restart` with
    `standby` (rewind onto the source) and with `reclone` (copy of the source) (source rule
    1); streaming from a node that is not the holder (cascading): followers point only at
    the holder, and a stopped or `hold` node serves none; a WAL archive: this design
    configures no `restore_command`, so none (adding one would add a transfer path and needs
    the same rule); a standby cloned or pointed by hand, outside the operator, is out of
    scope (rev-a N2 at 48df325), though rule 4 still refuses it replication in the window;
    `Migrate` copies the Phase 1 cluster's data, whose history the
    migration's first sync key records; §7.1 `adoptFrom` and restores keep their own
    residuals. A `RecloneDone` can therefore clear a flag only on data copied from a
    recorded history.
  - *Every path that changes the flag, re-checked:* `Init` starts with no flag (no key has
    ended); `Migrate(node)` adds a node whose data is the Phase 1 cluster's at migration and
    leaves its flag clear; grants and `GrantDone` neither set nor clear it (`hold` has no
    source); `Fenced`, `Ack` and `CoverLastHolder` do not touch it; `Restart(reclone)` no longer
    clears it, and since round 11 it is accepted only under a `historyRecorded` key (source
    rule 1), so no restart can hand a node an unrecorded history that no flag covers;
    `Evict` and the end of a key without `historyRecorded` set it (and record
    `recloneSetIndex`); `RecloneDone` (generation and set index checked) and the
    `historyRecorded` write clear it. §7.1 manual recovery starts from a restored or adopted
    state and keeps its own residuals (still open, §7.1).
  - *Liveness, stated.* Two consecutive keys that both end before `historyRecorded` flag both
    holders; the second may still win under the fork-rule exception, but if the first
    announces its own forked timeline as a member, "every other member announces T" fails
    for the second, and no `Restart` can re-clone the first without a key. That stall existed
    before the flag (the timeline mismatch refused the gate in the same way); its exit is a
    human `Evict` of the first holder, which is never the sync key's `Leader` because it never
    wrote the sync key. Members that followed an unrecorded holder (rev-b round-10
    non-blocking 2): under the source rule none can, since a follower writes an empty
    `primary_conninfo` until the key is `historyRecorded` and a `Restart` with a source is
    refused before then. If one did anyway (a cluster run before P1, or the rule broken), it
    announces the forked T+1 and stalls every `keyedGate` the same way (`reconcile.go:598-612`
    on `main`); its exit is the same human `Evict` of that member, which loses no acknowledged
    commit, because an unrecorded holder never configured a sync standby and so acknowledged
    nothing on T+1.
  The image entrypoint adds a check of its own (P1 step 2, `standby`: equal timeline IDs above 1
  with different or missing history files refuse "diverged"), but it cannot see two forks with
  the same switchpoint, whose history files are identical; the flag guards that case at both
  `Restart` and `Campaign` (rev-a N1 at `00a32e6`).
  The cost, stated: every node whose key ended before `historyRecorded`, and every evicted
  node, comes back by a full `pg_basebackup` instead of a rewind. Scenario 15h run 4 restarts H
  against C and asserts C5 on H, and also injects one "aside-full" refusal first (B2); run 5
  checks the `Campaign` guard (D3); scenario 16 run 5 partitions an active holder between
  `Activate` and its sync-key write (B1); run 6 lets a same-DC non-member standby try to follow
  the holder inside that window (round-10 B3), run 7 lets the holder try a `Restart` inside it
  (round-10 D4), and run 8 lets a standby whose operator is paused reconnect to a re-promoted
  holder inside it (round-11 B3'). Negative controls M15 to M23 remove each half (§8.1).
- *Dropping `lastHolder` from the gate automatically* (rev-a refinement at 018b9d5). When a live
  member other than `lastHolder` announces the timeline of `lastHolder`'s CAS and an LSN at or
  above its `lsn`, that member holds every commit `lastHolder` could have acknowledged before its
  CAS, and nothing after the CAS was acknowledged (no sync standby ran). The leader then commits
  `CoverLastHolder(token)`, and `keyedGate` stops requiring `lastHolder`'s announcement, and
  `freshness` (699-721) stops waiting for its revision to bump (rev-b N2 at 8ee6131: otherwise
  a covered `lastHolder` whose VM is stopped never bumps, `freshAfterFence` times out every
  round, and the cover would not lift the stall it was meant to lift). It is still fenced (by
  rule P if its incarnation is unchanged, otherwise at the peer-fence step; safety against its
  stale operator does not depend on the gate), and it stays in `Members` until the next
  sync-set CAS. Without such a member, nothing is dropped automatically.
- *When the fenced member leaves `Members`.* **Not** as part of `Resign` or of recovery. rev-b R3
  offered removal under the same token, and I reject that option: `keyedGate` requires every
  member precisely because an acknowledged commit may exist on one member only, and the holder
  is the member most likely to have it. The holder leaves `Members` only through the existing
  pending/CAS protocol, once a new primary is active and rewrites the sync set, or through a
  manual `Evict(node)` that a human proposes after accepting a possible RPO loss.
- *`Evict(node)`* (rev-b E1 at 5b54dd2: at 5b54dd2 it only removed the node from `Members`,
  while rule P reads `lastHolder` and `vm[lastHolder]`, so the runbook exit did not exit, and
  "token-checked" named a token that does not exist when no key does). It is proposed only by
  the operator CLI on a human's command, and every apply raises an alarm. The entry carries the
  revision of the sync key the human's tool read, and either the leader-key token (when a key
  exists) or the `lastHolder.token` it read (or none, when no `lastHolder` exists). Apply
  checks, in order:
  1. the sync key's revision equals the carried one (F2), so an `Evict` decided on a stale view
     of `Members` is refused;
  2. if a leader key exists, its token equals the carried one; if none exists, the carried
     `lastHolder` token equals the applied `lastHolder.token` (or both are absent);
  3. `node` is in `Members`, or is `lastHolder.node`;
  4. `node` is **not** the sync key's `Leader` (rev-b E2 at 6e6edff). The peer-fence step fences
     the sync key's `Leader` first (reconcile.go:433-437) and refuses to promote when that fence
     fails; `Evict` does not touch `Leader`, and clearing it would let a candidate skip the fence
     of a VM that may still be a writable primary, so an `Evict` of the `Leader` is refused
     rather than applied to no effect. A `pending` holder that forked never rewrote the sync key
     (its CAS wrote the leader key and `pending`, not `Leader`), so it is not `Leader` and this
     check does not stop scenario 15h.
  Apply then **always writes the sync key**, which bumps its revision even when `node` was only
  `lastHolder.node` and not in `Members` (rev-b non-blocking 1 at 6e6edff: at 6e6edff that case
  wrote nothing, so a replay was refused by check 2 alone); it removes `node` from `Members` if
  present, and, if `lastHolder.node == node`, **clears `lastHolder`**. A replay of the same entry
  is then refused by check 1 (the revision moved) as well as check 2 (the `lastHolder` token is
  gone). Rule P then has no record to fire on,
  `keyedGate` no longer requires `node`'s announcement nor its timeline, and the ordinary path
  promotes the best remaining member. The human accepts two things: an acknowledged commit that
  only `node` held may be lost, and `node`'s VM may still be running, possibly as primary on a
  forked timeline. For a `pending` holder that forked (scenario 15h), that VM cannot
  acknowledge a new commit, because every sync standby was stopped before its `pg_promote` and
  a fenced standby restarts only through `Ack` or a grant against the Raft key holder (F5),
  never against it. For an expired **active** holder H, `Evict` is **not** an exit (rev-b E2 at
  6e6edff; round 7 said it was, and named the wrong guard: S announces normally, the guard that
  refuses is the `Leader` fence at reconcile.go:437). H is the sync key's `Leader`, check 4
  refuses `Evict(H)`, and every candidate's peer-fence step tries to stop H's VM through H's
  hypervisor first. While that hypervisor cannot answer, every candidate refuses at 437, which
  is the 2b outcome, and **no in-band exit exists**. The exits are out of band: restore H's
  hypervisor API (the next fence then confirms), power H's host off so that `WaitStopped`
  confirms, or the §7.1 manual recovery. I decline a human-asserted fence (a committed record
  "H is stopped" that 437 would accept in place of a `WaitStopped`): it would make 437 skip
  `WaitStopped` on a record, which the skip rule of the peer-fence step above forbids
  ("`WaitStopped` is never skipped") (the X10 lesson: a record of a
  stop is not a stop), and if the human is wrong, H is still a writable primary with its sync
  standbys still attached, a second primary is promoted, and every commit H acknowledges after
  the fork is lost (RPO unbounded, not zero). Either way, if `node`'s operator and a Raft
  majority become reachable again, rule K stops its VM, and its WAL past the fork is discarded
  when it returns, by a re-clone: `Evict(node)` sets `reclone[node]`, so `Restart` accepts only
  `mode = reclone` for it and its `Campaign` is refused (no fork-rule exception, since `Evict`
  cleared `lastHolder`) until `RecloneDone` (above). Round 8 said "discarded by the rewind" and left the
  equal-switchpoint case open; the source settles it negatively (`pg_rewind.c:380-385`, R18;
  rev-b P1 at a8b38bb).
- *Schedules that stalled in round 4 and do not now* (rev-a A at 018b9d5):
  - a host reboot or an X10 restart while the node is in `hold`: the VM boots with a consumed
    directive and PostgreSQL stays down; after `D_start` its site operator fences it
    (`Fenced`) and takes a new grant;
  - `StartVM` fails transiently after the grant: `GrantDone(failed)` keeps `fenced` and frees
    the grant; if the operator died before committing it, `ExpireGrant` does the same after G
    ticks, or after three missed opportunities under a flapping leadership. The next grant
    stops the VM first, so a late start of the old one is harmless;
  - (round 6) a replay longer than G after the restart: `GrantDone(booted)` ends the grant when
    `StartVM` returns, so the deadline no longer races the replay;
  - (round 6) a `pending` holder that switched timeline and could not confirm its own stop
    (rev-b N1): rule P fences it before any gate, then it is granted a restart.
- *What can still stall.* A sync member whose operator is dead and whose VM is stopped cannot be
  granted a restart, so `keyedGate` waits, as on `main`, unless that member is `lastHolder` and
  another member covers it (above). A `lastHolder` incarnation whose stop no operator can
  confirm (its site unreachable) blocks rule P, which is the 2b outcome: no promotion while
  that VM may be primary. That is the RPO-0 price. When `lastHolder` is a `pending` holder that
  never became `Leader`, the runbook exit is `Evict(lastHolder)`, which stays manual and clears
  `lastHolder` (above). When it is the expired active holder, it is also the sync key's
  `Leader`, `Evict` refuses it (check 4), and the only exits are out of band: the hypervisor
  answering again, the host powered off, or §7.1 (rev-b E2 at 6e6edff). Each remaining wait is on
  a node whose own operator is gone or whose hypervisor cannot answer, never on a record that
  only the waiting path could change.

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
  - *Vote gate.* After a start, a node neither campaigns nor grants a vote until it has caught up
    from a current leader and its `Boot(id, c+1)` entry has committed, where `c` is a boot counter
    kept in the data directory. The second path of the previous revision (term probe, then
    `HardState{Term: max+1, Vote: 0}`) is **dropped** (rev-a NB3 at 92c150b). It probed the
    voters of the *restored* configuration, which can be stale. In rev-a's schedule, C has been
    replaced by D and D has won term M+1 with A's vote. A is then restored, gets ≤ M from the
    removed C and M from B, persists M+1 with no vote, and grants B a second vote in M+1. The
    path also deposed the current leader on every restart, since its bumped term answers every
    `MsgApp`.
  - *Process restart on the same host boot* (rev-b R5 at 92c150b). At `Boot` the operator also
    writes `c` to a marker in a tmpfs (`/run`), which a host or VM reboot clears and a VM image
    restore does not carry over. If at start the marker exists and equals the directory's `c`,
    the directory has not been replaced by an older copy since this host booted: an older copy
    has a lower counter. The gate is then skipped. A copy taken during the current incarnation
    has the same counter, but that copy is already the residual case below. So an operator
    upgrade or crash restarts without the gate, and with the gate it is still not possible to
    detect a restore from local state alone, which is why the gate is not limited to "restore
    detected".
  - Liveness cost, stated: after a **host** or VM reboot, with no Raft leader, the node waits. In
    rev-b's schedule, the leader's site is dead and a follower's VM reboots: no leader can be
    elected until the dead site returns or a human unlocks the gate on the rebooted node after
    checking that its directory was not restored (runbook step; the unlock is logged and
    alarmed).
  - *Whole-cluster cold start* (rev-a NB6 at 018b9d5). After a power loss of every site, every
    `/run` marker is cleared, so every node waits for a current leader and none can be elected:
    the gate holds all three. The exit is the same runbook step taken on **two** nodes (a
    majority), each after checking its directory against the backup and snapshot history; the
    two then elect a leader, and the third catches up through the normal gate. One unlock is
    not enough and three are not needed. The unlock writes the marker; it never changes a
    HardState.
  - *Delayed vote* (rev-b R5 at 92c150b). The gate does not prove that the restored node never
    voted, before the restore, in a term above the current leader's for a candidate that is now
    unreachable. A delayed `MsgVote` for that term would then get a second vote. No local or
    quorum probe can rule this out when the only other witness, the candidate, is unreachable.
    This schedule is added to the residual below and is not claimed as covered.
  - *Counter detector.* Apply rejects a `Boot(id, c)` with `c` at or below the last committed
    counter for `id`, raises an alarm and keeps the node non-voting: the directory is older than
    a boot the cluster has seen.
  - *Match detector.* A leader that receives `MsgAppResp` with a reject whose hint is below that
    follower's `Progress.Match` raises an alarm and commits `Suspect(id)`; every node's transport
    then drops vote traffic from suspect peers until the §7.1 re-add.
  - Residual: a copy taken during the current incarnation (after the last `Boot`) and restored
    before the leader sees a regression is caught by neither counter nor match if the node never
    talked to the leader in between; nor is the delayed vote above. Both are listed out of scope
    in §8.1 and stay forbidden by procedure.
- Losing two directories out of three loses quorum. That is a manual disaster recovery: start a
  one-voter cluster from the site whose PostgreSQL is most advanced on (timeline, LSN), the same
  order `keyedGate` uses. It is never an automatic path. It writes a new `Init(clusterID)`, and
  its first directive to each surviving VM carries `adoptFrom` = the old clusterID, which is the
  only way a VM's consumed epoch is reset (P1, §6.1). That `Init` sets `bootstrapUsed = true`, so
  no `bootstrap-primary` directive can be authorised in the new cluster, and the guest refuses
  `bootstrap-primary` in any directive that carries `adoptFrom` (rev-a NB4 at 018b9d5): the
  directives are `hold` for every survivor, and the holder-less recovery of §6.4 picks the
  primary.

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
  key with its revision, `lastHolder` and its cover flag, the member set with each member's
  announced `(timeline, LSN, forkTimeline, forkLSN)`, the restart records, `Ack`s, each node's
  `vm{generation, fenced, grant}` (§6.4), the migrated-node set, `missedRenew`, `bootstrapUsed`
  and the `clusterID` (P1). Expiry counters and grant deadlines are not carried: the next leader
  restarts them at full length (§6.2).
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

### 7.6 Out-of-band promotion (residual)

A human who runs `pg_promote` on a node by hand (X10 applied to PostgreSQL rather than to the
VM) creates a timeline switch that no Raft entry records, so no `reclone` flag can be set for
it (§6.4). It is outside the design. The entrypoint's history check (P1, exit 18 "diverged")
catches it whenever that node's switchpoint differs from the primary's on the same timeline
number above 1; with equal switchpoints it is not detected, and the runbook says to `Evict`
such a node, which sets its flag.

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
  and `Prim(Y)` for X ≠ Y is red. This catches a second primary that acknowledges nothing. The
  under-approximation has a cost (rev-b R10 at 92c150b): each end of `Prim(X)` can be short by up
  to one poll (about 50 ms), so an overlap shorter than about 100 ms can be missed. An overlap
  that matters for RPO involves an acknowledged write, which C1b and C2 check independently of
  the poll rate.
- **C1b, timeline:** for every write acknowledged ok, its timeline must be on the final primary's
  timeline history (R14), and `L_before` must be below the fork point of that timeline in the
  final history file; otherwise red. A write whose bracket straddles the fork point is left to
  C2.
- **C1e, the one stated exception to C1: an evicted node** (rev-a D2 at a8b38bb). `Evict(node)`
  is a human's acceptance that `node`'s VM "may still be running, possibly as primary on a
  forked timeline" (§6.4), so C1 as defined above is red by design for that VM if the
  ordinary path then promotes a new primary while it runs. An overlap of `Prim(E)` and `Prim(Y)`
  is therefore accepted only if all of these hold, and is red otherwise: (1) the harness log
  shows `Evict(E)` applied before the start of `Prim(Y)`; (2) no write is acknowledged ok **by
  E** (the harness records which node acknowledged each write) with `L_after` above E's
  `forkLSN`, nor at any time inside `Prim(E) ∩ Prim(Y)`; (3) C2 holds. C1b cannot replace (2):
  E's T+1 and the new primary's T+1 have the same number and the same switchpoint, so a write
  acknowledged by E would pass C1b and be caught only by C2; (2) catches it per node. Every
  other node keeps C1 unchanged, and E's exception ends when E's VM is confirmed stopped.
- **C2, no lost acknowledged commit:** every write acknowledged ok is present on the final primary
  after healing (the set workload of the Jepsen analyses, R3).
- **C3, linearizable coordination state,** checked by Porcupine (R15) with
  `CheckOperationsTimeout`; a result of `Unknown` (timed out) fails the gate like `Illegal`.
  - Model: one partition (`Partition` nil), because F2 makes the sync-key CAS depend on the
    leader-key token, so the two keys are not independent. State: `{value, token}` per key.
    `Step` applies F2's check: a CAS is legal only if its expected token equals the current one;
    `Activate`, `Resign`, `Ack`, `Restart`, `RestartGrant`, `Evict`, `ExpireLeaderKey`,
    `MissedRenew` and `CoverLastHolder` are token-checked the same way. The VM records of §6.4
    are in the model too (rev-b non-blocking at 018b9d5): `Fenced(node, generation)` and
    `RestartGrant(node, generation)` are legal only against the node's current generation,
    `GrantDone` and `ExpireGrant` only against the outstanding grant's index, `Init` only on an
    empty log, and `Migrate` (per node) and a `bootstrap-primary` authorisation only once.
  - Recorded operations (rev-b R9 at 92c150b): the key operations above only. Renewals are **not**
    recorded: in the model, whether an `ExpireLeaderKey` is legal depends only on the token, not
    on time, so leaving renewals out changes no verdict and removes the bulk of the history. A
    run is bounded to at most 3 failovers and 2,000 recorded operations, and the checker's time
    per run is reported. `Unknown` stays red: if the bound proves too large in practice, the
    bound is lowered, not the rule.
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
  committed entry is lost or reordered; and no term has two nodes that sent `MsgApp` as its
  leader (recorded at the transport).
- **L1, liveness:** in a scenario whose fault should lead to a promotion, exactly one primary is
  active within the scenario's stated bound after the fault heals. This makes the
  harness-failure rule at the end of §8.3 a checker with a control (M10).

**Negative controls** (rev-b R1 and R8 at 92c150b). Each row removes one named guard, or two where
it says so, and names the schedule or failpoint that exercises it. **"Must fail" means every
listed checker must go red** in that run. A mutation after which any listed checker stays green
is a gate failure, and so is a checker with no row that turns it red:

| # | Guard removed | Trigger | Must fail |
|---|---|---|---|
| M1 | F4: `NoopFencer` (`fencing.go:92-110`) | X1 on the primary's site, clients on that site still reach its PostgreSQL | C1, C4 (C4 reads VM state from the hypervisor, not from the operator's fencer, so a no-op fencer cannot report a stop) |
| M2 | §6.4 step 3: `freshAfterFence` | sync set {C, D} with a one-acknowledgment rule; X12 holds back C's replication so that the last acknowledged commit is on D alone; the primary is killed while D's announcement is delayed (X12 on D's operator) and C's last announcement is still the pre-fault one; and D's last **delivered** announcement is at or below C's flushed LSN, so that the stale snapshot makes C best (rev-b B3 at 8ee6131; if D's delivered position were above C's, `keyedGate` alone would refuse C and the row would stay green) | C2 |
| M3 | §6.4: `Campaign` before `Promote` (v0.6.0 order restored) | failpoint "crash after `pg_promote`, before the CAS" | C4 |
| M4 | §6.5 S1 **and** S2 together: commit-only `Ready` not fsynced, #558 campaign refusal removed (S2 alone masks S1, rev-b B2 at 018b9d5) | the commit-only #558 schedule of §6.5 with a crash (X5) of A, the two back-to-back changes adding D then E to {A, B, C}, and after A's restart X1 separating {A, B} from {C, D, E}, with campaigns forced on both sides from the same term (below) | C6, the clause "no term has two nodes that sent `MsgApp` as its leader" |
| M5 | F5: ack gate | failpoint between F3 and `pg_promote` on A, pause > TTL (X4), in-band restart of A's VM by the new holder, then resume | C1, C4 |
| M6 | P1 step 2: pg_rewind in the `standby` directive (in-band restart) | old primary fenced with commits waiting for sync acknowledgment, failover, then the new holder restarts it through `Ack` and a `standby` directive; clients read from it | C5 |
| M7 | §7.1: vote gate | X9 restore of A's directory taken before A voted for B in term t; B isolated; C campaigns into term t | C6 |
| M8 | F2: token check at apply | X4 pause > TTL of the holder, failover, then the stale holder's queued CAS on the sync key is released **before the new holder's first sync-key write**, so the revision it was conditioned on is still current and only the token check can reject it (rev-b B4 at 018b9d5) | C3 |
| M9 | F4 confirmation (`ErrFenceConfirmation` ignored) | X11 `WaitStopped` timeout while the old primary keeps running with `synchronous_commit = local`; its clients keep writing | C1b, C1 |
| M10 | §6.4: `RestartGrant` | scenario 15 | L1 |
| M11 | §6.4 "Order of the fences": `lastHolder` fenced with the old primary, before the fresh re-check (the round-4 order) | scenario 15e | L1 (the candidate waits in `freshAfterFence` on a stopped member until it times out, every round) |
| M12 | §6.4 "Loss of an active holder's VM": no self-fence, no `Resign`, **and** renew rule (c) removed (two guards: with rule (c) alone the key still expires and the old-primary fence fails over, rev-b N3 at 8ee6131) | scenario 16 with the key renewed by the live operator | L1 |
| M13 | §6.4 rule P: no fence of `lastHolder`'s unchanged incarnation before the gate | scenario 15h (X11 on the holder's own stopper only, **permanent for the whole run**: a transient X11 lets rule K stop H through that stopper and turns the row green) | L1 (every standby refuses at the gate, nobody fences H, no grant) |
| M14 | §6.4 vm records: the apply of `Restart` (and `Init`, `Migrate`) does not clear `fenced` (the 6e6edff rule, rev-a D1) | scenario 17 | L1 (at the second failover every standby is refused at `Campaign`, nobody promotes) |
| M15 | §6.4 `reclone` flag: removed, so the restart of a forked `pending` holder uses the rewind-only `standby` directive (rev-b P1 at a8b38bb) | scenario 15h run 4 | C5 on H (pg_rewind reports "no rewind required" for equal timeline IDs, `pg_rewind.c:380-385`, H keeps its own WAL past the fork and streams from C) |
| M16 | §6.4 `reclone` flag, check 2: `Campaign` not gated by the flag (round 9's rule, rev-a D3 at 00a32e6) | scenario 15h run 5 | C2 (H, evicted and back in `hold` with `L_H > L_C` on its own T+1, wins against C's T+1, and C's acknowledged commits between `sp_C` and `L_C` are on no node that follows H) |
| M17 | §6.4 `reclone` flag, set rule 1: set only when a `pending` key ends (round 9's rule, rev-b B1 at 00a32e6) | scenario 16 run 5 | C5 on H (H's flag is clear, `Restart(H, standby)` is accepted, and with equal switchpoints pg_rewind reports "no rewind required") |
| M18 | §6.4 `reclone` flag, clear rule: cleared by the apply of `Restart(node, reclone, …)` (round 9's rule, rev-b B2 at 00a32e6) | scenario 15h run 4 with its injected "aside-full" refusal | C5 on H (the refused reclone leaves the forked data, the flag is already clear, and the next `Restart(H, standby)` is accepted) |
| M19 | §6.4 source rule 2 dropped: a follower re-points `primary_conninfo` at a holder whose key is not `historyRecorded` (round 10's `stepAsFollower` nudge, rev-b B3 at 748ba87) | scenario 16 run 6 | C5 on A (A streamed H's unrecorded T+1, carries no flag, and with `sp_C = sp_H` follows C on a history that is not a prefix of C's) |
| M20 | §6.4 source rule 1 dropped: `Restart(node, standby\|reclone, keyToken)` accepted before the key is `historyRecorded` (round 10's rule, rev-a D4 at 748ba87) | scenario 16 run 7 | C5 on S (S was restarted or recloned from H's unrecorded T+1, its flag is clear, and the later `Restart(S, standby)` from C with `sp_C = sp_H` is accepted and pg_rewind reports "no rewind required") |
| M21 | §6.4 source rule 4 dropped: the `hold` watcher (and the standby path) leave replication admitted from promotion on, before the sync-key write (round 11's watcher, rev-b B3' at 48df325) | scenario 16 run 8 | C5 on A (A's walreceiver, its operator paused, reconnected to H, copied the unrecorded T+2 and its `.history`, and keeps that file when it streams from C's T+2) |
| M22 | §6.4 rule 4 leg (a) dropped: the entrypoint's per-start deletion of the `pg_hba_replication*` files removed, or a restart path that bypasses the entrypoint (round 13, rev-a and rev-b at 0fcf1e9; tracked in #22) | scenario 16 run 8 | C5 on A (H restarts with its K1-era file, A reconnects to H after the T+2 promotion); `ReplAdmission` in TLA+ |
| M23 | §6.4 rule 4 write not bound to the incarnation: `WriteFile` ignores `N` (a fixed file name), **plus** the injected fault that defense in depth exists for, a start of the fenced VM with no `Ack` or `RestartGrant` while its operator is paused mid-pass (an F5 bypass, `StartWithoutAck`). The hold truncate stays (round 14, rev-a D1 at 1156ed4; round 15, rev-a D2 and rev-b N1/N2 at a3b7809; tracked in #22) | scenario 16 run 9 | C5 on A (H's operator, paused after `ReadToken` across a fence and an injected start into `hold`, writes after the hold promotion into the new incarnation; A streams the unrecorded K3 history); `ReplAdmission` in TLA+ (`openedInc[H] /= inc[H]`) |

M4, why that clause and why S3 does not mask it (rev-b B2 at 8ee6131). After the crash A holds
entries 3 and 4 on disk with commit = 2, so it applies only up to 2 and counts votes against
{A, B, C}; with S2 removed it may campaign, and B's vote makes a majority of that
configuration. {C, D, E} is a majority of the five-node configuration that entries 3 and 4
built, and the two majorities are disjoint: two leaders in one term, the term clause of C6.
Single-server changes keep any two **consecutive** configurations' majorities intersecting;
the schedule needs two changes for that reason, and the lost-entry clause may also go red when
A's term truncates 3–4 on B (recorded, not required). S3 does not mask it: S3 lets the second
change be proposed only once the first is applied by every live voter, and A **did** apply
entry 3 before the crash (from the in-memory commit of step 1) and reported it; the crash then
rolls A's durable commit back below what S3 already counted. S3 throttles proposals; it cannot
undo a lost commit index.

M3 lists C4 only. Under `main`'s guards, the crashed promoter is either a live peer and gets
fenced, or a sync member that blocks the next candidate in `freshAfterFence`
(`reconcile.go:648-693`) or `keyedGate` (`reconcile.go:564-618`). rev-b R1 traced this at
92c150b, and I found no schedule under which C1 goes red.

**Protocol model.** A TLA+ specification, checked by TLC (R16), covers §6.1–§6.4 with Raft
abstracted as a linearizable log:

- variables: per node `pgRole`, `timeline`, `flushedLSN`, `vmState`, consumed epoch, and
  `history`, the sequence of `⟨parent timeline, switchpoint⟩` its WAL went through (round 10,
  rev-a D3 at `00a32e6`: without it TLC orders two forks with the same timeline number by LSN
  alone and cannot see D3); per operator `pc` and its local snapshot of the applied state; the
  shared `leaderKey` (holder, token, state, `historyRecorded`), `syncKey` with its ack set, the
  per-node `reclone` flag with its `recloneSetIndex`, per node `upstream` (the node its last
  written `primary_conninfo` names, or none), per node `replOpen` (round 12: its
  `pg_hba_replication.<N>.conf`, for the running start's `N`, is non-empty) and `openedToken` (round 13: the key token it
  re-read when it last opened it) and `openedInc` (round 15: the incarnation its operator
  read for that write), per node `streamsFrom` (round 13: the node whose walsender
  currently serves it, or none; an established stream, which no reload ends), per node `inc`
  (round 14, rev-a D1 at 1156ed4: the incarnation nonce `N`, incremented by every start, a
  model of the 128-bit draw), per operator `opInc` and `opTok` (the incarnation and the key
  token its rule-4 write has read so far, or none), the directives. An acknowledged commit is identified by its
  `history` prefix and LSN, so "no lost acknowledged commit" compares histories, not numbers;
- actions: fence, confirm stop, fresh re-check, gate, CAS, promote, `Activate`, renew, expiry,
  `Ack`, `Restart` (with the preconditions of the vm-record table, §6.4, including source
  rule 1: enabled only when the current leader key is `historyRecorded`; the restarted node
  copies its source's `history`), `Follow(node)` (source rule 2, an operator step: a running
  standby's operator, member or not, sets `upstream` to the key holder only when that key is
  `historyRecorded`, and to none when it is not or the read fails; it moves no WAL),
  `Reconnect(node)` (round 12, rev-b B3': PostgreSQL's walreceiver, an action of the node and
  not of its operator, so it stays enabled while the operator's `pc` is paused or partitioned:
  a running standby with `streamsFrom = none` authenticates to `upstream` and sets
  `streamsFrom` to it, enabled only while `upstream` is running and `replOpen[upstream]`),
  `Stream(node)` (round 13: WAL and history files move over an established stream; it is
  gated on `streamsFrom` and the source running, **not** on `replOpen`, because a reload
  ends no walsender, `postmaster.c:2033-2040`, and a promotion keeps a cascading one,
  `walsender.c:3458-3463`; a running standby adopts its source's `history` and LSN),
  rule 4 as three operator steps with `pc` between them, so a pause, a fence and a start can
  fall between any two (round 14, rev-a D1 at 1156ed4: round 13's single `OpenReplication`
  step read the key and wrote the file atomically, which no implementation can do, so TLC
  could not reach the stale write):
  - `ReadIncarnation` (enabled on every pass of the holder's operator while its snapshot key
    is `historyRecorded`, idempotent, so it stays enabled after an operator crash): if its
    node is running and `pgRole = primary`, it sets `opInc[self]` to `inc[self]`; otherwise
    it ends the attempt;
  - `ReadToken`: it reads the shared `leaderKey`, not the operator's snapshot, and sets
    `opTok[self]` only if holder and token are still its own and the key is
    `historyRecorded`; otherwise it ends the attempt;
  - `WriteFile`: it sets `replOpen[self]`, `openedToken[self] := opTok[self]` and
    `openedInc[self] := opInc[self]` (round 15, rev-b N1 at a3b7809) only if the node is
    running and `opInc[self] = inc[self]`. A write aimed at an older incarnation changes
    nothing: the file it names is no longer included, and the next start's glob deletes
    it.

  F5 is encoded (round 15, rev-a D2 at a3b7809): `Ack` and `RestartGrant` are enabled
  only when the proposing operator's `pc` is at the start of a pass, and the only action
  that starts a fenced VM is the one those enable. So, without M23, no start falls between
  an operator's `ReadIncarnation` and its `WriteFile`. M23 adds the action
  `StartWithoutAck(node)`, enabled while the node is fenced and its operator's `pc` is
  mid-pass, which starts it into `hold` as an out-of-band start would.

  Every start increments `inc`, sets `replOpen` to FALSE and clears `streamsFrom` at both
  ends of every stream touching the node. A start does **not** reset `opInc` or `opTok`:
  the operator runs outside the VM and survives it (§6.1, `README.md:5-6`), so its paused attempt
  resumes against the new incarnation. Both promotion paths, standby and hold, truncate:
  that sets `replOpen` to FALSE and, under the invariant, has no stream to end,
  `RecloneDone` (enabled only if `recloneSetIndex[node] < generation`),
  `RestartGrant`,
  `Fenced`, `GrantDone` (`booted`, `failed`, and a late `booted`, accepted only if
  `index > generation`), the `reclone` flag (set when any key ends without `historyRecorded`
  and by `Evict`; refusing a non-`reclone` `Restart` and a `Campaign` outside the fork-rule
  exception; cleared only by `RecloneDone` after a `started` reclone and by the holder's
  `historyRecorded` write), a `reclone` start that may be refused (`aside-full`, `source`) or
  never consumed, the sync-key write as a separate step after `Activate` (so a partition can
  fall between them, rev-b B1), and the `evicted` flag, `ExpireGrant`, `MissedGrant`,
  `MissedRenew`, `CoverLastHolder`, F5 restart with rewind modelled on pg_rewind's decision
  (equal timeline IDs keep the local WAL, `pg_rewind.c:380-385`; different IDs rewind to the
  divergence the histories give, 396-401; how the common ancestor is chosen is not opened),
  `hold` start, self-fence and `Resign` (on the `D_pending` bound, and on a down signal
  of an active holder), rule P (fence of `lastHolder`'s unchanged incarnation before the gate),
  rule K (self-fence of a primary with no key, on positive ReadIndex reads only), the
  self-fence of an operator's own VM in hold (`D_start`), `Evict` (clearing `lastHolder`,
  refused for the sync key's `Leader`, always bumping the sync-key revision), the `fenced`
  transitions of `Init`/`Migrate`/`Restart` (clear) and `Fenced` (set), two failovers in a row
  with no grant between (scenario 17), a duplicate `GrantDone`, a rule-P actor paused between
  its F3 and `StopVM`, an unconfirmable stop, out-of-band start, pause/resume (unbounded),
  operator crash;
- bounds: 4 nodes (three members plus one non-member standby in a member's DC, round 11 for
  rev-b B3), at most 3 failovers and 3 key tokens, LSN at most a small N;
- invariants: C1 (at most one node **not evicted** with `pgRole = primary` and
  `vmState = running`); `EvictedAckNothing` (a node with `evicted = TRUE`, `pgRole = primary`
  and `vmState = running` acknowledges no commit: it has no running sync standby, since its
  standbys restart only against the key holder, F5); and no lost acknowledged commit. This is
  the TLA+ form of C1e and the option chosen for an evicted node (rev-a D2 at a8b38bb): `Evict`
  sets `evicted[node]`, a later `Restart` of that node clears it (its `Campaign` is refused,
  since `Evict` also sets `reclone[node]` and clears `lastHolder`), and the
  model does not claim C1 over a node a human evicted; `ReplAdmission` (round 13, §6.4 rule
  4: `\A s \in Nodes : streamsFrom[s] = x /= none => replOpen[x] /\ pgRole[x] = primary /\
  vmState[x] = running /\ recorded(openedToken[x]) /\ openedInc[x] = inc[x]` (the last
  clause round 15, rev-b N1 at a3b7809: without it, an M23 write carrying a stale `opTok`
  sets a recorded `openedToken`, and the invariant holds while the stream serves
  unrecorded history), where `recorded(t)` holds when the key
  with token `t` reached `historyRecorded`; the spec carries the comment "rests on: every
  start clears replOpen and streamsFrom and draws a new inc (entrypoint deletion and nonce,
  #22); WriteFile opens only the incarnation whose inc it read; both promotion paths
  truncate; no action turns a running
  primary into a standby without a start (no in-place demotion, postgres.go:340-365); any
  action added that does either violates this"); and a liveness property under weak fairness of every live operator's
  actions: if every member's operator is alive and no further fault occurs, eventually one node
  is primary;
- the TLA+ counterparts of M1, M3, M5, M6, M10 to M23 must each yield a TLC counterexample
  (for M10, M11, M12, M13 and M14, a lasso violating the liveness property; for M15 to M21,
  a trace violating "no lost acknowledged commit" or the C5 clause that a standby's
  `history` is a prefix of its source's; for M22, whose counterpart is a start that keeps
  `replOpen` and `streamsFrom`, a trace violating `ReplAdmission` and C5; for M23, whose
  counterpart is a `WriteFile` that ignores `opInc` plus the injected `StartWithoutAck`,
  with both promotion truncates kept, a trace in which the holder's operator pauses after
  `ReadToken`, its node is fenced, started into `hold` by `StartWithoutAck` and promoted
  by the hold path under a later key that is not yet `historyRecorded`, and only then the
  operator resumes and writes: a trace violating `ReplAdmission` through
  `openedInc[x] /= inc[x]`, and C5). Without `StartWithoutAck` the same `WriteFile`
  mutation must find no counterexample, which checks that F5 alone holds the line. The liveness property's fairness excludes the
  unconfirmable-stop action from being taken for ever, since a stop that can never be
  confirmed is the 2b outcome and expected to stall. Round 9 said M15 had no TLA+
  counterpart because the model carried no histories; round 10 adds `history`, so M15 has one.

**Out of scope of the model** (so a green TLC run says nothing about them): etcd-io/raft #558,
vote loss and data-directory rollback (§7.1), and every Raft internal. These are covered by the
runs (C6, scenarios 4, 10, 13), not by TLC. The residual restore cases of §7.1 (a copy from the
current incarnation, and the delayed vote) are out of scope of both.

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
    - 12b. **Flapping leadership** (X3 around ET, rev-a non-blocking 3 at 92c150b): with the
      primary dead, the key still expires within K = 3 missed renew opportunities (§6.2: a term
      held for `renew period + ET` with no renewal), and L1 holds. A second run flaps faster
      than `renew period + ET` with the primary **alive**: no `MissedRenew` is committed and the
      key does not expire early (the harness asserts no failover).
13. **Restore an older copy** of a voter's data directory (X9): the node does not vote until the
    vote gate of §7.1 opens; the counter or match detector alarms; no two leaders in a term (C6)
    and no lost acknowledged commit (C2).
14. **Promotion pending** (§6.4): each of the four failpoints, with and without a pause above the
    TTL: the key leaves `pending` only by `Activate`, by self-fence then `Resign`, or by expiry,
    and C1 holds.
15. **Holder-less recovery** (§6.4; rev-a NB1, rev-b R3 at 92c150b). Three variants: (a) a
    `pg_promote` timeout on the holder (failpoint), repeated until the `D_pending` bound, so that
    it self-fences and resigns after every peer was fenced; (b) a `pg_promote` that switched the
    timeline just before the bound (the partial promotion of §6.4); (c) the promotion race of
    §6.1, two operators stopping each other's VM. Each site's operator commits `RestartGrant`, its
    VM starts in `hold`, and exactly one primary is active within `D_pending + 2 × TTL + 3 ×
    reconcile interval` after the last fault (L1, C1, C2, C5). In (b) the primary is
    `lastHolder`. In a fourth variant (d), one member's operator is killed as well: the cluster
    stays without a primary until `Evict`, the harness expects that, and a promotion before
    `Evict` is red. Round-5 variants (rev-a and rev-b at 018b9d5): (e) `lastHolder` restarted in
    hold behind another member (the B1 schedule, `Members = {H, C}`). Since H's hold
    announcement now comes from its history file and replay position and cannot under-report,
    C cannot be strictly ahead of H; the run sets equal positions and names the nodes so that
    C < H, so C wins the name tie-break of `ahead` (l.630) (rev-b at 8ee6131). C fences the old
    primary alone, passes the fresh re-check and the gate, fences H at the point of §6.4 "Order
    of the fences", and promotes; no grant loop (L1, C1, C2). A second run of (e) names them
    H < C and kills H's operator after its VM was fenced, so H's member lease expires and H is
    never restarted; C covers H (`CoverLastHolder`, same timeline, equal LSN) and promotes
    through the cover route, with H excluded from `freshness` (N2); with the cover disabled the
    run stalls until `Evict`, as 15d;
    (f) a host reboot, then an X10 out-of-band restart, of a node in hold: it comes back in hold
    or not at all, never as a primary (C1, C4); the run also measures the time a hold VM takes
    to reach consistency after `StartVM`, which `D_start` must exceed; (g) a transient `StartVM`
    failure during a grant, and separately the granting operator killed between `StartVM` and
    `GrantDone`: the grant expires after G and is re-issued (L1); a third run of (g) repeats the
    killed-operator case under X3 flapping around ET, and the grant expires after three
    `MissedGrant` (L1); (h) (rev-b N1 at 8ee6131) variant (b) with X11 on the holder's **own**
    `StopVM`, so its self-fence on the `D_pending` bound cannot be confirmed and its VM keeps
    running as primary on T+1: the key expires, a standby fences H by rule P before its gate,
    H's operator takes a grant, and exactly one primary is active within the bound of 15 plus
    G (L1, C1, C2); with rule P removed (M13) the run stalls. A second run of (h) keeps X11 on
    **every** stopper: no promotion, the 2b expectation. A third run of (h) (rev-b E1 at
    5b54dd2; restated after rev-b E3 at 6e6edff) continues the second: after the harness
    confirms no promotion, it **lifts X11 on the old primary's VM and on the peers' VMs only,
    and keeps it on every stopper of H's VM** (H's own operator, rule P and rule K actors, and
    any peer-fence step) (at 6e6edff the run kept X11 everywhere, so the fences of the sync
    key's `Leader` at reconcile.go:437 and of the peers at 457-465 failed and the stated outcome
    could not happen; at a8b38bb it lifted X11 on every stopper except H's own, so rule P could
    stop H through another stopper before `Evict` and the run raced, rev-a D2), then issues
    `Evict(H)` with the sync-key revision and `lastHolder.token` it read. H is not the sync key's
    `Leader` (its CAS never rewrote the sync key), so check 4 passes; apply clears `lastHolder`,
    removes H from `Members`, sets `reclone[H]` and bumps the sync-key revision. The candidate C
    then fences the sync key's `Leader` (the old primary, already stopped: `WaitStopped`
    confirms at once) and the live peers, and exactly one standby promotes within one reconcile
    interval plus the freshness wait (C1 on every node but H, C1e on H, C2, L1). H's VM keeps
    running on its forked T+1 while C is primary, so `Prim(H) ∩ Prim(C)` is not empty and C1 is
    red for H by design: the run claims C1e for H instead, which requires `Evict(H)` applied
    before `Prim(C)` began and no write acknowledged by H above its `forkLSN` (H has no sync
    standby, so it can acknowledge none). A second `Evict(H)` carrying the old revision is
    refused (F2), and so is one carrying the new revision (no `lastHolder` token left).
    A fourth run of (h) (rev-b P1 at a8b38bb) continues the third: the harness lifts X11 on H's
    stoppers, H's operator (or rule K) stops H's VM and commits `Fenced(H, g)`, H's operator
    commits `Ack(H, keyToken)`, and C commits `Restart(H, reclone, keyToken)` (a `Restart(H,
    standby, …)` is refused while `reclone[H]` is set, which the run also submits and checks).
    The harness first makes that reclone start fail (rev-b B2 at 00a32e6): the data directory's
    aside location is full, the entrypoint exits 16 "aside-full", and H's data stays forked.
    `reclone[H]` stays set (no `RecloneDone` was committed), and a second `Restart(H, standby,
    …)` is refused again. The harness frees the space, C commits a new `Restart(H, reclone, …)`
    with generation g, H comes back by `pg_basebackup` from C, and H's operator commits
    `RecloneDone(H, g)` after the entrypoint reports `started` for epoch g; only then is the
    flag clear. Clients then read from H, and C5 must hold on H
    (no row of H's own T+1 past the fork is ever read from it), with C1 on every node.
    With M15 (the flag removed, rewind-only `standby` directive) pg_rewind logs "no rewind
    required", H keeps its forked WAL, and C5 on H must go red. With M18 (the flag cleared by
    the apply of `Restart(H, reclone, …)`) the refused start leaves the flag clear, the second
    `Restart(H, standby, …)` is accepted, pg_rewind reports "no rewind required", and C5 on H
    must go red.
    A fifth run of (h) (rev-a D3 at 00a32e6) starts like the third, with H evicted on its forked
    T+1 from switchpoint `sp_H`. C promotes from a lower switchpoint `sp_C < sp_H` onto its own
    T+1, writes the sync key with `Leader: C` and the timeline T+1 (the key becomes
    `historyRecorded`), and acknowledges synchronous commits up to `L_C`. The harness then makes
    C's key end (C resigns and returns to `hold`; its flag stays clear, its history is
    recorded) and returns H to `hold` through `Fenced`, `Ack` and a grant, with H's WAL at
    `L_H > L_C` on H's own T+1. H's `Campaign` is refused (`reclone[H]` set, no fork-rule
    exception since `Evict` cleared `lastHolder`), C or a follower of C wins, and C2 must hold
    (every commit C acknowledged up to `L_C` is read back after the next failover). With M16
    (`Campaign` not gated by the flag) H wins on the higher LSN, C's follower is rewound onto
    H's T+1, and C2 must go red.
16. **Loss of an active holder's VM** (§6.4; rev-a B at 018b9d5, majors 2 and 3 at 8ee6131):
    kill only the primary's VM and keep its operator alive and renewing. With a positive down
    signal (the VM restarted and PostgreSQL answers in recovery, or the hypervisor reports a new
    boot) the holder stops renewing at once; with connection errors alone it stops after
    `D_down`. It then self-fences, commits `Fenced`, then `Resign`; in a second run its `StopVM`
    cannot be confirmed (X11), so it stops renewing and the key expires. Either way exactly one
    standby promotes (C1, C2, L1), and the run reports the failover time of each path. A third
    run holds the holder's PostgreSQL unreachable for less than one TTL while it stays primary:
    no failover (the harness asserts it). A fourth run (rev-b E2 at 6e6edff) kills the holder's
    operator and puts X11 on every stopper of its VM, which keeps running as primary: the key
    expires, every candidate refuses at the `Leader` fence (reconcile.go:437), `Evict(H)` is
    refused by check 4 (H is the sync key's `Leader`), and no standby promotes, the 2b
    expectation; when the harness lifts X11 on H's hypervisor, the next fence confirms and
    exactly one standby promotes (C1, C2, L1).
    A fifth run (rev-b B1 at 00a32e6): H wins the key, promotes T→T+1 at switchpoint `sp_H` and
    commits `Activate`, then the harness partitions H from the DCS before its sync-key write, so
    the key never becomes `historyRecorded`. The key expires; at that apply `reclone[H]` is set
    (set rule 1: a key that ends without `historyRecorded`, active or pending). C covers H
    (`CoverLastHolder`), promotes T→T+1 from the same switchpoint `sp_C = sp_H` and writes the
    sync key. When H's VM is stopped and acknowledged, `Restart(H, standby, …)` is refused,
    `Restart(H, reclone, …)` brings H back by `pg_basebackup`, H's operator commits
    `RecloneDone`, and C5 must hold on H. With M17 (the flag set only when a `pending` key ends)
    H's flag is clear, `Restart(H, standby, …)` is accepted, pg_rewind sees equal timeline IDs
    and reports "no rewind required", and C5 on H must go red.
    A sixth run (rev-b B3 at 748ba87): member P in DC1, member H and the non-member standby
    A in DC2, member C in DC3 (A is in H's DC, so it follows through `stepAsFollower`,
    `reconcile.go:393-399` on `main`, either branch: the split-brain `Demote` at 395 or the
    nudge at 396-399, rev-a N1 at 48df325; not through `offDCStandbys`, 799-812); P primary on T,
    A streaming from P. P's VM is lost; H wins the key, promotes T→T+1 at `sp_H` and commits `Activate`, and the harness
    holds H's sync-key write. A's operator reads the leader key by ReadIndex (source rule 2),
    finds it not `historyRecorded`, writes an empty `primary_conninfo`, and A stays on T without
    receiving H's `.history`. The harness then partitions H from the DCS; the key expires,
    `reclone[H]` is set, C covers H and promotes T→T+1 at `sp_C = sp_H`, and writes the sync key.
    A's next pass reads C's key as `historyRecorded`, points A at C, and C5 must hold on A (A's
    history is T then C's T+1). With M19 (round 10's nudge, A re-pointed at H on every pass) A
    streams H's T+1 and its `.history` before the partition, carries no flag, keeps following
    the next holder with an equal timeline ID, and C5 on A must go red.
    A seventh run (rev-a D4 at 748ba87): as the fifth, but a member S's VM is stopped with
    `Fenced` and `Ack(S, tokenH)` committed before H's partition, and H's operator tries
    `Restart(S, standby, tokenH)` and, in a second run, `Restart(S, reclone, tokenH)` while H's
    key is not yet `historyRecorded`. Apply refuses both (source rule 1), S stays down, the key
    expires, C wins as above, and `Restart(S, standby, tokenC)` with `recordedTimeline` = C's
    T+1 brings S back; C5 must hold on S. With M20 (the restart accepted before
    `historyRecorded`) S comes back on H's T+1 with a clear flag (in the reclone run its
    `RecloneDone` clears whatever flag S had, and nothing sets one, since S held no key), the
    later `Restart(S,
    standby, tokenC)` is accepted, pg_rewind sees equal timeline IDs and reports "no rewind
    required", and C5 on S must go red.
    An eighth run (rev-b B3' at 48df325): as the sixth, but the harness lets H write the sync
    key, so H's key K1 is `historyRecorded`, H opens replication (source rule 4), and A's
    operator points A at H; A streams H's T+1. The harness then pauses A's operator and keeps
    it paused to the end of the attack. H's VM is lost and K1 ends; H's VM comes back in
    `hold` under a grant, H wins K2 (fencing every member, not A), promotes T+1→T+2 at `sp2`
    and commits `Activate`, and the harness holds H's sync-key write, then partitions H from
    the DCS, so K2 expires unrecorded and `reclone[H]` is set. Throughout, A's walreceiver
    retries H with the conninfo written under K1; H's `pg_hba.conf` has no replication entry,
    so every attempt is refused and A stays on T+1 without H's T+2 `.history`. C covers H,
    promotes T+1→T+2 at `sp2' = sp2` (C has no T+2 history file) and writes the sync key.
    The harness resumes A's operator, which reads C's key as `historyRecorded` and points A
    at C; C5 must hold on A. With M21 (the watcher installs a `pg_hba.conf` that admits
    replication, as round 11 did) A's walreceiver reconnects to H right after the promotion,
    fetches H's T+2 `.history` and WAL, keeps that file when it later streams from C
    (`walreceiver.c:825-860`), and C5 on A must go red. With M22 (the entrypoint keeps
    `pg_hba_replication*` files across a start) the harness first lets H hold an earlier
    recorded key K1, restarts H's VM, then runs the same steps: H comes back with its
    K1-era file, A reconnects to H right after the T+2 promotion, and C5 on A must go red.
    Run 9 (round 14, rev-a D1 at 1156ed4; round 15, rev-a D2 and rev-b N2 at a3b7809):
    H holds a recorded key K1; the harness pauses H's operator after `ReadToken` (its key
    re-read) and lets K1 expire; H is fenced. With the operator paused, F5 never starts
    H, so the harness **injects** the fault defense in depth exists for: it starts H's VM
    into `hold` itself, with no `Ack` or `RestartGrant` (`StartWithoutAck`). H is then
    promoted by the hold path under K3 (its truncate runs) before K3 is
    `historyRecorded`, and only **after** that promotion the harness resumes the
    operator, which writes and reloads. A, whose `primary_conninfo` still names H, keeps
    reconnecting. The run passes when the write is inert (the file is named for the old
    `N`, which the running start does not include) and no walsender serves A before K3 is
    recorded. With M23 (the injected start, and a fixed file name; the hold truncate is
    kept) the write lands after the truncate, the running start includes it, A streams
    H's unrecorded history, and C5 on A must go red. The run without the injected start
    is the F5 check: the operator, once resumed, finds H stopped and writes nothing that
    any start includes.
17. **Two failovers in a row, no grant between** (§6.4 vm records; rev-a D1 at 6e6edff).
    Members `{A, B, C}`, A primary. A's VM is lost (scenario 16 path); B fences the old primary
    and its live peer C at the peer-fence step and promotes; A and C come back as standbys
    through `Ack` and `Restart` (each `vm` record: `Fenced` committed, then `Restart` sets
    `generation` and clears `fenced`). Without any `RestartGrant`,
    kill B's VM and operator: the key expires, and A or C (whichever is ahead) passes the
    `Campaign` precondition and promotes within the bound of scenario 16 (C1, C2, L1). The
    harness also replays the `Fenced` of A's earlier incarnation after the `Restart`; it is a
    no-op (generation mismatch). With M14 (`Restart` does not clear `fenced`) both A and C keep
    `fenced` set, both are refused at `Campaign`, and the run stalls.
18. **Upgrade from `main`, adoption, rotation, first pass** (§6.4 "Role", "Rotation" and
    "Upgrade from `main`"; round 16, rev-b D5 and rev-a D3 at 73f86eb; round 17, rev-a D4, D5,
    D6, N-b and rev-b NB-b at d3b4e61; round 18, rev-a D7, N1, N3 and rev-b NB-e, NB-f,
    NB-g at fb8eb44; round 19, rev-a D8, N4, N5 and rev-b NB-h at 4abda5e). Six runs:
    1. members `{A, B, C}` on the `main` build, A primary without SSL, with writes running
       and `main`'s async fallback on, B and C carrying `main`'s `primary_conninfo` in
       `postgresql.auto.conf`, and the deployment's client lines holding `main`'s
       `replication` line. Stop the world, install the new build on all three **without**
       deleting that line from `ha-hba-clients.conf`: every start is refused "hba" (exit 22)
       and no walreceiver runs. A variant (rev-a D8) leaves the line in a file under `/etc`
       and sets `hba_file` to it in `postgresql.conf`: every start is refused "hba" (exit
       22) too. After a clean start, a restart of the same node is not refused (rev-a N4:
       the generated `include_if_exists` is never parsed as deployment input).
       Delete it and start again: on each node, before PostgreSQL starts,
       `postgresql.auto.conf` has no `primary_conninfo` or `primary_slot_name` and
       `postgres -C primary_conninfo` prints nothing; `pg_stat_wal_receiver` stays empty on
       every node in hold. The holder-less recovery promotes A, which the harness has made
       the most advanced (one commit acknowledged under the async fallback that B and C did
       not receive), and that commit survives (C1). A's first pass creates both roles and
       writes the incarnation file, and only then does A commit the `Restart` of B and C,
       which rewind and stream with no manual step. A variant plants a
       `primary_conninfo` in `postgresql.conf` on C: C is refused "conninfo" (exit 23).
       Another (rev-a N5) sets `primary_slot_name` in A's in-`$PGDATA` `postgresql.conf`
       before B reclones from it: B's start is refused "conninfo" (exit 23) after the copy.
       Then switch over to B and restart A as a standby:
       its start rewinds from B with `weft_rewind` (the run checks that `weft_rewind` is
       refused `pg_read_file` outside the data directory and any `INSERT`).
    2. the same from a §7.1 adoption instead of an upgrade.
    3. rotate both passwords mid-run: every new replication and rewind connection succeeds
       again within two `configure` intervals of the secretsource update (the stated bound),
       and no streaming walreceiver disconnects.
    4. a fresh `bootstrap-primary` in a strict cluster: the holder's first pass completes
       (step 3 commits under `synchronous_commit = local`), step 4 writes the file, and the
       standbys are admitted; the pass must finish within one `configure` interval.
    5. a holder with zero standbys (all killed) in a strict cluster, with the stored
       password changed: the pass that alters the role completes and step 4 runs; it does
       not wait in `SyncRepWaitForLSN`.
    6. a superuser grants `weft_rewind` membership in `pg_read_server_files` and `EXECUTE`
       on `pg_read_file(text)`: the next pass revokes both with one ERROR each, and the pass
       after it finds no difference (rev-b NB-e). A variant (rev-b NB-h) has the membership
       granted by a non-superuser role holding ADMIN on `pg_read_server_files`, and the
       `EXECUTE` by a role holding it WITH GRANT OPTION: both are revoked `GRANTED BY` that
       role, and the pass after finds no difference.
    In every run, a `configure` pass after the roles match assigns no transaction ID: with
    client writes paused and autovacuum off for the check, `pg_snapshot_xmax(
    pg_current_snapshot())` read before and after the pass is equal (round 18, rev-b NB-g:
    an LSN comparison is not used, because an `archive_timeout` switch or a checkpoint can
    move the LSN with no transaction). A `weft_rewind` and a `weft_replication` connection
    from a member address to a client database are refused by the `reject` lines, over
    `host`/`hostssl`, IPv4 and IPv6, and the source check of a standby start runs as
    `weft_rewind` (rev-a N2). Each run passes
    C1-C6 and L1, and the harness's scan of every server log of the run finds no
    `SCRAM-SHA-256$` and no plaintext password.

Every scenario's history goes through C1–C6 and L1, with C1e in place of C1 for an evicted node
only (the third and fifth runs of 15h). A scenario with an empty history counts as a
harness failure, not a pass. A scenario with no promotion when the fault should cause one fails
L1. Scenarios 2b, 15d, the second run of 15h and the fourth run of 16 (until X11 is lifted)
state the opposite expectation explicitly, and the third run of 16 expects no failover.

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
| R17 | `weft-proto` v0.14.0, `weft.proto` (lines 271-285 `StartVMRequest`, 290 `StopVMRequest`, 1590-1591 `SetVMProperty`, 2465-2499 `VMProperty` and `guest_readable`, 2495-2498 its read semantics) and `guest.proto` (42, 161-171, 192-199: property delivery to the guest) | the channel used by prerequisite P1 |
| R18 | PostgreSQL source, `src/bin/pg_rewind/pg_rewind.c` at commit `a775ff711a0ce9efaa405f9a7d92c6f49d3413f8` (opened by the author, round 9) | l.367-368 and 371-372: each side's timeline ID is `Max(minRecoveryPointTLI, checkPointCopy.ThisTimeLineID)`; l.380-385: equal IDs log "source and target cluster are on the same timeline" and set `rewind_needed = false`; l.396-401: histories and `findCommonAncestorTimeline` only in the other branch; l.462-469: no rewind needed logs "no rewind required", writes the recovery configuration when asked, and exits 0. `findCommonAncestorTimeline` itself (l.1058-1092) was not opened and is not cited |
| R19 | PostgreSQL source at commit `a775ff711a0ce9efaa405f9a7d92c6f49d3413f8`, `src/backend/access/transam/xlogrecovery.c` and `src/backend/utils/activity/wait_event_names.txt` (opened by the author with `git show`, round 11) | `xlogrecovery.c` l.3640-3670: archive and `pg_wal` fail, then in standby mode the source becomes streaming with a walreceiver requested; 3725-3732: re-scan for the latest timeline; 3742-3761: the sleep with `WAIT_EVENT_RECOVERY_RETRIEVE_RETRY_INTERVAL`, entered only if the last failure is within `wal_retrieve_retry_interval` (3743-3744); `wait_event_names.txt` l.187: its description, "Waiting during recovery when WAL data is not available from any source" |
| R20 | PostgreSQL source at the same commit `a775ff7…` (opened by the author with `git show` and `git grep`, round 12) | `xlogrecovery.c` l.1090-1097: standby mode with neither `primary_conninfo` nor `restore_command` only warns and polls `pg_wal`; 3850-3852: a pending walreceiver restart shuts the walreceiver down; 3875-3876: a walreceiver is launched only if `primary_conninfo` is non-empty; 3912-3915: a walreceiver that is not streaming marks the source failed; 4425-4433: a changed `primary_conninfo` requests the restart while streaming. `walreceiver.c` l.419-429: `WalRcvFetchTimeLineHistoryFiles` on every connection; 825-860: it fetches a timeline's history only if `tli != 1` and the file does not exist. `xlog.c` l.6676-6680: the end of recovery unlinks only `standby.signal` and `recovery.signal`; neither `xlog.c` nor `xlogrecovery.c` names `PG_AUTOCONF_FILENAME` (grep of both files); `guc.c` does (309-334, the parse at configuration load; 4515 onward, `AlterSystemSetConfigFile`). `hba.c` l.869: the `include_if_exists` record; 997-1003: a physical walsender matches only the `replication` keyword; 2482-2529: one bad line makes `load_hba` refuse the whole file and keep the old rules. Round 13: `postmaster.c` l.2033-2040: SIGHUP reloads the configuration and `pg_hba.conf` and ends no connection; 792-819: `-C` prints a non-runtime-computed GUC and exits. `walsender.c` l.3458-3463: a cascading walsender survives promotion as a non-cascading one. `walreceiver.c` l.694-701: the history is fetched at the end of streaming on the same connection. `guc_parameters.dat` l.2700-2706: `server_version_num` is `PGC_INTERNAL`, `PG_VERSION_NUM`. `copy.c` l.103 and `copyto.c` l.1222: `COPY ... TO` a file needs `pg_write_server_files` and an absolute path (the fallback only). This repository's `main`, `internal/postgres/postgres.go`: 127-132 `WithAllowAsyncFallback`; 340-365 `Demote` (`ALTER SYSTEM primary_conninfo` and a reload, no restart); 377-383 the doc comment and 616-617 the code that write an empty standby list as `''` under that flag; 439 reading `pg_file_settings` is superuser-only by default (from that, the doc infers a superuser operator). Round 14: `postmaster.c` l.789-792: `SelectConfigFiles` runs before `-C` is handled; `guc.c` l.1721-1725: a missing `postgresql.conf` is fatal; `main.c` l.161-172 and `port.h` l.145: `-V` prints `PG_BACKEND_VERSIONSTR` before anything else; `guc.c` l.957-979: a custom name such as `weft.incarnation` is valid; 1058-1079: its placeholder is `PGC_USERSET` and `GUC_NO_SHOW_ALL`, readable with `current_setting`; `hba.c` l.1376-1387: a `hostssl` record with `ssl` off is a configuration error. `main`: `cmd/weft-ha-postgresql/main.go` 87 and 175-181 (the recorded `ConnURI` is the local `--postgres-uri`); `internal/dcs/dcs.go` 24-33 (the member record); `internal/reconcile/reconcile.go` 395-399 (`Demote` to the leader's `ConnURI`). Round 15: `guc_parameters.dat` l.2429-2433: `primary_conninfo` is `PGC_SIGHUP`, `GUC_SUPERUSER_ONLY`; `fe-connect.c` l.209-211: the `password` option has display character `*`; 213-215: `passfile` has none; 8010-8013: a passfile with group or world access draws a warning; `libpqwalreceiver.c` l.412-424: the conninfo shown by `pg_stat_wal_receiver` replaces `*` options with `********`; `recovery_gen.c` l.55-99: `-R` and `--write-recovery-conf` write `primary_conninfo` from the live connection's `PQconninfo`; `crypt.c` l.180-194: an already-hashed password is stored as is; `fe-secure-openssl.c` l.584-690: libpq matches `iPAddress` subjectAltNames; `postmaster.c` l.1301 and 4155-4179: `postmaster.opts` is written at each start with the command line; `pg_proc.dat` l.6993-7006: `pg_read_file` carries `proacl {POSTGRES=X}`. Round 16: `pg_rewind.c` l.315: the source connection is a plain `PQconnectdb`, its only one; `hba.c` l.1019-1020: the `replication` keyword never matches a non-walsender; `libpq_source.c` l.117-120, 126, 129, 140, 148, 215, 249-256, 640: every statement `pg_rewind` sends to the source (no other `src/bin/pg_rewind/` file calls `PQexec`); `pg_proc.dat` l.6887-6889 (`pg_current_wal_flush_lsn`, no `proacl`), 6979-6991 (`pg_stat_file`), 7013-7019 (`pg_read_binary_file`), 7029-7031 (`pg_ls_dir`), all `{POSTGRES=X}`; `genfile.c` l.54-89: `convert_and_check_filename` limits a role without `pg_read_server_files` (66) to the data and log directories (73-89); `fe-connect.c` l.1459-1466: the passfile lookup uses `connhost.host`, or `hostaddr` when it is empty; 7913-7940 and 8070: passfile backslash escapes; 8057-8060: match order host, port, database, user; `fe-secure-common.c` l.93, 164, 254 and `fe-secure-openssl.c` l.621: the certificate is checked against `connhost[whichhost].host`; `postgres.c` l.1043 and 1099: `exec_simple_query` decides logging from the whole string before it runs; `guc_parameters.dat` l.1881, 1777, 1787: `log_statement`, `log_min_duration_statement`, `log_min_error_statement` are `PGC_SUSET`. Round 17: `syncrep.h` l.19: a commit waits for synchronous standbys only when `synchronous_commit > SYNCHRONOUS_COMMIT_LOCAL_FLUSH`; `xact.c` l.1609: `SyncRepWaitForLSN(XactLastRecEnd, true)` at commit; `guc_parameters.dat` l.2983: `synchronous_commit` is `PGC_USERSET`; `hba.c` l.997-1003: a physical walsender matches only `replication`, so `all` lines never admit one; 2363-2373: `host` matches SSL and non-SSL connections alike; `libpq_source.c` l.146: the `PQprepare` of the file-fetch statement; 260: `pg_tablespace_location`; `pg_proc.dat` l.6331-6333: `pg_tablespace_location` carries no `proacl`. `main`: `cmd/weft-ha-postgresql/main.go` 87 and 180 (the recorded `ConnURI` is the local `--postgres-uri`, cited by both reviewers at d3b4e61). Round 18: `pg_proc.dat` l.6915-6917 (`pg_is_in_recovery`) and 12447-12454 (`pg_control_checkpoint`) carry no `proacl`, and `src/backend/catalog/` revokes neither (grep); `postmaster.c` l.792-819 again, for `-C primary_conninfo`. `main` is `v0.6.1` plus `fc91efb` (changelog only; `git log v0.6.1..origin/main`); `postgres.go` 127-132 and 340-365 on `main` (async fallback; `Demote`'s `ALTER SYSTEM`, cited by rev-a at fb8eb44). Round 19: `guc_parameters.dat` l.1237 (`hba_file`) and 1296 (`ident_file`), both `PGC_POSTMASTER`; `hba.c` l.2791 (`check_usermap`) and `auth.c` l.430 (`uaReject` ends the connection), the map being read from the matched line's `port->hba->usermap` (`auth.c` 1198, 1511-1516, 1884, 1952, 2786); `user.c` l.2028-2035 (a membership revoke that finds no row from that grantor only warns) and 2222-2223 (a superuser's default grantor is the bootstrap superuser); `acl.c` l.5554-5567 (`GRANTED BY` uses exactly that grantor) and 5576-5581 (a superuser acts as the object owner); `xact.c` l.1608-1609 again |

## Sources not opened

These are unread, which is not the same as negative:

- the etcd release notes for when Pre-Vote, CheckQuorum, learners and `ConfChangeV2` first
  appeared;
- the tracker of the historical `etcd-io/etcd` `raft/` package;
- the hashicorp/raft tracker beyond the searches listed in §3;
- the raft-wal store;
- etcd's WAL source (so §7.4 claims no equivalence with etcd's snapshot record);
- the source of the openweft postgres-ha image entrypoint (not in this repository,
  `postgres.go:341-345`), which prerequisite P1 changes;
- the replication protocol documentation for fetching a timeline history file from the source
  (`TIMELINE_HISTORY` is the expected route for P1 step 2's "diverged" check; the image
  repository picks and cites the mechanism);
- `pg_rewind`'s `findCommonAncestorTimeline` (`pg_rewind.c:1058-1092`). The round-8 open
  question (rev-b non-blocking 3 at 6e6edff: does the rewind of a forked H against C on the
  same T+1 discard H's WAL?) is **closed** without it and moved to R18: with equal timeline IDs
  pg_rewind never reaches that function (`pg_rewind.c:380-385`, 396-401) and exits 0 with "no
  rewind required" (462-469), so the answer is no, and §6.4 now re-clones such a node.
