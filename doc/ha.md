# Consensus-Lease High Availability (HA) Cluster

Datalevin servers can run as a HA cluster, which combines two pieces:

* the normal Datalevin data path for user data, WAL replay, and snapshot copy
* a separate consensus-backed control plane that decides which node is allowed
  to accept writes for one database

The result is a single-writer HA design. Each HA database has exactly one
authoritative write leader at a time. Followers replicate from that leader and
can serve reads, but they do not accept writes unless they are safely promoted.

See also:

* [WAL and durability](wal.md)
* [Server/client mode](server.md)
* [Jepsen test suite](../jepsen/README.md)

## What This Mode Is For

Consensus-lease HA is meant for:

* automatic failover with one write leader per database
* read-capable followers
* static, operator-managed membership
* safety-first behavior when the system is uncertain

Currently, it is not trying to be:

* multi-leader replication
* automatic failback to the old leader
* dynamic peer discovery or automatic membership management
* consensus replication of every user transaction

The data path still uses Datalevin's WAL and snapshot machinery. Consensus is
used to decide who may lead, not to replicate every user write.

## Mental Model

The easiest way to understand the design is to separate three layers.

### 1. Data plane

The data plane is the Datalevin database itself:

* user transactions append to the leader's local WAL
* followers copy and replay WAL records in order
* if a follower falls behind beyond retained WAL, it bootstraps from a
  snapshot and then resumes WAL replay
* replica progress is tracked with replica floors so WAL retention stays safe

Consensus-lease HA requires WAL. HA opens force `:wal? true` and use the
`:strict` WAL durability profile by default.

This part is described in more detail in [wal.md](wal.md).

### 2. Control plane

The control plane stores HA authority:

* the current lease owner
* the current leader term
* the leader endpoint
* the leader's last applied LSN
* the authoritative membership hash

The current control-plane backend is `:sofa-jraft`, based on [this
library](https://github.com/sofastack/sofa-jraft).

### 3. Local runtime state machine

Each database on each node keeps a local role:

* `:follower`
* `:candidate`
* `:leader`
* `:demoting`

Those roles are local runtime states. The node still needs the control plane to
prove that its local view is current before writes are allowed.

## Configuration

All HA options are per database.

```clojure
{:db-identity "orders-prod"
 :ha-mode :consensus-lease
 :ha-node-id 2
 :ha-members
 [{:node-id 1 :endpoint "10.0.0.11:8898"}
  {:node-id 2 :endpoint "10.0.0.12:8898"}
  {:node-id 3 :endpoint "10.0.0.13:8898"}]

 :ha-lease-renew-ms 5000
 :ha-lease-timeout-ms 15000
 :ha-promotion-base-delay-ms 300
 :ha-promotion-rank-delay-ms 700
 :ha-max-promotion-lag-lsn 0
 :ha-demotion-drain-ms 1000
 :ha-clock-skew-budget-ms 100

 :ha-client-credentials
 {:username "ha-replica"
  :password "secret"}

 :ha-fencing-hook
 {:cmd ["/usr/local/bin/dtlv-fence"]
  :timeout-ms 3000
  :retries 2
  :retry-delay-ms 1000}

 ;; Control-plane authority (exact V2 shape)
 :ha-control-plane
 {:backend :sofa-jraft
  :group-id "ha-prod"
  :local-peer-id "10.0.0.12:7801"
  :raft-dir "/var/lib/datalevin/orders/ha-control/10.0.0.12-7801"
  :voters [{:peer-id "10.0.0.11:7801" :ha-node-id 1 :promotable? true}
           {:peer-id "10.0.0.12:7801" :ha-node-id 2 :promotable? true}
           {:peer-id "10.0.0.13:7801" :ha-node-id 3 :promotable? true}
           {:peer-id "10.0.0.21:7801" :promotable? false}]
  :rpc-timeout-ms 2000
  :election-timeout-ms 3000
  :operation-timeout-ms 5000}}
```

The HA maintenance loop prefers to place the control-plane Raft leader on the
data leader's voter. This removes command forwarding between the two leaders;
Raft quorum replication is still required. Alignment uses the committed lease
and the `:ha-node-id` mapping above, and runs outside write publication.

Transfers are best effort: the target must be a live current voter, and the
lease must have more than two election timeouts plus the clock-skew budget
remaining. Attempts are at least three election timeouts apart (minimum one
second). Alignment is skipped if active leases in one control group have
different owners. JRaft may briefly interrupt command processing during a
transfer; the existing command retries handle that transition.

The options that matter most for understanding the design are:

* `:db-identity`
  A stable database identity. Snapshot/bootstrap checks depend on it.
* `:ha-members`
  The static data-node membership list used for replica and promotion ordering.
* `:ha-control-plane`
  The authoritative voter configuration. Promotable voters must map exactly to
  the `:ha-members` node IDs.
* `:ha-fencing-hook`
  Required for safe promotion on promotable nodes.
* `:ha-client-credentials`
  Needed when internal HA traffic cannot use the built-in default account.

Important validation rules:

* `:ha-node-id` must be a positive member of `:ha-members`.
* `:ha-members` must be unique and deterministic by ascending `node-id`.
* `:ha-lease-timeout-ms` must be at least `2 * :ha-lease-renew-ms`.
* `2 * :ha-clock-skew-budget-ms` must fit inside the stale-leader window
  `(:ha-lease-timeout-ms - :ha-lease-renew-ms)`.
* promotable control-plane voters must map exactly to the `:ha-members`
  `node-id`s
* `:ha-control-plane :raft-dir` must be a non-blank durable path for each
  local SOFAJRaft authority. The server runtime fills this in under the DB root
  when omitted; direct control-plane APIs require it explicitly.
* the fencing hook shape must be valid
* if `:ha-client-credentials` is supplied, it must be a non-blank username and
  password pair

Witness topologies are supported by making a control-plane voter
`{:promotable? false}`. A witness contributes to quorum but never becomes a
Datalevin write leader.

Each local control-plane voter owns four scheduled timers for elections,
votes, leader step-down and snapshots. They wake at their configured deadlines.
Stopping a voter releases its timers while other voters in the JVM continue
to run. See the [idle CPU and failover measurements](measurements/ha-clock-reads-2026-12-08/scheduler.md).

## Main Design Idea

The control plane grants a time-bounded lease to one node. That node renews
the lease periodically and caches the result locally. Request admission checks
the cached lease state:

* local role must be `:leader`
* cached lease owner must still be the local node
* cached leader term must still match the local leader term
* cached lease window must still be valid
* the node must not be in `:demoting`

If any of those checks fail, writes are rejected.

Before appending WAL data, the server checks the cached lease again, including
observation freshness and the local lease deadline with its admission margin.
This check does not issue a `readIndex` request. After committing locally under
the configured WAL durability policy, the server confirms that commit's LSN
with the authority. Normally it renews the lease, checking the authoritative
owner and term and publishing the watermark before returning success. A queued
transaction cannot cross into a different local runtime or lease term. If
confirmation fails after the local
commit, the result is indeterminate because the commit has already happened.

Eligible concurrent KV and Datalog requests share the server's write-group
queue. Each physical group performs cached admission, one WAL/native commit,
and at most one LSN-publishing lease renewal, then releases its callers. This
amortizes local durability and authority costs across the group. The renewal follows
local commit so it never advertises uncommitted state; acknowledgments wait for
the renewal, not for the next periodic timer tick.
Eligible server Datalog writes can share a commit with either `:strict` or
`:extra` durability. Explicit transactions, shared-WAL stores, and embedded HA
writes retain their individual paths. An uncontended server write still pays
one authority renewal unless its LSN is already confirmed.

If a fresh cached authority observation already covers the committed LSN under
the same database identity, local owner, term, and runtime, the group skips the
renewal and its admission lock. It rechecks this condition after acquiring the
lock as well, allowing a publication completed while it was waiting to cover
the group. All cached lease admission checks still apply. A fresh lease alone,
or a local applied watermark ahead of the authority watermark, is insufficient.

The periodic renew loop remains active, including when there are no writes.
Write groups also renew the lease when needed to confirm their committed
`leader-last-applied-lsn`. This publication preserves the promotion floor when
the old leader cannot be reached. It does not replicate WAL data: with the
default zero promotion-lag limit, a published higher watermark can block
promotion until a sufficiently caught-up candidate is available. A nonzero
promotion-lag allowance explicitly permits promotion behind that known floor.

## Normal Operation

### Follower behavior

A follower continuously tries to converge on the leader:

1. Read the current lease and discover the leader endpoint.
2. Pull WAL records starting at the follower's next LSN.
3. Apply those records in order.
4. Publish replica-floor progress so retention stays safe.
5. If WAL is missing, switch to snapshot bootstrap and then resume WAL replay.

Consecutive new data records from a fetch share a WAL write group and one LMDB
transaction. Each record retains its own LSN, term, and WAL framing. Under strict
durability the whole group reaches durable WAL before LMDB materialization;
the applied floor advances only after the LMDB transaction commits. A restart
can recover durable records left ahead of that floor. Schema and catalog changes,
existing local LSNs, and shared-WAL stores use individual replay. A batch may
extend a segment beyond its configured size limit, as a single large record can.

Replica-floor progress reports normally run at most once per second.
Idle followers send a heartbeat every ten seconds, shortened to one third of
the leader's replica-floor TTL when expiration is enabled. This heartbeat
interval also caps the progress-report interval. A leader endpoint or term
change, or a backward local-floor reset, triggers an immediate report.
Failed or skipped updates remain eligible for
retry. Older leaders that do not return their TTL retain reporting on every poll.

If there is no valid WAL or snapshot source, the follower enters an explicit
degraded state instead of guessing.

### Leader behavior

A leader does two jobs at once:

* serve normal reads and writes
* periodically renew its lease and publish fresh `leader-last-applied-lsn`

If lease renew fails, the owner/term changes, membership becomes inconsistent,
or the renew loop stalls too long, the node stops admitting writes and demotes.

### Read behavior

Ordinary Datalog and application KV reads on a consensus HA database
require a leader with a fresh authority observation and a valid lease.
The server pins one LMDB snapshot through admission, execution and response
encoding. Before sending each frame it checks the current lease, term, owner
and database identity. The lease must confirm the payload LSN of that
snapshot. Another commit can advance the database while a confirmed read
finishes. A rejection during streaming discards the partial result.

Explicit read transactions keep the same snapshot across requests. The
client can redirect a default read to the leader before the callback starts.
Once started, the callback stays on its original server and socket. The
server checks authority again before acknowledging close. If that check
fails, the transaction raises `:ha/read-rejected` even if the last read
succeeded. The client does not replay the callback.

Explicit write transactions validate their base when they acquire the
writer and can then read their own staged changes.

### Reading from a follower

Use `:ha-min-lsn` to request a confirmed snapshot from a specific endpoint.
The value is a positive WAL log sequence number for the same database.
For example, after a write on the leader, use its applied LSN as a lower
bound for a read on a follower.

```clojure
(let [floor (:last-applied-lsn (d/txlog-watermarks (d/datalog-kv leader)))]
  (d/with-read-transaction [db follower {:ha-min-lsn floor}]
    (d/pull db [:balance] 1)))
```

The endpoint must satisfy both the LSN and the client's transaction floor.
A follower needs a fresh observation of the current leader's valid lease,
successful replay from that term covering the snapshot, and no outstanding
replication error. It may lag newer writes. After a leadership change it can
take a new replicated write before followers qualify again.

If the endpoint is behind or cannot confirm the snapshot, the open fails
with `:ha/read-rejected` before the callback starts. Retry later or request
a read on the leader. The client never silently redirects a read with an
explicit LSN requirement. Older servers and databases without consensus HA
cannot confirm this option. Use ordinary reads for standalone replicas.
Nested requests can reuse a confirmed snapshot only if it meets their floor.

Replication probes, log transfer and maintenance remain available on
followers. Watermark probes read the local payload, persisted replay progress
and LMDB commit markers on one revision. The full HA watermark report
includes `:ha-local-max-tx` and `:ha-local-payload-lsn` from that revision.
Lease observations, WAL files and runtime counters remain live.

Snapshot transfer reads its metadata from the captured file before streaming.
The payload LSN determines the replay point, even if the source has advanced
or its retention floor differs.

There is no separate "read-only replica client" API. If you want read-only
enforcement for a user, use RBAC and grant only
`:datalevin.server/view` permission.

## Promotion and Failover

When followers decide the lease has expired, they do not all promote
immediately. Promotion is deliberately conservative.

### Candidate flow

A candidate promotion attempt follows this chain:

1. Wait for a deterministic delay based on `:ha-node-id` rank.
2. Confirm local membership matches the authoritative membership hash.
3. Check promotion lag against `:ha-max-promotion-lag-lsn`.
4. Re-check lag right before CAS using the freshest reachable information.
5. Attempt a compare-and-set lease acquisition in the control plane.
6. If CAS wins, run the fencing hook.
7. Only after fencing succeeds does write admission open.

This ordering matters. Datalevin does not treat lease acquisition alone as
enough to start writing.

### Why the deterministic delay exists

The delay does not decide who is leader. The control-plane CAS still decides
that. The delay exists to reduce avoidable contention and make races easier to
reason about and debug. Nodes use the same deterministic member ordering, so a
healthy cluster converges quickly and predictably.

### Why fencing exists

The lease tells the new leader that it has won. Fencing helps make sure the old
leader is no longer able to cause trouble in the real world.

Datalevin requires a fencing hook on consensus-lease HA nodes. The hook runs on
the CAS winner before the node begins accepting writes. If the hook fails,
promotion is not considered safe enough for write admission.

The hook receives environment variables describing the old leader, new leader,
observed term, and stable operation identifiers:

* `DTLV_DB_NAME`
* `DTLV_OLD_LEADER_NODE_ID`
* `DTLV_OLD_LEADER_ENDPOINT`
* `DTLV_NEW_LEADER_NODE_ID`
* `DTLV_TERM_CANDIDATE`
* `DTLV_TERM_OBSERVED`
* `DTLV_FENCE_OP_ID`
* `DTLV_FENCE_SHARED_OP_ID`

The important operational rule is idempotence. Retries must be safe.

## WAL Gaps, Rejoin, and Degraded Followers

Follower recovery is a major part of the design, because failover is not the
only interesting HA event.

### Rejoin

After a restart, open the Datalog database with the node's own
`:ha-node-id` and `:ha-control-plane` settings, including `:local-peer-id`.
A replication peer can open the underlying store first to check watermarks
or fetch WAL records. Until the local authority starts, application reads
and writes receive a retryable `:ha/read-rejected` or `:ha/write-rejected`
with reason `:authority-unavailable`. If this persists, check that the
Datalog open completed with the correct settings for this node.

When a stopped node comes back:

* it rejoins as a follower
* it does not auto-fail back to leadership
* it catches up through WAL replay if possible
* if retained WAL is gone, it bootstraps from a snapshot and then resumes WAL
  replay

That behavior applies even when the restarting node used to be the old leader.

### Snapshot bootstrap

Snapshot bootstrap is not "just copy files and hope". The follower verifies:

* database identity matches
* manifest data is well-formed
* copied payload passes integrity checks
* replay resumes at the expected next LSN

If the snapshot is malformed, copied from the wrong database, or the replay
continuity check fails, the follower rejects the bootstrap source.

### Degraded mode

If a follower cannot find a valid source for WAL or snapshot recovery, it moves
into explicit degraded mode. That keeps the healthy cluster available while
making the broken follower visibly non-promotable until recovery is possible.

## Safety Rules

The design is easiest to trust if you keep the core fail-closed rules in mind.

### One database, one lease owner

Leadership is scoped per database, not per server process. Different databases
may have different leaders.

### No write admission without fresh local proof

Datalevin does not extend a lease locally after renew failure. If the renew
loop cannot maintain confidence, writes stop. A cached authority read is trusted
for at most one renew interval plus one additional renew interval (or the
larger configured write-admission margin), capped by the lease timeout. With
the defaults, a stalled renew is treated as stale after about 10 seconds from
the last successful authority read, not after the full 15 second lease timeout.

### Membership drift is treated as unsafe

Each node derives a membership hash from `:ha-members` plus the promotable
control-plane voter mapping. That derived hash must match the authoritative
hash. If it does not, promotion and write admission fail closed.

### Promotion is blocked for lagging nodes

With the default `:ha-max-promotion-lag-lsn 0`, a node must be fully caught up
to auto-promote.

### Write acknowledgement and RPO

Consensus-lease HA uses asynchronous pull replication. A successful write means
the current leader applied the transaction locally under an active lease and
confirmed its physical group's LSN with the authority. It does not mean a
quorum of data nodes has durably replicated that transaction.

The control-plane lease records `leader-last-applied-lsn`. Each committed server
write group ensures that this watermark covers its LSN before acknowledging its
requests, reusing a valid cached confirmation or publishing through one lease
renewal. Write confirmation and periodic renewal share one in-flight publication
per leader runtime and term. Requests for higher LSNs coalesce into the next
publication; each write waits for proof covering its own LSN. The periodic loop
can reuse a successful publication from within the renew interval, retaining
its original observation time and local lease deadline, and renews during idle
periods.

Promotion uses the maximum LSN proven by the authority lease and reachable
member watermarks.
With the default zero promotion-lag allowance, losing the only copy of an
acknowledged write blocks automatic promotion instead of permitting a leader
behind that floor. Replication lag therefore affects failover availability.

Durability and failover still depend on:

* follower pull lag, visible through `:ha-follower-source-last-applied-lsn` and
  local `ha-watermark`/`txlog-watermarks`
* the promotion-lag allowance: a nonzero `:ha-max-promotion-lag-lsn` permits
  promotion behind the known floor, with possible loss of acknowledged writes
* local WAL durability and storage survival. Consensus-lease HA requires
  `:strict` or `:extra` durability; `:relaxed` is rejected by option validation

When a former leader rejoins as a follower and its local WAL is ahead of the
authority-confirmed LSN, `ha-watermark` reports a conservative upper bound:

* `:ha-rejoin-unconfirmed-local-tail?`
* `:ha-rejoin-unconfirmed-local-tail-lsn-count`
* `:ha-rejoin-unconfirmed-local-committed-lsn-count`
* `:ha-rejoin-unconfirmed-local-durable-lsn-count`
* `:ha-rejoin-authority-confirmed-lsn`

These fields mean "local records beyond the authority floor existed on this
node". If snapshot bootstrap or divergent WAL repair replaces that local tail,
the count is the operator-visible upper bound on records discarded from that
rejoining node. It is not proof that client-visible data was lost cluster-wide;
another survivor may already have had those records.

### Clock skew is part of the safety model

Consensus-lease HA assumes bounded clock error. Datalevin therefore includes a
clock-skew budget and pause path. If skew grows beyond the configured safety
window, auto-failover pauses rather than guessing.

### No auto-failback

Once a new leader is established, the old leader does not automatically take
leadership back when it returns. It rejoins as a follower.

## What Clients Should Expect

Client behavior is intentionally simple:

* normal Datalevin remote APIs still apply
* ordinary one-shot writes may be retried or redirected as leadership changes
* stale-leader write failures are explicit and retryable
* use `:ha-min-lsn` for an explicit read on a synchronized follower
* default reads may retry on another HA endpoint before a snapshot opens

The retry behavior is bounded rather than open-ended:

* the client probes the currently known endpoints
* if none accepts the write yet, it can retry the same endpoint set in later
  rounds
* retryable HA rejections can carry a `:ha-retry-after-ms` hint for transient
  states such as `:demoting` or `:fencing-pending`; the client uses that as a
  minimum delay between rounds when it is larger than the configured base delay
* the rounds stop when a leader accepts the write or the client's
  `:ha-write-retry-timeout-ms` budget is exhausted

This is important because leader failover is not instant. With the default
control-plane settings, election and promotion convergence is normally measured
in hundreds of milliseconds to seconds, not microseconds.

The normal HA cluster client story is therefore:

* connect to the leader if you want normal write traffic
* connect to a follower and supply a minimum LSN for replica reads
* use RBAC if you need a user to be read-only
* tune `:ha-write-retry-timeout-ms` and `:ha-write-retry-delay-ms` if your
  failover environment needs a longer or shorter write retry window; the
  default timeout is derived from HA lease timeout and promotion timing
* expect `open-transact` / `open-transact-kv` themselves to retry across known
  HA endpoints before a write session is established
* do not expect an already-open explicit remote write transaction to hop to a
  new leader after `open-transact` / `open-transact-kv`; once opened, it stays
  pinned to its original server session

## How The Design Is Verified

Datalevin's HA verification is layered. This document describes the design, but
the repo also contains several layers of executable checks.

### Unit and integration tests

Important HA test layers in `test/datalevin/` include:

* `ha_control_test.clj`
  Control-plane lease, voter, and authority behavior.
* `ha_replication_test.clj`
  Replication bookkeeping and follower progress paths.
* `server_ha_e2e_test.clj`
  End-to-end cluster scenarios such as failover, follower rejoin, rejoin
  bootstrap, clock-skew pause, and degraded-mode recovery.
* `server_ha_fuzz_test.clj`
  Repeated randomized HA scenario coverage on the local cluster harness.
* `server_ha_test_support.clj`
  The reusable cluster harness and assertions that the E2E tests build on.

### Lightweight local drills

For quick operator-style rehearsal, Datalevin maintainers also use a separate
localhost drill harness in the outer development workspace under `script/ha/*`
(outside this checkout).

Common drill scenarios include:

* `failover`
* `follower-rejoin`
* `rejoin-bootstrap`
* `membership-hash-drift`
* `fencing-hook-verify`
* `clock-skew-pause`
* `degraded-mode-no-valid-source`
* `wal-gap`
* `fencing-failure`
* `witness-topology`
* `control-quorum-loss`

That harness is useful for fast local debugging and operator rehearsal, but it
is not a replacement for adversarial fault-injection testing.

### Jepsen test suite

The repository also contains a dedicated Jepsen subproject under
[`../jepsen/`](../jepsen/README.md). This is the highest-level HA and
fault-injection test layer in the repo.

The Jepsen suite currently covers:

* consistency workloads such as `append`, `append-cas`, `bank`, `register`,
  `giant-values`, `tx-fn-register`, `identity-upsert`, and
  `index-consistency`
* HA-specific workloads such as `fencing`, `fencing-retry`,
  `rejoin-bootstrap`, `degraded-rejoin`, `membership-drift`,
  `membership-drift-live`, `udf-readiness`, and `witness-topology`
* nemeses such as failover, kill, pause, partition, degraded network,
  follower rejoin, quorum loss, clock skew, leader IO stall, and leader disk
  full

Useful entry points include:

* `../script/jepsen/start-local-cluster`
* `../script/jepsen/failover-workloads`
* `../script/jepsen/rejoin-workloads`
* `../script/jepsen/quorum-workloads`
* `../script/jepsen/clock-workloads`
* `../script/jepsen/combo-workloads`
* `../script/jepsen/remote-workloads`

Examples:

```bash
cd jepsen
lein test
```

```bash
script/jepsen/start-local-cluster --workload append
script/jepsen/failover-workloads append bank -- --time-limit 15 --rate 10
script/jepsen/rejoin-workloads append
script/jepsen/quorum-workloads append
script/jepsen/clock-workloads clock-skew
```

If you are trying to build confidence in an HA change, the rough progression is:

1. unit and integration tests
2. localhost drill-harness scenarios in the development workspace
3. Jepsen local workloads
4. Jepsen remote workloads on real multi-host infrastructure

## Operating Guidance

If you are operating a consensus-lease HA database, the main rules are:

* keep `:ha-members` and the promotable `:ha-control-plane :voters` mapping
  identical on every node; membership drift is a safety failure, not a warning
* require an idempotent fencing hook on every promotable node; if fencing
  fails, keep that node follower-only until the hook is repaired
* treat control-plane quorum loss as a write-safety event; restore quorum
  before allowing promotion again
* expect a restarted former leader to rejoin as a follower and catch up before
  it becomes promotable
* treat `:ha-follower-degraded?` as non-promotable until WAL or snapshot
  recovery succeeds
* keep clock skew inside the configured budget; outside that budget,
  auto-failover should remain paused

Typical operator responses are correspondingly simple:

* for membership drift, freeze writes, reconcile config everywhere, and resume
  only after the derived membership hash matches again and one leader renews
  cleanly
* for fencing failure, do not bypass the hook; repair it, verify idempotence,
  and let the node rejoin as follower first
* for follower rejoin or WAL gaps, let the node catch up through normal WAL
  replay or snapshot bootstrap; do not force promotion during recovery
* for degraded followers, restore a valid WAL or snapshot source before
  treating the node as healthy
