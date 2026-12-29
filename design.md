# Autobus design

V8 prototype specification for a persistent, replicated message log. The [sequencer stop rule](#sequencer-stop-before-loss) amends the frozen v8 loss protocol. The [validation plan](#validation) distinguishes protocol simulation from storage, client and cluster testing. Defaults are starting values for measurement. Version 1 of the daemon follows this specification, and [Not in version 1](#not-in-version-1) lists what it leaves out. Report counterexamples against this version and record proposed changes separately. See [References](#references) for source revisions and implementation constraints.

## Goals

- Ship one static binary that runs the node daemon, publishes and reads queues, administers the cluster and performs offline recovery.
- Join through one seed URL and a token. Pin keys and manage membership, permissions and blocking in a replicated registry.
- Create ordered queues on first publish and prune them by age. Default retention is 72 hours.
- Publish through any node. Acknowledge a new append once all R replicas hold it in memory. R is 1 or 3. Flush in the background.
- Read through any node. Serve each contiguous range from one replica.
- Support NATS client connections over WebSocket, JetStream-style publish acknowledgements and a cursor-based read API.
- Run across a WAN with TLS terminated at each node's HTTPS proxy.
- Protect write throughput and tail latency under a read storm, and isolate a single stalled shard from taking down healthy shards.
- Use the same storage layout for dozens of shards on HDD and thousands on SSD, with optional SSD metadata placement.

## Non-goals

- Tolerating malicious admitted nodes. The fault model covers crashes, restarts, partitions, asymmetric link faults, message delay and loss of storage.
- Rebuilding all history after node loss. Epoch recovery restores replication through the recent tail where evidence of commit or durable storage on all R members is incomplete.
- Server-side consumers, consumer acknowledgements, redelivery or work queues.
- General wildcard subscriptions, client-to-client routing or full JetStream compatibility.
- Dense per-queue sequence numbers or changing a running cluster's shard count.
- An embedded object store or cold tier.

## Architecture

```
  clients (NATS protocol over WebSocket)
        |
  HTTPS proxy (TLS)                          other nodes
        |                                        ^
+-------v--------------------- node -------------|------+
|  client protocol                   peer links (WebSocket)
|       |                                               |
|    ingress ---> sequencer (per shard) --- STORE x R --+
|                                                       |
|  registry replica            storage                  |
|  (QuePaxa voter or observer) (write buffer, partitions)
|                                                       |
|  loopback metrics / diagnostics (optional, unproxied) |
+-------------------------------------------------------+
```

Each node accepts clients, follows the registry and can take on sequencing and storage roles. A queue hashes to one shard. Each shard epoch has one sequencer incarnation and a fixed set of R storage nodes. Every append goes to all R. The registry orders membership, placement and recovery decisions. Queue records stay off the consensus path.

On an epoch change the new sequencer fences the old writer, chooses an end and verifies or repairs the tail. When all R original members answer clean, one registry command can complete the handoff. Publishers without message IDs can resume once all earlier ends are fixed within the logical and physical write budgets. Readers crossing the boundary and publishers using IDs wait for recovery. [Epoch change](#epoch-change) defines each gate.

## Terms

| Term | Meaning |
|---|---|
| node | one autobus process with a data directory, a permanent `NodeId` and an Ed25519 key |
| replica id | the QuePaxa consensus member id, mapped separately from `NodeId` in the registry |
| incarnation | a recovery generation, `NodeId` and boot slot |
| registry time | the cluster's logical clock in ms, advanced only by applied `Tick` entries |
| recovery generation | a unique namespace for positions and incarnations, created at init and on offline cluster recovery |
| voter, observer | a node that votes in QuePaxa or only follows its decisions |
| registry | the replicated state machine driven by the QuePaxa log |
| queue | a named ordered log whose name is a NATS subject |
| shard | the unit of ordering, placement and failover |
| epoch | a numbered assignment of one sequencer and one replica set to a shard |
| position | a generation, epoch and offset within one shard |
| tail | highest contiguous offset accepted by a replica in an epoch |
| ingress | the node a client is connected to |
| partition | one append-only payload storage file on a node |

### Progress and visibility

| Position | Scope | Advances when |
|---|---|---|
| committed | per epoch at the sequencer | all R replicas have reported contiguous storage through the offset, so the sequencer can acknowledge it |
| durable | per replica and epoch | a completed sync covers the contiguous local prefix through the offset |
| durable prefix | per epoch across the original members | durable reports prove that every original member synced through the offset |
| released | per shard, as known by a serving node | the range is committed or recovered and every preceding epoch boundary has been resolved |

A publisher can miss a reply after commit. A replica can flush before commit, or commit can run ahead of disk. A newer epoch can commit writes while readers wait for an older epoch to recover. Replicas learn these positions at different times. A read watermark describes progress through the released log, including gaps reported to the reader. A publish cursor identifies one append and can be ahead of that watermark.

## Guarantees

1. **Order.** If one new append succeeds before another is invoked on a shard, the second gets a later position. Overlapping publishes can appear in either order. A duplicate reply refers to the original append. `AbandonEpoch` explicitly waives cross-epoch real-time order for the abandoned epoch. Offline recovery ends the old generation with a visible discontinuity.
2. **Acknowledgement.** A successful new append reached all R replicas of its epoch in memory. A recovered in-flight record can receive a duplicate success only after recovery establishes the required durable copies.
3. **Reads.** Readers see a prefix of the released log in position order. Replicas agree on the contents at a position. A lagging replica can return a shorter prefix. Immediate read-after-write visibility is not promised.
4. **Loss.** Before advancing past acknowledged data within retention, account for it with a readable range or an explicit loss gap. Temporary unavailability stalls the read. Age-based removal produces a trim gap. A disaster recovery boundary reports possible loss even if the surviving snapshot has no record of the missing epochs.
5. **Positions.** A full position is never reused. Compare generations by registry history and positions within a generation by epoch and offset. The numeric sequence alone is scoped to one stream.
6. **Deduplication.** Within the configured window a queue and message ID can identify at most one accepted logical append. A retry joins the in-flight request, receives the original position or gets a retryable error. [Deduplication](#deduplication) defines the window and recovery behavior.

Memory acknowledgements expose unflushed data to loss if every copy disappears. This can happen in a single crash with R = 1 or through several failures with R = 3. The flush interval schedules IO. Actual exposure depends on disk latency, scheduling and backlog. There is no fixed time bound on durability or recovery.

## Registry

### QuePaxa

- Keep the application boundary small. The registry needs ordered proposals, deterministic apply, a read barrier, membership changes, `recover_new_cluster` and snapshot install. A deterministic implementation of that interface can drive protocol tests.
- The backend is the sans-IO `quepaxa` crate, version `1.0.0-rc.3`. The host supplies transport, timers, the write-ahead log and snapshots. It persists state before sending anything dependent on it. Verify the adapter against the [pinned source](#quepaxa-sources) before deployment.
- Decouple permanent `NodeId` (used for storage, shard assignments, epoch history and fences) from `quepaxa_replica_id` (used for consensus membership) via a registry mapping. A pre-1.0 `quepaxa` record format change, or a lost or corrupt `registry/` directory, requires rejoining consensus under a fresh `quepaxa_replica_id`. [Replica rebind](#replica-rebind) does that while the node keeps its `NodeId`, key, journal and stored partitions.
- Each node embeds one replica. Target 1, 3 or 5 voters. Other nodes follow decided slots using `follow_interval` and can request a linearizable registry read through `read_barrier`. A majority of current voters is needed for registry progress. Effective voters at slot s are exactly the consensus members authorized to vote for s, including any change whose activation slot has arrived. Count suspicion reports only from that set. Ignore retired reporters and stale target incarnations.
- At join, each replica receives the original `Config` for the current generation. Init or cluster recovery fixes the genesis voters, leader order and message limits.
- Use `propose_reconfiguration` one voter at a time. The one exception is a cluster with a single voter, which goes to three in one change. With two voters, one that is dead when the change takes effect stops the registry for good. Account for the 64-slot activation delay and intermediate voter sets. Keep a departing replica running through `Retired` where possible. Track pending reconfiguration in registry state and reject overlapping voter changes. `Promote` takes only nodes that are active and up, two at once if there is a single voter and one otherwise. The change goes to consensus once every new voter is up and has caught up. If a voter leaves, more than half of those that stay have to have caught up as well, and more than half of the present ones have to hold all that was decided before they were elected. The leader puts it there, and the other voters follow one after the other if it does not. A recorded change that is not decided yet can be called off with `CancelVoters`, for example because a node it names is lost. The leader then puts the voters in force to consensus instead, and whichever of the two is decided holds.
- A reconfiguration decided at slot s activates at s + 64. The consensus crate fills that distance with empty slots by itself, so activation does not wait for ticks. Measure actual progress, including hedge activity. This is a slot distance. A partition can postpone activation indefinitely.
- For dead-voter replacement, start with `3 -> 2 -> 3`. Both remaining voters must stay available through the two-member interval. Verify progress through activation with a dead old member. Also test `3 -> 4 -> 3` after catching up the replacement observer.
- Designate the QuePaxa replica's current leader hint (with fallback on silence, since `quepaxa` rotates leaders automatically) to propose the periodic `Tick` so voters do not submit redundant slots. Apply of a tick also trims and starts planned moves, so neither needs a command of its own. A redundant `Tick` is harmless because apply accepts only one per base tick.
- Prefer the voter with the fastest path to a majority first in the WAN leader order. The transport authenticates senders.
- The crash model assumes a single live owner and continuous, non-rolled-back storage for each node identity. A node that loses its durable identity rejoins as a new node. See [Store identity and copies](#store-identity-and-copies).

### State

| Part | Content |
|---|---|
| cluster | id, `cluster_version`, active `recovery_generation`, ordered generation history with the nodes that each recovery named as destroyed, shard count, queue hash, payload limit, maximum dedup window and mutable placement and timing settings |
| clock | registry time in ms and a tick sequence number, advanced by bounded `Tick` deltas |
| access | whether only admins are admitted, as after an offline recovery |
| nodes | `NodeId`, `quepaxa_replica_id`, key, advertised URL, zone, roles, weight, `binary_version`, `max_cluster_version`, state, boot slot, last boot and rebind operations, banned incarnations, capacity, whether the current boot has compared its copies with the record, the nonces of earlier boots, whether the process reported its own end, when a reseat last gave up on the node, and per-voter liveness reports (heartbeat, probe, fresh dial) |
| client keys | key, permissions (`publish`, `read`, `admin`) and state |
| node grants | consumed `(NodeId, grant_id)` identifiers from `NodeGrant` so each local grant applies at most once |
| tokens | id, secret hash, expiry, uses left and allowed roles |
| admin dedup | the last 128 results of `ForceEnd` and `AbandonEpoch` by admin key and `request_id`, for idempotent relay retries |
| reconfig | pending voter reconfiguration and effective activation slot |
| planned moves | the last rebalance and how far it got. Which shards have to move follows from the nodes, the settings and the open epochs, so no move is on record |
| shard | epoch high-water mark per generation, current assignment, trim position, release checkpoints, recovery boundaries, unreleased byte usage and start time, reseat backoff, the wait for message IDs that a loss began or still owes, and retained history |
| epoch | generation, sequencer and replica incarnations, R, dedup window, closure state, `committed_prefix`, each member's verified durable progress, range locations, what their holders say they lack, repair receipts, sequencer stop evidence, losses that an operator declared and an abandonment |

Snapshots preserve the format and cluster versions, generation order and discontinuities, unresolved epochs, decisions, loss and trim information, banned incarnations, verified locations and outstanding dedup waits. Keep enough history to interpret old cursors after data expires. Epoch high-water marks survive pruning.

### Commands

| Command | Requested by | Effect |
|---|---|---|
| `Bootstrap` | init | create cluster settings, initial `cluster_version`, first node and first admin key |
| `Tick` | current leader voter | advance registry time by a bounded delta since applying the base tick, expire tokens, reseat exclusions and message ID holds, trim what is old enough, place shards that have no assignment and start planned moves |
| `Admit` | seed | check token policy, consume a use, allocate `NodeId` and `quepaxa_replica_id`, pin the key and initial metadata |
| `Boot` | starting process | check expected prior boot slot, record a new incarnation and supported versions and supersede its previous assignments once |
| `Suspect`, `Unsuspect` | voter | update the set of voters that report a node unreachable in either direction |
| `Down`, `Capacity` | node | report graceful shutdown or storage eligibility transitions (with hysteresis) |
| `Block`, `Unblock`, `Drain`, `Undrain`, `Remove`, `UpdateNode` | admin | update membership, placement eligibility and mutable node metadata (`URL`, `zone`, `weight`, `roles`) |
| `Promote`, `Demote`, `CancelVoters` | admin | record a change of the voters or call off one that is not decided yet |
| `Reseat` | current sequencer | request a new epoch, naming timed-out members, commit progress, available durability reports and unreleased byte usage |
| `Fenced` | recovery coordinator | record a durable refusal of further writes by an original replica and what it reported of its tail. Later reports come the same way, also after `Decided`, and change no end then |
| `StopSequencer` | recovery coordinator or admin | record proof that the superseded sequencer can no longer advance commit for this epoch |
| `Decided` | recovery coordinator | fix the end, commit evidence, per-member durable evidence, sources, retained byte size and any loss boundary |
| `AdvanceProven` | superseded sequencer | put on record how far it committed and how far each member synced, where the record lacks that, before the epoch is recovered |
| `Recovered` | recovery coordinator | validate required copy counts and publish the verified locations and gaps |
| `Repaired` | recovery coordinator or holder | add verified copies of an epoch whose end is fixed to its locations, before or after its recovery |
| `Compared` | storage node | say what the node lacks of what is on record for it, as a whole answer for each epoch that replaces its last one. An answer that was made before the last one came on record changes nothing. It also says once the node has compared everything through a slot, and only then do its copies count as surely there |
| `SealClean` | recovery coordinator | complete a clean handoff at the lowest of all R verified clean tails, preserving commit evidence for ID reconstruction |
| `ForceEnd` | admin | explicitly abandon unrecoverable data under a verified fence |
| `AbandonEpoch` | admin | break-glass abandonment of an unfencable dead epoch, permanently banning its incarnations |
| `Released` | sequencer of an open epoch | note how far the epoch is committed as a [release checkpoint](#release-checkpoints) of the shard. A later tick that finds it old enough moves the trim position there and prunes eligible history |
| `UpgradeFinalize` | admin | advance `cluster_version` after verifying every non-removed, non-blocked node, up or down, advertises `max_cluster_version >= target` |
| `Rebind` | seed for an observer that is active or draining | conditionally replace the expected consensus replica ID and retain the store and `NodeId` |
| `NodeGrant` | voter node, from `local add-admin-key` | add an admin key at most once per unique `grant_id` on the authority of an active voter's node key and record the granting `NodeId` |
| `AdmitClients` | admin | let clients without admin permission in again after an offline recovery |
| `TokenCreate`, `RevokeToken`, `SetKey`, `SetConfig`, `Rebalance` | admin | manage credentials, bounded configuration and paced placement changes. `SetKey` states all permissions of a key, and none revokes it |

- Apply is deterministic. A `Tick` carries the latest applied tick's `base_seq` and the proposer's whole elapsed monotonic milliseconds since local application of that base. After a restart without that instant, measure from catch-up. Reject zero or negative deltas and stale bases. Cap a positive delta at `max_tick_delta_ms`. A base can advance once. Each subsequent interval starts only after its predecessor is applied, so time can lag during outages and cannot run ahead beyond monotonic clock drift. [Retention and capacity](#retention-and-capacity) defines which ticks can start an expiry interval.
- The preferred proposer waits `tick_interval` after applying each accepted base. Another effective voter can propose from the same base after two intervals without progress. Check elapsed time locally on a monotonic clock. At 1 s plus 50 ms for commit and apply, ticks advance at about 95.24% of elapsed time. A 72 h retention interval then takes about 75.6 h before sampling and partition overhead. Export this ratio and size disks against measured lag.
- Only voters propose. Other nodes relay requests over control links.
- Apply computes assignment changes when eligibility changes. One failure report can supersede many assignments. Superseding an epoch starts closure. It cannot prove that the old sequencer has stopped.
- Check the expected generation, epoch, incarnation and state for every transition where applicable. Reject stale or conflicting transitions. An admin command names the last change of its node, key, settings, voters or rebalance that the admin saw, and is refused if another came in between. `TokenCreate` is idempotent by token ID. `ForceEnd` and `AbandonEpoch` carry a client-generated `request_id`. Return the cached result on relay retries while it remains in the bounded dedup ring, and refuse other content under the same ID. Batch independent transitions within the registry message limit.
- The registry checks reported evidence against the recorded assignment, state and range. Authenticated nodes are trusted to report completed storage operations accurately. Apply never contacts a replica.

### Deterministic apply

- Apply is a pure function of the prior registry, slot, effective consensus configuration and ordered input. Supply external observations as command fields. Never branch on local time, reachability, leader hints, map iteration order or floating-point results. Process multiple affected shards in ascending numeric order and candidates in ascending `NodeId` order before scoring.
- Use fixed-width unsigned arithmetic with checked overflow except where the specified hash wraps. Canonical encoding uses little-endian integers, single-byte enum tags in schema order, booleans 0 or 1, raw fixed-width IDs and u32 byte or element counts for variable data. Preserve log and queue order. Sort map and set entries by typed key, lexicographically for tuples and byte strings. Reject duplicate keys. Serialize the schema version and all replicated fields in schema order. Exclude local timers, metrics, caches, pending IO and consensus internals.
- Every 1,024 applied slots compute SHA-256 of the canonical registry snapshot including generation, through-slot, effective configuration and pending operations. Retain the last four digests and advertise them on control heartbeats. Compare only identical generation, slot and schema. A mismatch preserves both observations and raises an operator alert. A node stops serving and proposing once more than half of the effective voters hold a digest for one slot that differs from its own, or at any mismatch with a voter if there are at most two voters. Otherwise it keeps serving, since a single voter with damaged state would stop every node that talks to it. Two nodes that have no digest of the same slot are not compared until they do. Check cross-platform golden snapshots and placements before upgrades.
- Take a snapshot of the registry after 10,000 applied slots or 64 MiB of WAL since the last one, whichever comes first. It replaces the log a tenth of that later, so that a replica that is a little behind goes on from the log. This is local maintenance. Pair application state and consensus state at the same slot. Sync and install the snapshot before retiring covered log entries.

### Liveness and placement

- Each node heartbeats every voter over a node-dialed link. Each voter probes active and draining nodes over voter-dialed links. Independently open a new TLS session and handshake every `fresh_dial_interval`. Suspect after missing heartbeats or failed probes for `node_timeout`, or two consecutive failed fresh dials. Silence is counted in the rounds that a majority of the voters answered, as many as span `node_timeout`. So a voter that is cut off itself reports nobody. If answers are prompt, a node that stopped is reported in the last of these rounds or the one after, and otherwise after twice as many and one at the latest. On suspicion redial immediately and retry every second with jitter. Clear only after all three paths succeed for the same incarnation. Accept only the latest sequenced report per reporter and target incarnation. Require a majority of effective voters to mark a node down.
- Two failed fresh dials in a row count against a node only if the same voter began a dial between them that somebody answered. A voter that lacks this proof looks for it with one more dial per second. The second dial to a node comes a twentieth of `fresh_dial_interval` after the first, at most 3 s, so that one short disturbance does not fail both.
- Fresh dials stop counting altogether once more than half of the other nodes whose persistent links live have failed twice in a row. The fault is then the voter's own, or one that many share, such as certificates that expire one after the other. A node whose own certificate has expired still reaches the others, so its word would take down all but the last. The voter takes back what it reported for that reason alone and warns the operator. Fresh dials count again only after it reached at least half of those nodes for a whole `fresh_dial_interval`, and then for each node only after one more failed dial. Whether the two persistent paths work counts as before.
- A sequencer missing a storage reply for `store_timeout` (explicit `behind` and `busy` replies do not count until `lag_reply_budget` is spent) proposes `Reseat` carrying its latest `committed` offset and the timed-out replica set. Timeouts trigger action but provide no fencing evidence. It also asks for a reseat when a member refuses to store, when a member has no room and other nodes have, and when the epoch runs out of offsets. It asks again every `store_timeout` until the epoch is superseded.
- If a sequencer proposes `Reseat` excluding two or more replicas at once, or triggers consecutive reseats on a shard within `reseat_cooldown`, placement moves the sequencer off that node immediately. Record a soft per-shard exclusion (`reseat_cooldown`, expired by `Tick`) for reseated replicas. A shard has at most two reseats per `reseat_cooldown`, the second of which moves the sequencer, and later ones wait. If applying exclusions would leave fewer than R eligible storage nodes, ignore exclusions (preferring non-excluded nodes first, then oldest-excluded).
- Eligible storage nodes are active, up, assigned storage, have free capacity and weight 1 through 64. Zero weight excludes a node. Keep eligible existing members except on a move explicitly recomputing placement. For each vacant seat prefer unused zones, then the highest rendezvous score, then the lowest numeric `NodeId`. Choose distinct nodes.
- Score a candidate by the maximum unsigned XXH64 (seed 0) over tickets `0 .. weight`, upper bound excluded. Each input is exactly 16 bytes, shard u32, NodeId u64 and ticket u32, all little-endian with no padding. An extra ticket gives weight without logarithms or platform-dependent rounding. Default weight is 1. For sequencers use the same ranking among eligible sequencers preferring selected storage members. For takeover use the group order below, then descending XXH64 of shard u32, generation bytes, epoch u32 and node u64, then ascending NodeId.
- Spread initial assignments and pace later moves to avoid concentrating load.
  - On cold start when shards have no current assignment, wait for `placement_holddown` (default 30 s, over early once every active node with a role and a weight above zero is up) before placing unassigned shards so the first R nodes to boot do not absorb the entire cluster. A shard goes back at once, without this wait, when every node of its last epoch is up again and may have its seat, which puts no more on any of them than they had. A node that timed out on the shard does not count as back while the same process runs.
  - Run a background trickle rebalance (`trickle_rebalance_rate`, default 1 shard/minute) that moves single shards back toward weighted rendezvous placement after node blips or additions. The apply of a tick starts it. It starts nothing while any shard has an epoch that is not recovered, while a rebalance is under way, during `placement_holddown`, or while a node that is to have seats is down or has a full disk. A node that is gone for longer therefore has to be drained or blocked before the trickle goes on. A shard stays where a reseat put it for `reseat_cooldown`. Operators can tune or set it to `0` via `config set`. For an hour after a reseat gave up on a node, that node gets a seat that it does not have only if too few other nodes can take it. This holds for the trickle and for every replacement, but not for an explicit rebalance. It ends early if the process of the node was about to stop when the reseat gave up on it, with its next start.
  - Keep no queue of planned moves. Each tick finds the shards whose open epoch has a seat that has to move, or another number of members than new epochs have, and starts as many as may start, in shard order. A rebalance comes after those and the trickle last. `max_planned_moves` bounds active handoffs. Zero pauses starts while continuing recovery. Failure-driven changes bypass this limit.
  - After 60 s of registry time without a recovery transition, move a blocked handoff to a separate stalled set if capacity remains. Default `max_stalled_moves` is 8. The active slot becomes available to the next runnable shard. Stalled handoffs keep recovering in that set until completion and never reset write limits. When both sets are full, stop new starts. `autobus_registry_moves_free` is zero then, and `autobus info` shows how many moves wait, run and are stalled. Decreasing a limit never cancels a handoff.
- Choose an active, up sequencer with the sequencer role, a weight above zero and room on its disk. The last one stays if it may, except in a rebalance and for the trickle. Otherwise prefer a storage member. A node that a reseat excluded comes after all others. Without a sequencer or R distinct storage nodes the shard has no writable successor. Recovery can still run.
- With R = 3 and three storage nodes, one failed node stops new writes. Four eligible storage nodes provide room to replace one failed member. Voter availability, fencing and recovering old data are separate requirements.

## Identity and admission

### Keys and trust

- A node creates an Ed25519 key pair on first start and stores it in its data directory. Admission pins its public key to its `NodeId`. Client and admin identities use NATS user NKeys with registry permissions.
- The registry is the sole source of truth for a node's advertised `URL`, `zone`, `weight` and `roles` after admission. `node.json` stores only local state (`NodeId`, `quepaxa_replica_id`, `cluster_id`, `recovery_generation`, store id, the registry directory in use, original QuePaxa `Config`, local listener bindings and the advertise URL used at join).
- Admitted nodes and their TLS proxies are trusted. The hop from proxy to process must stay on loopback or a private link. The node verifies the HTTPS certificate of the URL it dials against public roots or a configured CA file.
- Client authentication happens at ingress. For an admin command the ingress checks permission and relays the authenticated client key, optional `request_id` and command to a voter over an authenticated link. Registry apply rechecks the relay's eligibility and the client's current admin permission. A revocation ordered first defeats a delayed request.
- For voter changes, authorize and record the requested change in the registry before driving the separate membership operation. Retry only the recorded change.

### Join

1. An admin CLI generates a random secret locally, computes its hash and proposes `TokenCreate` with `<token id>`, secret hash, expiry, use count and allowed roles. The plaintext token `<cluster id>.<token id>.<secret>` is printed once locally and never enters the registry log. Retrying `TokenCreate` with the same fields changes nothing for as long as the token exists. A token lasts at most 365 days. A revoked one stays on record without uses until it expires, so that a late copy of its creation makes no new one.
2. The new node starts with the seed URL, token and advertised URL. It generates and persists its key and checks the seed's cluster id against the token.
3. It opens a join link to the seed and sends the token, public key, URL, zone and requested roles, with proof of key ownership.
4. If the seed does not recognize the token locally, it performs a registry catch-up (`read_barrier`) before rejecting so an immediate join after token creation does not race `follow_interval`. The seed checks the secret against the hash and dials the advertised URL back to confirm the same key answers there.
5. The seed asks a voter to propose `Admit`. Apply checks the seed, token validity, remaining uses, allowed roles and key status. It allocates a `NodeId` and `quepaxa_replica_id` and pins the key.
6. The seed returns the `NodeId`, `quepaxa_replica_id`, original QuePaxa `Config` and a registry snapshot covering admission.
7. The joiner persists them, and `join` ends there unless it has `--run`. The first `run` starts an observer from the snapshot, dials peers and requests `Boot`. It waits for apply before serving.

Any node that is active and up can be a seed. One that is being drained does not stay, so the registry takes its word for no other node, neither for a new one nor for one that needs another replica ID. A seed that cannot let a node in for a reason of its own tells it to ask again, and says the reason once in its log. Admission is idempotent per public key. An interrupted join can resume with the same key, URL, zone and roles until the node has booted for the first time, and consumes no other use of a token. Becoming a voter is a separate admin action.

### Replica rebind

A node whose `registry/` directory is unusable (a `quepaxa` record format change, corruption or loss) keeps its `NodeId`, key, `meta.journal` and stored partitions and rejoins consensus under a new replica id.

1. Only observers can rebind. Demote a voter first, wait for the membership change to take effect and stop the node.
2. Run `autobus local rebind-registry --seed URL`. It opens a join link to the seed, authenticated by the pinned node key, and puts the new registry into a directory of its own beside the old one. `node.json` names the directory in use, so the rename of that file is the one step that changes the node over. The old directory stays until an operator removes it. No token is needed. Before it asks, the node reads the registry of the seed over a bulk link without a boot, which leaves nothing on record, and compares it with what it can read of its own. If the two contradict each other it stops, and nothing has changed. If no link can be had or the seed stays behind it stops as well, and says that it could not compare. The same holds if its own registry may be whole and only this run cannot read it, because of an IO error or since a later binary wrote it. Damage, loss and a format that is no longer read do not stop it: they are what a rebind is for.
3. Persist one operation ID and expected old replica ID in the local store before sending `Rebind`. Reuse both across retries, including after a crash. The seed first dials the registered URL and refuses if the node answers there under its key. Apply requires the expected generation, that prior ID and a node that is active or draining, that counts as down and that neither votes nor is about to. The last boot of its store has to be the last on record. A later one that the store does not know of is excused if its nonce lies in the metadata directory. Allocate once, permanently retire the old ID and retain the result with the operation ID. Return the same result for an exact replay, even via another voter. Reject mismatches or superseded requests.
4. The seed returns the new replica id, the original QuePaxa `Config` and a registry snapshot. The node persists them.
5. The next `run` starts an observer from the snapshot and requests `Boot` as on any start.

Rebind requires the original, continuous store, its key, journal and checkpoints. It changes only consensus membership. A missing or rolled-back store cannot use rebind to claim its old identity.

### Store identity and copies

- Lock the data and metadata directories locally. Matching store IDs establish the pairing. Neither a lock nor an ID distinguishes a byte-for-byte copy on another host.
- A voter probes the registered URL before proposing `Boot`. A live original causes refusal. Every node asks at its own registered URL as well, before it listens or talks to anybody, and ends if another process answers with its key. A timeout, a different route or a booting process gives no proof that the original is dead. Probes are diagnostics outside registry apply. A new boot slot cannot fence an isolated process.
- Generate a fresh nonce per process start. Retry the identical `Boot(generation, NodeId, expected_previous_slot, nonce, versions)` across voters. Apply checks the expected prior slot, membership and version compatibility. Return the original result on an exact replay of the current boot. The expected prior slot is that of the last boot that the store began. Reject stale expectations, conflicting nonce reuse and delayed older requests, and name the boot on record and its nonce. A process restart always uses a new nonce and catches up first. Never resume a prior incarnation.
- A process writes its nonce and the last boot of its store into the metadata directory before it requests `Boot`. It may expect the boot on record instead if that directory has the nonce of it beside the last boot that the store has. An earlier process then ended before its store began the boot. Otherwise another process has run under this identity since, and the node refuses to start. Remove the nonces once the store has begun a boot, before the node answers or serves anybody.
- Normal restarts reuse the same exclusive store. Moving the original intact store between hosts requires out-of-band fencing of the old host and exclusive access to both devices before starting peers or voting. If ownership is uncertain, stop. A duplicate identity running across a partition is outside the supported fault model.
- Never boot a clone or restored backup under its copied identity. A copy from before the last boot of the original is refused when it starts. One that starts first cannot be told from the original. Never resume a snapshot of a machine that includes the memory of a running node. It goes on as the same process, and nothing on it can tell. Provision a new node with a fresh key, store, `NodeId` and consensus replica ID. A backup cannot vote, produce a fence, attest to a clean tail or supply a repair receipt for the original. Use the normal recovery or explicit loss procedure for the original assignment.

### Peer handshake

1. The dialer sends the lowest and the highest wire protocol version that it speaks, capability flags, the cluster id, `recovery_generation`, `NodeId`, current `boot_slot` (its incarnation, or none while booting), a nonce, the URL it dialed, link class and registry slot.
2. The acceptor replies with its wire protocol version, negotiated capability flags, `recovery_generation`, `NodeId`, current `boot_slot`, a nonce, registry slot and signature over the transcript.
3. The dialer replies with its signature over the transcript. The acceptor answers that the link stands, or why it does not.

The transcript includes the cluster id, `recovery_generation`, negotiated version and capabilities, both `NodeId`s, both `boot_slot`s, both nonces, their roles in the exchange, the dialed URL, link class and registry slots. Each side checks the pinned key, rejects banned incarnations and stale `boot_slot`s, refuses a different `recovery_generation` with an error that names both values, requires a wire version that both speak and takes the highest (version 1 speaks only 10), and requires the peer to be active or draining. A node missing the peer's registry entry or latest boot slot catches up before admitting the connection. Only authenticated links carry registry and data frames. The `NodeId` and incarnation on a link stay fixed. A process whose boot is not applied yet opens no data links. Over the others it can only follow the registry, take part in consensus, read a snapshot and hand on its own boot.

Within a generation a later `Boot` supersedes the prior slot. A process that applies a `Boot` for its own `NodeId` that it did not request stops serving and exits. This check takes effect only when the process receives the decision.

### Block, update and remove

- On applying `Block` a node closes links to the blocked peer, refuses new ones and stops advertising it. Placement supersedes affected assignments. Historical locations remain recorded. Blocking cannot retract stored data or stand in for a durable fence. The voters close the links of a blocked node before it can learn of the block from the registry. A node that is refused as blocked therefore asks for a new proof of contact at once, and its last proof counts for at most 500 ms more. A node that is refused only by a peer that is behind gets its proof and goes on.
- A voter must also leave the voter set through reconfiguration. Account for the current majority before cutting links. Replacement restores fault tolerance once the change takes effect.
- `UpdateNode` updates a node's `URL`, `zone`, `weight` or `roles` in the registry without requiring a drain and rejoin. The node that takes the command dials a new `URL` first, and refuses the change unless the node itself answers there under its key. Peers redial the updated URL on apply. The next tick begins to move the seats of a role that the node no longer has, and all of its seats if its weight is zero. Another weight or zone counts for the next epoch of a shard, in a rebalance and for the trickle.
- A blocked node stays out until `Unblock`, which makes it active, also if it was draining before. A new join token cannot readmit it. Incarnations banned by `AbandonEpoch` stay rejected permanently.
- `Drain` prevents new assignments and starts paced moves. Serve existing assignments until superseded and keep serving peer recovery and historical reads. `Undrain` makes the node active again, so that no further move starts because of the drain. What has moved stays where it is, and a move under way goes on. It does not undo a block. A drain copies nothing to other nodes, so a drained node keeps running until its records expire.
- `Remove` requires that the node is drained or blocked, is no voter and is named by no epoch that is open or not recovered. It refuses while the node holds records that are still retained, and says for how many shards and for how long. `--force` passes over that when other nodes that are up have the same records. The node that takes the forced command first opens a new connection to every other node that counts as up, and refuses if one does not answer, since a node that has just died counts as up until the voters notice. A copy counts as surely there only on a node that is up and has compared its store with the record since its last start, its last block, and the last time that a copy of one of its earlier processes came on record. A removed node is told so in the refusal of its next handshake, signed by the voter, and stops.
- The registry checks `Drain`, `Block`, `UpdateNode`, `Demote` and `Remove` before it applies them, and a refusal names every concern. `Drain`, `Block` and an `UpdateNode` that takes a role or all weight need `--force` if fewer than R eligible storage nodes or no eligible sequencer would be left. The same goes for these, and for a change of the zone, if the storage nodes left would lie in fewer zones than now and than R. `Block` also needs `--force` when an epoch that is not recovered may need the node, and when no other node that is up has a copy of a retained shard range, because a block can be undone. Even with `--force`, the block of a voter is refused if fewer than a majority of the voters would be up without it, and any block while a change of the voters is pending. `Demote` has no `--force`. It is refused unless a majority of the voters that stay is up, and while another change is pending. `Remove` looks at copies only, since the node was drained or blocked before. Never take the last copy of a retained range with `Remove`, even with `--force`. An operator who gives those records up declares them lost with `ForceEnd` first.
- Never revoke the last active admin key, even with `--force`. A key that loses its admin permission takes all join tokens that it made with it. If every admin key file is lost, an operator on a stopped voter runs `autobus local add-admin-key`. The tool stores a grant with a unique `grant_id`, signed by the node key, in the metadata directory. On its next start the voter proposes `NodeGrant`. Apply requires an active voter at that slot, rejects any already-consumed `(NodeId, grant_id)` and any key that was changed after the grant was written, records the granting `NodeId` and `grant_id` with the new admin key, and the voter unlinks the local grant file on apply so a crash or restart can never re-add a key revoked later.
- Key revocation closes client connections as nodes apply the change. Heartbeats advertise the latest registry slot. `follow_interval` is a polling interval. Partitions and backlog can delay enforcement.

## Transport

### Endpoints

One HTTP/1.1 listener binds to loopback by default for proxied traffic, plus an optional unproxied loopback listener for local metrics and diagnostics.

| Listener | Path | Protocol | Use |
|---|---|---|---|
| `--listen` (proxied) | `/_autobus/peer` | WebSocket, binary | peer handshake, join, replica rebind and cluster links |
| `--listen` (proxied) | `/_autobus/health` | HTTP | return 200 whenever the daemon can serve peer traffic, including while draining or full |
| `--listen` (proxied) | `/_autobus/ready` | HTTP | return 200 for fresh, booted, caught-up client ingress, also while the node drains, has a full disk or has all the client connections it takes, otherwise 503 |
| `--listen` (proxied) | any path outside `/_autobus` | WebSocket, binary | NATS client protocol. All other paths below `/_autobus/` return 404 |
| `--metrics-listen` (local only, off unless given) | `/metrics` | HTTP (`GET`, `HEAD`) | Prometheus metrics (write/flush latency, queue depths, memory pools, stalled recoveries, cold read shedding). Refuses an address that is not loopback. Answers four scrapes at once and further ones with 503. If the node itself does not answer within 2 s, the reply has the metrics of connections and links and `autobus_node_answers 0` |

Keeping `/metrics` on a separate unproxied loopback address ensures a catch-all reverse proxy never exposes internal diagnostics publicly. Keeping `/_autobus/health` separate from client-only `/_autobus/ready` ensures an isolated node remains reachable by peers for `SEAL`, recovery and historical reads.

### Client ingress during isolation

- Require a completed quorum read barrier and local application through its slot before admitting clients. Refresh once per `liveness_interval` (default 1 s) per ingress, sharing work across connections. A successful barrier proves contact as of its local monotonic **start** time. Ignore expired responses. Neither a reachable minority nor old ticks replayed during catch-up refresh this deadline.
- At `node_timeout` without fresh proof, immediately stop admitting client commands, return 503 for readiness and new client upgrades, and close existing client sockets over at most 250 ms of jitter. A proxy health change alone leaves existing sockets open. Resume only after a fresh barrier and catch-up. Keep peer health, storage, replication, fencing and recovery available.
- Losing voter majority therefore stops all client ingress once proofs expire, even with healthy data replicas. Already dispatched requests may still commit. Quorum freshness limits stale ingress but never substitutes for epoch fencing or an end decision.

A node advertises one URL, `wss://host[:port]` behind a proxy or `ws://host:port` on a trusted LAN or in development. Cleartext WebSocket has no transport protection. Every peer must be able to reach every advertised URL. There is no NAT traversal.

### Peer links

Each node dials the peers it needs in a full mesh. Requests travel over links it dialed and replies return on the same link. Use three connection classes per direction to separate send queues.

| Class | Carries |
|---|---|
| control | QuePaxa control and consensus frames, bidirectional liveness probes and heartbeats, seal, verification, repair and recovery coordination, notices of a rebind, admin requests |
| data | forwarded publishes, `STORE`, `STORED`, `behind`, `busy` and `recovery_stalled` replies, questions for commits, commit and durability reports |
| bulk | read streams, records for tail repair, ID rebuild reads, counts for queue statistics, QuePaxa bulk frames and snapshots |

- Peer messages are binary WebSocket messages up to 1 MiB. Chunk larger transfers and bound reassembly. Consensus messages are never chunked. Init fixes the consensus limits so that each fits, which bounds one registry entry at 523,261 bytes, 523,232 of them payload. Run keepalives more frequently than the shortest idle timeout on the path.
- Redial dropped links with backoff and jitter. Resume replication only after checking the epoch, both incarnations, fence state and contiguous tail.
- Bound each send queue in bytes and in messages: 1,024 messages for control, 2,048 for data and 512 for bulk. Each request of a bulk transfer names the most bytes that its answer may have. Recovery, registry snapshots and clients that read old records share the bulk queue and the cold read slots, and none of them has a reserve or goes first. The connections still share the proxy, processor and network.

### Behind a proxy

```
node1.example.com {
    reverse_proxy 127.0.0.1:7422 {
        health_uri /_autobus/health
    }
}
```

[Caddy reverse_proxy](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy) proxies WebSocket and normally closes those connections on config reload. `stream_close_delay` postpones closure. Measure reconnect time through the proxy, including the peer handshake, and size both `store_timeout` and `node_timeout` accordingly. Ignore `X-Forwarded-*` for authentication.

### WAN and rolling upgrades

- Steady-state publish latency includes the ingress to sequencer round trip and the slowest sequencer to replica round trip, plus batching and queueing. The first write of an epoch, and the first write after an idle period that ended in `Quiesced`, also pays for a journal sync. Each remote replica receives one copy in steady state.
- Prefer local-zone replicas for reads. Spread storage and voters over failure domains. Timeouts are cluster settings.
- Ordering, fencing and recovery use positions and registry decisions. Retention uses registry time. Record timestamps come from local wall clocks. Use local monotonic elapsed time for durations and restart a wait conservatively when elapsed time is unknown.
- Keep rolling upgrades compatible across successive versions.
  1. Upgrade observer/storage binaries one at a time using graceful shutdown, then upgrade voters one at a time while preserving majority. Upgraded binaries advertise `binary_version` and `max_cluster_version` in `Boot`, but continue emitting only commands and formats valid for the active `cluster_version`. That covers every file and every message, not only the registry and the store: `node.json`, `rebind.json`, `recovery.json`, `starts`, the grants and what operators carry between nodes. Each of them names its format before anything else, and a binary that finds a format it does not know says so and changes nothing. What goes over a link follows the version that both ends agreed for that link, so a changed message needs its old and its new form side by side for as long as both versions can meet. A type that is in a message, in the registry and in the store at once counts up the numbers of all three when it changes.
  2. Once every non-removed, non-blocked node, up or down, advertises `max_cluster_version >= target`, an admin runs `autobus cluster upgrade-finalize` (`UpgradeFinalize`) to activate new registry commands and on-disk features cluster-wide. Blocked nodes are excluded because peer handshakes already refuse them and they cannot rejoin without `Unblock` and a compatible binary; block or remove a permanently dead node first if it will not return before retention expires. Maintain N and N+1 compatibility across wire protocol, journal, partition and snapshot formats.
  3. A binary that meets a registry entry, snapshot or `cluster_version` newer than it supports stops applying and exits with an error naming the version it needs. It never skips an entry. A voter does not propose `Boot` for a binary whose `max_cluster_version` is below the active `cluster_version`.
- Pin the QuePaxa crate version per cluster. Mixed-version rolling upgrades require demonstrated wire, snapshot and persisted-state compatibility, or compatible wire and snapshot formats with one-at-a-time observer rebinds after demotion. If the [compatibility spike](#risks-and-pre-implementation-verifications) fails, there is no supported in-place crate upgrade. Keep the pinned crate until an explicit migration is tested. Disaster recovery is not an upgrade tool.

## Data model

### Queues and shards

- A queue name is a literal NATS subject of at most 255 bytes of printable ASCII, without wildcards (`*`, `>`), whitespace or empty tokens. Reserve names starting with `$` or `_INBOX.` and the name `_INBOX`.
- Compute `XXH64(name, seed = 0) mod shard_count` over the subject bytes. Hash and shard count are fixed at init.
- A queue exists while its shard holds retained records for it. No per-queue registry entry or unbounded per-queue RAM directory is needed.
- Queues on a shard share a sequencer, replica set and failure behavior. One hot queue is bounded by one sequencer and R storage nodes.

### Positions and records

- At init and once per disaster recovery bundle, generate a fresh 128-bit random generation ID independently of the snapshot. Encode it as 32 lowercase hexadecimal digits. Reject IDs already present in the history. Every installer uses the ID in the bundle. Order generations by their recorded predecessor links, never by the numeric value of the ID.
- Within one generation pack the epoch in the high 24 bits and the offset in the low 40 bits of a u64. Epochs and record offsets start at 1. Allocate a new epoch before offset exhaustion. Stop new assignments on epoch exhaustion. Never wrap either field.
- A full cursor is `generation:epoch:offset`, always a string. Offset 0 is before the first record of an epoch. Reserve `generation:0:0` for entry into a generation. The [read path](#read-path) also defines a terminal gap cursor. Treat these as opaque tokens scoped to a queue. A queue sees increasing positions with gaps.
- All assignment, store, commit, seal, journal, checkpoint, index, repair and trim keys include the generation, even where the text abbreviates them to shard and epoch. A current peer can serve or repair an older generation only under its recorded historical key. New appends always target the active generation.
- A record contains the full position, queue, sequencer timestamp in milliseconds, optional message ID, headers, payload and CRC32C. Timestamps are non-decreasing within an epoch and may jump across boundaries. [Publish](#publish) defines the generation-scoped numeric sequence.

## Write path

1. The ingress validates the publish (subject, size, headers, per-connection in-flight limit), hashes the queue and forwards to the sequencer of the current assignment. Redirect a stale route before acceptance. If acceptance is uncertain, report an ambiguous result to the caller.
2. The sequencer verifies any expected generation and minimum dedup window, [epoch gates](#epoch-change), capacity budgets, window reservations and ID state before assigning an offset. Bound pre-assignment queuing by `admission_budget` measured from arrival on the local monotonic clock. Expiry here is an explicit refusal.
3. Send batched `STORE` requests to all R replicas, including the local member in process. Each request identifies the shard, epoch, `required_registry_slot`, sequencer and target incarnations, and carries the latest known committed offset.
4. A replica behind `required_registry_slot` triggers catch-up and answers `behind(current_slot)`. With both buffers occupied it answers `busy`. Retry either within `lag_reply_budget`. A distinct `recovery_stalled` reply pauses capped writes without spending that budget. Check assignment, incarnation, fence, expected contiguous offset and capacity before accepting. Avoid per-queue refusals after offset assignment. Sync `Open` before the first `STORED` of an epoch and the first after `Quiesced`. Subsequent stores normally touch memory only.
5. A replica replies `STORED` with its contiguous tail. The sequencer keeps the highest reported tail per assigned incarnation, initially zero. The minimum of those R values is the committed offset. It completes requests in offset order and the ingress returns publish acknowledgements.
6. Piggyback commit progress on later stores and send a trailing `COMMIT` when idle. After completed syncs, replicas report their verified durable tails separately. The sequencer keeps the latest report for each member. It puts them on record with a reseat, and with its last commit when a closed epoch is not recovered within a second. Missing reports increase repair work. The [read path](#read-path) governs visibility.

Check the fence before handling a retry. In an open assignment, acknowledge a repeated store of an existing matching record without appending it again. Reject conflicts, holes and stale incarnations. A replica that has lost volatile state cannot resume its old assignment. Replica replies count only for their original assignment.

Bound pending records and bytes per client (256 requests or 16 MiB per connection), per shard (4,096 records or 64 MiB) and per node (4,096 publishes on their way to other nodes, 4,096 that came from them, and the write buffers). A connection at its limit is not read from until earlier requests are done. A full window of a shard, too many forwarded publishes, a full ID table and a full disk refuse a new publish at once, and one that waits for admission longer than `admission_budget` is refused as well. The client gets the same retryable error for all of these, `capacity_exhausted`. Operators see the window, the ID table and the disk in `autobus_shard_publishes_total`, a full disk in `autobus_store_full` as well, and the others in `autobus_node_refused_publishes_total`. On a storage timeout or exhaustion of `lag_reply_budget` for `behind` or `busy` replies, stop assigning offsets and request `Reseat` with commit progress, available durability evidence and unreleased usage. Requests already sent can survive recovery. A publish without a reply subject follows the same path without a per-record result. After assignment a deadline never cancels an offset. If a replica refuses a capped reservation, retry that position as pressure clears or complete the epoch through recovery. Do not issue later offsets past a blocked store. A client timeout after dispatch is ambiguous.

## Epoch change

A restart, failure, graceful stop, block, drain, reseat, change of roles or replication, a weight of zero, a rebalance or the trickle can supersede a shard assignment. A full disk and an impending offset exhaustion do so through a reseat. Apply allocates a strictly higher epoch when placement permits. A sequencer never resumes an epoch after restart.

The latest sequencer coordinates recovery of unresolved predecessors. The leader voter coordinates when placement has no successor. Rank fallback candidates from the successor's storage members, then the predecessor's members, then voters. Deduplicate candidates and order each group by rendezvous hash of the shard, generation, epoch and node. Only nodes that are up and active or draining have a rank, and the latest sequencer has none, since it acts without a wait. A candidate that has moved an epoch goes on with it until somebody else moves it. Candidate k can retry after k times `recovery_takeover_timeout` of registry time without a transition. Staggering reduces contention. Conditional registry apply keeps overlapping attempts safe. Fence all outstanding epochs without waiting for repair, then prioritize the oldest boundary. Ends may be decided out of order. Release follows log order.

| Old epoch state | Evidence in the registry | What can proceed |
|---|---|---|
| closing | assignment superseded | old committed reads, no new successor appends |
| `Fenced` | one original member durably refuses further stores | collect tail reports, no successor stores |
| `Decided` | immutable canonical end, separate commit and durable progress, loss ranges | non-ID successor writes within both budgets once every earlier end is fixed, repair the tail |
| `Recovered` | required durable receipts, range locations, gaps and sequencer stop evidence for loss | release across this boundary after earlier ones recover, reset the logical cap only when none remain unresolved |

Every node enforces the gates from applied state. The sequencer and storage replicas reject successor stores until **every** predecessor is `Decided` or `Recovered`. A coordinator with the required evidence can atomically apply a fence and decision in one command. `SealClean` and authorized `AbandonEpoch` resolve the boundary directly. Cross-boundary reads require recovery. ID-bearing publishes also require [deduplication readiness](#deduplication).

Consider A fenced at 100 while B can still hear the previous sequencer. If the successor acknowledged X immediately, a later request Y could reach B at 101. A clean report from B could then select 101 and recovery would expose Y before X. A durable refusal prevents an old write-all acknowledgement, but only fixing the end prevents adoption of a later partial write. Check this schedule even when ingress freshness will eventually expire.

### Write limits during recovery

- While a predecessor is decided but unrecovered, limit non-ID writes by both `unrecovered_write_cap_age` of applied registry time from the first superseding transition and `unrecovered_write_cap_bytes` across all successor epochs. The age limit can stall with the registry. Count the full encoded bytes admitted, including outstanding reservations. Never reset the budget on a reseat.
- Subtract each earlier successor's usage. `Reseat` reports reservations and outstanding writes. `Decided` or `SealClean` supplies retained size after closure. An unknown usage leaves zero budget. Even a known usage cannot open the gate before every end is fixed. On exhaustion return a retryable stalled-recovery error until recovery clears the limit.
- A logical byte count cannot bound disk space held by interleaved records. Storage nodes also enforce the [physical limits](#physical-disk-limits) for capped writes. The logical limit can reset while a file still occupies space.

### Fence the old writer

1. Send `SEAL(shard, epoch, required_registry_slot)` to the original storage members. If a member's applied slot is behind `required_registry_slot`, it triggers immediate registry catch-up and answers `behind(current_slot)` so the coordinator retries without mistaking lag for unavailability. Once caught up, the member checks the superseding registry decision, serializes the operation with stores, closes admission, syncs a `Fence` in its journal and returns a fence receipt. Even a member that never received a record (or restarted into a newer incarnation) must persist this refusal.
2. Flush the accepted tail and report exact durable ranges, retained bytes, the highest commit evidence and clean or dirty status separately. Sync `Sealed` before claiming a clean tail. Require verified coverage of the retained prefix and continuity of the original store. An interrupted `Open`, missing evidence of the tail or a failed seal flush leaves it dirty. A fence receipt proves refusal of new stores only.
3. If all R original members report clean and the lowest tail is the end that [the rule below](#decide-the-end) gives, propose `SealClean` with all receipts, the lowest tail, its retained byte size and independent commit evidence. The receipts have to be of the current processes of all R nodes, and the epoch of the active generation. The voters that were lost in a disaster can have ended an older one elsewhere. Every offset through that minimum is durable on all R. Hide and exclude any excess from reads and ID reconstruction. The epoch goes directly to `Recovered`. Preserve the difference between the last proven commit and the chosen end for [deduplication](#deduplication).
4. Wait at most `seal_clean_wait` after the first receipt for all members to answer clean. Skip that wait if a reply is dirty, or if a member that has not answered is down by suspicion, blocked or removed. Then propose `Decided` if the answers give an end, which puts the fence on record as well, and `Fenced` if they do not. A graceful `Down` can still answer during shutdown. Registry commit latency is additional. `SealClean` remains valid from `Fenced` until `Decided` wins. Repeated requests return persisted evidence.

An isolated sequencer can still finish writes accepted by all members before the first fence. Delayed storage replies can advance commit until the sequencer stops. A [lossy handoff](#sequencer-stop-before-loss) must account for this even when the end is already fixed. Neither suspicion nor elapsed time authorizes cutover. With no fence, ordinary handoff waits. With a fence and no end, new stores still wait.

### Decide the end

- A clean answer of the process that was the member covers every record accepted by all R in the retained range. The first such answer can supply the end, and of several the lowest does. A process that its node started later answers for what is on the disk, and that can be a copy from before the last records. Of such answers it takes two, or one if the epoch had no other member, and the lowest but one supplies the end. One that ends below what is proven committed, or durable on that member, is known to be such a copy and does not count at all. Of two reports of one process the dirty one stays. All copies come from one sequencer incarnation, so overlapping records agree. The clean tail may extend beyond the last successful publish.
- The first valid `Decided` fixes `decided_end`, exact source ranges, retained bytes and any loss. Hide any longer local tail. Preserve selected records through that end even if their publishers timed out. The last commit notification may have been lost.
- Record `committed_prefix` from the highest valid sequencer commit report for this assignment, supplied by `Reseat`, `AdvanceProven`, the stop receipt of the sequencer or an original member. This proves in-memory acceptance on all R. A local tail alone cannot advance it. A clean tail that the member's own process reports below a proven commit is a contradiction. Reject the command and leave the epoch to an operator instead of capping the commit.
- For each original member i, record `d[i]`, its last verified contiguous durable offset for this assignment, capped at the end. Use a sealed report or a previously recorded sync receipt. A missing member contributes its last proven offset, never the sequencer's commit pointer. Without evidence use the trim floor for that epoch, or zero. Apply the same floor to commit progress.
- Define `durable_prefix = min(d[i])` over the original R members. Above the trim floor this proves historical sync on every member through that offset. Availability today is tracked separately. If corruption or loss invalidates a current location, withdraw it from the read plan.
- A superseded sequencer that still runs tells with `AdvanceProven` what it heard and the record lacks, from 1 s after its epoch was closed until that is `Recovered`. A commit report advances only `committed_prefix`. Only sync evidence for the named member advances `d[i]`. Keep the end immutable and recompute both the repair range and the required receipts on apply.

### Repair and release

Define `repair_from = min(committed_prefix, durable_prefix)`. Require R verified durable copies of every retained offset in `(repair_from, decided_end]` outside explicit loss ranges. This covers both the uncertain suffix and gaps in durable evidence, including for members that have yet to respond.

1. Pin and verify the sources for each required range. Use position, continuity and chunk checksums. Reuse verified matching stretches, including those already synced on clean members.
2. Restore short members or use eligible spares if a member is unavailable. A replacement can hold just the repaired stretch. Preserve original positions and bind every repair to its decision. Repair cannot reopen the epoch for `STORE`. One spare stands in for each member that is away, and one more for a holder that has said nothing of its store for 60 s, a second after twice that. A spare is active and up, stores records and has a weight above zero. One that has a copy already comes first, then the members of the current epoch. If none of those has a stretch, ask every other node that is up. If every holder lacks another part of a stretch, cut it where the damage begins and ends, and find a source for each piece.
3. Each target syncs the data, required metadata and a completion record naming the decision, range and store. Obtain receipts from distinct verified stores for the required range. Revalidate earlier seal reports against the selected decision and the reachable store before counting the matching bytes. A missing member's earlier report can establish historical progress but cannot stand in for a current repair receipt. Resume interrupted transfers from verified ranges.
4. Registry apply checks coverage per disjoint range against the original epoch's R. Wait if there are too few targets, even when the successor uses a lower R. After a disaster fewer nodes can be left than an old epoch had members. Its shard then stops accepting records at the [write limits](#write-limits-during-recovery) until enough nodes have joined. An empty repair range needs no transfer. Record only verified locations, including any surviving copies of earlier history. Making new copies of committed and fully synced history in place of a node that is gone remains deferred. What a node on record lacks itself it copies again, see [Damaged records](#damaged-records).
5. Apply `Recovered` before crossing the boundary. Until then serve at most the known committed prefix of the old epoch and withhold later epochs. Release the repaired log in order, including gaps. Rebuild IDs before admitting ID-bearing writes. A verified copy that turns up later joins the locations with `Repaired`.

If A reports a clean tail and commit of 100 and B and C last proved durable through 50, offsets 51 through 100 need three durable copies. The same rule holds whether B and C report dirty at 50 or stay silent. With no reports for B and C the repair range starts at the trim floor. Losing progress reports can cost an entire retained epoch of verification or copying.

If A holds 101 and B and C hold 100, all clean, `SealClean` chooses 100. If A alone supplies a normal `Decided` at 101 before the others answer, retain 101 and repair it to R before release. Losing its only source stalls recovery until a verified copy returns or an explicit loss is recorded.

This separation of recovery and release follows the [LogDevice recovery model](https://logdevice.io/docs/Recovery.html). The fixed membership, write-all rule and registry transitions are specific to autobus.

### Clean and dirty replicas

- A graceful stop closes store admission, drains writes, flushes and syncs a `Clean` marker for that boot. A new boot syncs an entry of its own to the journal before taking writes.
- After `quiesce_after` without stores and with no outstanding or failed flushes, enqueue `Quiesced(tail)` for the next journal batch. Serialize it with stores. A racing store either cancels the pending marker or syncs a later `Open` before `STORED`. Steady traffic keeps the epoch open. Only the first store following an actual quiescence needs another journal sync.
- After a crash, accept `Quiesced` as clean only if it was persisted, has no subsequent `Open` and the recorded tail is verified. Elapsed idle time alone proves nothing. A valid checkpoint of an already trimmed prefix counts toward continuity.
- After an unclean stop (or a flush IO error), an `Open` epoch without a subsequent `Quiesced`, completed `Sealed` or clean shutdown is dirty. A synced `Fence` still forbids stores. A subsequent clean shutdown cannot erase an earlier uncertainty.
- A dirty member can provide a verified on-disk prefix. It cannot assert that its tail includes every acknowledged record. Before recovery readers get what is proven as committed, from whichever member has it. Where the epoch has one replica nobody else can prove more, so after a crash it serves at most the smaller of its verified tail and its saved commit position. Both are subject to the shard release rule.
- After `Recovered`, only verified durable ranges covered by the decision become authoritative on each node. Any later-arriving copy must conform to the decision and its gaps.

### Sequencer stop before loss

A storage fence prevents new write-all operations. An old sequencer can still receive the last outstanding `STORED` for an earlier operation. For example, all three replicas store ID X, then fail to flush. Recovery chooses an empty prefix at 0 s. The final reply lets the isolated sequencer commit X at 1 s. Starting a 120 s hold at 0 s would allow another X only 119 s after that commit.

- Require `StopSequencer` evidence before applying `Recovered` with any loss or adding loss to a recovered epoch. A decision and repair may proceed while waiting. Retain the ordinary delayed-reply path for lossless recovery.
- Scope the evidence to generation, shard, epoch and sequencer incarnation. After applying supersession, serialize stop with assignment and commit advancement. Close admission, freeze the last committed offset and ignore subsequent storage replies before returning the stop receipt. Include the final commit evidence. Repeated stops are idempotent. A restarted process cannot resume the old epoch.
- The coordinator submits the authenticated receipt. If the original process cannot answer, accept proof from the exclusive continuous store that the previous process exited, or an explicit operator confirmation of external fencing or destruction. Record the evidence and operator. Suspicion, a new boot slot, a storage fence and an expired ingress proof alone are insufficient. A partition can delay lossy recovery indefinitely.
- `AbandonEpoch` and offline recovery must cover the sequencer as well as all storage owners, even when it has no storage role. Offline recovery retires all earlier sequencers, including those whose records survive the rewrite. Delayed delivery of an already committed client result never restarts its ID window.

### Loss, forced recovery and break-glass abandonment

- Without the clean replies that this takes and with some original members missing, wait. When all R answer without them, join their verified copies. The end is the last offset that any of them holds, what none of them holds below it is a bounded loss, and the unknown remainder after it is marked as possible loss. Apply the normal repair rule to every retained range.
- A loss gap covers the unknown remainder through the epoch boundary, even when the exact number of lost records is unknowable. A reader already beyond the surviving tail still receives the boundary gap. Empty queues can receive conservative shard-wide gaps.
- `ForceEnd` is a destructive admin operation. Require an applied fence, the exact shard, generation, epoch, expected recovery state and explicit acceptance of loss. With missing members it can select a verified surviving prefix and declare the remainder lost. Without a fence it fails. For a fenced epoch every member that is not named as gone has to have reported, also beside a clean tail, and the end has to be the one that was reviewed. For a range of a decided or recovered epoch every node that may hold a record of it has to be named as gone, and the range has to lie above the trim position. For multiple losses the CLI can generate a bounded plan scoped to a destroyed node incarnation. Include the epochs that name this node as a member or as a holder of copies: fenced ones whose end waits for its word alone, and ranges of decided and recovered ones of which it alone has a copy on record. The node has to be down and the incarnation its last. List what is left out and why, for example an epoch without a fence or a range that other nodes may hold as well. List generation, shard, epoch, expected decision version, surviving ranges and proposed loss per entry. Require review of this fixed list and explicit acceptance. Send one conditional `ForceEnd` per entry, skip changed or recovered items and report individual outcomes. Retries cannot expand the list or imply `AbandonEpoch`.
- If the last source disappears after `Decided`, keep the decided end. An explicit `ForceEnd` can mark only the reviewed unavailable ranges as lost within that decision. Preserve the operator identity, evidence and loss range. Complete normal recovery for what remains. A late copy cannot fill a declared gap.
- After recovery, temporary unavailability of every copy of a historical range returns an error. For permanent loss, `ForceEnd` on a recovered epoch can only add an explicit loss range. Bind the request to the exact decision version and inclusive offset range. It preserves the end and all other ranges, including verified suffixes held on replacement stores. Loss declarations invalidate affected dedup history. Never infer permanent loss from a timeout.
- Use `AbandonEpoch` only when every original member is permanently unavailable and cannot return a fence. Require external confirmation that all original owners are dead or fenced, the exact generation, shard, epoch and member incarnations, and an explicit waiver of stale-writer linearizability and acceptance of total loss. Apply permanently bans those incarnations, marks the epoch `Recovered` with a loss gap covering its untrimmed extent, records the operator and evidence, and triggers the full ID wait. A registry ban alone cannot stop isolated writers.

## Deduplication

Use `(queue, Nats-Msg-Id)` as the key. A sequencer reserves an entry before assigning an offset. A repeat joins the pending request or returns the original position with `duplicate: true`. Never reuse a pending ID while its outcome is unknown. The first publish and up to 63 repeats wait for one pending ID. A further one is told that its outcome is unknown, and has to come again with the same ID.

- Measure a minimum window from commit on the sequencer's monotonic clock. An in-flight record first accepted by recovery starts its window at `Recovered` or `SealClean`. Preserve its original epoch's window. Conservative expiry can suppress retries longer than the configured window.
- Keep active and pending IDs in bounded RAM. The store writes no list of them beside the records. After a takeover they come from the verified records of the window, since only a record proves that its ID was used. The block's flush timestamp says nothing about when the record became committed.
- During handoff hold ID-bearing publishes until all predecessors are recovered. Rebuild from retained records, verified repair ranges and any live buffers. Exclude records above the canonical end, below or at the trim position or inside a loss range, but never discard surviving IDs reconstructed from healthy ranges in other epochs just because one epoch had a loss. Keep the latest surviving position per key.
- On recovery, inspect the entire previously uncertain suffix through the selected end, even on `SealClean` and even when its blocks are older than the window. For later handoffs and entries in the committed prefix, skip an ID only with positive evidence that the window elapsed after commit. A [release checkpoint](#release-checkpoints) older than the applicable window by 1/64 of it suffices. Aged blocks without expiry evidence still require examination.
- Restart included entries' timers conservatively. If coverage is incomplete, rebuilding exceeds budget or any predecessor epoch in the unresolved chain had a loss making history uncertain, withhold ID-bearing publishes for a full applicable window from the later of full predecessor recovery (when all predecessors of the active epoch are `Recovered` and the shard becomes ID-rebuild eligible) and any later post-recovery loss declaration. After `AbandonEpoch` apply the same rule. After offline cluster recovery wait the immutable cluster maximum window because the missing history can include a configuration change. The wait begins with the first tick after that moment and lasts 1/64 longer than the window, for the clocks of sequencers. A sequencer that is there from the start can also measure it on its own clock. Restart waits after a sequencer change unless elapsed time is proved.
- A loss added to a recovered epoch while another predecessor is unresolved extends the hold through a full window after the last predecessor recovers. After the wait, incomplete historical coverage no longer blocks ID admission. Keep current live and pending IDs. Historical reads still stall at missing data.
- Window changes apply to new epochs. Honor older windows, use the longest applicable one for a wait and reject settings above the maximum fixed at init or incompatible with retention. Preserve the current epoch's live and pending entries. On exhaustion reject new IDs with a retryable error.
- For example, all members flush X at time 0 and the sequencer dies before commit. `SealClean` selects X at 180 seconds. With a 120-second window a retry at 181 seconds must return X's original position or wait. Its record is three minutes old.

The guarantee covers acceptance within the window. A timed-out operation may have committed. Retrying without an ID or after expiry can append again.

## Read path

1. Hash the queue and load its generation history, trim point and assignments. Default to the oldest retained record. Accept a cursor only in the context of its queue.
2. Reject malformed cursors immediately. For an unknown generation, an apparently future epoch or any history-dependent rejection, first run `read_barrier` and apply through it. If freshness cannot be established, return a retryable result. A valid cursor from a newer node must survive a lagging observer.
3. Return `invalid_cursor` for an epoch above the active generation's authoritative high-water mark or an offset above a known non-lossy recovered end. Inside a lossy range report the gap. A position above a retired generation's high-water mark can belong to missing history. Report its [recovery boundary](#disaster-recovery-for-voter-majority-loss) once released. An unknown generation after a fresh read is a terminal `history_unavailable` with an explicit discontinuity warning. Never silently reinterpret it as the active generation.
4. Compute the release limit from applied recovery state and commit reports. Stop at the first unresolved epoch, including for time seeks and cursors from later publishes. Wait within the deadline or return a retryable result. Serve the committed portion of an open epoch from memory or disk. For recovered ranges use the recorded verified locations.
5. Prefer the local replica, then the same zone, then any authoritative copy. A copy whose node says that it lacks the records comes last, and one that was slow to answer comes later for 30 s. Use a bulk link for remote ranges. On a missing range, a read limit or a failed CRC, try another copy within budget. Mark corrupt chunks unavailable locally, and count and log them.
6. Deliver matching records and intervening gaps in position order, respecting the release, byte and count limits. Finish the batch with `204 EOB`, its watermark and a count of record and gap messages. The [client](#read) verifies the whole batch before using any part of it.

Follow mode (`wait_ms > 0`) waits for a matching record, a gap or the deadline. Traffic on other queues in the shard must not cause a loop of empty replies.

The watermark lets a reader step over records for other queues. It cannot skip an undelivered matching record, an unreported gap or an unresolved boundary. A lagging replica cannot move a watermark backwards. If no progress is possible return the input cursor unchanged or a retryable error. If the next record alone exceeds the byte limit, report the required size.

A `trimmed` gap advances to the trim position within a generation. A bounded `loss` gap advances to its last lost offset. An exclusive `after` at that offset resumes with the next position. For an unknown tail use the special cursor `generation:epoch:end`, valid only after that lossy epoch is recovered. It resumes after the gap even when no successor exists. A cursor inside a gap receives the remainder even if no records follow. A generation discontinuity is a loss gap with reason `cluster_recovery` and cursor `new_generation:0:0`. The boundary stays readable after ordinary data trimming. Split trim gaps at every generation boundary. If a trim crosses generations, report the trimmed old prefix, the recovery boundary and any trimmed new prefix in that order, even across single-message batches. Retain the old terminal cursor for this purpose.

For a time cursor (`start_time`), search retained epoch and partition time ranges in position order. If a trimmed record can have had a timestamp at or after `start_time`, deliver a `trimmed` gap first so time-seeking consumers have gap visibility. The registry keeps the newest timestamp among what is trimmed for this. Timestamps come from the clocks of the sequencers, so after a change of sequencer the answer is as exact as those clocks agree, and a gap can be delivered when nothing was missed. If `start_time` is newer than every released record, return an empty batch with the watermark at the current released tip (or wait in follow mode for records at or after `start_time`). Otherwise start at the first released record of the queue with a timestamp at or after the requested time, then follow position order. Do not assume timestamps increase across epochs.

Deliver a loss that the search passes as well, because the time of what was lost is not known. A search does not end at a gap: the batch ends with the first matching record, right in front of it, or at the released tip. If there are more gaps than the batch has room for, a `trimmed` gap gives way to a loss, and of the losses the last ones stay. A search that cannot reach its end is an error and returns no gap by itself, since a reader that goes on from there no longer has the time. It can be tried again, except when the first matching record is larger than the reader takes. A tip in front of an epoch that is not recovered counts as the released tip, so a reader that goes on from it can be given records older than its `start_time` once that epoch is recovered.

## Storage

### Layout

```
META/ (the same directory as DATA/ unless --meta-dir is set)
  lock                  exclusive flock held by the live process
  node.key              Ed25519 private key (0600)
  node.json             format version, NodeId, quepaxa_replica_id, cluster id, recovery generation, store id, listen addresses,
                        advertised URL, name of the registry directory, original QuePaxa Config
  registry/             QuePaxa write-ahead log and versioned snapshots, or registry-<first 8 digits of the generation>-<replica>/
                        after a rebind or a recovery. node.json names the one in use
  meta.journal          boots, Open, Quiesced, Fence, Sealed, Clean, tails and saved commits, verified copies, through where each file
                        is confirmed, torn stretches of files, how far shards are trimmed, files that are given up or gone, the
                        highest registry slot relied on, the registry time estimate, the write step of the disk
  meta.checkpoint       atomic compacted snapshot of live meta.journal state
  grants/               pending node grants written by local add-admin-key
  starts                nonces of starts that the store may not know of yet
  rebind.json           operation of a rebind that is not finished
  recovery.json         generation that recover-cluster made here, and where its bundle is

DATA/
  lock                  exclusive flock, held together with META/lock
  store.id              store id and NodeId matching node.json
  meta.ref              path of the metadata directory, when it is separate
  log/
    p-00000123.data     versioned flush blocks, all shards interleaved
    p-00000123.index    versioned index segments, appended as the partition fills, and one of the whole file once it closes
```

`--meta-dir` keeps `registry/`, `meta.journal` and `meta.checkpoint` syncs off an HDD payload spindle. At `init` and `join` pair the directories using the same random store ID in `node.json` and `DATA/store.id`. Lock both and refuse mismatched IDs, a missing ID or a `--meta-dir` inconsistent with `DATA/meta.ref`. Later starts need only `--data`. Reserve free space separately on the metadata device.

### Write side

- Keep two write buffers of 256 MiB each. They take memory as records come and are not preallocated. One accepts records as the other flushes. Swap on `flush_interval` or earlier when full. Skip flushing empty buffers on idle nodes. A seal can request an early flush. Batch journal syncs across shards without replying before the required sync.
- Split a swapped buffer into whole, independently verifiable blocks. Bound the encoded size of each block by the segment byte limit and reserve index space for its chunks. Split before a record would exceed either limit. Validate at startup that the largest legal record, headers, index entry and alignment padding fit. Flush the resulting blocks sequentially. Several blocks may share a sync.
  - The header contains magic with the format version, partition ID, sequence number, file offset, total length, estimated registry time and, for each shard epoch, its range, its commit coverage and where it lies in the block. A header is at most 4 MiB, which is room for 65,536 epochs. A flush with more writes several blocks.
  - The records of an epoch come in runs of about 1 MiB in the order of their offsets, and each run has chunks of about 128 KiB for each queue. Store the queue name once per chunk and use a separate CRC32C for each chunk. The list of an epoch's chunks lies in front of them with a checksum of its own, so whoever asks for one shard does not read the lists of all.
  - The CRC of a header and of each chunk goes on from the random ID of the store. So neither the payload of a client nor a data file of another node can pass for a block of this store. This is no protection against somebody who can read the files. The ID is in no message to a client or a peer. It stands in `store.id` and in `node.json`, and without it the data files cannot be read.
  - The CRC of a chunk also goes on from the partition ID, the sequence number, the file offset and the epoch. So a block is valid only in the place it was written for.
  - Copies made by a recovery or a repair are blocks of a second kind with a magic of their own. Each has one epoch and the slot of the decision it was made under. A copy proves its range and never raises the tail of an original member.
  - Ordinary direct IO and sync do not imply [torn-write protection](https://man7.org/linux/man-pages/man2/pwritev2.2.html). A valid header alone can never prove a record exists.
- Write `Quiesced(tail)` for an epoch only after `quiesce_after` without stores and with nothing unflushed, batched with other journal writes (see [Clean and dirty replicas](#clean-and-dirty-replicas)).
- Allocate in 64 MiB steps up to the partition size, ahead of the next encoded write. Extend only on demand and align writes to the device. At close, sync the final data and index, then release unused allocation where supported. With [Linux KEEP_SIZE](https://man7.org/linux/man-pages/man2/fallocate.2.html) space beyond EOF can still be allocated. Measure allocated blocks and handle unsupported tail reclamation by retaining bounded extent slack. Sync parent directories after creation or rename. Advance durable progress only after successful completion of data and required metadata syncs. On error report the last verified position.
- If both buffers are occupied, stop accepting stores. Backpressure reaches the sequencer and then publishers. Export the age of the oldest unflushed record, the buffered bytes and the flush duration.
- Keep one sequential payload stream per node. There is no background data compaction.
- Checkpoint `meta.journal` into `meta.checkpoint` (write, fsync, atomic rename, fsync dir) when it has 16 MiB, and begin it anew, so startup replay and disk usage stay bounded over months of operation. A start copies the whole entries to a new file before it relies on them. It drops a last entry that was cut off. An entry that is whole and does not verify, or a missing one, stops the start: the store does not guess what was on record. The journal cannot tell a synced entry that lost its end from one that was never synced.

### Indexes and memory

- Append index segments to the partition's `.index` file as blocks become available. Close a segment after 10 seconds, or before adding a whole block would exceed 64 MiB of encoded blocks or a span of 65,536 block numbers. A 256 MiB buffer therefore yields at least four blocks when full. A block belongs to exactly one segment.
- Each segment is a directory of rows, sorted by generation, shard and epoch: one for the whole epoch and then one for each of its queues by name. A row lists the blocks that have something of it, each with first and last offset, number of records, latest timestamp and where it lies, delta-coded. Cut the rows into parts of about 32 KiB with a checksum each, and let the table of contents say with which epoch and name each part begins. A lookup reads the contents and one part, which costs no more than a Bloom filter would and is exact. Sync the segments when the partition closes. No start relies on them: it makes every index again from the blocks it reads and writes what differs.
- Close the partition with a directory of the same form for the whole file, with one entry per epoch and queue. Merge it in memory and leave it out if its names take more than 64 MiB. Readers then go by the segments. Publish after syncing the file and parent directory.
- Keep in RAM, for each epoch, the list of all blocks that have something of it with the offsets in each. A reader takes the blocks of its range from there and asks the directory of the file and then the segments where in a block its queue is. For a block that has no segment yet, or one whose index does not read, it goes by the head and the lists of the block itself. A directory that is missing or does not read never proves absence. The lists grow with the number of blocks on the disk and have no limit of their own.
- Close a partition on age, size or index bytes, whichever comes first. A start and a failed flush begin a new one too. No partition ID is used twice.
- Bound the write buffers, the tail cache, the read buffers, the ID table, the sequencer windows and the link queues one by one. In the write buffers and the tail cache a record counts with its encoded length and 128 bytes, which is about what it takes beside that. There is no budget for the node as a whole and no check at startup. The store of a node under full load can take 1.25 GiB: 512 MiB of write buffers, 256 MiB of tail cache, as much again for a moment while records of it are freed, 64 MiB for each of the two read slots, 64 MiB for the block that is being written and 64 MiB for the names of the open partition. The lists of blocks and the rows of the open segment come on top. The metrics `autobus_store_memory_bytes` and `autobus_store_memory_limit_bytes` show the write buffers, the tail cache and the read buffers.
- Charge variable-size keys, headers and payloads by bytes as well as counts. Reserve before acceptance. The limit on the index bytes of a partition bounds the rows of the open segment too: a partition is closed before its index could outgrow it. Reject or backpressure other work when its budget is exhausted.
- The RAM ID table of a shard holds 1,048,576 IDs, pending ones included. With a window of 2 minutes that is enough for about 8,700 distinct IDs per second and shard, with one of 10 minutes for about 1,700. Beyond that a publish with an ID is refused as temporarily unavailable until older ones expire, and publishes without an ID go on. Choose the window and the number of shards for the peak rate. Neither the table nor the number of shards can be changed later.

### Read isolation

- Tail reads use the write buffers and a fixed ring of recently flushed blocks. Only the flusher replaces ring entries. Slow clients cannot pin write buffers. Copy results into bounded output buffers or apply backpressure.
- Cold reads use direct IO into buffers of their own, one per slot, also for `.index` blocks. A read has at most 1 MiB, or one record where that is larger, and chunks up to 64 KiB apart are read together. There are two slots with a thread each.
- The flusher has a dedicated thread and never waits for a cold read slot. Reading for damage has one as well. Everything else that looks at the disk shares the two slots: clients, copies and verification for other nodes, the rebuild of the ID table and counts.
- Admission is by free slots only. A read that finds both taken, or whose deadline is over, gets `busy` at once and does not wait in the store. Version 1 does not watch the flush latency and has no thresholds.
- Bound retries across replicas and respect the request deadline. A node that gets `busy` asks the next one that has the records. Export how many reads were turned away and why.

The objective is a measured bound on write degradation under a specified workload. Disk scheduling, CPU and network contention remain shared. Measure it with the [storage benchmarks](#storage-benchmarks) on each supported medium.

### Damaged records

Damage is found while other nodes still have the record, and not only when somebody wants to read it.

- A start reads every block. A running node reads each file a day after something was written to it and then once a week, in pieces of 1 MiB with a pause after each, so that this takes at most `--disk-check-percent` of the time of the disk. Zero turns it off. Export how long ago the file was read that waits longest, as `autobus_store_unchecked_seconds`. A start counts as a reading. A block is damaged only if two readings in a row say so, since a wrong byte can come from the way to the disk.
- After its boot, and whenever its store reports damage, a node holds what the registry lists for it against what its store knows, and proposes `Compared` where the answer is new. It names what it lacks of an epoch as a whole, and only the node itself can take that back. It joins stretches beyond eight per epoch, which says too much and never too little.
- What a node lacks on record is a reason to read from others first, to copy, and to refuse a removal. It never gives a record up, never changes an end and never stands for a loss.
- A node that lacks something of a recovered epoch copies it from a node that surely has it and compares again. It copies one piece at a time and rests after each for as long as that took. An open epoch stays open: a member with damage goes on to take records, others serve what it lacks, and when the epoch is sealed it reports a dirty tail that names the hole. The recovery then makes the copy good.
- A record that is damaged on every node stays on record with all its holders until it is trimmed or an operator gives it up with `ForceEnd`. The command has every holder read the range first and offers only what none of them serves.

### Retention and capacity

#### Release checkpoints

- Stamp flush blocks for diagnostics with a non-decreasing registry time estimate. At a tick update, take the maximum of the old extrapolated estimate and the newly applied registry time, then extrapolate from that value with local monotonic time. Restore the highest persisted estimate on restart. Delayed ticks cannot move it backwards. Estimates never authorize expiry or deletion.
- The sequencer of an open epoch reports how far the epoch is committed and the newest timestamp up to there (`Released`), batched across the shards of a node with a pause of up to 5 s between batches. Apply notes it as a release checkpoint of the shard, if no earlier epoch is unresolved and the last checkpoint is at least a sixteenth of the trim age old, or one `tick_interval` where that is longer. The registry stays off the per-record path.
- The trim age is the retention, or `max_dedup_window` plus a margin of 1/64 for the clocks of sequencers where that is longer.
- The first tick applied after a checkpoint gives it its base time. That tick can include time from before the checkpoint. Every later one measures from a base applied after it. No other clock has a part in it.
- A tick that finds a checkpoint as old as the trim age moves the trim position through it. Epochs before it are dropped as a whole. In an epoch that is closed and not recovered yet the position stops in front of what may have to be repaired, at the last offset that is known as committed and as synced by all original members, and the checkpoint waits there. A range held behind an unresolved boundary cannot start aging until released. During loss of registry progress, trimming waits.
- A shard has at most seventeen checkpoints, and more for a while after the retention was raised. Records therefore outlive the retention by up to a sixteenth of it, and by what else is in their file.
- Trim an old released prefix of a long-running epoch without expiring the epoch itself. Never prune an unresolved assignment, its fence, decision, repair source or unaccounted suffix on age alone. The trim position cannot cross an unresolved boundary.
- Before unlinking the last partition covering an open epoch's tail, persist a `(durable_tail, known_committed)` checkpoint for that epoch in `meta.journal` so a subsequent restart or `SEAL` preserves the contiguous offset floor.
- Retire a recovered epoch's locations and gaps only after the trim position covers them and no recovery or ID lookup needs them. Preserve the shard trim position and highest allocated epoch.
- Unlink a payload partition (and its `.index`) only when every range in it is trimmed or safely discarded by an applied decision, with no readers or repairs using it.

#### Physical disk limits

- Estimate payload capacity from ingest rate, retention and R. Add headers, indexes, padding, open partitions, repair copies and headroom for delayed release or trimming.
- Track `pinned_partition_bytes` per node. Count actual allocated payload and index bytes of a pinned file once. Export the sum, the limit and what is reserved. The shards that hold them are those with an epoch that is not recovered, which `shard list` shows. A single stalled range can pin a file full of healthy traffic.
- Charge reservations separately. Before a capped store pins a shared file, reserve the remaining possible growth up to the payload and index limits against `max_pinned_partition_bytes`. Records in memory that will begin another file reserve a whole partition with its index, so a small `--partition-size` leaves more room for capped writes on a small disk. Files that a disk read is using count as held. This bounds future exposure while physical allocation grows by extent. Account for rotation. Share a reservation for one file. At close replace the growth allowance with actual held bytes. A refusal returns `recovery_stalled` and pauses that shard. It does not spend `lag_reply_budget` or trigger a reseat.
- Rebuild charges on restart. Release a pin only when all unresolved ranges in that file clear. Keep counting disk allocation until actual reclamation. Recovery can pin existing files involuntarily. If over budget, refuse additional capped writes while preserving repair resources.
- On the data device let `growth` be two allocation steps plus room for the largest pending index segment. Set `reserve_low = max(capacity * disk_reserve_pct / 100, growth + meta_headroom)`. Use the metadata reserve as `meta_headroom` on a shared device and zero when metadata is separate. A dedicated metadata device enforces its own `meta_reserve`. With the values of version 1 `growth` is 192 MiB. Count as free only what is left once both write buffers are on the disk, 576 MiB less than the filesystem says. So a node whose metadata is on the same device is full with less than 1.75 GiB free, and on a device of more than about 24 GiB with less than 5 percent and 576 MiB. Check projected free space before extending. On reserve exhaustion report full and stop accepting stores. Re-enter above `reserve_low + growth` and once metadata capacity is healthy. The reserve is there so that no write ever fails for want of room. One that does, with `ENOSPC` or any other error, ends the process. Never discard unexpired records.

### Restart and graceful shutdown

#### Startup

1. Check filesystem types for data and metadata (`statfs` on Linux). Reject `tmpfs`, `overlayfs`, `NFS` and `FUSE` by default, and `ext4` mounted with `data=writeback` or with a data mode that cannot be read from the kernel. Reserve `--allow-unsafe-fs` for development and tests.
2. Acquire exclusive locks on both store directories, once if they coincide. Check `node.json` and `DATA/store.id`. Refuse conflicting locks, missing identity or mismatches. Enforce [store ownership](#store-identity-and-copies) before opening the registry.
3. Recover the registry log, `meta.checkpoint` and `meta.journal`. Restore fences and tail checkpoints before handling stores. Treat interrupted `Open` epochs as dirty. Verify the journal evidence for clean or quiesced epochs against the data before trusting their tails.
4. Validate block identity, sequence, offsets, lengths, header and payload CRCs before rebuilding indexes or reporting a tail. On a torn, unconfirmed final write discard the incomplete block as a whole. One flush can write several blocks. Whole blocks of the same flush that follow the torn one stay, and the journal records which stretch of the file was discarded, together with the new durable end, so that every later start tells the same as the first. Never use IDs for failed chunks. A synced checkpoint or receipt extending beyond verified data requires an unavailable range and recovery, never a shorter clean tail. Isolate older chunk damage without silently truncating later records. The journal also has the steps in which the disk is written. On a disk that can only be read in larger steps the node does not start, and says so. Nothing of the store is damaged then, but not all of it could be read there. All this takes at least as long as it takes to read all files once. The node listens on no address before it is done, so health is not reachable either. Give the service manager no timeout for the start that is shorter.
5. Make the index of every partition again from its verified blocks, write what differs from the file, and restore durable ranges and repair receipts from the journal and the blocks. A suffix-only repair cannot establish a contiguous prefix starting at offset 1.
6. Once the process can serve authenticated peer traffic, return 200 on `/_autobus/health` so the proxy can route quorum traffic during simultaneous restarts. Permit peer catch-up and boot operations while keeping client readiness at 503. Catch up to the registry, request `Boot` with supported versions and wait for apply. The handling voter probes the registered address and declines a duplicate while the original answers. A normal restart presents no live incarnation during boot. Only an original continuous store can report historical evidence. Accept new stores exclusively for assignments under the new incarnation.
7. Resume outstanding recovery work and obtain fresh quorum proof before advertising client readiness on `/_autobus/ready`. Complete the ID rebuild or the conservative wait before accepting IDs.

#### Graceful shutdown on `SIGTERM` or `SIGINT`

1. Set client readiness to 503, reject new clients and commands and stop accepting new stores. Deliver any available results to existing clients and close all client sockets within the first second or sooner if freshness expires. Keep peer health at 200 while able to serve peers. Warn before shutdown would remove voter majority.
2. Propose `Down` to supersede current assignments cleanly.
3. Keep peer control links open for a short grace window (`shutdown_seal_grace`, default 5 s) to answer incoming `SEAL` requests cleanly (enabling single-round `SealClean`).
4. Flush all buffered writes, fsync open partitions, sync `Clean` in `meta.journal`, close listeners and release both locks.

### Disaster recovery for voter majority loss

The highest surviving registry snapshot can be arbitrarily far behind the lost majority. A forgotten epoch may have issued acknowledgements, and the snapshot cannot bound how many such epochs exist. Treat disaster recovery as a new generation. Preserve the verifiable history of the old generation and report a discontinuity on every shard.

1. Stop all surviving processes. Externally fence or confirm destruction of every inaccessible old voter, writer and storage owner before bringing up the replacement cluster. Account for powered-off nodes and prevent them from restarting with the old configuration. A generation check protects contact with the new cluster only.
2. Run `autobus local inspect` on the original stores of every available survivor, including observers. Choose the highest verified applied slot on the same history and export one snapshot with `local snapshot-export`. Investigate conflicting histories before proceeding.
3. Run `local recover-cluster prepare` once with the snapshot, new voter set and destroyed voters. It runs on a node that will install the bundle, and that node has to pass the checks of the next step. Generate a fresh 16-byte generation ID once and supply it as the new QuePaxa `Config.cluster_id`. Leave the derived wire ID to the crate. Keep the logical Autobus cluster ID stable. Write one immutable bundle with those inputs, the source generation and slot, snapshot and consensus state, replacement `Config` and rewritten registry. Never start two replacement clusters from competing bundles. `prepare` records in the metadata directory of its node which generation it made and where the bundle is, and refuses to make a second one from the same source without `--force`. It names every old voter and every other node that is neither destroyed nor to vote, because each of them could begin another cluster. A bundle made on another machine is beyond its sight.
4. The rewrite retains historical generation links, known ranges, trims, fences, recovery decisions and loss evidence. Supersede every open old assignment. Retire destroyed voters, ban their prior incarnations, set the new voter set and clear pending reconfiguration and planned moves. Give each new shard namespace its own epoch counter starting at zero. Insert an ordered `cluster_recovery` loss boundary after the old history of every shard, including apparently idle ones. Set the full ID hold for the new generation.
5. Install the identical bundle on every participating survivor using `local recover-cluster install`. Verify its source lineage and reject any store ahead of the source snapshot or on a conflicting branch. Reject a store whose last boot is not the last that the snapshot has of the node, since it was set back. One exception is a boot of its own that it was cut off from, as its nonce shows. Reject a registry whose digests differ from those of the snapshot, or that does not lead to it. The highest slot of a store comes from its records as well as from its journal, since a copy can be there before the journal names it. A node whose registry cannot be read to its end is refused without `--force`, because nobody knows what followed. The node has to be in the generation that the snapshot is of. One that missed an earlier recovery installs that bundle first. Use `recover_new_cluster` to install the new consensus cluster and persist the registry, configuration and generation together. A partial install must finish or roll back before starting. Repeating the same completed install is a no-op.
6. Restart with fresh boots. Verify old ranges against the bundle and original stores. Finish known decisions under their historical keys. An assignment without a decision on record ends as follows.
   - If it was still open in the snapshot and every original member is left and answers, it ends by the [normal rules](#decide-the-end), as after any crash. No end can have been fixed for it, since a member that had answered a lost decision knows a later slot than the snapshot and cannot install the bundle.
   - If it was superseded already and every original member is left and reports a clean tail, it ends at the lowest of them, and the unknown suffix is recorded as possible loss.
   - In every other case preserve only the prefix justified by surviving commit evidence and record the rest as possible loss. A longer local tail may have been discarded by a lost decision.
   - Records that an operator gave up shortly before the disaster come back if the decision about them was lost with the voters. After a second disaster records that were reported as lost can come back, if no member was stopped in order and a disk reads more than it did before.
   - A node named as destroyed is given up for every shard at once, also as a member and as a holder of copies, and no `ForceEnd` is required for it. Ranges of which only nodes had a copy on record that are destroyed or were removed are lost in the rewritten registry. A removed node needs no naming. `prepare` lists the shards that lose something and those that may.
7. Release verified history first, then the recovery gap, then new records. The gap resumes at `new_generation:0:0` even if no record was lost. New traffic obeys the normal predecessor gates. Start the full maximum dedup window wait on each shard after its old recovery finishes. The rewrite drops all join tokens. `prepare` lists the client keys with their permissions and the blocked nodes as of the snapshot. A key revoked or a node blocked after it is not so any more. The new generation admits only admins until one of them runs `autobus cluster admit-clients --yes` (`AdmitClients`). Without `--yes` the command shows what there is to check. Until then the connection of a client without admin permission is closed, and the client tries again.
8. Retain the bundle. Refuse peers with a mismatched generation. An original, previously offline store on the source history can install the same bundle if its slot is no higher and it has no conflicting state. An ahead or divergent node cannot merge its history. Isolate it and provision a fresh identity. The same holds for a node that was named as destroyed, and `Unblock` refuses it. Never let a late data copy fill a declared gap. This covers gaps on record in the snapshot. If a loss was declared after the snapshot and a survivor holds the record with proof of its commit, the new generation keeps the record. Nobody that is left can know of the declaration.

The new generation protects position uniqueness independently of voter lag. A snapshot ending at epoch 10 may miss epoch 267 or many more. The original stream and positions remain tied to their generation even if the same numeric sequence is allocated in the new one.

### Platform IO abstraction and Linux filesystems

Isolate all OS file operations behind a small storage backend trait so Linux, FreeBSD, macOS and Windows share the same write buffers, partition format, indexes and read admission logic while letting Linux-specific optimizations evolve independently.

- Use owned `AlignedBuf` buffers with at least 4 KiB alignment and meet any stricter device requirements. Validate addresses, lengths and offsets. Pass buffers by value into positional `read_at(offset, buf)` and `write_at(offset, buf)` calls and return them on completion. The same ownership model supports a later Linux `io_uring` backend with registered buffers and fallback on `ENOSYS` or `EPERM`.
- Start with portable blocking direct IO using one dedicated flusher thread and a fixed cold-read worker pool sized to `cold read IO slots`. Removing files, reading for damage and freeing records have a thread each, so that neither the flusher nor the node waits for them. Separate `preallocate`, `sync_data`, `sync_dir`, `lock_dir` and `detect_fs` operations on the trait.

| Platform | Direct / unbuffered IO | Preallocation | Durability sync | Lock and unlink semantics |
|---|---|---|---|---|
| Linux (primary) | `O_DIRECT` | `fallocate(FALLOC_FL_KEEP_SIZE)` | `fdatasync` + `fsync` on parent dir | `flock` on `lock`, unlink while open readers drain |
| FreeBSD | `O_DIRECT` | `posix_fallocate` | `fdatasync` + `fsync` on parent dir | `flock` on `lock`, unlink while open readers drain |
| macOS | `fcntl(F_NOCACHE)` | `fcntl(F_PREALLOCATE)` | `fcntl(F_FULLFSYNC)` + `fsync` on parent dir (plain `fsync` does not flush drive cache) | `flock` on `lock`, unlink while open readers drain |
| Windows | `FILE_FLAG_NO_BUFFERING` | `SetFileInformationByHandle(FileAllocationInfo)` | `FlushFileBuffers` | `LockFileEx`, open with `FILE_SHARE_DELETE` or defer unlink until reader refcount reaches zero |

Linux filesystem targets include **ext4**, **XFS** and **btrfs**.

- On **ext4** use incremental `fallocate(FALLOC_FL_KEEP_SIZE)` with `O_DIRECT` and `fdatasync`. Measure extent conversion cost and tail reclamation. Defer recycling retired files until benchmarks justify its additional retained space.
- On **XFS** use `fallocate(FALLOC_FL_KEEP_SIZE)` with `O_DIRECT` and `fdatasync`. Query required alignment via `statx(STATX_DIOALIGN)` (Linux 6.1+), falling back to 4 KiB. It is never less than that. Allocation groups scale well under concurrent cold-read slots.
- On **btrfs**, measure buffered fallback and copy-on-write overhead with the target kernel and mount settings. Test `FS_NOCOW_FL` (`NODATACOW`) on new empty partition files before any writes or preallocation. This trades filesystem data checksums for lower overhead. Keep application CRCs and test corruption detection. Prefer new files to overwriting shared extents after snapshots. Metadata exhaustion can raise `ENOSPC` despite reported free space. Test the reserve under this condition.

### Tuning by medium

Version 1 runs with the values for spinning disks on every medium: 1000 ms, two slots, a gap of 64 KiB and two buffers of 256 MiB. None of them can be set. The table is where to begin once they can.

| Setting | HDD starting point | SSD starting point |
|---|---|---|
| `flush_interval` | 1000 ms | 50 to 100 ms |
| cold read IO slots | 1 to 2 | 16 to 64 |
| read coalescing distance | larger to avoid seeks | smaller |
| write buffer capacity | peak ingest times flush interval with headroom | same sizing rule |

Many low-rate queues on HDD create small, widely separated chunks. Backfill becomes seek-bound. Start with dozens of queues on HDD (ideally with `--meta-dir` on SSD) and measure the usable range before increasing cardinality.

## Client protocol

### Subset

- Speak the NATS client protocol over binary WebSocket frames. A frame may hold part of a protocol message or several. Support `INFO`, `CONNECT`, `PING`, `PONG`, `PUB`, `HPUB`, `SUB`, `UNSUB`, `MSG`, `HMSG`, `+OK` and `-ERR`.
- Include `server_id`, `server_name`, `version`, `proto` (1), `max_payload`, `headers`, `auth_required`, `nonce`, `connect_urls` and the cluster ID as `cluster` in `INFO`. Advertise reachable client addresses as `host:port`, including the port for HTTPS proxies. The [NATS server](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2640-L2656) puts WebSocket addresses into `connect_urls` for this connection. [nats.go](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4182-L4253) supplies the scheme.
- Accept literal reply inboxes and a single trailing `*` in `_INBOX.<token>.*`. Match subscriptions only for replies on the originating connection. This supports the [Go request multiplexer](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4886-L4893) and [asynchronous publish replies](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/jetstream/publish.go#L407-L418).
- For rejected subscriptions and unauthorized or reserved publishes without a reply, use `-ERR 'Permissions Violation for Subscription to "<subject>"'` or `-ERR 'Permissions Violation for Publish to "<subject>"'`. Verify that `nats.go` and `nats.js` keep the connection open on these exact errors.
- Use [NATS user NKeys](https://docs.nats.io/learn/security/authentication-basics). `INFO` supplies a fresh nonce. `CONNECT` carries the encoded user public key in `nkey` and the signature of the nonce in `sig`, using [unpadded URL-safe base64](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L3053-L3065). Accept standard padded base64 as well, which `nats.js` sends. Use a compatible NKey library. Init creates the first admin key.

### Publish

`PUB <queue> [reply] <bytes>` or `HPUB` with headers appends one record. With a reply subject return a JetStream-shaped acknowledgement. Use `shard-<id>-<generation>` as the stream name. The pair `(stream, seq)` identifies a record for clients that preserve u64 values. Autobus clients use the exact `cursor` string.

```json
{"stream":"shard-17-7d91aa3f8e6d4920b65a741ac5500cef","seq":7696581394474,"cursor":"7d91aa3f8e6d4920b65a741ac5500cef:7:42"}
```

Use the nested JetStream error envelope so clients can distinguish a failed publish from a successful acknowledgement.

```json
{"error":{"code":503,"err_code":10008,"description":"recovery in progress","retryable":true,"reason":"recovery_in_progress"}}
```

- On a dedup hit return the original position and add `"duplicate":true`. Use `Nats-Msg-Id` as the ID. Reject unsupported `Nats-Expected-*` conditions.
- The CLI obtains `$AB.API.PUB.INFO.<queue>` with publish permission before a retryable publish. Include `Autobus-Expected-Generation` and `Autobus-Min-Dedup-Ms` as request-only conditions on the original and retries. The sequencer must reject a changed generation or a shorter effective window before assignment. Consume these fields before stripping delivery metadata. Reject unsupported conditions. Reserve other `Autobus-*`, `Status`, `Description` and `Nats-*` except `Nats-Msg-Id` case-insensitively.
- Keep `seq` numeric for clients that decode an unsigned 64-bit JetStream sequence. The [JavaScript client](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/jetstream/src/types.ts) represents it as a number. At epoch 8192, offset 1 already exceeds [safe integer precision](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/MAX_SAFE_INTEGER). Clients needing exact cursors must retain the `cursor` string from the raw reply if their library drops it. Do not reconstruct cursors from rounded numbers.
- Every error names its cause in `reason`, and `retryable` says whether the same request can succeed later. A timeout or disconnect can leave the outcome unknown. Do not assume stock libraries expose these fields.

| code, `err_code` | `reason` of a publish error |
| --- | --- |
| 400, 10003 | `invalid_subject`, `too_large`, `invalid_headers`, `invalid_msg_id`, `unsupported_condition` |
| 403, 40006 | `permission_denied` |
| 409, 40001 | `generation_changed` |
| 409, 40002 | `dedup_window_too_short` |
| 503, 10008, retryable | `shard_unavailable`, `recovery_in_progress`, `id_not_ready`, `write_cap_reached`, `capacity_exhausted`, `ingress_not_ready` |
| 504, 40007 | `unknown_outcome` |

- A protocol `+OK` is separate from the publish result. Use a reply subject to learn the outcome.

### Read

Publish a request to `$AB.API.READ.<queue>` with a reply inbox subscribed for multiple messages. Keep the subscription through the end of the batch. A single-response request helper would consume only the first reply.

```json
{"after":"7d91aa3f8e6d4920b65a741ac5500cef:7:42","batch":100,"max_bytes":1048576,"wait_ms":1000}
```

Use at most one starting selector, an exclusive `after` string, inclusive `start_time` in RFC 3339 format or `"tail":true` for the released tip. The server bounds count, total bytes including headers and gaps, and wait time. The client sets limits it can buffer. An individual reply that cannot fit returns a size error without advancing.

| Reply | Body | Headers |
|---|---|---|
| record | stored payload | stored headers plus `Nats-Subject`, `Nats-Sequence` as decimal text, `Nats-Time-Stamp`, `Autobus-Cursor` and, if the record has a message ID, `Nats-Msg-Id` |
| gap | empty | `Autobus-Gap` set to `loss` or `trimmed` and `Autobus-Next-After` carrying the gap cursor, plus `Autobus-Gap-Reason: cluster_recovery` at a generation boundary |
| end of batch | empty | NATS status line `NATS/1.0 204 EOB`, `Autobus-Next-After` carrying the watermark and `Autobus-Batch-Count` carrying the total count of record and gap messages sent in the batch |

Use a fresh inbox per attempt. Save the input cursor and buffer all messages within the negotiated limits. Before exposing any output, require a valid `204 EOB`, ordered positions and a matching `Autobus-Batch-Count` including gaps. On count mismatch, missing EOB, overflow, disconnect or protocol error, discard the entire unverified batch. Retry transient failures from the saved batch start on a new inbox. Never resume from the last arrival in a failed batch. Count verification detects missing replies on an ordered connection, but cannot locate them.

For example, a batch contains offsets 11, 25 and 49. Receiving only 11 and 49 followed by count 3 leaves the input cursor untouched. Retrying after 49 would skip 25. When starting at the tail, first resolve the tip with a watermark-only request and reuse that exact cursor across retries. Resolve relative times once.

The server owns the delivery metadata. Deliver gaps in order, including a gap at the end of an otherwise empty batch. A terminal error never advances the cursor. The format borrows from [JetStream batched direct get](#nats-and-jetstream-sources). The subject and cursor contract belong to autobus.

### Admin API

Requests use JSON bodies and a reply subject. Mutations accept `dry_run` for preflight checks, except `TOKEN.CREATE`, `SHARD.CONFIRM_STOP` and `SHARD.ABANDON_EPOCH`, and `force` for permitted overrides. `CONFIG.SET`, `KEY.{ADD,REVOKE}`, `SHARD.REBALANCE` and all changes under `NODE` take `expect`, the slot of the last change that the caller saw, and are refused as a conflict if another came after it. `CLUSTER.CANCEL_VOTERS` takes the `requested_slot` of the change and `CLUSTER.ADMIT_CLIENTS` the `generation`. The ingress fills in any of these from its own state when it is missing. `SHARD.FORCE_END` for one shard and `SHARD.ABANDON_EPOCH` take a `request_id` for retries instead, which the ingress makes up when it is missing. The plan for a destroyed node takes none. `CLUSTER.UPGRADE_FINALIZE`, `TOKEN.{CREATE,REVOKE}` and `SHARD.CONFIRM_STOP` take none of these. Paginate `.LIST` replies with `after`, `limit` and `next_cursor` to fit within the message limit. Pagination tokens are separate from record cursors.

| Subject | Permission | Purpose |
|---|---|---|
| `$AB.API.INFO` | read | cluster settings, active generation, version, voter set, pending reconfiguration and registry slot |
| `$AB.API.PUB.INFO.<queue>` | publish | generation, effective shard epoch and dedup window, readiness, payload and admission limits only |
| `$AB.API.CONFIG.SET` | admin | update mutable cluster settings with bounds and impact guards |
| `$AB.API.CLUSTER.UPGRADE_FINALIZE` | admin | advance `cluster_version` once every non-removed, non-blocked node supports the target version |
| `$AB.API.CLUSTER.CANCEL_VOTERS` | admin | call off a recorded change of the voters that is not decided yet |
| `$AB.API.CLUSTER.ADMIT_CLIENTS` | admin | let clients without admin permission in again after an offline recovery |
| `$AB.API.NODE.LIST` | read | paginated peers with ids, addresses, zones, roles, weight, versions, state, voter and probe liveness |
| `$AB.API.NODE.{UPDATE,BLOCK,UNBLOCK,DRAIN,UNDRAIN,REMOVE,PROMOTE,DEMOTE,ROLES}` | admin | node lifecycle and dial-back-verified metadata updates |
| `$AB.API.TOKEN.{CREATE,LIST,REVOKE}` | admin | join tokens (`CREATE` takes client-computed secret hash + `token_id`) |
| `$AB.API.KEY.{ADD,LIST,REVOKE}` | admin | client keys (`REVOKE` refuses the last active admin key) |
| `$AB.API.SHARD.{LIST,INFO}` | read | assignments, generation boundaries, decision version, sequencer stop evidence, commit and durable prefixes, per-member evidence, repair range, `blocked_on`, retained and reported bytes, trim position and what holds it back, ID readiness and gaps. Only admins see the keys of operators and their reasons. `SHARD.INFO.<shard>` works as well |
| `$AB.API.SHARD.{CONFIRM_STOP,FORCE_END,ABANDON_EPOCH,REBALANCE}` | admin | external sequencer fencing confirmation, explicit loss declaration, break-glass abandonment or paced placement change |
| `$AB.API.QUEUE.LIST` | read | paginated queues from the retained ranges of every shard |
| `$AB.API.QUEUE.INFO.<queue>` | read | first and last released positions, record count after a cursor |

`$AB.API.CONFIG.SET` enforces a replication of 1 or 3, the limits of the timers in [Configuration](#configuration), a dedup window between 4 ms and the immutable maximum, and retention strictly above that maximum. More replicas than there are eligible storage nodes is a concern that `--force` passes over. Release evidence governs actual deletion. Require `--force` and support `--dry-run` for replication changes and retention reductions. Pace replication changes through `max_planned_moves`.

Joining and replica rebind run on the peer endpoint. For queue statistics consult one authoritative replica per disjoint range, counting whole blocks from the index and reading the records of a block only where the index does not cover all of it. Return incomplete coverage explicitly. The answer names in `uncounted` how many offsets could not be counted. 0 promises that every acknowledged record is counted that is neither trimmed nor declared lost, and that comes after `after` if that is given. Damage that nobody has found yet in a block that is counted from the index does not show, though a read would fail there. Whenever one may be missing the number is above 0: exact where the registry or the sequencer tells how many offsets it is about, and 1 for each epoch whose end is not decided and for each open epoch whose sequencer does not answer. That includes what is committed in front of the recovery of an epoch, which no read delivers yet. A long list of queues comes in pages, and each page is counted at its own moment. Subtracting two cursors cannot give queue lag.

## Single static binary and command line

The `autobus` binary runs the daemon and provides bootstrap, join, publish, read, administration and offline recovery commands.

### Global conventions

- Write data and structured output to `stdout`. Send diagnostics, progress, raw-mode gap notices and errors to `stderr`.
- For clients and admins, CLI flags override environment variables, which override the optional client profile at `$XDG_CONFIG_HOME/autobus/config.toml` or `--profile NAME`.
  - `--server URL[,URL...]` or `AUTOBUS_SERVER` supplies WebSocket endpoints. Discover others through `INFO.connect_urls` and fail over automatically.
  - `--key FILE` or `AUTOBUS_KEY` names the NKey seed file (0600).
  - `--ca FILE` or `AUTOBUS_CA` selects a custom CA bundle for outgoing `wss://` connections.
  - `--timeout DUR` or `AUTOBUS_TIMEOUT` sets the request timeout, default 10 seconds. `queue list` and `shard force-end` for a range have 60. `node block` and `node remove` can have to wait for other nodes to compare their stores, by default 15 seconds in all. `--timeout` sets that too.
  - `--json` emits machine-readable JSON or streaming JSONL on `stdout`.
  - `-v` or `--verbose` writes connection, routing, retry and timing diagnostics to `stderr`.

#### Exit codes

| Code | Meaning |
|---|---|
| `0` | success |
| `1` | general runtime or protocol error |
| `2` | invalid CLI arguments, subject or cursor |
| `3` | retryable cluster error (shard unavailable, busy, timeout, recovery in progress). Also a `read` without `--follow` that ends in front of an epoch that is not recovered |
| `4` | authentication or permission denied |
| `5` | ambiguous publish outcome (disconnected or timed out after send, safe retry exhausted) |
| `6` | gap encountered during read when `--fail-on-gap` is enabled |

### Node lifecycle

Separate one-shot provisioning (`init`, `join`) from steady-state daemon execution (`run`) so systemd units (`ExecStart=autobus run --data /var/lib/autobus`) stay idempotent, while also supporting single-command startup (`--run`, and later `run --init` / `run --join`) for containers and development.

```
# Bootstrap a new cluster (writes DATA/ and bootstrap admin NKey and exits 0 unless --run)
autobus init --data DIR [--meta-dir META_DIR] --advertise wss://n1.example.com \
  --admin-key-out /etc/autobus/admin.nk \
  [--listen 127.0.0.1:7422] [--metrics-listen ADDR] \
  [--max-dedup-window DUR] \
  [--shards 256] [--replication 3] [--zone Z] [--roles storage,sequencer] [--allow-unsafe-fs] [--run]

# Join an existing cluster (performs admission + snapshot install and exits 0 unless --run)
# Pass token via --token-file or AUTOBUS_TOKEN to avoid exposing secrets in process argv
autobus join --data DIR [--meta-dir META_DIR] --seed wss://n1.example.com --advertise wss://n2.example.com \
  (--token TOKEN | --token-file PATH) \
  [--listen 127.0.0.1:7422] [--metrics-listen ADDR] \
  [--zone Z] [--roles storage,sequencer] [--ca FILE] [--allow-unsafe-fs] [--run]

# Run an initialized node (--init and --join on an empty DIR for one-shot dev/container use are not in version 1)
autobus run --data DIR [--meta-dir META_DIR] [--listen ADDR] [--metrics-listen ADDR] \
  [--max-pinned-partition-bytes SIZE] [--partition-size SIZE] [--partition-span DUR] \
  [--disk-check-percent PERCENT] [--ca FILE] [--allow-unsafe-fs] [-v]
```

- `init` refuses a `DATA/` directory that holds a node, an unfinished join or files it does not know. What an interrupted `init` left there it clears away and begins anew. It checks filesystem support, writes the store id to both directories, generates `node.key` (`0600`), writes the initial admin user NKey seed to `--admin-key-out` (`0600`, printing a one-time path notice on `stderr`), bootstraps the QuePaxa log with `Bootstrap`, and exits `0` (or starts serving with `--run`).
- `join` refuses an already-joined `DATA/` directory, but automatically resumes an interrupted join if `node.key` exists without a completed `node.json` / snapshot (idempotent admission without consuming another token use). It persists `node.json`, the store id and the registry snapshot, verifies the local files, and exits `0` (or starts serving with `--run`).
- `run` checks filesystem support, finds the metadata directory through `DATA/meta.ref`, acquires both locks, verifies the store id, loads local bindings from `node.json` (while reading cluster-authoritative advertised `URL`, `zone`, `weight` and `roles` from the registry), boots, and serves until `SIGTERM` or `SIGINT`, which runs the [graceful shutdown sequence](#restart-and-graceful-shutdown). `--partition-size` (64 MiB at least) and `--partition-span` say when a file of records is closed. A file is deleted as a whole, so smaller ones give space back sooner and take more memory for their indexes.

### Publishing with `autobus pub`

```
# Single record from argument, file or raw stdin
autobus pub QUEUE DATA [--id ID] [--header K=V]... [--no-ack] [--retry-timeout DUR] [--json]
autobus pub QUEUE --file PATH [--id ID] [--header K=V]... [--no-ack] [--retry-timeout DUR] [--json]
autobus pub QUEUE --stdin [--id ID] [--header K=V]... [--no-ack] [--retry-timeout DUR] [--json]

# Streaming line mode (default when stdin is not a TTY and no DATA/--file/--stdin is given)
autobus pub QUEUE [--lines] [--delimiter SEP] [--header K=V]... \
  [--no-ack] [--concurrency N] [--retry-timeout DUR] [--json]
```

- With DATA, `--file` or `--stdin`, publish one record and print the full `generation:epoch:offset` string on acknowledgement. JSON output includes `stream`, `cursor`, `seq` and `duplicate`. In line mode generate a unique `Nats-Msg-Id` for each logical line and reuse it across retries. Reject `--id` in line mode with exit code 2.
- `--concurrency` defaults to `1`, preserving input line order under Guarantee 1. Setting `--concurrency > 1` pipelines overlapping publishes for higher throughput, which can reorder lines across partial retries because Guarantee 1 orders only sequentially invoked publishes.
- Retry explicit transient refusals with jittered backoff up to `--retry-timeout` (default 30 s). After an uncertain send use only the same ID and original publish conditions. Count the safe window from the first attempt using local monotonic time, including reconnect delay. If generation or window safety is uncertain or the deadline expires, return the ID and ambiguous outcome on `stderr` and exit 5. In streaming mode, if a lowered `dedup_window` causes `Autobus-Min-Dedup-Ms` rejection on a fresh unsent line, refresh `$AB.API.PUB.INFO.<queue>` and continue rather than wedging the stream; retries of an already-sent uncertain line still fail as ambiguous (exit 5). Delayed delivery beyond the server's dedup window remains outside the guarantee.
- `--no-ack` sends `PUB`/`HPUB` without a reply subject and emits no cursor. Errors are limited to local framing/disconnect failures.

### Reading with `autobus read`

```
autobus read QUEUE \
  [--after CURSOR | --since RFC3339_OR_REL | --tail] \
  [--batch N] [--max-bytes SIZE] [--wait DUR] \
  [--follow | -f] [--limit N] \
  [--cursor-file PATH] [--format raw|jsonl|pretty] \
  [--no-newline] [--show-headers] [--fail-on-gap] [--skip-gap]
```

- Start with the oldest retained record, an exact `--after CURSOR`, an absolute or relative `--since` or the released tip with `--tail`. Accept full record, gap and generation boundary cursors as opaque strings. When none is specified, prefer an existing `--cursor-file` scoped to this queue and cluster.
- Buffer and [verify the batch](#read) before emitting records, printing gaps or advancing local state. Limit the requested batch to the remaining `--limit`. A failed attempt produces no output. Reconnect and retry from the saved start, even if later replies arrived after the missing message.
- In `raw` mode write payloads to `stdout` and gap details to `stderr`. Use newline delimiters unless reading a single record or using `--no-newline`. In `jsonl` mode emit records with exact string cursors and inline gap objects including the reason and next cursor. In `pretty` mode show cursors, timestamps, headers and payloads.
- After successful output and flush, replace the cursor file using a synced temporary file, rename and parent directory sync. A crash between output and checkpoint can repeat output. On `--fail-on-gap` emit only the pre-gap portion of a verified batch, report the gap on `stderr`, checkpoint no further than the last emitted pre-gap position and exit 6. Resume at the gap unless the operator crosses it with `--skip-gap` or `--after`.
- With `--follow`, use the last completed watermark as the next exclusive `after` cursor. Reconnect transparently across advertised peers. A recovery discontinuity obeys the same gap rules as other loss.
- Without `--follow`, a read that reaches the released tip looks at its shard before it ends. If an epoch there has ended and is not recovered, records can be held back: say so on `stderr` with the cursor to go on from, and exit 3. `stdout` and the cursor file are the same as without it. Exit 0 only if no epoch of the shard began or ended between a look before the last read and one after it, where one node gave the first look and the read, and read once more otherwise. If the shard does not come to rest within `--timeout`, say that it cannot be told and exit 3 as well. A read that got all it was to print, by `--limit` or with `--tail` alone, does not look. The batch reply has nothing about this, so another client asks `SHARD.LIST` itself.

### Administration and cluster operations

All admin commands are ordinary authenticated NATS clients speaking `$AB.API.*`. They follow pagination automatically on `.LIST` endpoints, and those of nodes, shards, tokens and keys expose `--limit` and `--after`. NODE is the numeric node ID that `node list` shows.

```
# Cluster overview, upgrades and mutable config
autobus info [--json]                          # also: autobus cluster info
autobus cluster upgrade-finalize [--dry-run] [--json]
autobus cluster cancel-voters [--dry-run]
autobus cluster admit-clients [--generation G] [--yes] [--dry-run]
autobus config get [--json]
autobus config set [--replication R] [--retention DUR] [--dedup-window DUR] \
  [--node-timeout DUR] [--store-timeout DUR] [--follow-interval DUR] \
  [--unrecovered-write-cap-bytes SIZE] [--unrecovered-write-cap-age DUR] \
  [--trickle-rebalance-rate N] [--max-planned-moves N] [--max-stalled-moves N] \
  [--liveness-interval DUR] [--tick-interval DUR] [--max-tick-delta DUR] [--reseat-cooldown DUR] \
  [--placement-holddown DUR] [--recovery-takeover-timeout DUR] [--fresh-dial-interval DUR] \
  [--lag-reply-budget DUR] [--seal-clean-wait DUR] [--dry-run] [--force]

# Node management (supports --dry-run and --force where safety checks apply)
autobus node list [--after CURSOR] [--limit N] [--json]
autobus node info NODE [--json]
autobus node update NODE [--advertise URL] [--zone Z] [--weight N] [--dry-run] [--force]
autobus node roles NODE --roles storage,sequencer [--dry-run] [--force]
autobus node drain NODE [--dry-run] [--force]
autobus node undrain NODE [--dry-run]
autobus node block NODE [--dry-run] [--force]
autobus node unblock NODE
autobus node remove NODE [--dry-run] [--force]
autobus node promote NODE... [--dry-run]
autobus node demote NODE [--dry-run]

# Join tokens (secret generated client-side and only hash sent to registry) and client NKeys
autobus token create [--ttl 1h] [--uses 1] [--roles storage,sequencer] [--json]
autobus token list [--after CURSOR] [--limit N] [--json]
autobus token revoke TOKEN_ID [--dry-run]
autobus key gen --out PATH [--json]
autobus key add PUBKEY --perms publish,read,admin [--name LABEL] [--dry-run]
autobus key list [--all] [--after CURSOR] [--limit N] [--json]
autobus key revoke PUBKEY [--dry-run]

# Shards (read permission for list/info), recovery and queues
autobus shard list [--stalled] [--after CURSOR] [--limit N] [--json]
autobus shard force-end --destroyed-node GEN:NODE:SLOT --dry-run --plan-out FILE
autobus shard force-end --plan FILE --accept-loss [--reason TEXT]
autobus shard info SHARD [--json]
autobus shard rebalance [--dry-run]
autobus shard confirm-stop SHARD --generation G --epoch E --sequencer GEN:NODE:SLOT --confirm-fenced --reason TEXT
autobus shard force-end SHARD --generation G --epoch E --expected-state STATE --accept-loss [--reason TEXT] \
  [--decision-version V --loss-range FIRST:LAST] [--gone GEN:NODE:SLOT,...] [--confirm-force-end TOKEN]
autobus shard abandon-epoch SHARD --generation G --epoch E --sequencer GEN:NODE:SLOT \
  --confirm-destroyed-incarnations GEN:NODE:SLOT,... --waive-linearizability --accept-loss [--reason TEXT] \
  [--confirm-abandon-risk TOKEN]
autobus queue list [--json]
autobus queue info QUEUE [--after CURSOR] [--json]
```

For `force-end` against a decided or recovered epoch, supply both the decision version and the exact range. Obtain them from `shard info`. Reject a changed decision, a range containing a surviving authoritative copy or an overlapping declaration. `--gone` names the holders that the operator gives up, and without `--confirm-force-end` the command only shows what would be lost and prints the token that confirms exactly that. `abandon-epoch` asks for a token in the same way if a named incarnation is still up, has started again since or votes. `confirm-stop` records operator evidence only after external fencing. It cannot itself stop a process.

### Offline local diagnostics and recovery

Offline commands run against `--data DIR` while the daemon is stopped. Acquire store locks and find the metadata directory through `DATA/meta.ref`.

```
autobus local inspect --data DIR [--verify-crc] [--json]
autobus local snapshot-export --data DIR --out FILE [--force]
autobus local recover-cluster prepare --data DIR [--meta-dir DIR] --snapshot FILE --out BUNDLE \
  --voters NODE_ID[,NODE_ID...] [--confirm-destroyed-voters NODE_ID[,NODE_ID...]] [--force]
autobus local recover-cluster install --data DIR [--meta-dir DIR] --bundle BUNDLE [--force]
autobus local rebind-registry --data DIR [--meta-dir DIR] --seed URL [--ca FILE]
autobus local add-admin-key --data DIR [--meta-dir DIR] --pubkey PUBKEY
```

- `inspect` changes nothing. Without `--verify-crc` it reads the journal and the headers of the blocks and says that the records were not verified. With it, it reads everything a start reads and reports what a start would find.
- Follow [disaster recovery](#disaster-recovery-for-voter-majority-loss) by running `prepare` once and `install` on each survivor with the same bundle.
- `inspect` and `snapshot-export` change nothing in either directory. The other four change the metadata. If that is separate, they refuse until `--meta-dir` names the directory in use, also with `--force`, because the `meta.ref` in a copy of a data directory still names that of the original. Such a refusal takes no lock, writes nothing and asks no seed.
- `rebind-registry` is the one `local` command that opens a connection, to the seed. See [Replica rebind](#replica-rebind).
- `add-admin-key` runs on a voter. It writes a pending grant carrying a unique `grant_id`, signed by the node key. The key becomes active once when that voter next starts and its `NodeGrant` applies, after which the voter unlinks the grant file so a later restart can never resurrect a revoked key. The grant names the last registry slot that the voter had applied when the operator left the key. Apply refuses it if the key was changed later, so a grant on another voter or in a copy of the directory does not bring a revoked key back either. A refused grant is removed as well. It counts for one start.

## Configuration

| Setting | Scope | Starting value |
|---|---|---|
| shard count | cluster, fixed at init | 256, at most 65,536 |
| max payload | cluster, fixed at init | 1 MiB |
| replication (R) | cluster, new epochs, existing shards move at the planned-move pace | 3 |
| retention | cluster (registry time) | 72 h |
| dedup window | cluster, new epochs | 2 min |
| `max_dedup_window` | cluster, fixed at init | defaults to the initial window, raise at init to allow longer future windows |
| `liveness_interval`: heartbeats, reverse probes and ingress barrier | cluster, local monotonic timers | 1 s |
| `tick_interval` | cluster, local elapsed time since applying the base | 1 s |
| release checkpoints | cluster, per shard, registry time | one per sixteenth of the trim age, at least one `tick_interval` apart |
| registry snapshot | node, fixed | 10,000 applied slots or 64 MiB of WAL, replaces the log a tenth of that later |
| registry digest | cluster, applied slots | every 1,024 slots, keep four |
| `admission_budget` | node, fixed, per admission attempt | 100 ms |
| `node_timeout` | cluster | 5 s |
| `store_timeout` | cluster | 3 s |
| `reseat_cooldown` | cluster | 30 s |
| `follow_interval` | cluster | 200 ms |
| `max_tick_delta_ms` | cluster | 60,000 ms |
| `placement_holddown` | cluster | 30 s |
| `trickle_rebalance_rate` | cluster | 1 shard / min |
| `recovery_takeover_timeout` | cluster, per candidate rank | 15 s |
| `fresh_dial_interval` | cluster | 60 s normally, immediately on suspicion then 1 s with jitter |
| `lag_reply_budget` | cluster | 10 s |
| `seal_clean_wait` | cluster | 500 ms |
| `max_planned_moves` | cluster, zero pauses starts | 8 |
| `max_stalled_moves` | cluster, stalled after 60 s of registry time without progress | 8 |
| `unrecovered_write_cap_bytes` | cluster, per shard cumulative | 64 MiB |
| `unrecovered_write_cap_age` | cluster, per shard registry time | 10 min |
| `max_pinned_partition_bytes` | node, given with `run`, additional capped writes | half of what is free above the reserve at the time, on top of what is held already. Zero disables capped writes |
| listen address, metrics listen, advertised URL, zone, roles | node | `127.0.0.1:7422`, off, none, none, `storage,sequencer` |
| `meta_dir` | node | same as `--data` |
| `flush_interval` | node, fixed | 1000 ms |
| `quiesce_after` | node, fixed | 30 s |
| `shutdown_seal_grace` | node, fixed | 5 s |
| write buffers, tail cache, read buffers | node, fixed | two of 256 MiB; 256 MiB; up to 64 MiB for each cold read slot |
| ID table, pending publishes | node, fixed, per shard sequencer | 1,048,576 IDs; 4,096 records or 64 MiB |
| client connections | node, fixed | 1,024; each with 256 requests or 16 MiB in flight and 16 MiB queued to be sent |
| link queues | node, fixed, per link | 4 MiB for control, 16 MiB for data, 8 MiB for bulk |
| index segment span | node, fixed | 10 s or 64 MiB, which is also the most that a block can have |
| cold read IO slots | node, fixed | 2 |
| partition span, partition size | node, given with `run` | 1 h; 1/64 of the disk, from 64 MiB to 8 GiB |
| index bytes per partition | node, fixed | an eighth of the partition size, from 256 MiB to 1 GiB |
| `disk_check_percent` | node, given with `run`, share of the time of the disk, zero disables | 10 percent |
| allocation step | node, fixed | 64 MiB |
| `disk_reserve_pct` | node, fixed, subject to growth floor and hysteresis | 5 percent |
| `meta_reserve` | node, fixed, on a separate metadata device and on a shared one | 1 GiB |

Of the settings with scope node, an operator sets the listen addresses, the metadata directory, the advertised URL, the zone and the roles at `init` or `join`, and `max_pinned_partition_bytes`, the partition size, the partition span and `disk_check_percent` with `run`. The last four are written down nowhere: give them at every start. `init --run` and `join --run` do not take them. All other settings of a node are fixed in version 1, and the table says what they are. `config set` changes the settings with scope cluster, except those that are fixed at init and the pace of the digests and release checkpoints, which belongs to the format. `init` takes the number of shards, the replication and `max_dedup_window`. The payload limit is always 1 MiB.

The cluster refuses timers that it could not work with: less than 1 s for `node_timeout`, `lag_reply_budget`, `recovery_takeover_timeout` and `fresh_dial_interval`, less than 100 ms for `store_timeout`, the heartbeat interval, `tick_interval` and `follow_interval`, a `max_tick_delta_ms` below the `tick_interval`, a heartbeat interval above a third of `node_timeout`, a `store_timeout` that is not below `node_timeout`, and any timer above 24 hours. `--force` does not pass over this. The retention, the deduplication window and the age of the write cap are not timers in this sense. A change of `follow_interval` counts for a node from its next start.

A single node can run with `--replication 1` and one voter. For a fault-tolerant prototype start with three voters and four storage nodes, with roles overlapping. Verify placement has capacity for both normal operation and a failed member.

## Failure behavior

| Event | Immediate effect | Recovery |
|---|---|---|
| storage replica crashes | affected shards cannot advance commit | reseat with a spare, fence and decide, then verify or repair from the lesser of the commit and durability prefixes |
| sequencer crashes | assignment stops issuing positions | allocate successor, fence and recover |
| graceful shutdown, drain or rebalance | members may flush different tails | use `SealClean` at the minimum if all R are clean, otherwise use normal recovery |
| idle epoch after a crash | the last synced journal state determines clean status | verify persisted `Quiesced(tail)`, otherwise treat an interrupted `Open` as dirty even after 30 s idle |
| dead inbound path (stopped proxy / wrong URL) | voter-dialed probes fail even if outbound heartbeats work | node marked down after `node_timeout`, shards move |
| expired proxy certificate | established links keep working, new dials fail | two failed fresh dials mark the node down, as long as each voter reaches at least half of the others |
| dead outbound path | node cannot reach voters or follow the registry | missing heartbeats mark it down after `node_timeout` |
| registry lag during mass failover | replica slot behind `required_registry_slot` | immediate catch-up + explicit `behind` reply avoids false `Reseat` storms |
| asymmetric link / gray failure | sequencer times out to one or more replicas while voters probe them up | soft reseat exclusion with cooldown (relaxed if < R eligible), move sequencer immediately if >= 2 replicas fail or reseats repeat |
| coordinator alive but partitioned from old members | no transition past takeover timeout | ranked candidates retry with staggered delays and conditional apply |
| ingress crashes | clients disconnect with possibly unknown results | reconnect and retry using the same ID within its window |
| minority of voters unavailable | registry progresses with majority | replace the dead voter and confirm delayed membership activation |
| voter majority lost | registry progress stops, ingress closes on freshness expiry | restore quorum or externally fence old owners and install one new generation with gaps and maximum ID wait |
| ingress isolated | reject requests and disconnect clients after `node_timeout` without fresh quorum proof | reconnect elsewhere or wait for successful barrier and catch-up |
| old writer isolated with all replicas | it can complete accepted work, successor waits | fence and fix the predecessor end before any successor stores |
| predecessor fenced, no end yet | all successor writes wait | choose a canonical end or complete explicit loss recovery |
| predecessor decided, repair incomplete | allow capped non-ID writes | hold crossing reads and ID-bearing writes until recovery and ID readiness |
| stalled writes pin interleaved files | physical allocation can dwarf logical usage | stop additional capped writes at the node budget and keep recovery resources available |
| dirty or missing members last durable at 50, commit 100 | offsets 51 through 100 lack all-member durability evidence | obtain R durable copies before `Recovered`, regardless of response order |
| all replicas dirty | unflushed acknowledged records may be lost | join the verified copies, repair, confirm sequencer stop before releasing loss and wait out ID window |
| repair source missing | no release of affected suffix | find another verified source or run `ForceEnd` |
| entire replica set permanently destroyed (unfencable) | shard cannot fence or advance | after out-of-band confirmation, admin runs `AbandonEpoch` to ban incarnations and resume with full-epoch loss gap |
| copied or rolled-back store | identity continuity is lost, even if the original is unreachable. The start is refused once the original has booted again | isolate the copy and provision a fresh identity, never accept it as the original's fence |
| node was offline during disaster recovery | peer handshake rejects a different generation | install the same bundle on an eligible original store or provision a new identity |
| `registry/` unusable on a node | node cannot follow the registry | on an observer, `local rebind-registry` keeps its `NodeId` and data under a new replica id. Demote a voter first |
| old binary meets a newer `cluster_version` | it stops applying and exits | upgrade the binary |
| sequencer crashes while a predecessor is unrecovered | its write-cap usage is unknown | successor accepts no capped writes until that epoch's end is decided |
| proxy reload | many links close together | reconnect with jitter, reseat if timeouts are exceeded |
| read storm | cold reads slow down or receive `busy` | whoever was turned away asks another node or tries again. There is room as soon as a read ends |
| disk reserve reached | node gets no new seats and stores no new records. It still admits clients, serves reads and commands, and hands publishes to the sequencers of other nodes | reseat, preserve data, re-enter only above `reserve_low + growth`. While no other nodes have room for all copies, the epoch stays: publishes are refused with exhausted capacity before they get a position, and what already has one waits for room. An operator makes room with a shorter retention, more space or more nodes |
| write or sync of records fails, also with `ENOSPC` | node takes no further part, writes what it can for up to 5 s and ends its process with an error | reseat as after a crash. Look at the disk before the node is started again. Its open epochs come back dirty |
| write or sync of `meta.journal` fails | node ends its process at once, since nobody can say what is on record | the same |
| disk completes nothing for 60 s while something waits for it | node ends its process and names the disk | reseat as after a crash, start again once the disk works |
| local chunk CRC corruption on read | corrupt replica refuses affected chunk, logs it and counts it in `autobus_store_damaged_blocks_total` | ingress fails over to another authoritative replica, other chunks in block remain readable. The node copies the records from a node that has them. `lacking_epochs` in `node info` is zero again after that |
| valid cursor newer than the local registry | local high-water mark is inconclusive | catch up through a read barrier or return a retryable error |
| message missing from a read batch | EOB count disagrees or EOB never arrives | discard the unverified batch and retry from its saved input cursor |
| old in-flight ID selected at recovery | its record may predate the window | reconstruct from the selected suffix or complete a conservative wait |

## Build

- Rust, one binary. Primary production target is Linux statically linked against musl. Also build portable binaries for FreeBSD, macOS and Windows sharing the same storage engine and CLI.
- Use rustls for outgoing `wss://` connections. The listener speaks plain HTTP behind the proxy.
- Use append-only files and local indexes over the platform IO abstraction. No RocksDB or other embedded storage engine.

## Deferred

- Optional Linux `io_uring` backend behind the owned-buffer storage trait (for high-IOPS NVMe cold-read workloads, with runtime fallback when blocked by seccomp or kernel policy).
- Rebuilding previously committed durable history after losing a member. Until then, surviving copies carry that history through retention.
- Changing the shard count, automatic voter management and a synchronous durability mode.
- Per-queue ACL subject patterns on client keys (this design uses cluster-wide `publish`, `read`, `admin` roles).
- Server-side consumers, live tail by `SUB`, wildcard reads across queues and a plain TCP client listener.
- Sorting a closed partition by queue for HDD backfill, multiple disks per node, cold storage and peer compression.
- Per-queue retention and dense counters.

### Not in version 1

These belong to the design and are not built.

- The client profile (`--profile NAME` and `$XDG_CONFIG_HOME/autobus/config.toml`). Flags and environment variables do the job.
- `run --init` and `run --join`. `init --run` and `join --run` do the same.
- Settings for the store of a node, such as the flush interval, the read slots and the buffers. [Configuration](#configuration) says which ones can be given.
- Admission of cold reads that follows the flush latency. A read gets a free slot or `busy`.
- Room on the bulk links and in the read slots that is kept for recovery and registry snapshots, with reads of old records by clients giving way first.
- An alert for damaged records or for too many pinned files. Metrics show both, and the log shows damage.
- The storage backends for FreeBSD, macOS and Windows. A node runs on Linux.
- The static build against musl has not been tried. The daemon is built and tested against glibc.

Speed and behavior on spinning disks, XFS and btrfs are not measured yet. Neither is a cluster whose nodes are on separate machines.

## Risks and pre-implementation verifications

Start with [deterministic simulation](#deterministic-protocol-simulation). Then verify these five `quepaxa 1.0.0-rc.3` contracts in an integration spike before writing the host loop. The tests in `spikes/quepaxa` do that, and a later version of the crate has to pass them first.

1. Verify progress through `3 -> 2 -> 3` with one dead voter. Two-member configuration acceptance alone does not establish liveness. Test `3 -> 4 -> 3` with a caught-up observer as well.
2. Measure the 64-slot activation delay with idle ticks, leader rotation and WAN latency. The crate fills the window with empty slots by itself. In virtual time and with its default timers that took 176 ms on links of 1 ms, and at most 6.4 s on links of 50 ms with a dead leader.
3. That an observer started under a fresh replica id from a snapshot follows the log and can later be promoted (the rebind path).
4. Drive `recover_new_cluster` from an observer snapshot using a fresh `Config.cluster_id`. Verify an outside observer actually follows new commits and can restart. Construction alone is insufficient.
5. Whether two crate versions interoperate on the wire when their record formats differ. The previous release shares neither the wire version nor the record format, so run one crate version per cluster.

### Remaining risks

- Evaluate recovery after overlapping failures and delayed reports. Missing durable evidence can force a large repair even when the surviving copy is intact. Measure proof traffic, bytes read and copied and time to resume ID-bearing publishes.
- Validate the age of release checkpoints through partitions, concurrent tick proposals, leadership changes and restart. Measure the registry work that they cost and the effect of a registry outage on retained disk space.
- Measure index overhead under high queue cardinality, the peak working set while splitting a full buffer and physical space pinned by sparse unreleased writes.
- The publish and read APIs target a subset of stock NATS client behavior. Exact `-ERR` handling (`Permissions Violation`), cursor handling and nested error parsing must be verified directly against `nats.go`, `nats.js` and the `nats` CLI.
- Direct IO, unwritten-extent sync latency, btrfs `NODATACOW`/`ENOSPC` and read interference depend on filesystem and device. Measure before relying on it in production.
- A full mesh through proxies can reconnect at once. Measure registry traffic, `behind` catch-up latency, recovery bandwidth and time to restore ID-bearing writes separately.

## Validation

Run the simulator first, then the QuePaxa spike, Linux storage benchmarks and client interoperability checks. Validate ordinary handoff before implementing offline recovery, rolling upgrades or additional platform backends. Model disaster recovery and the generation boundary in the simulator from the start.

### Deterministic protocol simulation

Start with one shard, four storage nodes, R = 3 and a deterministic registry. Add R = 1, changes of R and multiple consecutive handoffs. Model volatile buffers, durable journals, `Quiesced` transitions and disk IO errors separately. Check all six [guarantees](#guarantees) after each event. Keep reproducible traces of failures.

| Scenario | Required observation |
|---|---|
| normal `Decided` at 101, known commit 100, sole source lost before repair | no read or duplicate success for 101 until repair, otherwise require explicit loss |
| A clean at 100, B and C last reported durable through 50 | both silent and both dirty schedules require R copies of 51 through 100, a spare can replace a failed repair target |
| missing member with no durable report | assume the trim floor and verify the entire retained tail |
| clean tails 101, 100, 100 | `SealClean` ends at 100 without copying, any ID on 101 is excluded |
| one original member suspected down at handoff | propose `Fenced` on the first receipt without waiting for the fast path |
| all three stored 101, publisher saw success, trailing commit report lost | clean recovery retains 101 |
| `AdvanceProven` raises commit from 10 to 100 while one durable report remains at 50 | offsets 51 through 100 still require R durable receipts |
| normal decision at 100 while A holds 101 with an ID | rebuild excludes 101, a retry can append cleanly |
| ID X flushed at 0, no commit, `SealClean` includes it at 180 s with a 120 s window | at 181 s return the original position or wait, never append a second X |
| idle crash before and after the lazy marker sync | interrupted `Open` stays dirty until a persisted `Quiesced` and matching data establish cleanliness |
| steady low-rate shard, one record per flush interval | epoch stays `Open`, no journal sync per publish |
| store racing a `Quiesced` write | `STORED` only after an `Open` that follows the marker |
| A fenced, successor X attempted, delayed predecessor Y accepted by B, B supplies the clean end | reproduce the inversion with the fence-only rule, then verify X cannot succeed before the immutable decision |
| delayed storage replies and two consecutive handoffs | every predecessor end must be fixed before successor stores |
| unchanged snapshot and command trace, shuffled input map order | identical placements, transition results and canonical digests across architectures |
| lost boot and rebind replies, retry via another voter and after later boots | one assignment per operation, stale attempts cannot replace a newer incarnation |
| delayed barrier, partition and restored quorum | ingress closes by the freshness deadline plus jitter, peer recovery continues, reopening requires a fresh barrier |
| crash after fence sync, normal flush IO error or IO error during seal flush | refusal survives, any flush or seal IO error leaves the epoch dirty, never clean |
| out-of-order recovery where a later epoch recovers with loss before an earlier epoch recovers a pending ID | surviving ID from the earlier healthy epoch is retained in rebuild and the loss hold covers completion of all predecessors |
| post-recovery `ForceEnd` after permanent loss of all copies of a recovered range | adds an explicit loss range without changing the decided end and starts a fresh dedup window hold |
| disaster recovery preserving a resolved prefix (`forgotten_from > 0`) | surviving prefix stays readable before the generation boundary while forgotten epochs emit the recovery discontinuity |
| last old storage reply races a loss decision | wait for positive sequencer stop before releasing loss, reject replies after stop, retry the same ID at the hold deadline |
| earlier member seal followed by disappearance before decision | historical sync evidence survives, current repair receipts require revalidation |
| all original copies of offset 1 lost, spare holds repaired offset 2 | report loss of 1, retain 2 and its ID |
| incomplete ID rebuild after a clean handoff | resume IDs after the window even while historical reads stall |
| release checkpoint oracle across all fault seeds | `registry_time - checkpoint_reg_time <= monotonic_now - first_released_at(pos)` never ages faster than elapsed time since release |
| coordinator partitioned while two takeover timers expire | duplicate proposals converge to one decision and repair plan |
| all dirty, different disk tails, reader cursor beyond surviving data | verified ranges become readable, reader sees loss boundary, IDs wait a full window |
| no durable fence from any original member | ordinary cutover and `ForceEnd` fail, externally confirmed `AbandonEpoch` records loss and triggers the ID wait |
| decided predecessor awaiting repair, writes in e+1 and reseat to e+2 | carry usage, fix the end of e+1 and grant only the remainder while healthy shards keep trimming |
| sequencer of `e+1` crashes with unreported usage | `e+2` accepts no capped writes until `e+1` is decided |
| asymmetric partition where sequencer cannot reach 1 or 2 replicas, or R+1 cluster with second hiccup | soft exclusions relax when < R eligible, broken sequencer steps down immediately |
| lagging observer receiving `STORE`/`SEAL` with higher `required_registry_slot` | immediate catch-up + `behind` reply prevents false `Reseat` storm |
| replica answers `behind` or `busy` past `lag_reply_budget` | sequencer reseats |
| node cannot dial out or inbound proxy certificate expires | detect missing outbound heartbeats or consecutive failed fresh dials respectively |
| rolling restart and wall-clock jumps | release checkpoints in the registry retain age, missing progress delays deletion |
| concurrent ticks on one base and repeated leader rotation | one accepted delta per base, time advances within monotonic drift |
| a delayed tick of 1 s arrives after 60 s of extrapolation | block estimate cannot regress, neither estimate authorizes trimming |
| unreleased data sits longer than retention | expiry waits for release and its subsequent checkpoint, including through a registry outage |
| full-cluster cold start and returning node | hold-down prevents all shards landing on first R nodes, trickle rebalance restores balance |
| replication change, drain, undrain and zero planned limit | active and stalled moves stay bounded, pausing never cancels recovery |
| node-scoped loss plan races a completed repair | skip changed decisions, never convert an unfenced entry to a forced end |
| publisher has publish permission only, config or generation changes before retry | obtain scoped metadata, reject stale conditions and surface an uncertain outcome |
| original answers a boot probe, then becomes isolated while a copy exists | initial probe refuses a duplicate, isolation confers no ownership, a clone is never a fence source |
| snapshot ends at epoch 10, destroyed majority issued through 267 | even an identical packed sequence has a distinct full position and stream, emit a loss boundary and hold IDs |
| only one hidden epoch, survivor snapshot from an observer, late node offline | no silent history jump, accept only the chosen bundle, quarantine an ahead node |
| cursor from a newer assignment arrives at a lagging observer | catch up before rejection, return a retryable result without a barrier |
| lossy last epoch with no successor, gap replay and generation boundary | gap cursors remain valid and the first following record is delivered |
| time seek past tip, before trim and quiet queue follow | no release beyond an unresolved boundary and no empty-batch spin |
| read offsets 11, 25 and 49, drop 25 or a gap before EOB | no output or saved progress from the failed batch, replay from the original input |

Check liveness separately once communication and adequate capacity return. After completed recovery, every acknowledged publish inside retention must be readable or covered by an explicit gap. An unresolved dependency is only a temporary explanation while recovery is outstanding.

### Storage benchmarks

Compare identical sustained publish workloads with no readers, live tailers, cold random backfill and concurrent recovery. Run on HDD (including `--meta-dir` on SSD) and SSD across ext4, XFS and btrfs (including default CoW and NODATACOW on btrfs) with varying queue cardinality (up to 100k queues), payload size and message ID rate, and with readers a few minutes behind the tail inside the open partition. Record index segment and chunk directory bytes per payload byte at each cardinality and flush interval. Include buffer saturation, slow sync, torn writes, single-sector chunk corruption, `meta.journal` checkpointing, `ENOSPC` handling and reserve hysteresis.

Fill a 256 MiB write buffer with high-cardinality records. Verify every encoded block fits the 64 MiB segment limit and record peak index memory. Interrupt the write between header and payload, then during sync. An intact header must never resurrect a missing record.

Run a low-rate trickle through 73 hourly rotations. Compare allocated blocks with useful data and extent rounding, including a filesystem without tail reclamation. A full 8 GiB per file would cost 584 GiB. Require demand allocation and measure peak headroom while extending.

Put one 1 KiB unresolved record in each of 32 shared partitions filled to 8 GiB by healthy traffic. Distinguish the 32 KiB logical charge from 256 GiB of pinned payload. Repeat with partly filled files and a lower budget. Verify growth reservations, no double counting, continued healthy writes within available capacity, repair progress and reclamation after release and trim.

Measure accepted throughput, publish p99 and p99.9, flush p99 and maximum, oldest unflushed age, replication backlog, memory by pool, cold read throughput, rejections and recovery duration. Define acceptable throughput and tail-latency changes against the no-reader baseline before tuning the read slots or adding thresholds. Report offered load and rejected work.

### Client and CLI compatibility

Test the stock `nats` CLI, Go and JavaScript clients over WebSocket alongside `autobus`. Exercise NKey login, discovery, reconnect, multiplexed requests, transient `-ERR` handling, synchronous and asynchronous publish, duplicate and nested error replies, reserved headers and partial frames. Round-trip full cursors for epoch 8192, offsets 1 through 4 and two generations with identical numeric sequences. Check stream separation, exact cursor strings, loss cursors and the recovery gap.

Drop the first, middle or last response, a gap or EOB. Inject a late reply to an obsolete inbox. Check that no unverified batch changes stdout or the cursor file and that a retry replays the entire requested range. Test failure after stdout flush but before cursor replacement and document repeated output.

Exercise `autobus init`, `join` (interrupted resume and immediate post-token join), `run` graceful shutdown and unsafe-fs refusal, `pub` single/stream/concurrency/ambiguous exit `5`, `read` with `--cursor-file` crash-resume and `--fail-on-gap`/`--skip-gap`, `node update` dial-back, `token create` retry idempotency, paginated list APIs, `config set` guardrails, last-admin-key guard + `local add-admin-key` node grant, `cluster upgrade-finalize`, a mismatched `--meta-dir` pair, `local rebind-registry` and `local inspect`/`recover-cluster prepare`/`install`.

### Cluster integration

Use the verified QuePaxa adapter in place of the deterministic registry. Exercise join retry, snapshots, voter replacement, storage-node rebind, positive duplicate probes, external fencing of a relocated original, asymmetric faults, expired certificates, admin revocation, idempotent relay, partitions, zone failures, disk stalls and Caddy reloads. Compare traces against simulation. Measure time to resume ordinary writes, released reads and ID-bearing publishes separately. Restart every node behind proxies that have marked all backends unhealthy. Verify peer catch-up before client readiness. Isolate the old sequencer during lossy recovery and delay its final storage reply across the stop handshake.

Once ordinary recovery passes, exercise majority destruction with an observer ahead of a surviving voter, repeat installation after an interrupted bundle install, and bring back an offline node on both compatible and divergent histories. Test rolling upgrades including `UpgradeFinalize` (with and without a blocked dead node) and refusal by an old binary, plus `NodeGrant` crash-before-unlink replay protection after the key is revoked.

## References

These references identify the upstream mechanisms this specification builds on and the interoperability targets for testing. A source revision identifies a comparison point. It does not certify compatibility.

### QuePaxa sources

Autobus uses consensus to order registry changes. The proposed adapter targets [quepaxa 1.0.0-rc.3](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/README.md), an independent Rust implementation of the protocol described in [QuePaxa, SOSP 2023](https://doi.org/10.1145/3600006.3613150).

- [Driving the replica](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/driving.md) describes the host loop. The host owns storage, clocks and networking and must persist dependent state before sending messages.
- [Membership](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/membership.md) covers observers, promotion, delayed activation and retirement. Compare the voter set effective at a slot with the [registry rules](#quepaxa).
- [Read barriers](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/reads.md) inform the freshness requirement for ingress. The [transport boundary](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/docs/transport.md) explains the frame classes mapped onto peer links.
- [Configuration](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/api/config.rs), [initialization](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/replica/init.rs) and [snapshots](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/replica/snapshot.rs) are the starting points for testing observer rebind and offline recovery. The [adapter checks](#risks-and-pre-implementation-verifications) require progress under failure as well as successful construction.

### LogDevice sources

The archived LogDevice implementation is the basis for separating sequencing, replication and release. Autobus uses a fixed replica set per shard epoch. Its write-all rule, registry decisions, ID reconstruction and recovery gates are specific to Autobus.

- [Consistency](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/consistency.md) and [write path](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Write_path.md) explain the epoch store, sequencer, storage replies and release pointer.
- [Recovery](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Recovery.md), [replication](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Replication.md) and [read path](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/ReadPath.md) describe sealing, reconciling incomplete appends and reporting gaps. Compare [Autobus epoch changes](#epoch-change) and [repair](#repair-and-release).
- [LogsDB](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/LogsDB.md) describes time partitioning and dirty state for asynchronous durability. Autobus instead indexes append-only payload files and bounds memory for cold reads. [Storage benchmarks](#storage-benchmarks) specify how to measure the resulting interference.
- [Rebuilding](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Rebuilding.md) covers recovery of historical redundancy. Rebuilding an entire failed member remains outside the prototype.

### NATS and JetStream sources

Autobus targets a subset of the [NATS client protocol](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/reference/nats-protocol/nats-protocol/README.md) and [binary WebSocket framing](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/running-a-nats-service/configuration/websocket/README.md). The [client contract](#client-protocol) defines the supported operations and Autobus extensions.

| Interoperability target | Relevant source |
|---|---|
| Server discovery and errors | NATS Server v2.15.4 [WebSocket discovery](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2640-L2656) and [JetStream errors](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_errors_generated.go#L641-L644). Error 10008 indicates temporary unavailability. |
| Client connection | nats.go v1.56.0 [discovery](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4182-L4253), [nonce signatures](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L3053-L3065) and [WebSocket transport](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/ws.go). |
| Reply subscriptions | nats.go [request multiplexer](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4886-L4893), [asynchronous publish](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/jetstream/publish.go#L407-L418) and [pending limits](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L5740-L5744). A missing reply invalidates a read batch. |
| JavaScript client | nats.js v3.5.0 [publish types](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/jetstream/src/types.ts), [error envelopes](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/jetstream/src/jsbaseclient_api.ts) and [permission errors](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/core/src/errors.ts). Preserve string cursors beyond the [safe integer range](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/MAX_SAFE_INTEGER). |

[JetStream headers](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/nats-concepts/jetstream/headers.md) define message IDs and publish conditions. ADR-31, JetStream direct get, in the [NATS architecture and design collection](https://github.com/nats-io/nats-architecture-and-design) describes batched responses and the end-of-batch marker. Autobus defines its own request subjects, gap messages, count verification and cursor semantics.

### Operations and storage sources

- [Caddy reverse_proxy](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy) documents WebSocket upgrades and the effect of configuration reloads, including `stream_close_delay`. Test proxy reloads separately from peer failures.
- [Linux fallocate](https://man7.org/linux/man-pages/man2/fallocate.2.html) distinguishes allocated space from logical file length. Measure both under slow ingest and during repair.
- [Linux open](https://man7.org/linux/man-pages/man2/open.2.html), [vectored IO](https://man7.org/linux/man-pages/man2/pwritev2.2.html) and [fsync](https://man7.org/linux/man-pages/man2/fsync.2.html) describe direct IO alignment, torn-write protection and persistence. Each target platform needs its own crash and filesystem tests.
