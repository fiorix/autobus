# Autobus how-to

Architecture walkthrough and representative commands for standing up single-node, 3-node, and large-scale Autobus clusters. For full production setup (systemd, Caddy/nginx TLS, Prometheus alerts, and failure recovery), see [guide.md](guide.md). For normative protocol, storage, and wire rules, see [design.md](design.md).

## Mental model

- **One binary, every role:** `autobus` runs the Linux node daemon (`init`, `join`, `run`, `local`) and acts as the client and cluster admin CLI (`pub`, `read`, `info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`).
- **TLS at the proxy, NATS over WebSocket inside:** each node listens on plain HTTP (`127.0.0.1:7422` by default) behind an HTTPS reverse proxy such as Caddy or nginx. Clients speak the NATS WebSocket protocol with NKey auth; peers speak binary WebSocket over `/_autobus/peer` with pinned Ed25519 keys.
- **Consensus stays off the data path:** a small QuePaxa voter quorum (1, 3, or 5 nodes) replicates only cluster metadata (nodes, keys, tokens, settings, shard epochs, and recovery decisions). Queue records replicate directly from each shard's sequencer to its R storage nodes (R is 1 or 3).
- **Sequential direct-IO storage:** every node writes to one sequential append-only `O_DIRECT` partition stream using bounded memory pools (no LSM or background compaction). Under heavy read load, cold reads shed before hot writes degrade.
- **Explicit durability and cursor reads:** a publish is acknowledged once all R replicas hold it in RAM, and disks flush asynchronously. Readers pull verified batches from `$AB.API.READ.<queue>` using opaque cursors and receive explicit `trimmed` or `loss` gaps instead of silent skips.

## Single-node cluster (R = 1)

A single Linux node runs every role in one process: a 1-voter registry, client ingress, 256 shard sequencers (default `--shards 256`), and local append-only partitions. This fits development, edge hosts, or single-host queues. Because publishes are acknowledged from RAM and flushed asynchronously (every 1000 ms by default, plus disk latency and backlog), an unclean crash can lose recent acknowledged writes; on restart, recovery reports an explicit `loss` gap at that boundary.

### Node layout and request flow

```text
Client (autobus CLI / NATS SDK)
   |
   | wss:// (NATS over WebSocket, NKey auth)
   v
HTTPS Proxy (Caddy / nginx TLS)
   |
   | ws:// 127.0.0.1:7422
   v
+-------------------------------------------------------------------+
| Node 1 (single autobus binary)                                    |
|                                                                   |
|  [Client Ingress] ---> [Shard Sequencers (256)]                   |
|        ^                     |                                    |
|        |                     v                                    |
|  [1-Voter Registry]    [Double Write Buffer + Tail Cache]         |
|  (QuePaxa metadata)          | async flush (O_DIRECT + fdatasync) |
|                              v                                    |
|                        [Append-Only Partitions on Local Disk]     |
|                                                                   |
|  Loopback /metrics (127.0.0.1:9100, unproxied)                    |
+-------------------------------------------------------------------+
```

```text
Publish (PUB / HPUB with reply inbox):
  Client --(HPUB orders, Nats-Msg-Id)--> Node 1: hash -> shard, assign offset,
                                                 buffer in RAM
  Client <--(ack JSON + cursor g:e:o)--- Node 1
                                         Node 1 ==(async flush)==> Disk

Read (PUB $AB.API.READ.orders with reply inbox):
  Client --(after, batch, wait_ms)-----> Node 1
  Client <--(HMSG records / gaps)------- Node 1
  Client <--(204 EOB, Batch-Count)------ Node 1  (verify count before advance)
```

### Representative commands

Data directories must live on a supported Linux filesystem (ext4 without `data=writeback`, XFS, or btrfs); `tmpfs`, `overlayfs`, NFS, and FUSE are refused unless `--allow-unsafe-fs` is passed for testing.

```sh
# 1. Bootstrap data dir and initial admin NKey (R = 1)
autobus init --data /var/lib/autobus --advertise wss://n1.example.com \
  --admin-key-out /etc/autobus/admin.nk --replication 1

# 2. Run the node daemon (HTTPS proxy forwards wss://n1.example.com -> 127.0.0.1:7422)
autobus run --data /var/lib/autobus --metrics-listen 127.0.0.1:9100

# 3. Publish and tail a queue from any machine with the same binary
export AUTOBUS_SERVER=wss://n1.example.com
export AUTOBUS_KEY=/etc/autobus/admin.nk
autobus pub orders '{"id":101}' --id order-101
autobus read orders --follow --cursor-file ./orders.cursor
```

## 3-node cluster (R = 3)

In a 3-node cluster placed across three failure zones (`--zone`), all three nodes vote in QuePaxa (tolerating 1 lost voter) and serve ingress, sequencing, and storage. Every pair of nodes maintains three binary WebSocket link classes (`control`, `data`, `bulk`) so historical read backfills cannot stall consensus or live writes.

**Failover capacity note:** 3 storage nodes satisfy `R = 3` writes and 3-voter quorum, but losing any 1 storage node stalls new writes until that node returns because no spare exists to hold a 3rd copy. For rolling restarts and uninterrupted publishing during single-node failures, add a **4th eligible storage node** (4 storage nodes, 3 voters, `R = 3`). Affected shards pause briefly while predecessor ends are fixed, and writes with message IDs wait for recovery and ID readiness.

### Topology and replicated write path

```text
     Clients (connect to any node; discover peers via INFO.connect_urls)
            |                      |                      |
            v                      v                      v
  +--------------------+ +--------------------+ +--------------------+
  | Zone A             | | Zone B             | | Zone C             |
  | HTTPS Proxy (n1)   | | HTTPS Proxy (n2)   | | HTTPS Proxy (n3)   |
  |         |          | |         |          | |         |          |
  |         v          | |         v          | |         v          |
  | Node 1             | | Node 2             | | Node 3             |
  | Voter + Seq + Disk | | Voter + Seq + Disk | | Voter + Seq + Disk |
  +--------------------+ +--------------------+ +--------------------+
            ^                      ^                      ^
            +----------------------+----------------------+
                Full-mesh peer WS: control / data / bulk
                      (pinned Ed25519 node keys)
```

Any node can accept a publish. Ingress hashes the queue name to its shard, forwards the publish over a `data` link to that shard's active sequencer, and the sequencer replicates it to all R = 3 replicas before acknowledging:

```text
Client         Node 1 (Ingress+Store)   Node 2 (Seq+Store)   Node 3 (Store)
  |                     |                       |                   |
  |-- HPUB orders ----->|                       |                   |
  |                     |-- forward (data) ---->|                   |
  |                     |                       |-- check gates &   |
  |                     |                       |   assign offset   |
  |                     |<--- STORE (e, off) ---|--- STORE (e, off)->
  |                     |--- STORED (tail) ---->|<- STORED (tail) --|
  |                     |                       |-- all R=3 in RAM  |
  |                     |<--- ack (cursor) -----|   -> committed    |
  |<-- ack (cursor) ----|                       |                   |
  |                     |  (async O_DIRECT flush + durability sync) |
```

### Representative commands

```sh
# On Node 1: bootstrap with R = 3 (--run starts serving right after init)
autobus init --data /var/lib/autobus --advertise wss://n1.example.com \
  --admin-key-out /etc/autobus/admin.nk --zone zone-a --replication 3 --run

# On an operator shell: mint a join token (secret stays client-side; only hash enters registry)
export AUTOBUS_SERVER=wss://n1.example.com
export AUTOBUS_KEY=/etc/autobus/admin.nk
(umask 077 && autobus token create --ttl 1h --uses 2 > join.tok)

# On Node 2 (and likewise Node 3 with its own URL and zone; copy join.tok there first)
autobus join --data /var/lib/autobus --seed wss://n1.example.com \
  --advertise wss://n2.example.com --token-file /run/join.tok --zone zone-b --run

# On the operator shell: confirm node IDs, then promote both to voters in one change
autobus node list
autobus node promote 2 3
```

Promote from 1 voter to 3 voters in a single `autobus node promote 2 3` call: with 2 voters, losing either stops the registry. From 3 voters onward, promote or demote one voter at a time (waiting for `voter_change` to clear in `autobus info`). To run a 4th spare storage node, mint a token with `--uses 3`, join Node 4 as an observer, and leave voters at 3.

## Scaling to ~100 nodes

This section describes the target architecture; no cluster of this size has been run yet.

Autobus scales without pushing data through consensus or growing the voter quorum. A ~100-node cluster keeps a **5-voter QuePaxa control plane** (tolerating 2 lost voters) while the remaining **~95 nodes run as observers**. Observers follow decided registry slots over `control` links, confirm ingress freshness via quorum read barriers, and share ingress, sequencing, and storage across hundreds or thousands of shards (for example, `--shards 1024` or `--shards 4096` fixed at `init`).

Each shard epoch pins 1 sequencer and 3 storage replicas across distinct zones via deterministic weighted rendezvous hashing (`XXH64`). When one node fails or restarts, only the shards placed on that node advance epochs; the rest of the cluster is untouched. Reads prefer a local-zone replica so backfill traffic stays within the zone whenever possible.

```text
  Control Plane: 5 Voters across 3+ zones (QuePaxa metadata quorum only)
  +--------------------------------------------------------------------+
  |  V1 (Zone A) <-> V2 (Zone B) <-> V3 (Zone C) <-> V4 (A) <-> V5 (B) |
  +--------------------------------------------------------------------+
             |                         |                       |
             | follow slots & barriers | (control links)       |
             v                         v                       v
  Data Plane: ~95 Observers across 1,024+ shards (ingress, seq, storage)
  +---------------------+ +---------------------+ +--------------------+
  | Zone A (~33 nodes)  | | Zone B (~33 nodes)  | | Zone C (~34 nodes) |
  | A-01: Shard 42 Store| | B-01: Shard 42 Seq  | | C-01: Shard 42     |
  | A-02..33: other     | |       + Store       | |       Store        |
  |   shards & ingress  | | B-02..33: other     | | C-02..34: other    |
  +---------------------+ +---------------------+ +--------------------+
       ^         |             |           ^            |         ^
       |         +-- STORE ----+--- STORE -+            |         |
       |           (data links, per-shard R=3)          |         |
       |                                                |         |
   Zone A clients           Zone B clients           Zone C clients
   (reads prefer local-zone replica; publishes route to shard sequencer)
```

### Shard epoch handoff lifecycle

Every shard runs an independent, registry-ordered failover state machine. Successor stores wait until every predecessor has an immutable end (`Decided`), preventing stale-writer ordering inversions. Graceful handoffs (`Drain`, rolling restarts, `Rebalance`) collapse into a single `SealClean` round when all R members report clean tails. Releasing a loss gap also requires proof that the old sequencer can no longer advance commit.

```text
                      (assign 1 sequencer + R replicas)
                                      |
                                      v
                                  [ Open ]
                                      |
        failure, shutdown, reseat, drain, block, boot, or rebalance
                                      |
                                      v
                                 [ Closing ]
                   +------------------+------------------+
                   |                  |                  |
          all R clean         1st durable Fence     all R destroyed
          (SealClean,           (or Fence + end     (AbandonEpoch,
            1 round)             in 1 command)       break-glass)
                   |                  |                  |
                   |                  v                  |
                   |             [ Fenced ]              |
                   |             /        \              |
                   |   SealClean           enough clean  |
                   |  before end           tails, all,   |
                   |     /                 or ForceEnd   |
                   |    /                      \         |
                   |   /                        v        |
                   |  /                    [ Decided ]   |
                   | /                          |        |
                   |/           R durable copies + stop  |
                   |            proof (when loss occurs) |
                   v                            v        v
                +-------------------------------------------+
                |               [ Recovered ]               |
                +-------------------------------------------+
                                      |
                         all records trimmed by age
                                      |
                                      v
                                  (pruned)
```

## Clients and admin from non-Linux machines

Cluster nodes (`init`, `join`, `run`, `local`) require Linux (`x86_64` or `aarch64`), while operators and applications can run the `autobus` client and cluster admin CLI (`pub`, `read`, `info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`) on Linux, macOS (`aarch64`), FreeBSD (`x86_64`, `aarch64`), and Windows (`x86_64`, `aarch64`). See [Install](../README.md#install) for the `install.sh` and `install.ps1` one-liners.

Applications on any platform can also speak directly to Autobus over WebSocket with NKey authentication using NATS clients such as `@nats-io/nats-core` (`nats.js`), `nats.go`, or the `nats` CLI. See [Clients in other languages](guide.md#clients-in-other-languages) for working JavaScript and Go publish/read examples.

## Where to go next

- [guide.md](guide.md): production runbook covering sizing, systemd units, Caddy and nginx TLS proxies, key management, Prometheus alerts, upgrades, and failure or disaster recovery.
- [design.md](design.md): full architecture and protocol specification, storage layout, client wire contract, CLI reference, and deterministic simulation scenarios.
- [sim/README.md](../sim/README.md): standalone deterministic protocol simulator and trace replay instructions.
