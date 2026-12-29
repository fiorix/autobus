# Autobus

Autobus is a persistent, replicated, ordered message queue designed to ship as a single static binary. Clients connect over WebSocket using a NATS-compatible protocol, any node can accept publishes and reads, HTTPS reverse proxies own TLS, and consensus stays strictly off the data path.

Status: version 1 follows [design.md](design.md) and its storage, wire and JSON formats are frozen: a change needs a new format number and a way for version 1 clusters to go on. Full cluster nodes run on Linux (`x86_64` and `aarch64`), and the client and cluster admin CLI runs on Linux, macOS (`aarch64`), FreeBSD (`x86_64` and `aarch64`), and Windows (`x86_64` and `aarch64`). It has been tested with up to eight real nodes on one machine, and not yet in production, on separate machines or on spinning disks. [What the design has and version 1 leaves out](design.md#not-in-version-1) is a short list.

## Why Autobus

- **One binary, every role:** `autobus` runs the node daemon, bootstraps or joins clusters, publishes and reads queues, administers nodes/keys/tokens and performs offline disaster recovery.
- **No consensus per record:** a small voter quorum (1, 3 or 5 nodes using QuePaxa) replicates only cluster metadata (nodes, keys, tokens, shard epochs and recovery decisions). Queue data replicates directly from a shard's sequencer to its R storage nodes (R is 1 or 3).
- **Predictable writes under read storms:** storage uses one sequential append-only direct-IO write stream per node with bounded memory pools (no embedded LSM/RocksDB and no background compaction). Under load, cold disk reads shed before hot writes degrade.
- **Explicit durability and loss semantics:** the sequencer acknowledges a publish after every replica reports storing it in memory. Replicas flush asynchronously. Unflushed data lost in a correlated crash is never silently skipped; readers receive an explicit `loss` gap, and expired data produces a `trimmed` gap.
- **Damage is found early:** nodes read their files through in the background, and a node copies a damaged record from another one that still has it.
- **WAN and proxy friendly:** nodes speak binary WebSocket behind standard HTTPS proxies (such as Caddy) and authenticate peers with pinned Ed25519 keys.

## Install

Linux (`x86_64`, `aarch64`) gets the full node and CLI binary; macOS (`aarch64`) and FreeBSD (`x86_64`, `aarch64`) get the client and cluster admin CLI. By default `install.sh` verifies `SHA256SUMS` and installs into `~/.local/bin` (override with `AUTOBUS_INSTALL_DIR` and `AUTOBUS_VERSION`):

```sh
curl -fsSL https://raw.githubusercontent.com/fiorix/autobus/main/install.sh | sh
```

Windows (`x86_64`, `aarch64`) gets the client and cluster admin CLI. By default `install.ps1` verifies `SHA256SUMS` and installs into `%LOCALAPPDATA%\autobus\bin` (override with `AUTOBUS_INSTALL_DIR` and `AUTOBUS_VERSION`):

```powershell
irm https://raw.githubusercontent.com/fiorix/autobus/main/install.ps1 | iex
```

## Single-node cluster (R = 1)

A single node runs the full stack in one process: a 1-voter registry, client ingress, shard sequencers and local append-only storage. This setup is useful for development, edge workloads or single-host queues. An unclean crash can lose acknowledged writes that have not reached disk. The flush interval schedules IO. Disk latency and backlog can extend the exposure. Recovery reports an explicit loss gap.

### Block view

```mermaid
flowchart LR
    Client["Client (autobus CLI / NATS SDK)"]
    Proxy["HTTPS Proxy (Caddy TLS)"]

    subgraph Node1["Node 1 (autobus single binary)"]
        Ingress["Client Ingress (NATS over WS)"]
        Seq["Shard Sequencers (256 shards)"]
        Buf["Double Write Buffer + Tail Cache"]
        Disk["Append-Only Partitions (O_DIRECT)"]
        Reg["Embedded Registry (1 Voter)"]
        Metrics["Loopback /metrics (unproxied)"]
    end

    Client -->|"wss:// (NATS WS)"| Proxy
    Proxy -->|"ws:// 127.0.0.1:7422"| Ingress
    Ingress --> Seq
    Seq --> Buf
    Buf -->|"async flush"| Disk
    Reg -.->|"shard epochs & keys"| Ingress
    Reg -.->|"shard epochs"| Seq
    Metrics -.->|"127.0.0.1:9100"| Node1
```

### Publish and read flow

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Node 1 (Ingress + Sequencer + Store)
    participant D as Local Disk (Partitions)

    Note over C,N: Publish (NATS PUB / HPUB with reply inbox)
    C->>N: HPUB orders _INBOX.1 (Nats-Msg-Id: m1)
    N->>N: Hash "orders" -> shard 17, dedup check, assign offset 42
    N->>N: Append to write buffer in RAM
    N-->>C: {"stream":"shard-17-g1","seq":...,"cursor":"g1:1:42"}
    N-)D: Background flush block (aligned direct IO + fdatasync)

    Note over C,N: Read (cursor-based batched pull)
    C->>N: PUB $AB.API.READ.orders _INBOX.2 {"after":"g1:1:41","batch":100}
    N-->>C: HMSG _INBOX.2 (Autobus-Cursor: g1:1:42, payload)
    N-->>C: HMSG _INBOX.2 (NATS/1.0 204 EOB, Autobus-Next-After, Autobus-Batch-Count: 1)
    C->>C: Verify count == 1 before advancing cursor
```

### Starting and using a single node

```sh
# 1. Bootstrap data dir and initial admin NKey
autobus init --data /var/lib/autobus --advertise wss://n1.example.com \
  --admin-key-out /etc/autobus/admin.nk --replication 1

# 2. Run the daemon
autobus run --data /var/lib/autobus --metrics-listen 127.0.0.1:9100

# 3. Publish and tail a queue from anywhere with the same binary
export AUTOBUS_SERVER=wss://n1.example.com
export AUTOBUS_KEY=/etc/autobus/admin.nk
autobus pub orders '{"id":101}'
autobus read orders --follow --cursor-file ./orders.cursor
```

## 3-node cluster (R = 3)

In a 3-node cluster spread across three failure zones, all three nodes act as QuePaxa voters (tolerating 1 lost voter) and serve client ingress, sequencing and storage. Every pair of nodes maintains three WebSocket link classes (`control`, `data`, `bulk`) so heavy read backfills cannot stall consensus or live writes.

Note on failover capacity: 3 storage nodes give you 3 replicas per write (`R = 3`) and 3-voter quorum, while losing a storage node stalls new writes until it returns. A fourth eligible storage node provides a spare. Affected shards pause writes until all predecessor ends are fixed. Writes with IDs also wait for recovery and ID readiness.

### Cluster topology

```mermaid
flowchart TB
    Clients["Clients (connect to any node, discover all via INFO.connect_urls)"]

    subgraph ZoneA["Zone A"]
        P1["HTTPS Proxy n1"]
        N1["Node 1 (Voter + Sequencer + Storage)"]
        P1 --> N1
    end

    subgraph ZoneB["Zone B"]
        P2["HTTPS Proxy n2"]
        N2["Node 2 (Voter + Sequencer + Storage)"]
        P2 --> N2
    end

    subgraph ZoneC["Zone C"]
        P3["HTTPS Proxy n3"]
        N3["Node 3 (Voter + Sequencer + Storage)"]
        P3 --> N3
    end

    Clients --> P1
    Clients --> P2
    Clients --> P3

    N1 -->|"Peer links: control / data / bulk"| P2
    N1 --> P3
    N2 --> P1
    N2 --> P3
    N3 --> P1
    N3 --> P2
```

### Replicated write path (R = 3)

Any node can receive a publish. The ingress node hashes the queue name to a shard, forwards the publish to that shard's current sequencer, and the sequencer replicates it to all R replicas of the active epoch before acknowledging.

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1 (Ingress + Replica)
    participant N2 as Node 2 (Shard 17 Sequencer + Replica)
    participant N3 as Node 3 (Replica)

    C->>N1: HPUB orders _INBOX.1 (Nats-Msg-Id: m1)
    N1->>N2: Forward publish (data link)
    N2->>N2: Check epoch gates & dedup, assign offset 42, buffer locally
    par Replicate to all R = 3 replicas
        N2->>N1: STORE (shard 17, epoch 7, offset 42)
        N2->>N3: STORE (shard 17, epoch 7, offset 42)
    end
    N1-->>N2: STORED (tail 42)
    N3-->>N2: STORED (tail 42)
    N2->>N2: All R = 3 confirmed -> committed = 42
    N2-->>N1: Ack (cursor g1:7:42)
    N1-->>C: {"stream":"shard-17-g1","seq":...,"cursor":"g1:7:42"}
    Note over N1,N3: Background direct-IO flush, COMMIT with the next STORE, durability report after each flush
```

### Forming a 3-node cluster

```sh
# On Node 1: bootstrap with R = 3
autobus init --data /var/lib/autobus --advertise wss://n1.example.com \
  --admin-key-out /etc/autobus/admin.nk --zone zone-a --replication 3 --run

# In a second shell on Node 1: mint a join token (secret generated client-side; only its hash enters the registry)
export AUTOBUS_SERVER=wss://n1.example.com
export AUTOBUS_KEY=/etc/autobus/admin.nk
(umask 077 && autobus token create --ttl 1h --uses 2 > join.tok)

# On Node 2, and likewise on Node 3 with its own URL and zone: join via Node 1 as seed (copy join.tok there first)
autobus join --data /var/lib/autobus --seed wss://n1.example.com \
  --advertise wss://n2.example.com --token-file /run/join.tok --zone zone-b --run

# On Node 1: look up the numeric node IDs, then make both voters in one change
autobus node list
autobus node promote 2 3
```

A cluster with one voter goes to three in a single change, because with two voters the loss of either stops the registry. From three voters on, change one at a time.

## Scaling to ~100 nodes

This section describes what the design aims at. No cluster of this size has been run yet.

Autobus scales without putting data traffic through consensus or growing the voter quorum. A ~100-node cluster keeps a **5-voter QuePaxa control plane** (tolerating 2 lost voters) while the remaining **~95 nodes run as observers**. Observers follow decided registry slots over control links, validate client ingress freshness via read barriers, and share sequencing, storage and read traffic across hundreds or thousands of shards (for example, 1,024 or 4,096 shards).

Each shard epoch pins just 1 sequencer and 3 storage replicas across distinct zones via weighted rendezvous hashing. When a node fails or restarts, only the shards placed on that node advance epochs; the rest of the cluster is untouched. Reads prefer a local-zone replica so backfill traffic stays inside the zone whenever possible.

### ~100-node topology

```mermaid
flowchart TB
    subgraph CP["Control Plane: 5 Voters across 3+ Zones (QuePaxa metadata only)"]
        V1["V1 (Zone A)"] <--> V2["V2 (Zone B)"]
        V2 <--> V3["V3 (Zone C)"]
        V3 <--> V4["V4 (Zone A)"]
        V4 <--> V5["V5 (Zone B)"]
    end

    subgraph DP["Data Plane: ~95 Observers across 1,024+ Shards (Ingress, Sequencers, Storage)"]
        subgraph ZA["Zone A (~33 nodes)"]
            A1["A-01 (Shard 42 Store)"]
            A2["A-02..33 (Shard 108 Store)"]
            A1 ~~~ A2
        end
        subgraph ZB["Zone B (~33 nodes)"]
            B1["B-01 (Shard 42 Seq + Store)"]
            B2["B-02..33 (Shard 108 Seq + Store)"]
            B1 ~~~ B2
        end
        subgraph ZC["Zone C (~34 nodes)"]
            C1["C-01 (Shard 42 Store)"]
            C2["C-02..34 (Shard 108 Store)"]
            C1 ~~~ C2
        end
    end

    V1 -.->|"follow slots & barriers"| A1
    V3 -.->|"follow slots & barriers"| B1
    V5 -.->|"follow slots & barriers"| C1

    A1 ===|"STORE"| B1
    B1 ===|"STORE"| C1
    A2 ===|"STORE"| B2
    B2 ===|"STORE"| C2

    A2 -->|"local-zone read"| CA["Zone A Clients"]
    B2 -->|"local-zone read"| CB["Zone B Clients"]
    C2 -->|"local-zone read"| CC["Zone C Clients"]
```

### Shard epoch handoff lifecycle

Because every shard is independent, failover is a deterministic per-shard state machine ordered by the registry. Successor stores wait until every predecessor has an immutable end (`Decided`), preventing stale-writer ordering inversions, while graceful handoffs (`Drain`, rolling upgrades, `Rebalance`) collapse into a single `SealClean` round when all R members answer clean. Releasing a loss gap also requires proof that the old sequencer can no longer advance commit.

```mermaid
stateDiagram-v2
    [*] --> Open: Assign epoch e (1 sequencer + R replicas)
    Open --> Closing: Failure, Shutdown, Reseat, Drain, Block, Boot or Rebalance
    Closing --> Recovered: SealClean (all R clean, 1 round)
    Closing --> Fenced: First original member durably syncs Fence
    Closing --> Decided: Fence and end in one command (enough clean tails or all answered)
    Closing --> Recovered: AbandonEpoch (break-glass if all R destroyed)
    Fenced --> Recovered: SealClean (all R clean before Decided)
    Fenced --> Decided: Enough clean tails, all answered, or ForceEnd
    Decided --> Recovered: Verify R copies of required data and prove sequencer stop for loss
    Recovered --> [*]: All records trimmed by retention
```

## Building and testing

Autobus needs Rust 1.95 or later. Full cluster nodes (`init`, `join`, `run`, `local`) run on Linux, where data directories on `tmpfs`, `overlayfs`, NFS, FUSE and `ext4` with `data=writeback` are refused.

On Linux, build the full workspace and run the test gate and end-to-end node scripts:

```sh
cargo build --release --locked      # target/release/autobus (full node + CLI)
scripts/gate.sh                     # formatting, lints, all workspace tests and simulator
scripts/e2e-single-node.sh          # one real node
scripts/e2e-three-nodes.sh          # three real nodes: join, vote, kill, recover
```

On macOS (`aarch64`), FreeBSD (`x86_64` and `aarch64`), and Windows (`x86_64` and `aarch64`), `autobus` builds as the client and cluster admin CLI (`pub`, `read`, `info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`):

```sh
cargo build --release --locked -p autobus
cargo test -p autobus-core -p autobus-nats -p autobus --locked
```

On Linux (`x86_64`, `aarch64`), macOS (`aarch64`), and FreeBSD (`x86_64`, `aarch64`), `scripts/package.sh` packs the release `.tar.gz` archive and `install.sh` installs it. On Windows (`x86_64`, `aarch64`), `powershell -ExecutionPolicy Bypass -File scripts/package-windows.ps1` packs the release `.zip` archive and `install.ps1` installs it.

The other `scripts/e2e-*.sh` run real nodes through operator commands, updates, expired certificates, damaged records, restored copies, old records that are deleted and the loss of most voters. What each of them needs stands at its top.

## Protocol simulator

Beside the daemon, the repository has a zero-dependency deterministic simulator in [sim/](sim/) that checks epoch, fencing, repair, deduplication, release-checkpoint and disaster-recovery rules across a bounded set of handoff interleavings and seeded fault runs.

```sh
cd sim
cargo test --locked --offline
cargo run --release --locked --offline -- witness
cargo run --release --locked --offline -- check 100000
```

## Documentation

- [guide.md](guide.md): user guide. How to plan and set up a cluster, publish and read, look after it, and what to do when something goes wrong.
- [design.md](design.md): architecture, protocol guarantees, storage layout, platform IO abstraction, CLI specification, deterministic simulation scenarios and upstream references.
- [sim/README.md](sim/README.md): simulator architecture, oracle checks, model boundaries and replay instructions.
- [LICENSE](LICENSE): Apache License 2.0.
