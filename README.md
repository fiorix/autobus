# Autobus

Autobus is a persistent, replicated, ordered message queue designed to ship as a single static binary. Clients connect over WebSocket using a NATS-compatible protocol, any node can accept publishes and reads, HTTPS reverse proxies own TLS, and consensus stays strictly off the data path.

Status: version 1 follows [docs/design.md](docs/design.md) and its storage, wire and JSON formats are frozen: a change needs a new format number and a way for version 1 clusters to go on. Full cluster nodes run on Linux (`x86_64` and `aarch64`), and the client and cluster admin CLI runs on Linux, macOS (`aarch64`), FreeBSD (`x86_64` and `aarch64`), and Windows (`x86_64` and `aarch64`). It has been tested with up to eight real nodes on one machine, and not yet in production, on separate machines or on spinning disks. [What the design has and version 1 leaves out](docs/design.md#not-in-version-1) is a short list.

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

## Quickstart

Start a single local Linux node (on a non-`tmpfs` directory) and publish/read a queue:

```sh
autobus init --data ./n1 --advertise ws://127.0.0.1:7422 \
  --admin-key-out ./admin.nk --replication 1 --run

# In a second shell:
export AUTOBUS_SERVER=ws://127.0.0.1:7422
export AUTOBUS_KEY=./admin.nk
autobus pub orders '{"id":101}' --id order-101
autobus read orders --follow --cursor-file ./orders.cursor
```

See [docs/howto.md](docs/howto.md) for 1-node, 3-node (with 4th spare), and ~100-node walkthroughs and ASCII architecture diagrams.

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

- [docs/howto.md](docs/howto.md): architecture walkthrough with ASCII diagrams and representative commands for 1-node, 3-node, and ~100-node topologies.
- [docs/guide.md](docs/guide.md): user guide. How to plan and set up a cluster, publish and read, look after it, and what to do when something goes wrong.
- [docs/design.md](docs/design.md): architecture, protocol guarantees, storage layout, platform IO abstraction, CLI specification, deterministic simulation scenarios and upstream references.
- [sim/README.md](sim/README.md): simulator architecture, oracle checks, model boundaries and replay instructions.
- [LICENSE](LICENSE): Apache License 2.0.
