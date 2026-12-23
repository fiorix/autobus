# Autobus design references

[Design v7](design-v7.md) defines the prototype. These references identify the upstream mechanisms it builds on and the interoperability targets for testing. A source revision identifies a comparison point. It does not certify compatibility.

## QuePaxa

Autobus uses consensus to order registry changes. The proposed adapter targets [quepaxa 1.0.0-rc.3](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/README.md), an independent Rust implementation of the protocol described in [QuePaxa, SOSP 2023](https://doi.org/10.1145/3600006.3613150).

- [Driving the replica](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/driving.md) describes the host loop. The host owns storage, clocks and networking and must persist dependent state before sending messages.
- [Membership](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/membership.md) covers observers, promotion, delayed activation and retirement. Compare the voter set effective at a slot with the [registry rules](design-v7.md#quepaxa).
- [Read barriers](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/docs/reads.md) inform the freshness requirement for ingress and release checkpoints. The [transport boundary](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/docs/transport.md) explains the frame classes mapped onto peer links.
- [Configuration](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/api/config.rs), [initialization](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/replica/init.rs) and [snapshots](https://github.com/dyxushuai/quepaxa/blob/707c1ba887abe1568fa2b5305939aab6bdbdfe67/crates/quepaxa/src/replica/snapshot.rs) are the starting points for testing observer rebind and offline recovery. The [adapter checks](design-v7.md#risks-and-pre-implementation-verifications) require progress under failure as well as successful construction.

## LogDevice

The archived LogDevice implementation is the basis for separating sequencing, replication and release. Autobus uses a fixed replica set per shard epoch. Its write-all rule, registry decisions, ID reconstruction and recovery gates are specific to Autobus.

- [Consistency](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/consistency.md) and [write path](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Write_path.md) explain the epoch store, sequencer, storage replies and release pointer.
- [Recovery](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Recovery.md), [replication](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Replication.md) and [read path](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/ReadPath.md) describe sealing, reconciling incomplete appends and reporting gaps. Compare [Autobus epoch changes](design-v7.md#epoch-change) and [repair](design-v7.md#repair-and-release).
- [LogsDB](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/LogsDB.md) describes time partitioning and dirty state for asynchronous durability. Autobus instead indexes append-only payload files and bounds memory for cold reads. [Storage benchmarks](design-v7.md#storage-benchmarks) specify how to measure the resulting interference.
- [Rebuilding](https://github.com/facebookarchive/LogDevice/blob/ce7726050edc49a1e15d9160e81c890736b779e2/docs/Rebuilding.md) covers recovery of historical redundancy. Rebuilding an entire failed member remains outside the prototype.

## NATS and JetStream

Autobus targets a subset of the [NATS client protocol](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/reference/nats-protocol/nats-protocol/README.md) and [binary WebSocket framing](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/running-a-nats-service/configuration/websocket/README.md). The [client contract](design-v7.md#client-protocol) defines the supported operations and Autobus extensions.

| Interoperability target | Relevant source |
|---|---|
| Server discovery and errors | NATS Server v2.15.4 [WebSocket discovery](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2640-L2656) and [JetStream errors](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_errors_generated.go#L641-L644). Error 10008 indicates temporary unavailability. |
| Client connection | nats.go v1.56.0 [discovery](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4182-L4253), [nonce signatures](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L3053-L3065) and [WebSocket transport](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/ws.go). |
| Reply subscriptions | nats.go [request multiplexer](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L4886-L4893), [asynchronous publish](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/jetstream/publish.go#L407-L418) and [pending limits](https://github.com/nats-io/nats.go/blob/d18c9e7a4d9fb75371669402abaf0c1ca38e0f5a/nats.go#L5740-L5744). A missing reply invalidates a read batch. |
| JavaScript client | nats.js v3.5.0 [publish types](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/jetstream/src/types.ts), [error envelopes](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/jetstream/src/jsbaseclient_api.ts) and [permission errors](https://github.com/nats-io/nats.js/blob/9ee1cd4b73bb5f2996564c2250dae42958de36d3/core/src/errors.ts). Preserve string cursors beyond the [safe integer range](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/MAX_SAFE_INTEGER). |

[JetStream headers](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/nats-concepts/jetstream/headers.md) define message IDs and publish conditions. ADR-31, JetStream direct get, in the [NATS architecture and design collection](https://github.com/nats-io/nats-architecture-and-design) describes batched responses and the end-of-batch marker. Autobus defines its own request subjects, gap messages, count verification and cursor semantics.

## Operations and storage

- [Caddy reverse_proxy](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy) documents WebSocket upgrades and the effect of configuration reloads, including `stream_close_delay`. Test proxy reloads separately from peer failures.
- [Linux fallocate](https://man7.org/linux/man-pages/man2/fallocate.2.html) distinguishes allocated space from logical file length. Measure both under slow ingest and during repair.
- [Linux open](https://man7.org/linux/man-pages/man2/open.2.html), [vectored IO](https://man7.org/linux/man-pages/man2/pwritev2.2.html) and [fsync](https://man7.org/linux/man-pages/man2/fsync.2.html) describe direct IO alignment, torn-write protection and persistence. Each target platform needs its own crash and filesystem tests.
