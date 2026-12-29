# Autobus protocol simulator

This Rust program explores [the protocol design](../docs/design.md#deterministic-protocol-simulation) for one queue on one shard. Four storage nodes share a deterministic registry. Every event runs on a single thread with a virtual clock. The program has no external dependencies.

## Run

From the repository root with Rust 1.95 or later, run the following commands.

```sh
cd sim
cargo test --locked --offline
cargo run --release --locked --offline -- witness
cargo run --release --locked --offline -- check 100000
cargo run --release --locked --offline -- replay 516433
```

- `witness` runs a single schedule twice. A durably fences the predecessor. The successor tries to publish X. A later publish Y reaches B in the predecessor, and B's clean report determines its end. Under a fence-only gate X succeeds before Y starts, yet recovery puts Y first. The decided-end gate refuses X until the decision. The retry succeeds, and recovery releases Y followed by X.
- `check N` explores every merge of the three event sequences in [schedule.rs](src/schedule.rs), then runs fault seeds `0` through `N - 1`. Use `check 0` for the handoff alone. Running without arguments selects 100 seeds. Any unexpected violation exits unsuccessfully and prints the event trace. A seeded failure also prints its replay command.
- `replay SEED` prints every event and outcome for a single seed. Keep the source revision with the seed. Changing the generator can change the trace.

The trace shows event number, monotonic milliseconds, event and outcome. Events use zero-based indices into the assignment history. Positions use the generation's index in history and one-based epoch and offset. `Flush(e, node, true)` and `Seal(e, node, true)` inject IO errors. `Refused` includes blocked, delayed, redundant and invalid requests. The scheduler deliberately delivers events out of order.

## What a pass means

The handoff explores 7,920 schedules. It preserves order within each of three sequences of 7, 2 and 3 events, respectively. These are X with its stores and replies, Y with its partial store, and B's fence, seal and decision. Each schedule starts after A's fence. The fence-only control must expose an inversion. The decided-end run must preserve order and finish the handoff, including a retry if it refused X. The control changes only the successor gate.

Each fault seed starts with a successful publish, injects four rounds of faults and then restores communication and available stores. The final coordinator seals outstanding epochs, repairs any required ranges, rebuilds IDs and attempts another write and read. After a fresh ID succeeds it retries IDs 0, 1 and 2, the same set used during fault injection. Each retry must commit or return a valid duplicate. A stalled run fails this convergence check. The acknowledged count includes positions with a successful write-all reply. The accepted count also includes previously uncertain records retained by recovery. Both counts include positions subsequently covered by loss.

[The checker](src/check.rs) keeps invocation, store, acknowledgement, acceptance and first-release history outside the simulated machines. After each event it checks [the six guarantees](../docs/design.md#guarantees), per-replica read consistency and the release-checkpoint age bound within the model.

| Guarantee | Check |
|---|---|
| Order | A newly acknowledged or recovered record follows every append acknowledged before its invocation. |
| Acknowledgement | Each original member stored the record. A duplicate identifies an accepted record. |
| Reads | Original and repaired records agree with the assigned contents. Reads stop at the first unavailable range or unresolved boundary. |
| Loss | Recovery has current receipts for the required copies of the uncertain suffix. Bounded gaps preserve surviving data. A completed read accounts for every acknowledgement with data or a covering gap. |
| Positions | Full positions are unique and a decision's end is immutable. |
| Deduplication | Distinct accepted positions for one ID are separated by at least the window. The checker derives the minimum wait from loss declarations and the final predecessor recovery independently of the admission timer. |

[Directed tests](src/tests.rs) cover cases that random schedules can miss, including a lost sole source, no fence, unequal clean tails, delayed replies, idle journal races, normal-path flush IO errors, out-of-order loss recovery preserving earlier surviving IDs, post-recovery `ForceEnd`, membership changes between R = 1 and R = 3, cumulative write limits, ingress expiry, release checkpoints and generation boundaries preserving resolved prefixes. [Registry tests](src/registry.rs) include XXH64 vectors and shuffled placement inputs.

## Loss recovery

- `StopSequencer(e)` delivers [evidence that the old sequencer has stopped](../docs/design.md#sequencer-stop-before-loss). Before this event delayed replies can still advance commit. Lossy recovery waits for it. Successful lossless handoffs can still accept replies for stored records. Disaster recovery retires every prior sequencer, including those with retained history.
- `ForceEnd(e)` models an operator authorizing the currently unavailable ranges of that epoch. After a decision, `Loss(first, Some(last))` covers an inclusive range. `Loss(first, None)` is an unknown tail. A spare can retain only the repaired suffix while the original prefix is lost. Rebuild preserves the surviving IDs. When historical coverage stays incomplete, a full window after predecessor recovery and any later loss allows ID admission while reads still stall.
- Replay seed `516433` to inspect an old storage reply arriving after loss recovery. Seed `839` adds loss to a recovered epoch while an earlier predecessor is unresolved. The checker requires a full ID wait after the final recovery.

## Model boundaries

- [The state machine](src/model.rs) applies commands in event order. There is one ingress and one logical sequencer per epoch. Delaying or omitting events models failures of communication. A stale predecessor can receive non-ID writes before its decision. A superseding assignment and a delivered fence receipt stand in for failure detection and coordination. QuePaxa, registry replication, boot and rebind, placement pacing, client sockets and actual timers require separate tests.
- [Storage](src/storage.rs) tracks an in-memory prefix, durable prefix, journal markers, fences and repair copies. A record costs 1 MiB of logical budget. Repair transfers the required suffix outside declared gaps as a unit per target. The model uses store availability to represent fresh revalidation at decision and recovery. The distributed protocol must obtain actual receipts. Disk allocation, partial block corruption and real IO are outside the model.
- Time advances on `Wait`. Barrier completions imply a quorum response and local catch-up. Tick proposals can be delayed, duplicated or superseded. Sampling is explicit. The model records a release checkpoint and its age. It keeps records for the run, without simulating file deletion or trim cursors.
- The ID window and cluster maximum are both 120 seconds. The offline recovery event assumes an externally fenced cluster and a resolved surviving prefix. It hides the forgotten suffix, changes generation, resets epoch numbering and emits a boundary. It omits bundle preparation and installation. Sequencer stops and abandonment assume valid evidence. Operator confirmation, decision version checks and the stop handshake need separate integration tests.
- The bounded schedules and seeded tests exercise a subset of the validation matrix. They provide reproducible counterexamples for the modeled transitions. They cannot prove the distributed protocol or establish performance and interoperability.
