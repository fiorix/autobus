# TODO

Where the code stands on 29 December 2026, and what is left. Correctness comes before speed for now. The specification is [design.md](design.md), and the [guide](guide.md) says how to run a cluster.

## Where it stands

- Version 1 is code complete on Linux. Its files, messages and JSON names are frozen: a change needs a new format number, and clusters of version 1 have to go on.
- The last full check passed on `961823b`: lints, 2,466 tests, 15 restarts of real nodes, and 12 runs of the scripts with real nodes. What changed since, up to `e0acb15`, passed the lints, all tests of the four crates that it touches, 16 restarts and the same 12 runs. The 31 tests of the simulator in `sim/` pass as well.
- It has run with up to eight nodes on one machine, on x86_64 and on arm64 Linux, on ext4. It has not run in production.
- Release `v0.1.0` is published on GitHub (Linux `x86_64` and `aarch64`).
- Full cluster nodes (`init`, `join`, `run`, `local`) and `autobus-storage` run on Linux only. Non-Linux platforms (Windows, macOS, FreeBSD) build the client and cluster admin CLI (`pub`, `read`, `info`, `config`, `cluster`, `node`, `shard`, `queue`, `token`, `key`).

## Next: CI, releases and installers

Full node binaries are built for Linux (`x86_64` and `aarch64`), and CLI-only binaries for Windows (`x86_64` and `aarch64`), macOS (`aarch64`), and FreeBSD (`x86_64` and `aarch64`). Any system can also publish and read with a NATS client library, as the guide shows for JavaScript and Go. The repository is private for now. So a build comes from GitHub with `gh run download` or, once there is a release, `gh release download`. The installers work only once the repository is public.

- [x] The toolchain is pinned in `rust-toolchain.toml`.
- [x] `.github/workflows/checks.yml`: format, lints, all tests, the simulator, the restarts of real nodes, the static builds against musl for both processors, the installer, and all scripts with real nodes on both processors. The scripts run the very program that a release has.
- [x] `ci.yml` runs that for `main`, for the branch `ci` and for pull requests, `release.yml` for a tag before it publishes anything.
- [x] `schedules.yml`: random schedules with new seeds each week. Each night would be better, but a private repository pays for the minutes.
- [x] `install.sh` and `scripts/package.sh` for Linux (full node and CLI), macOS (`aarch64` CLI), and FreeBSD (`x86_64` and `aarch64` CLI), with `scripts/test-install.sh`, `cli-macos`, and `cli-freebsd` in `.github/workflows/checks.yml`.
- [x] `install.ps1` and `scripts/package-windows.ps1` for the Windows CLI, with `scripts/test-install.ps1` and `cli-windows` (`x86_64` and `aarch64`) in `.github/workflows/checks.yml`.
- [x] All of it green at GitHub, on 28 December 2026, and `release.yml` published `v0.1.0` (`Linux` `x86_64` and `aarch64`) on 29 December 2026. `schedules.yml` has not run yet.
- [ ] Release `v0.2.0` with full Linux binaries (`x86_64`, `aarch64`) and CLI binaries for FreeBSD (`x86_64`, `aarch64`), macOS (`aarch64`), and Windows (`x86_64`, `aarch64`), with updated docs (`README.md`, `guide.md`, `TODO.md`). The version 1 of this text is the one of the files and messages.
- [ ] Make the repository public, some day. Then describe installing and updating via `curl | sh` (`install.sh` for Linux, FreeBSD, and macOS) and `irm | iex` (`install.ps1` for Windows) in `README.md` and `guide.md`.
- [ ] Make `autobus` installable via Homebrew (`brew`) for macOS (and Linux), WinGet (`winget`) for Windows, and `curl | sh` (`install.sh`) for Linux, FreeBSD, and any other Unix platform.
- [ ] From the second release on, run `scripts/e2e-upgrade.sh` with the last release as the old program (`AUTOBUS_OLD`) and the new one as the new program (`AUTOBUS_NEW`). Data of every released version has to stay readable.

Not planned: running a cluster node or storage engine on macOS, Windows or FreeBSD. Each would need a storage backend first. The [design](design.md#platform-io-abstraction-and-linux-filesystems) has a table of what these would use. Those platforms ship the client and cluster admin CLI only.

## Testing that is left

- [ ] Separate machines. Every cluster so far ran on one, so there was no real network between the nodes and no disk of their own.
- [ ] A real loss of power, or a virtual machine that is switched off, while a node writes. So far that is simulated, and real processes were killed.
- [ ] A long run: days with load, restarts and a retention that deletes, with every record checked.
- [ ] XFS and btrfs, and spinning disks. The guide names them, and says that only ext4 was tested.
- [ ] The steps in the guide that were checked against the code only: moving a node to a larger disk, a node with a damaged registry, a full disk.
- [ ] The alert rules in the guide, with `promtool`.
- [ ] Clients of others: `scripts/e2e-foreign.sh` covers `nats.js` and `nats.go`. The two tests in `crates/autobus-nats/tests/interop.rs` need tools installed and run only by hand.
- [ ] Random input for everything that reads bytes from a disk or from the network, for hours and not only within the tests.
- [ ] A test for one place in the node: a disk that was set back to an older state is noticed while a copy is just being finished (`Core::compare` in `crates/autobus-node/src/core.rs`). The two other places have one.

## Coding that is left

Small, and none of it loses records:

- [ ] `autobus shard list --stalled` does not show a shard whose records are on no node that is up.
- [ ] `autobus node unblock` has no `--dry-run`, though the API has one.
- [ ] `autobus local inspect` ends with 0 if the registry in the directory is older than the store, though the node would not start on it. It ends with 1 for a damaged copy that nobody counts on.
- [ ] Damaged records in an epoch that is still written to are copied again only once that epoch is over.
- [ ] The repair of damaged records may use up the reserve of a full disk. It needs a floor below which it waits.
- [ ] Client keys and tokens have no limit in number, and a revoked key stays on record.
- [ ] After a power cut of the whole cluster, the first nodes that are back take all shards. The wait that prevents it holds only after an orderly stop. The shards move back one each minute.
- [ ] If the log of a registry is damaged and this run also cannot read the snapshot beside it, `rebind-registry` tells of the damage only and compares nothing. It says so on stderr.
- [ ] If the voters were set back and the same request of a node to start is decided a second time, a node of the older branch that holds no records cannot tell the two apart by its state (`comes_from`). It stops as soon as it sees its start under another slot, so nothing more is lost. A stricter check would keep nodes out that go on well today, so it stays as it is for now.

To decide before the first release, since it would change what `run` asks of everybody with separate metadata:

- [ ] `autobus run` on a copy of a data directory runs as the original node if the metadata is separate and the original is stopped, because `meta.ref` in the copy leads to the metadata of the original. What is written meanwhile is in the copy only: the original lacks it afterwards, and with `--replication 1` nobody else has it. The `local` commands that change something refuse this until `--meta-dir` names the directory. `run` takes only `--data`. While the original runs, the lock on its metadata stops the copy, but the message does not say why.

Larger:

- [ ] `shard force-end --destroyed-node` takes one node, so the loss of several needs a command for each range. This changes a frozen request, so it needs a new form beside the old one.
- [ ] No command reads the records of a node that does not run. It matters after most voters were set back to an old copy: the very last acknowledged records before that can count as lost, although they are on the disks of nodes that still know them (see [Two histories](guide.md#two-histories)).
- [ ] A seed that means harm can still make `join` and `rebind-registry` take 4 GiB of memory, or twice that while the two registries are compared, and hold them for many hours by sending slowly. A shorter limit would cut off honest seeds over slow lines, so it needs one that goes by the speed.
- [ ] What the design has and version 1 has not: see [Not in version 1](design.md#not-in-version-1).

Later, since it is about speed: after a restart of all nodes with 65,536 shards, publishers wait for about two minutes, and much longer if all nodes were killed. The default is 256 shards.
