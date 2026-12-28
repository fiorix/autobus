# TODO

Where the code stands on 28 December 2026, at `4a339d1`, and what is left. Correctness comes before speed for now. The specification is [design.md](design.md), and the [guide](guide.md) says how to run a cluster.

## Where it stands

- Version 1 is code complete on Linux. Its files, messages and JSON names are frozen: a change needs a new format number, and clusters of version 1 have to go on.
- The last full check passed on `4a339d1`: lints, 2,428 tests, 11 restarts of real nodes, and 13 runs of the scripts with real nodes. The 31 tests of the simulator in `sim/` pass as well.
- It has run with up to eight nodes on one machine, x86_64 Linux with glibc, on ext4. It has not run in production.
- There is no CI and no release. Whoever wants the program builds it from source.
- Only Linux builds. `autobus-storage` has its file operations for Linux only, and the node and the command line depend on them, so the workspace cannot compile on macOS, Windows or FreeBSD. That is read from the code: nobody has tried to build it there. The consensus crate (`quepaxa`) has nothing in it that is for one system only.

## Next: CI, releases and an installer

Systems in this order: Linux, macOS, Windows, FreeBSD. GitHub builds the releases, and one command installs the single binary.

### 1. Linux: CI

- [ ] Pin the toolchain in the repository (`rust-toolchain.toml`, Rust 1.95), so that everybody and the CI build with the same one.
- [ ] On every push: `scripts/gate.sh` (format, lints, all tests, the simulator), and the restarts of real nodes, which are marked `#[ignore]`: `cargo test --locked -p autobus --test node_restarts -- --ignored`.
- [ ] On `main` and once a night: all scripts in `scripts/e2e-*.sh`. They take about 25 minutes on 8 cores.
- [ ] Once a night: random schedules with new seeds (`AUTOBUS_RANDOM_RUNS`, `AUTOBUS_RANDOM_FROM`). A failure has to show its seed, and `AUTOBUS_RANDOM_SEED` runs that one again.
- [ ] Run the jobs on the runner itself and not in a container. A node refuses `overlayfs`, which is what a container has.
- [ ] Watch the room on the disk. A runner has 14 GB, the builds take several GB, and a node counts its disk as full while some room is left (5 percent and 576 MiB, at least 1.75 GiB).
- [ ] Watch the time limits in tests and scripts. A runner for a private repository has 2 cores, and everything so far ran on 8. A test that fails for lack of speed needs a better way to wait, not another try.
- [ ] Pin every action to a commit, use `--locked` everywhere, and give a job no more rights than it needs.

### 2. Linux: releases and `install.sh`

- [ ] Static builds against musl for x86_64 and aarch64. Neither musl nor aarch64 has been tried. All tests and scripts have to pass on both before they are released.
- [ ] A tag `v*` starts a release: check that the tag is the version in `Cargo.toml`, run all tests, build, start each binary once on its own system, and publish the archives with a `SHA256SUMS` file. If one step fails, nothing is published.
- [ ] Take the debug information out of the released binary and publish it beside it. With it the binary has 110 MB, without it 18 MB.
- [ ] `install.sh` in plain `sh`: find the system and the processor, download the archive and `SHA256SUMS`, compare, and put the binary into `~/.local/bin` in one step, so that nothing half written is ever there. It says so if that folder is not in `PATH`. The version and the folder can be given.
- [ ] Test the installer in CI: a new install, an update, a wrong checksum, a system that has no build.
- [ ] From the second release on, run `scripts/e2e-upgrade.sh` with the last release as the old program and the new one as the new program. Data of every released version has to stay readable.
- [ ] Describe the install and the update in `README.md` and `guide.md`.

### 3. macOS

- [ ] A storage backend. The seam is there (`Reads` and `Backend` in `crates/autobus-storage/src/io.rs`), and the design has a table of what each system needs. For macOS: `F_NOCACHE`, `F_PREALLOCATE`, and `F_FULLFSYNC`, since a plain `fsync` does not reach the disk there.
- [ ] Split `linux.rs` into what all Unix systems share (locks, names, permissions, positional reads and writes) and what is Linux only (`fallocate`, `statx`, the check of the file system). FreeBSD uses the shared part too.
- [ ] Decide which file systems a node accepts (APFS), and how it recognises one that comes over the network.
- [ ] The tests of the store on a real disk run on Linux only (`mod ext4` in `crates/autobus-storage/src/tests.rs`). Whatever is not about ext4 has to run on every system. Most tests of the store use a disk in memory and should run everywhere as they are.
- [ ] The scripts use GNU tools (`stat -c`, `timeout`, `date +%s%N`, `ss`). Make them run on macOS, or replace them by tests in Rust, which Windows needs anyway.
- [ ] Release for arm64 and x86_64. `install.sh` covers it.

### 4. Windows

- [ ] A storage backend: `FILE_FLAG_NO_BUFFERING`, `FlushFileBuffers`, `LockFileEx`, `FILE_SHARE_DELETE`. Find out what takes the place of syncing a folder after a file was created or renamed. The rules for a start after a crash depend on that.
- [ ] What is Unix only outside of the store: the signals in `cmd_node.rs` (an orderly stop), the permissions of key files in `daemon.rs`, `grants.rs` and `cmd_admin.rs`, and the sync of folders in `daemon.rs`.
- [ ] `install.ps1`: the same as `install.sh`, into `%LOCALAPPDATA%\Programs\autobus`, and that folder into the `PATH` of the user.
- [ ] Tests with real nodes that need no shell.

### 5. FreeBSD

- [ ] A storage backend: the shared Unix part, `O_DIRECT`, `posix_fallocate`, and the file systems (UFS, ZFS).
- [ ] GitHub has no runner for it. Run the tests in a virtual machine on a Linux runner. A build that was only cross compiled is not tested.
- [ ] Release for x86_64. `install.sh` covers it.

### To decide

- **Who can install.** The repository is private, so nobody can download a release without a token, and `curl ... | sh` does not work. Either the repository becomes public, or the releases go to a public repository of their own, or `install.sh` takes a token. All of the CI can be built before that is decided.
- **A node on every system, or a client first.** The list above makes a full node on all four. The commands that only talk to a cluster (`pub`, `read` and the admin commands) need no storage backend, so a client for macOS, Windows and FreeBSD could be released long before a node.
- **What it may cost.** For a private repository GitHub charges by the minute, [about ten times as much for macOS as for Linux](https://docs.github.com/en/billing/reference/actions-runner-pricing). Proposal: Linux on every push, the other systems on `main`, at night and for a release.
- **The number of the first release.** `Cargo.toml` says 0.1.0. The version 1 of this text is the one of the files and messages.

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

Larger:

- [ ] `shard force-end --destroyed-node` takes one node, so the loss of several needs a command for each range. This changes a frozen request, so it needs a new form beside the old one.
- [ ] What the design has and version 1 has not: see [Not in version 1](design.md#not-in-version-1).

Later, since it is about speed: after a restart of all nodes with 65,536 shards, publishers wait for about two minutes, and much longer if all nodes were killed. The default is 256 shards.
