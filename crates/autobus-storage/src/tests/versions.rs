//! What earlier versions left on a disk. Every version after them has to read
//! it.
//!
//! The files in `version-1` are never written again, whatever changes here,
//! and neither is the text of what is in them. A new format gets a directory of
//! its own next to that one and a text of its own: [`NEWEST`] gets the new
//! name, [`life`] all that is new, and [`write_the_files_of_a_new_version`]
//! writes them once. From then on [`the_code_of_today_writes_the_same`] is
//! about the new ones, and no code is left that writes the old ones.

use super::*;
use crate::inspect::{Look, Report};
use crate::io::{Backend, Reads};
use std::fs;
use std::path::PathBuf;

const NEWEST: &str = "version-1";
const ID: [u8; 16] = *b"sample of a disk";
const HOUR: MonoTime = MonoTime::from_millis(3_600_000);
const LARGE: usize = 1 << 20;

const QUEUES: [[&str; 2]; 4] = [
    ["jobs", "logs"],
    ["orders", "prices"],
    ["bills", "stock"],
    ["events", "alerts"],
];

fn config_of(checkpoint_bytes: usize) -> Config {
    Config {
        shards: 4,
        max_payload: 3_000,
        segment_bytes: 1 << 16,
        partition_bytes: 1 << 16,
        index_bytes: 1 << 18,
        checkpoint_bytes,
        ..config()
    }
}

fn run(generation: u8, slot: u64) -> Incarnation {
    Incarnation {
        generation: GenerationId([generation; 16]),
        node: NodeId(1),
        boot_slot: Slot(slot),
    }
}

fn key_of(generation: u8, shard: u32, epoch: u32) -> EpochKey {
    EpochKey {
        generation: GenerationId([generation; 16]),
        shard: ShardId(shard),
        epoch: Epoch::new(epoch).unwrap(),
    }
}

// The one that a run is in an epoch which another node writes.
fn member_in(boot: Incarnation, shard: u32, epoch: u32) -> Member {
    let sequencer = Incarnation {
        node: NodeId(2),
        ..boot
    };
    Member {
        key: key_of(boot.generation.0[0], shard, epoch),
        sequencer,
        replica: boot,
    }
}

// Each kind of record comes up: with and without an ID, headers and a payload,
// and one that is large.
fn record_in(key: EpochKey, n: u64) -> Record {
    let (shard, epoch) = (key.shard.0, key.epoch.get());
    let payload = match (shard, epoch, n) {
        (1, 2, 3..) => vec![b'0' + n as u8; 2_500],
        (_, _, n) if n % 5 == 0 => Vec::new(),
        (_, _, n) if n % 7 == 0 => vec![b'a' + n as u8; 150],
        _ => format!("record {n} of {shard}/{epoch}").into_bytes(),
    };
    let headers: &[u8] = match n % 4 {
        1 => b"Kind: sample\r\n",
        _ => b"",
    };
    Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, off(n)).unwrap(),
        queue: QueueName::new(QUEUES[shard as usize][usize::from(n.is_multiple_of(3))]).unwrap(),
        timestamp_ms: 1_800_000_000_000 + u64::from(epoch) * 100_000 + n * 250,
        msg_id: n.is_multiple_of(2).then(|| format!("id-{n}").into()),
        headers: Bytes::copy_from_slice(headers),
        payload: payload.into(),
    })
}

// Calls a store and waits for what it says.
type Ask = fn(&mut Store, StoreOp) -> Result<StoreReply, StoreError>;

// A run of the store, from its start to its end.
struct Life {
    s: Store,
    boot: Incarnation,
    ask: Ask,
}

impl Life {
    fn begin(d: &Memory, cfg: Config, boot: Incarnation) -> Self {
        d.crash();
        let mut s = d.open(cfg).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot)).unwrap();
        Self { s, boot, ask: call }
    }

    fn call(&mut self, op: StoreOp) -> Result<StoreReply, StoreError> {
        (self.ask)(&mut self.s, op)
    }

    fn slot(&self, after: u64) -> Slot {
        Slot(self.boot.boot_slot.0 + after)
    }

    fn key(&self, shard: u32, epoch: u32) -> EpochKey {
        key_of(self.boot.generation.0[0], shard, epoch)
    }

    fn member(&self, shard: u32, epoch: u32) -> Member {
        member_in(self.boot, shard, epoch)
    }

    fn append(&mut self, member: Member, first: u64, last: u64) {
        let append = Append {
            member,
            required_slot: self.slot(1),
            committed: off(first - 1),
            records: (first..=last).map(|n| record_in(member.key, n)).collect(),
        };
        self.call(StoreOp::Append(append)).unwrap();
    }

    fn flush(&mut self) {
        self.call(StoreOp::Flush).unwrap();
    }

    // The data gets to the disk, and of what the journal says of it no more
    // than this.
    fn cut_off(&mut self, op: StoreOp, d: &Memory, bytes: usize) {
        d.inject(Fault::MetaTear(bytes));
        self.call(op).unwrap_err();
        assert!(!d.is_armed());
    }

    fn wait(&mut self, now: MonoTime) {
        self.s.advance(now, 1_800_000_000_000 + now.as_millis());
        drive(&mut self.s);
    }

    fn fence(&mut self, member: Member) {
        let applied = self.slot(3);
        self.call(StoreOp::Fence { member, applied }).unwrap();
    }

    fn seal(&mut self, member: Member) {
        self.fence(member);
        self.call(StoreOp::Seal { member }).unwrap();
    }

    fn copy(&self, key: EpochKey, original: Option<Member>, first: u64, last: u64) -> StoreOp {
        StoreOp::Install(Install {
            key,
            decided_at: self.slot(4),
            required_slot: self.slot(5),
            original,
            range: range(first, last),
            records: (first..=last).map(|n| record_in(key, n)).collect(),
        })
    }

    fn trim(&mut self, floors: &[(EpochKey, Trimmed)]) {
        let floors = floors.iter().map(|&(key, trimmed)| Floor { key, trimmed });
        let floors = StoreOp::SetFloors {
            applied: self.slot(6),
            floors: floors.collect(),
        };
        self.call(floors).unwrap();
        removal::remove(&mut self.s);
    }
}

// Damages what the newest file with it has of a record.
fn spoil(d: &Memory, key: EpochKey, n: u64) {
    let record = record_in(key, n);
    let payload = record.payload();
    assert!(!payload.is_empty());
    let found = d.partitions().unwrap().into_iter().rev().find_map(|part| {
        let path = partition::data_path(part);
        let bytes = d.bytes(&path).unwrap();
        let at = bytes.windows(payload.len()).position(|of| of == payload)?;
        Some((path, at))
    });
    let (path, at) = found.unwrap();
    d.corrupt(&path, at, 0x80).unwrap();
}

// All that can happen to a store, in a generation of its own. The first run
// trims some of what it wrote. The last one goes on, with a checkpoint every
// so many bytes.
fn stage(
    d: &Memory,
    generation: u8,
    checkpoint_bytes: usize,
    trimmed: &[(EpochKey, Trimmed)],
) -> Life {
    let boot = |after| run(generation, u64::from(generation) * 100 + after);

    // Two files, and a clean end.
    let mut life = Life::begin(d, config_of(LARGE), boot(10));
    let (gone, long, short) = (life.member(0, 1), life.member(1, 1), life.member(2, 1));
    life.append(gone, 1, 3);
    life.append(long, 1, 10);
    life.flush();
    life.wait(HOUR);
    life.append(long, 11, 24);
    life.flush();
    life.append(long, 25, 26);
    life.append(short, 1, 4);
    life.flush();
    if !trimmed.is_empty() {
        life.trim(trimmed);
    }
    life.call(StoreOp::Shutdown).unwrap();
    drop(life);

    // Epochs that are sealed or were never open, copies, and one of them that
    // the journal does not know of.
    let mut life = Life::begin(d, config_of(LARGE), boot(20));
    let (sealed, hurt, none) = (life.member(3, 1), life.member(0, 2), life.member(0, 3));
    life.append(sealed, 1, 6);
    life.append(hurt, 1, 6);
    life.flush();
    life.append(hurt, 7, 10);
    life.flush();
    life.seal(sealed);
    let verify = StoreOp::Verify {
        key: sealed.key,
        decided_at: life.slot(4),
        range: range(2, 6),
    };
    life.call(verify).unwrap();
    let copy = life.copy(sealed.key, Some(sealed), 7, 9);
    life.call(copy).unwrap();
    let copy = life.copy(life.key(2, 2), None, 5, 8);
    life.call(copy).unwrap();
    life.fence(none);
    let StoreOp::Install(mut copy) = life.copy(life.key(2, 3), None, 1, 2) else {
        unreachable!()
    };
    // No later entry has a higher one, so that this one shows.
    copy.required_slot = life.slot(70);
    life.cut_off(StoreOp::Install(copy), d, 20);
    drop(life);

    // One that rests, and one with a torn block that nobody was told of,
    // between whole ones.
    let small = Config {
        segment_bytes: 4096,
        ..config_of(LARGE)
    };
    let mut life = Life::begin(d, small, boot(30));
    let (rests, torn) = (life.member(2, 4), life.member(1, 2));
    life.append(rests, 1, 2);
    life.flush();
    life.wait(MonoTime::from_millis(31_000));
    life.append(torn, 1, 2);
    life.flush();
    life.append(torn, 3, 5);
    life.cut_off(StoreOp::Flush, d, 0);
    drop(life);
    spoil(d, torn.key, 4);
    // And a loss of what was there for certain.
    spoil(d, hurt.key, 8);

    let mut life = Life::begin(d, config_of(checkpoint_bytes), boot(40));
    life.seal(hurt);
    let open = life.member(3, 2);
    life.append(open, 1, 2);
    life.flush();
    life
}

fn life() -> Memory {
    let d = Memory::default();
    d.set_id(ID);
    drop(Life::begin(&d, config_of(LARGE), run(1, 110)));
    let through = Trimmed::Through(off(10));
    let mut life = stage(&d, 2, 1, &[]);
    // The file stays there for now.
    d.inject(Fault::Remove(0));
    life.trim(&[(life.key(0, 1), Trimmed::Whole), (life.key(1, 1), through)]);
    assert!(!d.is_armed());
    drop(life);
    let trimmed = [
        (key_of(3, 0, 2), Trimmed::Nothing),
        (key_of(3, 1, 1), through),
    ];
    drop(stage(&d, 3, LARGE, &trimmed));

    // A run that ends in the middle of a write. The block is whole, and what
    // the journal says of it is not. The file has the first part of its index.
    let mut life = Life::begin(&d, config_of(LARGE), run(3, 350));
    let last = life.member(3, 3);
    life.append(last, 1, 3);
    life.flush();
    life.wait(MonoTime::from_millis(11_000));
    d.inject(Fault::Remove(0));
    life.trim(&[(key_of(2, 3, 2), Trimmed::Through(off(2)))]);
    assert!(!d.is_armed());
    life.append(last, 4, 5);
    life.cut_off(StoreOp::Flush, &d, 30);
    drop(life);
    d
}

fn who(of: Incarnation) -> String {
    let (generation, slot) = (of.generation.0[0], of.boot_slot);
    format!("{generation}/{}@{slot}", of.node)
}

fn name(key: EpochKey) -> String {
    format!("{}/{}/{}", key.generation.0[0], key.shard, key.epoch)
}

fn list(ranges: &[OffsetRange]) -> String {
    let one = |of: &OffsetRange| format!("{}-{}", of.first(), of.last());
    match ranges {
        [] => "none".into(),
        _ => ranges.iter().map(one).collect::<Vec<_>>().join(" "),
    }
}

fn text(bytes: &[u8]) -> String {
    match bytes {
        [first, .., last] if bytes.len() > 100 => {
            assert!(bytes.iter().all(|byte| byte == first), "{last}");
            format!("{} times {}", bytes.len(), *first as char)
        }
        _ => format!("{:?}", std::str::from_utf8(bytes).unwrap()),
    }
}

fn marker(of: Marker) -> String {
    match of {
        Marker::Empty => "never open".into(),
        Marker::Open => "open".into(),
        Marker::Quiesced { tail } => format!("at rest from {tail}"),
        Marker::Sealed => "sealed".into(),
        Marker::Clean { tail } => format!("shut down at {tail}"),
    }
}

fn is_clean(clean: bool) -> &'static str {
    if clean { "clean" } else { "not clean" }
}

// What only counts until the next start.
fn files_said(report: &Report) -> Vec<String> {
    let mut lines = vec![format!("journal: {} bytes too many", report.journal_cut)];
    for file in &report.files {
        lines.push(match file.given_up {
            true => format!("file {}: {} bytes, given up", file.part, file.bytes),
            false => format!(
                "file {}: {} bytes, {} on record, {}",
                file.part,
                file.bytes,
                file.confirmed,
                file.trouble.map_or("no trouble", |_| "trouble"),
            ),
        });
    }
    lines
}

// All that a store says of what it has, a line for each thing.
fn said(report: &Report, s: &mut Store, ask: Ask) -> Vec<String> {
    let startup = s.startup().clone();
    let left = report.generations_left.iter();
    let left: Vec<_> = left.map(|of| of.0[0].to_string()).collect();
    let mut lines = vec![format!(
        "last run {}, {}, highest slot {}, generations before {}",
        who(startup.last_boot.unwrap()),
        is_clean(startup.clean_shutdown),
        startup.highest_slot,
        left.join(" "),
    )];
    for floor in &report.floors {
        let trimmed = match floor.trimmed {
            Trimmed::Nothing => "nothing".into(),
            Trimmed::Through(through) => format!("through {through}"),
            Trimmed::Whole => "whole".into(),
        };
        lines.push(format!("floor {}: {trimmed}", name(floor.key)));
    }
    let mut all: BTreeMap<EpochKey, Vec<OffsetRange>> = BTreeMap::new();
    for of in &startup.epochs {
        let member = of.member.unwrap();
        lines.push(format!(
            "epoch {} of {} by {}: {}, {}, trimmed {}, there {}, beyond {}, lost {}, committed {}",
            name(of.key),
            who(member.replica),
            who(member.sequencer),
            marker(of.marker),
            is_clean(of.clean),
            of.floor,
            of.durable,
            list(&of.beyond),
            list(&of.unavailable),
            of.saved_commit,
        ));
        let known = all.entry(of.key).or_default();
        known.extend(OffsetRange::after(of.floor, of.durable));
        known.extend(of.beyond.iter().chain(&of.unavailable));
    }
    for of in &report.epochs {
        let key = name(of.member.key);
        if let Some(fence) = of.fence {
            lines.push(format!(
                "fence {key}: {} by {} at {}",
                who(fence.member),
                who(fence.answered_by),
                fence.applied,
            ));
        }
        if let Some(of) = &of.sealed {
            lines.push(format!(
                "seal {key}: {}, trimmed {}, there {}, beyond {}, lost {}, committed {}, {} bytes, \
                 newest {}",
                is_clean(of.clean),
                of.floor,
                of.tail,
                list(&of.beyond),
                list(&of.unavailable),
                of.committed,
                of.retained_bytes,
                of.newest_ms,
            ));
        }
        for of in &of.receipts {
            lines.push(format!(
                "receipt {}: {} at {} by {}",
                name(of.key),
                list(&of.ranges),
                of.decided_at,
                who(of.holder),
            ));
        }
    }
    for (key, ranges) in &report.copies {
        lines.push(format!("copies {}: {} on record", name(*key), list(ranges)));
    }
    for of in &startup.copies {
        let (key, range) = (name(of.key), list(&[of.range]));
        lines.push(format!("copy {key}: {range} at {}", of.decided_at));
        all.entry(of.key).or_default().push(of.range);
    }
    all.retain(|_, ranges| !ranges.is_empty());
    for (key, ranges) in all {
        let first = ranges.iter().map(|of| of.first()).min().unwrap();
        let last = ranges.iter().map(|of| of.last()).max().unwrap();
        let all = OffsetRange::new(first, last).unwrap();
        let queues = QUEUES[key.shard.0 as usize].map(|name| QueueName::new(name).unwrap());
        let queues = queues.map(Select::Queue);
        for select in [Select::Copy, Select::Ids].into_iter().chain(queues) {
            read_all(s, ask, key, all, select, &mut lines);
        }
    }
    lines
}

fn read_all(
    s: &mut Store,
    ask: Ask,
    key: EpochKey,
    all: OffsetRange,
    select: Select,
    lines: &mut Vec<String>,
) {
    let mut after = off(all.first().get() - 1);
    let mut found = Vec::new();
    while after < all.last() {
        let op = ReadOp {
            key,
            after,
            through: all.last(),
            select: select.clone(),
            ..read(1)
        };
        match ask(s, StoreOp::Read(op)) {
            Ok(StoreReply::Page(page)) => {
                assert!(page.scanned_through > after);
                after = page.scanned_through;
                match page.items {
                    ReadItems::Records(records) if select == Select::Copy => {
                        lines.extend(records.iter().map(|of| line(key, of)));
                    }
                    ReadItems::Records(records) => {
                        found.extend(records.iter().map(|of| of.position().offset().to_string()));
                    }
                    ReadItems::Ids(ids) => found.extend(ids.iter().map(|of| {
                        format!("{} {} {}", of.offset, of.queue.as_str(), text(&of.msg_id))
                    })),
                }
            }
            Err(StoreError::Corrupt(range) | StoreError::Unavailable(range)) => {
                match select {
                    Select::Copy => lines.push(format!("{} {}: lost", name(key), list(&[range]))),
                    _ => found.push(format!("({} lost)", list(&[range]))),
                }
                after = range.last();
            }
            other => panic!("{key:?} {select:?}: {other:?}"),
        }
    }
    let found = match found.is_empty() {
        true => "none".into(),
        false => found.join(" "),
    };
    match select {
        Select::Copy => {}
        Select::Ids => lines.push(format!("{} IDs: {found}", name(key))),
        Select::Queue(queue) => {
            lines.push(format!("{} in {}: {found}", name(key), queue.as_str()));
        }
    }
}

fn line(key: EpochKey, of: &Record) -> String {
    format!(
        "{} {}: {} at {}, ID {}, headers {}, payload {}",
        name(key),
        of.position().offset(),
        of.queue().as_str(),
        of.timestamp_ms(),
        of.msg_id().map_or("none".into(), |id| text(id)),
        text(of.headers()),
        text(of.payload()),
    )
}

fn folder(version: &str) -> PathBuf {
    let tests = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/tests");
    tests.join(version)
}

type Files = BTreeMap<String, Vec<u8>>;

// What was written once, by the names that it has below the directory.
fn files_of(version: &str) -> Files {
    let folder = folder(version);
    let mut files = Files::new();
    for within in ["", "log/"] {
        for entry in fs::read_dir(folder.join(within)).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                let name = format!("{within}{}", entry.file_name().to_str().unwrap());
                files.insert(name, fs::read(entry.path()).unwrap());
            }
        }
    }
    files
}

// What a store of today leaves there after such a life.
fn files_of_today() -> Files {
    let d = life();
    let parts = d.partitions().unwrap().into_iter();
    let parts = parts.flat_map(|part| [partition::data_path(part), index::path(part)]);
    let names = ["meta.checkpoint", "meta.journal"].map(String::from);
    let names = names.into_iter().chain(parts);
    let mut files: Files = names
        .filter_map(|name| Some((name.clone(), d.bytes(&name)?)))
        .collect();
    #[cfg(target_os = "linux")]
    files.insert(
        "store.id".into(),
        crate::linux::store_id_bytes(NodeId(1), ID),
    );
    files
}

#[test]
fn the_code_of_today_writes_the_same() {
    let (mut then, now) = (files_of(NEWEST), files_of_today());
    // Without a directory there is no such file.
    if !cfg!(target_os = "linux") {
        then.remove("store.id");
    }
    assert!(then.keys().eq(now.keys()), "{:?}", now.keys());
    for (name, bytes) in &then {
        let differs = bytes
            .iter()
            .zip(&now[name])
            .position(|(then, now)| then != now);
        let lens = (bytes.len(), now[name].len());
        assert!(
            *bytes == now[name],
            "{name} differs at {differs:?}, {lens:?}"
        );
    }
}

#[test]
#[ignore = "only for a new format, with a new name in NEWEST"]
fn write_the_files_of_a_new_version() {
    let folder = folder(NEWEST);
    // Never into one that is there.
    fs::create_dir(&folder).unwrap();
    fs::create_dir(folder.join("log")).unwrap();
    for (name, bytes) in files_of_today() {
        fs::write(folder.join(name), bytes).unwrap();
    }
}

// Another disk with these files on it.
fn disk_with(files: &Files) -> Memory {
    let d = Memory::default();
    d.set_id(files["store.id"][16..32].try_into().unwrap());
    for (name, bytes) in files.iter().filter(|(name, _)| *name != "store.id") {
        d.write_meta(name, bytes, false).unwrap();
        d.sync_data(name).unwrap();
    }
    d.sync_dir(true).unwrap();
    d
}

fn assert_text(found: &[String], expected: &str) {
    let found = found.join("\n");
    let differs = found
        .lines()
        .zip(expected.trim().lines())
        .find(|(a, b)| a != b);
    assert!(found == expected.trim(), "{differs:#?} in\n{found}");
}

// What is different, as in a patch.
fn changes(before: &[String], after: &[String]) -> Vec<String> {
    let gone = before.iter().filter(|line| !after.contains(line));
    let gone = gone.map(|line| format!("- {line}"));
    let new = after.iter().filter(|line| !before.contains(line));
    gone.chain(new.map(|line| format!("+ {line}"))).collect()
}

// A store of version 1 as one starts it today: what it says, and what it says
// after more was written there.
fn goes_on_from_1(look: impl Fn() -> Report, start: impl Fn() -> Store, ask: Ask) {
    let report = look();
    assert_text(&files_said(&report), FILES_OF_1);
    let mut s = start();
    let boot = run(3, 400);
    ask(&mut s, StoreOp::BeginBoot(boot)).unwrap();
    let before = said(&report, &mut s, ask);
    assert_text(&before, SAID_OF_1);

    let mut life = Life { s, boot, ask };
    // Two epochs go whole, one of them with its file.
    let floors = StoreOp::SetFloors {
        applied: life.slot(6),
        floors: vec![Floor {
            key: key_of(3, 3, 2),
            trimmed: Trimmed::Whole,
        }],
    };
    life.call(floors).unwrap();
    life.s.advance(MonoTime::from_millis(1_000), 0);
    let new = life.member(1, 3);
    life.append(new, 1, 9);
    life.flush();
    // An epoch that a run before this one left open.
    life.seal(member_in(run(3, 350), 3, 3));
    // What was lost comes back.
    let hurt = member_in(run(3, 320), 0, 2);
    let copy = life.copy(hurt.key, Some(hurt), 7, 10);
    life.call(copy).unwrap();
    life.call(StoreOp::Shutdown).unwrap();
    drop(life);

    // A start removes what the run before did not get to.
    drop(start());
    let report = look();
    assert_eq!(report.journal_cut, 0);
    assert!(!report.files.iter().any(|file| file.given_up));
    let mut s = start();
    ask(&mut s, StoreOp::BeginBoot(run(3, 500))).unwrap();
    let after = said(&report, &mut s, ask);
    assert_text(&changes(&before, &after), CHANGED_IN_1);
}

#[test]
fn a_store_of_version_1_is_read_and_goes_on() {
    let d = disk_with(&files_of("version-1"));
    inspect::foretells(&d, config_of(LARGE)).unwrap();
    let look = || d.inspect(Look::Records).unwrap();
    goes_on_from_1(look, || d.open(config_of(LARGE)).unwrap(), call);
}

#[cfg(target_os = "linux")]
#[test]
fn a_directory_of_version_1_is_read_and_goes_on() {
    use crate::linux::StoreLock;
    let dir = ext4::Scratch::new();
    fs::create_dir(dir.0.join("log")).unwrap();
    for (name, bytes) in files_of("version-1") {
        fs::write(dir.0.join(name), bytes).unwrap();
    }
    let lock = StoreLock::open(&dir.0, None, true).unwrap();
    assert_eq!((lock.node_id(), lock.store_id()), (NodeId(1), ID));
    let steps = lock.device(config_of(LARGE)).unwrap().alignment();
    if steps > 4096 {
        eprintln!("not tested: this disk only takes steps of {steps} bytes");
        return;
    }
    let look = || lock.inspect(config_of(LARGE), Look::Records).unwrap();
    let start = || {
        let cfg = config_of(LARGE);
        lock.start(NodeId(1), ID, cfg, ext4::waker()).unwrap()
    };
    goes_on_from_1(look, start, ext4::ask);
}

const FILES_OF_1: &str = r#"
journal: 30 bytes too many
file 2: 8192 bytes, 8192 on record, no trouble
file 3: 20480 bytes, 20480 on record, no trouble
file 4: 20480 bytes, 20480 on record, no trouble
file 5: 4096 bytes, given up
file 7: 8192 bytes, 8192 on record, no trouble
file 8: 20480 bytes, 20480 on record, no trouble
file 9: 20480 bytes, 20480 on record, no trouble
file 10: 4096 bytes, 4096 on record, no trouble
file 11: 8192 bytes, 4096 on record, no trouble
"#;

const SAID_OF_1: &str = r#"
last run 3/1@350, not clean, highest slot 390, generations before 1 2
floor 2/0/1: whole
floor 2/1/1: through 10
floor 2/3/2: through 2
floor 3/0/2: nothing
floor 3/1/1: through 10
epoch 2/0/2 of 2/1@220 by 2/2@220: sealed, not clean, trimmed 0, there 6, beyond 9-9, lost 7-8 10-10, committed 6
epoch 2/0/3 of 2/1@220 by 2/2@220: never open, clean, trimmed 0, there 0, beyond none, lost none, committed 0
epoch 2/1/1 of 2/1@210 by 2/2@210: shut down at 26, clean, trimmed 10, there 26, beyond none, lost none, committed 24
epoch 2/1/2 of 2/1@230 by 2/2@230: open, not clean, trimmed 0, there 3, beyond 5-5, lost none, committed 2
epoch 2/2/1 of 2/1@210 by 2/2@210: shut down at 4, clean, trimmed 0, there 4, beyond none, lost none, committed 0
epoch 2/2/4 of 2/1@230 by 2/2@230: at rest from 2, clean, trimmed 0, there 2, beyond none, lost none, committed 0
epoch 2/3/2 of 2/1@240 by 2/2@240: open, not clean, trimmed 2, there 2, beyond none, lost none, committed 2
epoch 3/0/2 of 3/1@320 by 3/2@320: sealed, not clean, trimmed 0, there 6, beyond 9-9, lost 7-8 10-10, committed 6
epoch 3/0/3 of 3/1@320 by 3/2@320: never open, clean, trimmed 0, there 0, beyond none, lost none, committed 0
epoch 3/1/1 of 3/1@310 by 3/2@310: shut down at 26, clean, trimmed 10, there 26, beyond none, lost none, committed 24
epoch 3/1/2 of 3/1@330 by 3/2@330: open, not clean, trimmed 0, there 3, beyond 5-5, lost none, committed 2
epoch 3/2/1 of 3/1@310 by 3/2@310: shut down at 4, clean, trimmed 0, there 4, beyond none, lost none, committed 0
epoch 3/2/4 of 3/1@330 by 3/2@330: at rest from 2, clean, trimmed 0, there 2, beyond none, lost none, committed 0
epoch 3/3/1 of 3/1@320 by 3/2@320: sealed, clean, trimmed 0, there 6, beyond none, lost none, committed 0
epoch 3/3/2 of 3/1@340 by 3/2@340: open, not clean, trimmed 0, there 2, beyond none, lost none, committed 0
epoch 3/3/3 of 3/1@350 by 3/2@350: open, not clean, trimmed 0, there 5, beyond none, lost none, committed 3
fence 2/0/2: 2/1@220 by 2/1@240 at 243
seal 2/0/2: not clean, trimmed 0, there 6, beyond 9-9, lost 7-8 10-10, committed 6, 445 bytes, newest 1800000202250
fence 2/0/3: 2/1@220 by 2/1@220 at 223
fence 3/0/2: 3/1@320 by 3/1@340 at 343
seal 3/0/2: not clean, trimmed 0, there 6, beyond 9-9, lost 7-8 10-10, committed 6, 445 bytes, newest 1800000202250
fence 3/0/3: 3/1@320 by 3/1@320 at 323
fence 3/3/1: 3/1@320 by 3/1@320 at 323
seal 3/3/1: clean, trimmed 0, there 6, beyond none, lost none, committed 0, 457 bytes, newest 1800000101500
receipt 3/3/1: 2-6 at 324 by 3/1@320
copies 2/2/2: 5-8 on record
copies 2/2/3: 1-2 on record
copies 3/2/2: 5-8 on record
copies 3/2/3: 1-2 on record
copies 3/3/1: 7-9 on record
copy 2/2/2: 5-8 at 224
copy 2/2/3: 1-2 at 224
copy 3/2/2: 5-8 at 324
copy 3/2/3: 1-2 at 324
copy 3/3/1: 7-9 at 324
2/0/2 1: jobs at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 0/2"
2/0/2 2: jobs at 1800000200500, ID "id-2", headers "", payload "record 2 of 0/2"
2/0/2 3: logs at 1800000200750, ID none, headers "", payload "record 3 of 0/2"
2/0/2 4: jobs at 1800000201000, ID "id-4", headers "", payload "record 4 of 0/2"
2/0/2 5: jobs at 1800000201250, ID none, headers "Kind: sample\r\n", payload ""
2/0/2 6: logs at 1800000201500, ID "id-6", headers "", payload "record 6 of 0/2"
2/0/2 7-8: lost
2/0/2 9: logs at 1800000202250, ID none, headers "Kind: sample\r\n", payload "record 9 of 0/2"
2/0/2 10-10: lost
2/0/2 IDs: 2 jobs "id-2" 4 jobs "id-4" 6 logs "id-6" (7-8 lost) (10-10 lost)
2/0/2 in jobs: 1 2 4 5 (7-8 lost) (10-10 lost)
2/0/2 in logs: 3 6 (7-8 lost) 9 (10-10 lost)
2/1/1 11: orders at 1800000102750, ID none, headers "", payload "record 11 of 1/1"
2/1/1 12: prices at 1800000103000, ID "id-12", headers "", payload "record 12 of 1/1"
2/1/1 13: orders at 1800000103250, ID none, headers "Kind: sample\r\n", payload "record 13 of 1/1"
2/1/1 14: orders at 1800000103500, ID "id-14", headers "", payload 150 times o
2/1/1 15: prices at 1800000103750, ID none, headers "", payload ""
2/1/1 16: orders at 1800000104000, ID "id-16", headers "", payload "record 16 of 1/1"
2/1/1 17: orders at 1800000104250, ID none, headers "Kind: sample\r\n", payload "record 17 of 1/1"
2/1/1 18: prices at 1800000104500, ID "id-18", headers "", payload "record 18 of 1/1"
2/1/1 19: orders at 1800000104750, ID none, headers "", payload "record 19 of 1/1"
2/1/1 20: orders at 1800000105000, ID "id-20", headers "", payload ""
2/1/1 21: prices at 1800000105250, ID none, headers "Kind: sample\r\n", payload 150 times v
2/1/1 22: orders at 1800000105500, ID "id-22", headers "", payload "record 22 of 1/1"
2/1/1 23: orders at 1800000105750, ID none, headers "", payload "record 23 of 1/1"
2/1/1 24: prices at 1800000106000, ID "id-24", headers "", payload "record 24 of 1/1"
2/1/1 25: orders at 1800000106250, ID none, headers "Kind: sample\r\n", payload ""
2/1/1 26: orders at 1800000106500, ID "id-26", headers "", payload "record 26 of 1/1"
2/1/1 IDs: 12 prices "id-12" 14 orders "id-14" 16 orders "id-16" 18 prices "id-18" 20 orders "id-20" 22 orders "id-22" 24 prices "id-24" 26 orders "id-26"
2/1/1 in orders: 11 13 14 16 17 19 20 22 23 25 26
2/1/1 in prices: 12 15 18 21 24
2/1/2 1: orders at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 1/2"
2/1/2 2: orders at 1800000200500, ID "id-2", headers "", payload "record 2 of 1/2"
2/1/2 3: prices at 1800000200750, ID none, headers "", payload 2500 times 3
2/1/2 4-4: lost
2/1/2 5: orders at 1800000201250, ID none, headers "Kind: sample\r\n", payload 2500 times 5
2/1/2 IDs: 2 orders "id-2" (4-4 lost)
2/1/2 in orders: 1 2 (4-4 lost) 5
2/1/2 in prices: 3 (4-4 lost)
2/2/1 1: bills at 1800000100250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/1"
2/2/1 2: bills at 1800000100500, ID "id-2", headers "", payload "record 2 of 2/1"
2/2/1 3: stock at 1800000100750, ID none, headers "", payload "record 3 of 2/1"
2/2/1 4: bills at 1800000101000, ID "id-4", headers "", payload "record 4 of 2/1"
2/2/1 IDs: 2 bills "id-2" 4 bills "id-4"
2/2/1 in bills: 1 2 4
2/2/1 in stock: 3
2/2/2 5: bills at 1800000201250, ID none, headers "Kind: sample\r\n", payload ""
2/2/2 6: stock at 1800000201500, ID "id-6", headers "", payload "record 6 of 2/2"
2/2/2 7: bills at 1800000201750, ID none, headers "", payload 150 times h
2/2/2 8: bills at 1800000202000, ID "id-8", headers "", payload "record 8 of 2/2"
2/2/2 IDs: 6 stock "id-6" 8 bills "id-8"
2/2/2 in bills: 5 7 8
2/2/2 in stock: 6
2/2/3 1: bills at 1800000300250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/3"
2/2/3 2: bills at 1800000300500, ID "id-2", headers "", payload "record 2 of 2/3"
2/2/3 IDs: 2 bills "id-2"
2/2/3 in bills: 1 2
2/2/3 in stock: none
2/2/4 1: bills at 1800000400250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/4"
2/2/4 2: bills at 1800000400500, ID "id-2", headers "", payload "record 2 of 2/4"
2/2/4 IDs: 2 bills "id-2"
2/2/4 in bills: 1 2
2/2/4 in stock: none
3/0/2 1: jobs at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 0/2"
3/0/2 2: jobs at 1800000200500, ID "id-2", headers "", payload "record 2 of 0/2"
3/0/2 3: logs at 1800000200750, ID none, headers "", payload "record 3 of 0/2"
3/0/2 4: jobs at 1800000201000, ID "id-4", headers "", payload "record 4 of 0/2"
3/0/2 5: jobs at 1800000201250, ID none, headers "Kind: sample\r\n", payload ""
3/0/2 6: logs at 1800000201500, ID "id-6", headers "", payload "record 6 of 0/2"
3/0/2 7-8: lost
3/0/2 9: logs at 1800000202250, ID none, headers "Kind: sample\r\n", payload "record 9 of 0/2"
3/0/2 10-10: lost
3/0/2 IDs: 2 jobs "id-2" 4 jobs "id-4" 6 logs "id-6" (7-8 lost) (10-10 lost)
3/0/2 in jobs: 1 2 4 5 (7-8 lost) (10-10 lost)
3/0/2 in logs: 3 6 (7-8 lost) 9 (10-10 lost)
3/1/1 11: orders at 1800000102750, ID none, headers "", payload "record 11 of 1/1"
3/1/1 12: prices at 1800000103000, ID "id-12", headers "", payload "record 12 of 1/1"
3/1/1 13: orders at 1800000103250, ID none, headers "Kind: sample\r\n", payload "record 13 of 1/1"
3/1/1 14: orders at 1800000103500, ID "id-14", headers "", payload 150 times o
3/1/1 15: prices at 1800000103750, ID none, headers "", payload ""
3/1/1 16: orders at 1800000104000, ID "id-16", headers "", payload "record 16 of 1/1"
3/1/1 17: orders at 1800000104250, ID none, headers "Kind: sample\r\n", payload "record 17 of 1/1"
3/1/1 18: prices at 1800000104500, ID "id-18", headers "", payload "record 18 of 1/1"
3/1/1 19: orders at 1800000104750, ID none, headers "", payload "record 19 of 1/1"
3/1/1 20: orders at 1800000105000, ID "id-20", headers "", payload ""
3/1/1 21: prices at 1800000105250, ID none, headers "Kind: sample\r\n", payload 150 times v
3/1/1 22: orders at 1800000105500, ID "id-22", headers "", payload "record 22 of 1/1"
3/1/1 23: orders at 1800000105750, ID none, headers "", payload "record 23 of 1/1"
3/1/1 24: prices at 1800000106000, ID "id-24", headers "", payload "record 24 of 1/1"
3/1/1 25: orders at 1800000106250, ID none, headers "Kind: sample\r\n", payload ""
3/1/1 26: orders at 1800000106500, ID "id-26", headers "", payload "record 26 of 1/1"
3/1/1 IDs: 12 prices "id-12" 14 orders "id-14" 16 orders "id-16" 18 prices "id-18" 20 orders "id-20" 22 orders "id-22" 24 prices "id-24" 26 orders "id-26"
3/1/1 in orders: 11 13 14 16 17 19 20 22 23 25 26
3/1/1 in prices: 12 15 18 21 24
3/1/2 1: orders at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 1/2"
3/1/2 2: orders at 1800000200500, ID "id-2", headers "", payload "record 2 of 1/2"
3/1/2 3: prices at 1800000200750, ID none, headers "", payload 2500 times 3
3/1/2 4-4: lost
3/1/2 5: orders at 1800000201250, ID none, headers "Kind: sample\r\n", payload 2500 times 5
3/1/2 IDs: 2 orders "id-2" (4-4 lost)
3/1/2 in orders: 1 2 (4-4 lost) 5
3/1/2 in prices: 3 (4-4 lost)
3/2/1 1: bills at 1800000100250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/1"
3/2/1 2: bills at 1800000100500, ID "id-2", headers "", payload "record 2 of 2/1"
3/2/1 3: stock at 1800000100750, ID none, headers "", payload "record 3 of 2/1"
3/2/1 4: bills at 1800000101000, ID "id-4", headers "", payload "record 4 of 2/1"
3/2/1 IDs: 2 bills "id-2" 4 bills "id-4"
3/2/1 in bills: 1 2 4
3/2/1 in stock: 3
3/2/2 5: bills at 1800000201250, ID none, headers "Kind: sample\r\n", payload ""
3/2/2 6: stock at 1800000201500, ID "id-6", headers "", payload "record 6 of 2/2"
3/2/2 7: bills at 1800000201750, ID none, headers "", payload 150 times h
3/2/2 8: bills at 1800000202000, ID "id-8", headers "", payload "record 8 of 2/2"
3/2/2 IDs: 6 stock "id-6" 8 bills "id-8"
3/2/2 in bills: 5 7 8
3/2/2 in stock: 6
3/2/3 1: bills at 1800000300250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/3"
3/2/3 2: bills at 1800000300500, ID "id-2", headers "", payload "record 2 of 2/3"
3/2/3 IDs: 2 bills "id-2"
3/2/3 in bills: 1 2
3/2/3 in stock: none
3/2/4 1: bills at 1800000400250, ID none, headers "Kind: sample\r\n", payload "record 1 of 2/4"
3/2/4 2: bills at 1800000400500, ID "id-2", headers "", payload "record 2 of 2/4"
3/2/4 IDs: 2 bills "id-2"
3/2/4 in bills: 1 2
3/2/4 in stock: none
3/3/1 1: events at 1800000100250, ID none, headers "Kind: sample\r\n", payload "record 1 of 3/1"
3/3/1 2: events at 1800000100500, ID "id-2", headers "", payload "record 2 of 3/1"
3/3/1 3: alerts at 1800000100750, ID none, headers "", payload "record 3 of 3/1"
3/3/1 4: events at 1800000101000, ID "id-4", headers "", payload "record 4 of 3/1"
3/3/1 5: events at 1800000101250, ID none, headers "Kind: sample\r\n", payload ""
3/3/1 6: alerts at 1800000101500, ID "id-6", headers "", payload "record 6 of 3/1"
3/3/1 7: events at 1800000101750, ID none, headers "", payload 150 times h
3/3/1 8: events at 1800000102000, ID "id-8", headers "", payload "record 8 of 3/1"
3/3/1 9: alerts at 1800000102250, ID none, headers "Kind: sample\r\n", payload "record 9 of 3/1"
3/3/1 IDs: 2 events "id-2" 4 events "id-4" 6 alerts "id-6" 8 events "id-8"
3/3/1 in events: 1 2 4 5 7 8
3/3/1 in alerts: 3 6 9
3/3/2 1: events at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 3/2"
3/3/2 2: events at 1800000200500, ID "id-2", headers "", payload "record 2 of 3/2"
3/3/2 IDs: 2 events "id-2"
3/3/2 in events: 1 2
3/3/2 in alerts: none
3/3/3 1: events at 1800000300250, ID none, headers "Kind: sample\r\n", payload "record 1 of 3/3"
3/3/3 2: events at 1800000300500, ID "id-2", headers "", payload "record 2 of 3/3"
3/3/3 3: alerts at 1800000300750, ID none, headers "", payload "record 3 of 3/3"
3/3/3 4: events at 1800000301000, ID "id-4", headers "", payload "record 4 of 3/3"
3/3/3 5: events at 1800000301250, ID none, headers "Kind: sample\r\n", payload ""
3/3/3 IDs: 2 events "id-2" 4 events "id-4"
3/3/3 in events: 1 2 4 5
3/3/3 in alerts: 3
"#;

const CHANGED_IN_1: &str = r#"
- last run 3/1@350, not clean, highest slot 390, generations before 1 2
- epoch 3/3/1 of 3/1@320 by 3/2@320: sealed, clean, trimmed 0, there 6, beyond none, lost none, committed 0
- epoch 3/3/2 of 3/1@340 by 3/2@340: open, not clean, trimmed 0, there 2, beyond none, lost none, committed 0
- epoch 3/3/3 of 3/1@350 by 3/2@350: open, not clean, trimmed 0, there 5, beyond none, lost none, committed 3
- fence 3/3/1: 3/1@320 by 3/1@320 at 323
- seal 3/3/1: clean, trimmed 0, there 6, beyond none, lost none, committed 0, 457 bytes, newest 1800000101500
- receipt 3/3/1: 2-6 at 324 by 3/1@320
- copies 3/3/1: 7-9 on record
- copy 3/3/1: 7-9 at 324
- 3/0/2 7-8: lost
- 3/0/2 10-10: lost
- 3/0/2 IDs: 2 jobs "id-2" 4 jobs "id-4" 6 logs "id-6" (7-8 lost) (10-10 lost)
- 3/0/2 in jobs: 1 2 4 5 (7-8 lost) (10-10 lost)
- 3/0/2 in logs: 3 6 (7-8 lost) 9 (10-10 lost)
- 3/3/1 1: events at 1800000100250, ID none, headers "Kind: sample\r\n", payload "record 1 of 3/1"
- 3/3/1 2: events at 1800000100500, ID "id-2", headers "", payload "record 2 of 3/1"
- 3/3/1 3: alerts at 1800000100750, ID none, headers "", payload "record 3 of 3/1"
- 3/3/1 4: events at 1800000101000, ID "id-4", headers "", payload "record 4 of 3/1"
- 3/3/1 5: events at 1800000101250, ID none, headers "Kind: sample\r\n", payload ""
- 3/3/1 6: alerts at 1800000101500, ID "id-6", headers "", payload "record 6 of 3/1"
- 3/3/1 7: events at 1800000101750, ID none, headers "", payload 150 times h
- 3/3/1 8: events at 1800000102000, ID "id-8", headers "", payload "record 8 of 3/1"
- 3/3/1 9: alerts at 1800000102250, ID none, headers "Kind: sample\r\n", payload "record 9 of 3/1"
- 3/3/1 IDs: 2 events "id-2" 4 events "id-4" 6 alerts "id-6" 8 events "id-8"
- 3/3/1 in events: 1 2 4 5 7 8
- 3/3/1 in alerts: 3 6 9
- 3/3/2 1: events at 1800000200250, ID none, headers "Kind: sample\r\n", payload "record 1 of 3/2"
- 3/3/2 2: events at 1800000200500, ID "id-2", headers "", payload "record 2 of 3/2"
- 3/3/2 IDs: 2 events "id-2"
- 3/3/2 in events: 1 2
- 3/3/2 in alerts: none
+ last run 3/1@400, clean, highest slot 406, generations before 1 2
+ floor 3/3/2: whole
+ epoch 3/1/3 of 3/1@400 by 3/2@400: shut down at 9, clean, trimmed 0, there 9, beyond none, lost none, committed 0
+ epoch 3/3/3 of 3/1@350 by 3/2@350: sealed, not clean, trimmed 0, there 5, beyond none, lost none, committed 3
+ fence 3/3/3: 3/1@350 by 3/1@400 at 403
+ seal 3/3/3: not clean, trimmed 0, there 5, beyond none, lost none, committed 3, 379 bytes, newest 1800000301250
+ copies 3/0/2: 7-10 on record
+ copy 3/0/2: 7-8 at 404
+ copy 3/0/2: 10-10 at 404
+ 3/0/2 7: jobs at 1800000201750, ID none, headers "", payload 150 times h
+ 3/0/2 8: jobs at 1800000202000, ID "id-8", headers "", payload "record 8 of 0/2"
+ 3/0/2 10: jobs at 1800000202500, ID "id-10", headers "", payload ""
+ 3/0/2 IDs: 2 jobs "id-2" 4 jobs "id-4" 6 logs "id-6" 8 jobs "id-8" 10 jobs "id-10"
+ 3/0/2 in jobs: 1 2 4 5 7 8 10
+ 3/0/2 in logs: 3 6 9
+ 3/1/3 1: orders at 1800000300250, ID none, headers "Kind: sample\r\n", payload "record 1 of 1/3"
+ 3/1/3 2: orders at 1800000300500, ID "id-2", headers "", payload "record 2 of 1/3"
+ 3/1/3 3: prices at 1800000300750, ID none, headers "", payload "record 3 of 1/3"
+ 3/1/3 4: orders at 1800000301000, ID "id-4", headers "", payload "record 4 of 1/3"
+ 3/1/3 5: orders at 1800000301250, ID none, headers "Kind: sample\r\n", payload ""
+ 3/1/3 6: prices at 1800000301500, ID "id-6", headers "", payload "record 6 of 1/3"
+ 3/1/3 7: orders at 1800000301750, ID none, headers "", payload 150 times h
+ 3/1/3 8: orders at 1800000302000, ID "id-8", headers "", payload "record 8 of 1/3"
+ 3/1/3 9: prices at 1800000302250, ID none, headers "Kind: sample\r\n", payload "record 9 of 1/3"
+ 3/1/3 IDs: 2 orders "id-2" 4 orders "id-4" 6 prices "id-6" 8 orders "id-8"
+ 3/1/3 in orders: 1 2 4 5 7 8
+ 3/1/3 in prices: 3 6 9
"#;
