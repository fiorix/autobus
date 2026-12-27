//! How large files get when no size is given.

use super::*;
use crate::io::{Device, finish};
use autobus_core::codec::Encode;
use autobus_core::hash::shard_of;
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use std::sync::Arc;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

// Everything else as a node has it.
fn node(partition_bytes: u64, index_bytes: u64) -> Config {
    Config {
        shards: 1,
        partition_bytes,
        index_bytes,
        ..Config::default()
    }
}

fn small(partition_bytes: u64, index_bytes: u64) -> Config {
    Config {
        partition_bytes,
        index_bytes,
        ..config()
    }
}

fn capped(d: &Memory, cfg: Config) -> Store {
    let mut s = d.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    s.set_pins(Slot(12), vec![], vec![member().key]).unwrap();
    s
}

// What a store on such a disk reserves for its first file.
fn reserved(disk: u64, cfg: Config) -> u64 {
    let d = Memory::default();
    d.set_capacity(disk);
    let mut s = capped(&d, cfg);
    call(&mut s, append(1, 1)).unwrap();
    s.pin_usage().reserved_bytes
}

#[test]
fn a_size_that_is_not_given_follows_the_disk() {
    for (disk, partition, index) in [
        // The largest block has to fit, whatever the disk.
        (0, 64 * MIB, 256 * MIB),
        (4 * GIB - 64, 64 * MIB, 256 * MIB),
        (8 * GIB, 128 * MIB, 256 * MIB),
        (100 * GIB, 1600 * MIB, 256 * MIB),
        (128 * GIB, 2 * GIB, 256 * MIB),
        (200 * GIB, 3200 * MIB, 400 * MIB),
        (511 * GIB, 8176 * MIB, 1022 * MIB),
        (512 * GIB, 8 * GIB, GIB),
        (513 * GIB, 8 * GIB, GIB),
        (64 << 40, 8 * GIB, GIB),
        (u64::MAX, 8 * GIB, GIB),
    ] {
        let d = Memory::default();
        d.set_capacity(disk);
        let cfg = node(0, 0).fit(&io::Device(std::sync::Arc::new(d))).unwrap();
        assert_eq!(
            (cfg.partition_bytes, cfg.index_bytes),
            (partition, index),
            "{disk}"
        );
        assert_eq!(reserved(disk, node(0, 0)), partition + index, "{disk}");
    }
}

#[test]
fn a_size_that_is_given_stands() {
    let disk = 100 * GIB;
    for (partition, index, both) in [
        (8 * GIB, GIB, 9 * GIB),
        (64 * MIB, 512 * MIB, 576 * MIB),
        (0, 512 * MIB, 2112 * MIB),
        // The index follows the partition that is used, up to what it has
        // on a large disk.
        (4 * GIB, 0, 4608 * MIB),
        (64 * GIB, 0, 65 * GIB),
        (64 * MIB, 0, 320 * MIB),
    ] {
        assert_eq!(reserved(disk, node(partition, index)), both);
    }
    for (partition, index, name) in [
        (64 * MIB - 1, 0, "partition_bytes"),
        (0, 256 * MIB - 1, "index_bytes"),
    ] {
        let e = Memory::default().open(node(partition, index)).err();
        assert!(e.unwrap().to_string().contains(name));
    }
}

#[test]
fn a_disk_of_another_size_changes_only_the_files_to_come() {
    let d = Memory::default();
    let mut files: Vec<Vec<u8>> = Vec::new();
    let mut epochs = Vec::new();
    // Each record takes a block of 4096 bytes. The odd size leaves a rest
    // that no block fits.
    for (start, partition, lens) in [
        (1, 8192, vec![8192, 8192]),
        (21, 16384 + 100, vec![16384]),
        (41, 4096, vec![4096, 4096, 4096]),
        (61, 8192, vec![8192]),
    ] {
        d.set_capacity(64 * partition);
        let mut s = d.open(small(0, 0)).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(start))).unwrap();
        let member = Member {
            key: EpochKey {
                epoch: Epoch::new(epochs.len() as u32 + 1).unwrap(),
                ..member().key
            },
            sequencer: boot(start),
            replica: boot(start),
        };
        let records: Vec<_> = (1..=lens.iter().sum::<usize>() as u64 / 4096)
            .map(|n| {
                Record::new(RecordFields {
                    position: Position::new(member.key.generation, member.key.epoch, off(n))
                        .unwrap(),
                    queue: record(1).queue().clone(),
                    timestamp_ms: 10,
                    headers: Bytes::new(),
                    payload: Bytes::new(),
                    msg_id: None,
                })
            })
            .collect();
        for record in &records {
            let op = StoreOp::Append(Append {
                member,
                required_slot: Slot(start + 11),
                committed: Offset::ZERO,
                records: vec![record.clone()],
            });
            call(&mut s, op).unwrap();
            call(&mut s, StoreOp::Flush).unwrap();
        }
        epochs.push((member.key, records));
        let old = files.len();
        files.extend((old as u64 + 1..).map_while(|part| d.bytes(&partition::data_path(part))));
        assert_eq!(files[old..].iter().map(Vec::len).collect::<Vec<_>>(), lens);
        for (part, bytes) in (1..).zip(&files) {
            assert_eq!(&d.bytes(&partition::data_path(part)).unwrap(), bytes);
        }
        for (key, records) in &epochs {
            let last = records.len() as u64;
            let all = ReadOp {
                key: *key,
                select: Select::Copy,
                ..read(last)
            };
            assert_eq!(
                call(&mut s, StoreOp::Read(all)),
                Ok(StoreReply::Page(ReadPage {
                    items: ReadItems::Records(records.clone()),
                    scanned_through: off(last),
                }))
            );
        }
        drop(s);
        d.crash();
    }
}

#[test]
fn a_lower_limit_leaves_the_index_of_a_file_whole() {
    let d = Memory::default();
    let mut s = d.open(small(32768, 65536)).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for n in 1..=8 {
        call(&mut s, append(n, n)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    let whole = d.bytes(&index::path(1)).unwrap();
    assert!(whole.len() > 16384);
    d.crash();
    drop(d.open(small(8192, 16384)).unwrap());
    assert!(d.bytes(&index::path(1)).unwrap() == whole);
    // Nor does it take the end from one that has to be built again.
    d.corrupt(&index::path(1), whole.len() - 4096, 0xff)
        .unwrap();
    drop(d.open(small(8192, 16384)).unwrap());
    assert!(d.bytes(&index::path(1)).unwrap() == whole);
}

// `was` and `now` are the free space in MiB from which a node takes a write
// behind an epoch that is not recovered, with files of full size and with
// files that fit the disk.
#[cfg(target_os = "linux")]
#[test]
fn a_small_disk_takes_a_capped_write_with_less_free_space() {
    let taken = |disk: u64, free: u64, cfg: Config| {
        let d = Memory::default();
        d.set_capacity(disk);
        d.set_headroom(linux::Space::new(&cfg, true, (disk, free), true).left());
        let mut s = capped(&d, cfg);
        match call(&mut s, append(1, 1)) {
            Ok(_) => true,
            Err(e) => {
                assert_eq!(e, StoreError::RecoveryStalled);
                false
            }
        }
    };
    for (disk, was, now) in [
        (8, 20224, 2560),
        (40, 21056, 4416),
        (100, 24128, 9408),
        (200, 29248, 18016),
        (500, 44608, 44176),
        (512, 45223, 45223),
    ] {
        for (need, cfg) in [(was, node(8 * GIB, GIB)), (now, node(0, 0))] {
            let disk = disk * GIB;
            assert!(taken(disk, need * MIB, cfg.clone()), "{disk} {need}");
            assert!(!taken(disk, (need - 1) * MIB, cfg), "{disk} {need}");
        }
    }
}

// The first record of an epoch of its own, with nothing in it.
// The smallest records there are, each with an epoch of its own or with a queue
// of its own in one epoch, and with names of this length.
fn smallest(count: u32, is_one: bool, name: usize, first: u64, ms: u64) -> Vec<block::Keyed> {
    let record = |at: u32| {
        let (shard, offset, queue) = match is_one {
            false => (at, first, format!("{:0name$}", 7)),
            true => (0, first + u64::from(at), format!("{at:0name$}")),
        };
        let key = blocks::key_of(shard, 1);
        let record = Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, off(offset)).unwrap(),
            queue: QueueName::new(&queue).unwrap(),
            timestamp_ms: ms,
            headers: Bytes::new(),
            payload: Bytes::new(),
            msg_id: None,
        });
        (key, record)
    };
    (0..count).map(record).collect()
}

// Writes blocks and their index, but only the index goes to the disk.
struct Indexed {
    d: Memory,
    device: Device,
    index: index::Index,
    seq: u64,
    // What the blocks take.
    len: usize,
}

impl Indexed {
    fn new() -> Self {
        let d = Memory::default();
        Self {
            device: Device(Arc::new(d.clone())),
            d,
            index: index::Index::default(),
            seq: 0,
            len: 0,
        }
    }

    fn add(&mut self, records: &[block::Keyed]) {
        self.seq += 1;
        let address = block::Address {
            part: 1,
            seq: self.seq,
            offset: self.len as u64,
            len: 0,
        };
        let commits = records.iter().map(|(key, r)| (*key, r.position().offset()));
        let new = block::encode(home(), address, 0, records, &commits.collect(), None, 4_096);
        self.len += new.bytes.len();
        let cfg = Config {
            segment_bytes: 1 << 20,
            ..config()
        };
        let block = Arc::new(partition::Block::new(&new.header, None));
        let work = self
            .index
            .add(&self.device, &cfg, MonoTime::ZERO, block, new.listed);
        finish(work).unwrap();
    }

    // How long the index is in the end.
    fn close(mut self) -> usize {
        finish(self.index.close(&self.device, 1, u64::MAX)).unwrap();
        self.d.bytes(&index::path(1)).unwrap().len()
    }
}

const NAMES: [usize; 3] = [5, 40, 255];

// A block is made of records by what they are charged, so that has to be enough
// for each of them.
#[test]
fn a_block_takes_no_more_than_its_records_are_charged() {
    let legal = |headers: usize, payload: usize, id: usize, name: usize| {
        let key = EpochKey {
            epoch: Epoch::MAX,
            ..blocks::key_of(u32::MAX, 1)
        };
        let record = Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, Offset::MAX).unwrap(),
            queue: QueueName::new(&"q".repeat(name)).unwrap(),
            timestamp_ms: 1 << 63,
            headers: vec![b'h'; headers].into(),
            payload: vec![1; payload].into(),
            msg_id: (id > 0).then(|| vec![b'i'; id].into()),
        });
        (key, record)
    };
    let address = block::Address {
        part: u64::MAX,
        seq: u64::MAX,
        offset: u64::MAX,
        len: 0,
    };
    let stamp = block::Stamp {
        decided_at: Slot(u64::MAX),
        required_slot: Slot(u64::MAX),
    };
    // What is in the head for the block itself has a limit of its own, so that
    // neither of the two makes up for the other. Nothing fills these blocks up.
    let fits = |records: &[block::Keyed], stamp| {
        let commits = records.iter().map(|(key, _)| (*key, off(0))).collect();
        let new = block::encode(home(), address, u64::MAX, records, &commits, stamp, 1);
        let epochs = new.header.epochs.iter();
        let epochs = epochs.map(|(key, own)| key.to_bytes().len() + own.to_bytes().len());
        let head = block::header_len(&new.bytes).unwrap() - epochs.sum::<usize>();
        let charges = records.iter().map(|(_, record)| block::charge(record));
        head <= block::ENVELOPE && new.bytes.len() - head <= charges.sum()
    };
    let (id, name) = (MAX_MSG_ID_BYTES, QueueName::MAX_BYTES);
    // The longer they are, the longer are the numbers that say so.
    for max in [3_000, 4 << 20] {
        for (headers, payload) in [(max, 0), (0, max), (max / 2, max / 2)] {
            let largest = [legal(headers, payload, id, name)];
            let charge = block::charge(&largest[0].1);
            assert_eq!(block::ENVELOPE + charge, block::largest(max));
            assert!(fits(&largest, None) && fits(&largest, Some(stamp)));
        }
    }
    // With so little in them the rest counts most, and a hundred of them show
    // what each one takes.
    for name in NAMES {
        for is_one in [false, true] {
            let records = smallest(100, is_one, name, 1 << 39, 1 << 63);
            assert!(fits(&records, None));
        }
    }
    assert!(fits(&[legal(0, 0, 0, 1)], Some(stamp)));
}

// The least that a block may have room for is the largest record.
#[test]
fn a_store_whose_blocks_have_room_for_one_record_takes_the_largest() {
    let most = 4_096 - block::largest(0);
    let cfg = |max_payload| Config {
        max_payload,
        buffer_bytes: 4_096,
        index_bytes: 1 << 14,
        ..config()
    };
    let more = cfg(most as u32 + 1);
    let large = Config {
        segment_bytes: 8_192,
        index_bytes: 1 << 15,
        ..more.clone()
    };
    for (cfg, limit) in [(more, "segment_bytes"), (large, "buffer_bytes")] {
        let said = Memory::default().open(cfg).err().unwrap().to_string();
        assert!(said.contains(limit), "{said}");
    }
    let d = Memory::default();
    let mut s = d.open(cfg(most as u32)).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let mut records = Vec::new();
    for n in 1..=3 {
        let record = Record::new(RecordFields {
            position: Position::new(member().key.generation, Epoch::FIRST, off(n)).unwrap(),
            queue: QueueName::new(&"q".repeat(QueueName::MAX_BYTES)).unwrap(),
            timestamp_ms: n,
            headers: vec![b'h'; most / 3].into(),
            payload: vec![1; most - most / 3].into(),
            msg_id: Some(vec![b'i'; MAX_MSG_ID_BYTES].into()),
        });
        records.push(record.clone());
        let append = Append {
            member: member(),
            required_slot: Slot(12),
            committed: off(n - 1),
            records: vec![record],
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    drop(s);
    assert!(damage::written(&d).iter().map(|of| of.len).eq([4_096; 3]));
    let mut s = d.open(cfg(most as u32)).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(20))).unwrap();
    let page = ReadPage {
        items: ReadItems::Records(records),
        scanned_through: off(3),
    };
    assert_eq!(
        call(&mut s, install::copy(1, 3)),
        Ok(StoreReply::Page(page))
    );
}

// What a file may still take is reckoned by this, so it has to be true of the
// smallest records with the largest numbers as well.
#[test]
fn an_index_takes_less_than_three_times_its_blocks() {
    let mut most: f64 = 0.0;
    for (is_one, name) in NAMES
        .into_iter()
        .flat_map(|len| [(false, len), (true, len)])
    {
        for (first, ms) in [(1, 0), (1, 1 << 63), (1 << 39, 0), (1 << 39, 1 << 63)] {
            let mut file = Indexed::new();
            file.add(&smallest(1_000, is_one, name, first, ms));
            let blocks = file.len as f64;
            // Pages that are not full are reckoned on their own.
            let share = (file.close() - 2 * 4_096) as f64 / blocks;
            assert!(share < 3.0, "{is_one} {name} {first} {ms}: {share}");
            most = most.max(share);
        }
    }
    assert!(most > 1.5, "{most}");
}

// Each block takes as much of the room as it may, or a part of that.
#[test]
fn a_block_for_which_there_is_room_has_room_for_its_index() {
    let mut fullest: f64 = 0.0;
    for (is_one, name) in NAMES
        .into_iter()
        .flat_map(|len| [(false, len), (true, len)])
    {
        for (limit, part) in [(1 << 16, 1), (1 << 18, 1), (1 << 18, 2), (1 << 18, 5)] {
            let mut file = Indexed::new();
            for turn in 0..20 {
                let room = file.index.room(limit, 4_096) / part;
                let records = smallest(1_000, is_one, name, 1 + turn * 1_000, 1 << 63);
                let mut size = block::ENVELOPE;
                let fits = |(_, record): &&block::Keyed| {
                    size += block::charge(record);
                    size.next_multiple_of(4_096) as u64 <= room
                };
                let count = records.iter().take_while(fits).count();
                if count == 0 {
                    break;
                }
                file.add(&records[..count]);
            }
            let len = file.close() as u64;
            assert!(len <= limit, "{is_one} {name} {part}: {len} of {limit}");
            fullest = fullest.max(len as f64 / limit as f64);
        }
    }
    assert!(fullest > 0.5, "{fullest}");
}

fn single(shard: u32, queue: QueueName) -> StoreOp {
    let key = EpochKey {
        shard: ShardId(shard),
        ..member().key
    };
    let record = Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, off(1)).unwrap(),
        queue,
        timestamp_ms: 0,
        headers: Bytes::new(),
        payload: Bytes::new(),
        msg_id: None,
    });
    StoreOp::Append(Append {
        member: Member { key, ..member() },
        required_slot: Slot(12),
        committed: off(0),
        records: vec![record],
    })
}

// The least that a record can take in a block, against the most that it can
// take in the index: an epoch and a queue of its own for each.
// A name for each shard, all of this length.
fn names(shards: u32, len: usize) -> Vec<QueueName> {
    let mut names = vec![None; shards as usize];
    for n in 0.. {
        let name = QueueName::new(&format!("{n:0len$}")).unwrap();
        names[shard_of(&name, shards).0 as usize].get_or_insert(name);
        if n % 256 == 0 && names.iter().all(Option::is_some) {
            break;
        }
    }
    names.into_iter().flatten().collect()
}

// A head has a limit, and so have the epochs of a block.
#[test]
fn a_flush_with_very_many_epochs_makes_several_blocks() {
    const SHARDS: u32 = 900;
    let cfg = Config {
        shards: SHARDS,
        segment_bytes: 1 << 19,
        partition_bytes: 1 << 20,
        index_bytes: 1 << 21,
        buffer_bytes: 1 << 20,
        ..config()
    };
    let d = Memory::default();
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for (shard, name) in names(SHARDS, 5).into_iter().enumerate() {
        call(&mut s, single(shard as u32, name)).unwrap();
    }
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    let blocks = damage::written(&d);
    let epochs = |of: &damage::Written| {
        of.keys
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    };
    let epochs: Vec<_> = blocks.iter().map(epochs).collect();
    assert_eq!(epochs, [400, 400, 100]);
    let s = d.open(cfg).unwrap();
    assert_eq!(s.startup().epochs.len(), SHARDS as usize);
    assert!(s.startup().epochs.iter().all(|of| of.durable == off(1)));
}

#[test]
fn a_file_ends_before_its_index_is_larger_than_it_may_be() {
    const SHARDS: u32 = 384;
    let names = [4, 40, 255].map(|len| names(SHARDS, len));
    // How many pages a segment and an index can have.
    let sizes = [(1, 7), (1, 12), (1, 17)].into_iter();
    let sizes = sizes.chain((16..26).map(|limit| (4, limit)));
    for (names, (segment, limit)) in sizes.flat_map(|of| names.iter().map(move |n| (n, of))) {
        let limit = limit * 4_096;
        let cfg = Config {
            shards: SHARDS,
            segment_bytes: segment * 4_096,
            index_bytes: limit as u64,
            partition_bytes: 1 << 20,
            buffer_bytes: 1 << 20,
            ..config()
        };
        let d = Memory::default();
        let mut s = d.open(cfg).unwrap();
        call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
        for (shard, name) in names.iter().enumerate() {
            call(&mut s, single(shard as u32, name.clone())).unwrap();
            if shard % 64 == 63 {
                call(&mut s, StoreOp::Flush).unwrap();
            }
        }
        call(&mut s, StoreOp::Shutdown).unwrap();
        let files = (1..).map_while(|part| d.bytes(&index::path(part)));
        let files = files.map(|file| {
            let is_whole = file.windows(8).any(|bytes| bytes == b"ABFILE02");
            (file.len(), is_whole)
        });
        let files: Vec<_> = files.collect();
        assert!(files.len() > 1, "{limit}: {files:?}");
        let fits = |(size, is_whole): &(usize, bool)| *size <= limit && *is_whole;
        assert!(files.iter().all(fits), "{segment}, {limit}: {files:?}");
    }
}
