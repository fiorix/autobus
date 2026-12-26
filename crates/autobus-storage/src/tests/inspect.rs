use super::removal::append_to;
use super::schedules::small;
use super::*;
use crate::inspect::{Checked, DataFile, Look, Repair, Report, Trouble};
use crate::io::{AlignedBuf, Backend};
use crate::trace::{Event, Operation, Trace};
use crate::{block, partition};
use autobus_core::hash::shard_of;
use autobus_core::range::{union, without};
use std::collections::BTreeSet;
use std::io::ErrorKind;

/// Looks at what is on the disk. Nothing may change by that, and a start has
/// to find what the look says, and to change what it says.
pub(super) fn foretells(d: &Memory, cfg: Config) -> Option<Report> {
    let before = d.everything();
    let quick = d.inspect(Look::Headers);
    let full = d.inspect(Look::Records);
    assert!(d.everything() == before, "a look changed something");
    let disk = d.after_process_loss();
    let started = disk.open(cfg);
    let full = match (full, &started) {
        (Ok(full), _) => full,
        // The memory store makes one where there is none.
        (Err(_), Ok(_)) if d.bytes("meta.journal").is_none() => return None,
        (Err(look), Err(start)) => {
            assert_eq!(
                (look.kind(), look.to_string()),
                (start.kind(), start.to_string())
            );
            return None;
        }
        (Err(look), Ok(_)) => panic!("only the look failed: {look}"),
    };
    let checked = full.checked.clone().unwrap();
    // Of what is vouched for, the member's own records are as good as copies.
    let mut missing = full.copies.clone();
    for (key, ranges) in &mut missing {
        let copies = checked.startup.copies.iter();
        let mut there: Vec<_> = copies
            .filter(|copy| copy.key == *key)
            .map(|copy| copy.range)
            .collect();
        for own in checked.startup.epochs.iter().filter(|own| own.key == *key) {
            there.extend(OffsetRange::after(own.floor, own.durable));
            there.extend(&own.beyond);
        }
        *ranges = without(ranges, &union(there));
    }
    missing.retain(|(_, ranges)| !ranges.is_empty());
    assert_eq!(checked.missing_copies, missing);
    let headers = Report {
        checked: None,
        ..full.clone()
    };
    assert_eq!(quick.unwrap(), headers);
    for report in [&headers, &full] {
        super::surplus::agrees(report);
    }
    for file in &full.files {
        looks_the_same(file, checked.unknown_files.contains(&file.part));
    }
    let store = match started {
        Ok(store) => store,
        Err(start) => {
            assert_eq!(start.kind(), ErrorKind::StorageFull);
            return Some(full);
        }
    };
    let mut startup = store.startup().clone();
    startup.full = checked.startup.full;
    assert_eq!(startup, checked.startup);
    drop(store);

    // What was told of is all that changed, and nothing is left to do.
    let mut expected = full.clone();
    let mut left = checked.clone();
    left.repairs.clear();
    expected.highest_slot = startup.highest_slot;
    expected.journal_cut = 0;
    let was_there = |part: u64| {
        let files = [partition::data_path(part), crate::index::path(part)];
        files.iter().any(|path| d.bytes(path).is_some())
    };
    for repair in &checked.repairs {
        match repair {
            Repair::CutJournal { bytes } => assert_eq!(*bytes, full.journal_cut),
            Repair::RemoveFile { part } => {
                assert!(was_there(*part));
                expected.files.retain(|file| file.part != *part);
            }
            Repair::CutFile { part, from, to } => {
                let mut files = expected.files.iter_mut();
                let file = files.find(|file| file.part == *part).unwrap();
                assert!(file.bytes == *from && to <= from && *to >= file.confirmed.min(*from));
                file.bytes = *to;
            }
            Repair::RecordEpoch { key, through } => {
                let mut epochs = expected.epochs.iter_mut();
                let epoch = epochs.find(|epoch| epoch.member.key == *key).unwrap();
                let mut found = startup.epochs.iter();
                let found = found.find(|found| found.key == *key).unwrap();
                assert_eq!(*through, found.durable);
                assert!(!epoch.dirty || epoch.tail < *through);
                epoch.dirty = true;
                epoch.tail = epoch.tail.max(*through);
                if let Marker::Quiesced { tail } | Marker::Clean { tail } = &mut epoch.marker {
                    *tail = epoch.tail;
                }
                let mut later = left.startup.epochs.iter_mut();
                later.find(|found| found.key == *key).unwrap().marker = epoch.marker;
                epoch.committed = epoch.committed.max(found.saved_commit);
            }
            Repair::RecordCopies { key, ranges } => {
                let mut copies = BTreeMap::from_iter(expected.copies);
                let known: &mut Vec<_> = copies.entry(*key).or_default();
                known.extend(ranges);
                *known = union(std::mem::take(known));
                expected.copies = copies.into_iter().collect();
            }
            Repair::ForgetEpoch { key } => {
                let before = expected.epochs.len();
                expected.epochs.retain(|epoch| epoch.member.key != *key);
                assert_eq!(expected.epochs.len() + 1, before);
            }
        }
    }
    let after = disk.after_process_loss();
    let mut after = after.inspect(Look::Records).unwrap();
    // A file that could not be removed is there to be removed again.
    let stays = |repair: &Repair| matches!(repair, Repair::RemoveFile { .. });
    let checked = after.checked.as_mut().unwrap();
    checked.repairs.retain(|repair| !stays(repair));
    checked.startup.full = startup.full;
    // More of a file can be vouched for now, and then more of it counts.
    let mut more = false;
    for (file, was) in after.files.iter_mut().zip(&expected.files) {
        if file.confirmed > was.confirmed {
            // What comes before that is as bad as it was.
            if was.trouble.is_none() {
                file.trouble = None;
            }
            more |= is_damaged(&disk, file.part, was.confirmed, file.confirmed);
        }
    }
    if more {
        let (now, was) = (&checked.startup, &left.startup);
        for (now, was) in now.epochs.iter().zip(&was.epochs) {
            assert!(now.key == was.key && now.durable >= was.durable);
        }
        assert!(was.copies.iter().all(|copy| {
            let same = now.copies.iter().filter(|other| other.key == copy.key);
            let same: Vec<_> = same.map(|other| other.range).collect();
            without(&[copy.range], &same).is_empty()
        }));
        let on_record = |repair: &Repair| {
            matches!(
                repair,
                Repair::RecordEpoch { .. } | Repair::RecordCopies { .. }
            )
        };
        assert!(checked.repairs.iter().all(on_record));
        left = Checked {
            unknown_files: left.unknown_files,
            ..checked.clone()
        };
    }
    expected.checked = Some(left);
    for file in after.files.iter_mut().chain(&mut expected.files) {
        // The index is a new one.
        (file.allocated, file.headers, file.confirmed) = (None, 0, 0);
    }
    assert_eq!(after.epochs, expected.epochs);
    assert_eq!(after.files, expected.files);
    assert_eq!(after.checked, expected.checked);
    assert_eq!(after, expected);
    Some(full)
}

// Whether a part of a block is damaged that starts between the two. Nothing
// in such a block counts before the journal vouches for it.
fn is_damaged(d: &Memory, part: u64, from: u64, to: u64) -> bool {
    let bytes = d.bytes(&partition::data_path(part)).unwrap();
    let mut rest = &bytes[from as usize..to as usize];
    while !rest.is_empty() {
        let head = block::header(rest).map(|head| head.address);
        let len = head.map_or(4096, |at| at.len as usize).min(rest.len());
        if let Some(at) = head
            && let Ok(block) = block::decode(&rest[..len], at)
            && !block.bad.is_empty()
        {
            return true;
        }
        rest = &rest[len..];
    }
    false
}

// What the headers show has to fit in with what a start makes of it.
fn looks_the_same(file: &DataFile, unknown: bool) {
    assert!(!(unknown && file.given_up));
    match file.trouble {
        None if file.given_up => assert_eq!(file.headers, 0),
        None => {
            assert!(file.confirmed <= file.headers && file.headers <= file.bytes);
            assert!(!unknown || file.confirmed < file.bytes, "{file:?}");
        }
        Some(trouble) => {
            assert!(file.headers < file.confirmed, "{file:?}");
            assert!(unknown || trouble == Trouble::CutShort, "{file:?}");
        }
    }
}

// Three blocks in one file, each with more than its header.
fn blocks(d: &Memory) -> Config {
    let cfg = Config {
        max_payload: 65536,
        buffer_bytes: 1 << 20,
        segment_bytes: 1 << 18,
        partition_bytes: 1 << 20,
        index_bytes: 1 << 20,
        ..config()
    };
    let mut s = d.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    for n in 1..=3 {
        let old = record(n);
        let big = Record::new(RecordFields {
            position: old.position(),
            queue: old.queue().clone(),
            timestamp_ms: old.timestamp_ms(),
            headers: Bytes::new(),
            payload: Bytes::from(vec![n as u8; 40_000]),
            msg_id: None,
        });
        let op = StoreOp::Append(Append {
            member: member(),
            required_slot: Slot(12),
            committed: off(n - 1),
            records: vec![big],
        });
        call(&mut s, op).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    call(&mut s, StoreOp::Shutdown).unwrap();
    cfg
}

fn starts(d: &Memory) -> Vec<usize> {
    damage::written(d).iter().map(|block| block.at).collect()
}

#[test]
fn a_quick_look_reads_no_record_and_no_look_writes() {
    let d = Memory::default();
    let cfg = blocks(&d);
    let all = d.bytes(FILE).unwrap().len();
    let read = |look| {
        let trace = Trace::default();
        d.inspect_traced(look, &trace).unwrap();
        let mut read = 0;
        for Event { io, result, .. } in trace.take() {
            match io.operation {
                Operation::Read(_) => read += result.unwrap(),
                Operation::Partitions
                | Operation::Len
                | Operation::Allocated
                | Operation::HasSlack
                | Operation::ReadMeta
                | Operation::Full => {}
                other => panic!("{other:?} of {}", io.path),
            }
        }
        read
    };
    assert_eq!(read(Look::Headers), 3 * 4096);
    assert!(read(Look::Records) >= all);
    let report = foretells(&d, cfg).unwrap();
    let [file] = report.files[..] else { panic!() };
    let whole = (file.headers, file.confirmed, file.bytes, file.trouble);
    assert_eq!(whole, (all as u64, all as u64, all as u64, None));
    assert!(file.allocated.unwrap() >= all as u64);
    assert_eq!(report.last_boot, Some(boot(1)));
    assert!(report.clean_shutdown && report.missing_files.is_empty());
    assert_eq!(report.checked.unwrap().repairs, []);
}

// Gives the block at `at` another number, with a header that is whole.
fn renumber(d: &Memory, at: usize, seq: u64) {
    format::rewrite(d, FILE, at, |head| {
        head[24..32].copy_from_slice(&seq.to_le_bytes());
    });
}

fn cut(d: &Memory, len: usize) {
    d.truncate(FILE, len as u64).unwrap();
    d.sync_data(FILE).unwrap();
}

#[test]
fn a_look_names_what_is_there_instead_of_a_header() {
    let image = Memory::default();
    let cfg = blocks(&image);
    let at = starts(&image);
    let look = |harm: &dyn Fn(&Memory)| {
        let d = image.after_process_loss();
        harm(&d);
        let report = foretells(&d, cfg.clone()).unwrap();
        let [file] = report.files[..] else { panic!() };
        let unknown = report.checked.unwrap().unknown_files;
        (file.headers as usize, file.trouble, unknown == [1])
    };
    let end = image.bytes(FILE).unwrap().len();
    let flip = |at| move |d: &Memory| d.corrupt(FILE, at, 1).unwrap();
    assert_eq!(look(&|_| {}), (end, None, false));
    let none = Some(Trouble::NoHeader);
    assert_eq!(look(&flip(at[0])), (0, none, true));
    assert_eq!(look(&flip(at[1])), (at[1], none, true));
    let broken = Some(Trouble::BrokenHeader);
    assert_eq!(look(&flip(at[1] + 20)), (at[1], broken, true));
    // One that says that it is longer than any can be, or than the file.
    let long = |d: &Memory| d.corrupt(FILE, at[2] + 11, 0x40).unwrap();
    assert_eq!(look(&long), (at[2], broken, true));
    let longer_than_the_file = |d: &Memory| d.corrupt(FILE, at[2] + 10, 1).unwrap();
    assert_eq!(look(&longer_than_the_file), (at[2], broken, true));
    let gap = |found| Some(Trouble::Gap { expected: 1, found });
    assert_eq!(look(&|d| renumber(d, at[1], 5)), (at[1], gap(5), true));
    assert_eq!(look(&|d| renumber(d, at[1], 0)), (at[1], gap(0), true));
    let short = Some(Trouble::CutShort);
    // In a block, between two of them, and where none has begun.
    assert_eq!(look(&|d| cut(d, at[1] + 8192)), (at[1], short, true));
    assert_eq!(look(&|d| cut(d, at[2])), (at[2], short, false));
    assert_eq!(look(&|d| cut(d, 0)), (0, short, false));
}

// The numbers of the blocks in a file only rise. One that falls behind the
// damage is something else, such as what somebody sent.
#[test]
fn behind_damage_only_a_later_block_is_taken() {
    let image = Memory::default();
    let cfg = blocks(&image);
    let at = starts(&image);
    for (seq, missing) in [(0, range(2, 3)), (2, range(2, 2))] {
        let d = image.after_process_loss();
        d.corrupt(FILE, at[1], 1).unwrap();
        renumber(&d, at[2], seq);
        let checked = foretells(&d, cfg.clone()).unwrap().checked.unwrap();
        assert_eq!(checked.startup.epochs[0].unavailable, [missing]);
    }
}

#[test]
fn a_look_reads_headers_of_more_than_one_sector() {
    let image = Memory::default();
    let cfg = Config {
        shards: 300,
        max_payload: 65536,
        buffer_bytes: 1 << 20,
        segment_bytes: 1 << 19,
        partition_bytes: 1 << 20,
        index_bytes: 1 << 21,
        ..config()
    };
    let mut s = image.open(cfg).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let mut shards = BTreeSet::new();
    for n in 0.. {
        let queue = QueueName::new(&format!("queue-{n}")).unwrap();
        let shard = shard_of(&queue, 300);
        if !shards.insert(shard) {
            continue;
        }
        let record = Record::new(RecordFields {
            position: record(1).position(),
            queue,
            timestamp_ms: 1,
            headers: Bytes::new(),
            payload: Bytes::new(),
            msg_id: None,
        });
        let append = Append {
            member: Member {
                key: blocks::key_of(shard.0, 1),
                ..member()
            },
            required_slot: Slot(12),
            committed: off(0),
            records: vec![record],
        };
        call(&mut s, StoreOp::Append(append)).unwrap();
        if shards.len() == 300 {
            break;
        }
    }
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    let bytes = image.bytes(FILE).unwrap();
    let header = block::header_len(&bytes).unwrap();
    assert!(header > 8192, "{header}");
    let look = |harm: &dyn Fn(&Memory), trace: &Trace| {
        let d = image.after_process_loss();
        harm(&d);
        let report = d.inspect_traced(Look::Headers, trace).unwrap();
        (report.files[0].headers as usize, report.files[0].trouble)
    };
    let good = Trace::default();
    assert_eq!(look(&|_| {}, &good), (bytes.len(), None));
    let short = (0, Some(Trouble::CutShort));
    assert_eq!(look(&|d| cut(d, 4096), &good), short);
    assert_eq!(look(&|d| cut(d, header), &good), short);
    let flip = |d: &Memory| d.corrupt(FILE, header - 1, 1).unwrap();
    assert_eq!(look(&flip, &good), (0, Some(Trouble::BrokenHeader)));
    // The first page tells how many there are. If they do not read, it
    // begins again, and only that counts.
    for (fails, found) in [
        (&[2][..], (bytes.len(), None)),
        (&[2, 4], (0, Some(Trouble::Unreadable))),
    ] {
        let bad = Trace::default();
        let mut n = 0;
        bad.before(move |io| {
            n += u32::from(matches!(io.operation, Operation::Read(_)));
            fails.contains(&n).then_some(Fault::ReadGlitch(8191))
        });
        assert_eq!(look(&|_| {}, &bad), found, "{fails:?}");
    }
}

// Damage in a record is nothing that a quick look sees, and it does not say
// that all is well.
#[test]
fn only_a_look_at_the_records_finds_damage_in_them() {
    let d = Memory::default();
    let cfg = blocks(&d);
    let at = starts(&d)[1];
    d.corrupt(FILE, at + 9000, 1).unwrap();
    let quick = d.inspect(Look::Headers).unwrap();
    assert_eq!((quick.files[0].trouble, quick.checked), (None, None));
    let checked = foretells(&d, cfg).unwrap().checked.unwrap();
    let [epoch] = &checked.startup.epochs[..] else {
        panic!()
    };
    assert_eq!(epoch.unavailable, [range(2, 2)]);
    let (key, through) = (member().key, off(1));
    let record = Repair::RecordEpoch { key, through };
    assert_eq!(checked.repairs, [record]);
}

// Here the disk goes on to refuse it, as a real one does.
#[test]
fn a_look_goes_on_where_the_disk_does_not_read() {
    let d = Memory::default();
    let cfg = blocks(&d);
    let at = starts(&d)[1] as u64;
    let bad = || {
        let trace = Trace::default();
        trace.before(move |io| {
            let read = matches!(io.operation, Operation::Read(_));
            read.then_some(Fault::ReadError(at))
        });
        trace
    };
    let report = d.inspect_traced(Look::Records, &bad()).unwrap();
    let [file] = report.files[..] else { panic!() };
    assert_eq!(
        (file.headers, file.trouble),
        (at, Some(Trouble::Unreadable))
    );
    let checked = report.checked.unwrap();
    assert_eq!(checked.unknown_files, [1]);
    let store = d.open_traced(cfg, &bad()).unwrap();
    assert_eq!(store.startup(), &checked.startup);
}

#[test]
fn a_look_misses_a_file_that_the_journal_vouches_for() {
    let d = Memory::default();
    let mut s = running(&d);
    for n in 1..=3 {
        call(&mut s, append(n, n)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    drop(s);
    assert!(d.bytes("log/p-00000002.data").is_some());
    d.remove(FILE).unwrap();
    let report = foretells(&d, config()).unwrap();
    assert_eq!(report.missing_files, [1]);
    let parts = report.files.iter().map(|file| file.part);
    assert_eq!(parts.collect::<Vec<_>>(), [2]);
}

// All that is on record and that a start does not tell.
#[test]
fn a_look_tells_what_is_only_on_record() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 2)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    let Ok(StoreReply::Fenced(fence)) = call(&mut s, fence()) else {
        panic!()
    };
    let Ok(StoreReply::Sealed(sealed)) = call(&mut s, seal()) else {
        panic!()
    };
    drop(s);
    let mut s = d.open(config()).unwrap();
    let mut next = boot(40);
    next.generation = GenerationId([8; 16]);
    call(&mut s, StoreOp::BeginBoot(next)).unwrap();
    drop(s);
    let report = foretells(&d, config()).unwrap();
    assert_eq!(report.last_boot, Some(next));
    assert_eq!(report.generations_left, [boot(1).generation]);
    let [epoch] = &report.epochs[..] else {
        panic!()
    };
    assert_eq!((epoch.member, epoch.marker), (member(), Marker::Sealed));
    assert_eq!((epoch.fence, &epoch.sealed), (Some(fence), &Some(sealed)));
    assert_eq!((epoch.tail, epoch.dirty), (off(2), false));
}

#[test]
fn a_look_tells_the_floors_of_the_files_that_went() {
    let d = Memory::default();
    let mut s = running(&d);
    for first in [1, 4, 7] {
        call(&mut s, append(first, first + 2)).unwrap();
        call(&mut s, StoreOp::Flush).unwrap();
    }
    for trimmed in [Trimmed::Through(off(6)), Trimmed::Whole] {
        // A file that is written to does not go.
        s = restart(s, &d);
        call(&mut s, floor(trimmed)).unwrap();
        removal::remove(&mut s);
        let report = foretells(&d.after_process_loss(), config()).unwrap();
        let key = member().key;
        assert_eq!(report.floors, [Floor { key, trimmed }]);
    }
}

#[test]
fn a_look_refuses_the_journal_of_another_node() {
    let d = Memory::default();
    drop(running(&d));
    let look = |node| crate::inspect::inspect(&d, Some(node), Look::Headers);
    look(boot(1).node).unwrap();
    assert_eq!(look(NodeId(2)).unwrap_err().kind(), ErrorKind::InvalidData);
}

// Two blocks behind the one that the journal vouches for. The first of them has
// records of two epochs.
fn unconfirmed() -> (Memory, Config) {
    let cfg = Config {
        shards: small().shards,
        segment_bytes: 1 << 16,
        partition_bytes: 1 << 16,
        index_bytes: 1 << 20,
        ..config()
    };
    let image = Memory::default();
    let mut s = image.open(cfg.clone()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(1))).unwrap();
    let mut other = member();
    other.key.shard = ShardId(1);
    let block = |s: &mut Store, members: &[Member], last| {
        for &member in members {
            call(s, StoreOp::Append(append_to(member, last))).unwrap();
        }
        call(s, StoreOp::Flush).unwrap();
    };
    block(&mut s, &[member(), other], 1);
    let d = image.after_process_loss();
    block(&mut s, &[member(), other], 3);
    block(&mut s, &[member()], 4);
    drop(s);
    let from = d.bytes(FILE).unwrap().len();
    let bytes = image.bytes(FILE).unwrap();
    let mut more = AlignedBuf::new(bytes.len() - from, 4096).unwrap();
    more.copy_from_slice(&bytes[from..]);
    d.write_at(FILE, from as u64, more).1.unwrap();
    (d, cfg)
}

// Such a block counts for nothing with a part of it damaged. With a whole one
// behind it, the start vouches for both, and the next one finds the rest.
#[test]
fn a_start_can_make_records_count_that_it_did_not_find() {
    let (d, cfg) = unconfirmed();
    let [_, second, third] = &damage::written(&d)[..] else {
        panic!()
    };
    let durable = |d: &Memory| {
        let found = foretells(d, cfg.clone()).unwrap().checked.unwrap();
        assert!(found.unknown_files.is_empty());
        let epochs = found.startup.epochs.iter();
        epochs.map(|own| own.durable.get()).collect::<Vec<_>>()
    };
    assert_eq!(durable(&d), [4, 3]);
    d.corrupt(FILE, second.chunks[0].0, 0x80).unwrap();
    assert_eq!(durable(&d), [1, 1]);
    let whole = d.bytes(FILE).unwrap().len();
    drop(d.open(cfg.clone()).unwrap());
    assert_eq!(d.bytes(FILE).unwrap().len(), whole);
    assert_eq!(durable(&d), [1, 3]);
    // In the last one it is a write that did not get to its end.
    let (d, _) = unconfirmed();
    d.corrupt(FILE, third.chunks[0].0, 0x80).unwrap();
    assert_eq!(durable(&d), [3, 3]);
}

#[test]
fn nobody_wonders_about_a_block_that_was_cut_off() {
    let (d, cfg) = unconfirmed();
    let [_, second, third] = &damage::written(&d)[..] else {
        panic!()
    };
    let unknown = |d: &Memory| {
        let report = foretells(d, cfg.clone()).unwrap();
        report.checked.unwrap().unknown_files
    };
    d.corrupt(FILE, second.at, 0x80).unwrap();
    assert_eq!(unknown(&d), [1]);
    d.corrupt(FILE, third.chunks[0].0, 0x80).unwrap();
    assert_eq!(unknown(&d), []);
    drop(d.open(cfg.clone()).unwrap());
    assert_eq!(d.bytes(FILE).unwrap().len(), second.at);
}

// What it cuts off can be all that the disk was short of.
#[test]
fn a_start_measures_the_disk_after_its_repairs() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, append(1, 3)).unwrap();
    call(&mut s, StoreOp::Flush).unwrap();
    drop(s);
    // The begin of a write that did not get to its end.
    let page = AlignedBuf::new(4096, 4096).unwrap();
    d.write_at(FILE, 4096, page).1.unwrap();
    let trace = Trace::default();
    d.open_traced(config(), &trace).unwrap();
    let events = trace.take();
    let last = |is: &dyn Fn(&Operation) -> bool| {
        let last = events.iter().rposition(|event| is(&event.io.operation));
        last.unwrap()
    };
    let cut = last(&|operation| matches!(operation, Operation::Truncate(_)));
    assert!(cut < last(&|operation| *operation == Operation::Full));
}

#[test]
fn nobody_looks_while_the_store_is_open() {
    let d = Memory::default();
    let s = running(&d);
    let error = d.inspect(Look::Headers).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WouldBlock);
    drop(s);
    d.inspect(Look::Headers).unwrap();
}

pub(super) fn kind(repair: &Repair) -> &'static str {
    match repair {
        Repair::CutJournal { .. } => "a start cuts the journal",
        Repair::RemoveFile { .. } => "a start removes a file",
        Repair::CutFile { from, to, .. } if from == to => "a start frees space",
        Repair::CutFile { .. } => "a start cuts a file",
        Repair::RecordEpoch { .. } => "a start records an epoch",
        Repair::RecordCopies { .. } => "a start records copies",
        Repair::ForgetEpoch { .. } => "a start forgets an epoch",
    }
}

// Over all images that a run leaves which ends after any of its operations.
#[test]
fn a_look_foretells_the_start_after_each_operation() {
    let cfg = Config {
        checkpoint_bytes: 600,
        ..config()
    };
    let mut seen = BTreeSet::new();
    for fault in [None, Some(Fault::Tear(100)), Some(Fault::MetaTear(40))] {
        let d = Memory::default();
        let mut s = d.open(cfg.clone()).unwrap();
        let mut copy = install::page(1, 3, None);
        copy.key.epoch = Epoch::FIRST.next().unwrap();
        copy.records = (1..=3).map(|n| schedules::record_of(copy.key, n)).collect();
        let steps = [
            StoreOp::BeginBoot(boot(1)),
            append(1, 3),
            StoreOp::Flush,
            append(4, 6),
            StoreOp::Flush,
            StoreOp::Install(copy),
            floor(Trimmed::Whole),
            append(7, 9),
            StoreOp::Flush,
            StoreOp::Shutdown,
        ];
        for (at, op) in steps.into_iter().enumerate() {
            // The one of them that is on its way to the disk last.
            if at == 4
                && let Some(fault) = fault
            {
                d.inject(fault);
            }
            let _ = s.submit(op, NOW);
            let mut more = true;
            while more {
                while s.poll().is_some() {}
                more = s.step(Worker::Flusher) || s.step(Worker::Remover);
                for power in [false, true] {
                    let image = d.after_process_loss();
                    if power {
                        image.crash();
                    }
                    let report = foretells(&image, cfg.clone()).unwrap();
                    seen.extend(report.checked.unwrap().repairs.iter().map(kind));
                }
            }
        }
    }
    // An epoch that a start forgets is one that was still written to when its
    // files went. The random schedules have some.
    let kinds = [
        "a start cuts a file",
        "a start cuts the journal",
        "a start frees space",
        "a start records an epoch",
        "a start records copies",
        "a start removes a file",
    ];
    assert_eq!(seen, BTreeSet::from(kinds));
}
