//! CRC-framed, sequenced metadata batches and the compacted replay base.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind};

use autobus_core::codec::{Decode, DecodeError, Encode};
use autobus_core::id::{EpochKey, GenerationId, Incarnation, Member, Offset, Slot};
use autobus_core::range::{OffsetRange, union};
use autobus_core::registry::{FenceReceipt, RepairReceipt, TailReport};
use autobus_core::store::Marker;
use autobus_core::{codec_enum, codec_struct};
use crc32c::crc32c;

use crate::io::{Device, Reads, context, finish, invalid, step};
use crate::partition;
use crate::trim::{Floors, above};

const LOG: &str = "meta.journal";
const SNAP: &str = "meta.checkpoint";
// Ends in the number of the format, which stands for the whole store: this is
// what a start reads first. It counts up with every change of `State` or of an
// `Entry`, down to the types in them, as their bytes do not say which fields
// they have, and can be read as others. It does so with a new kind of entry as
// well, and with a new format of a block. Whoever does not know the number
// stops here, before it takes for damaged what it only does not know.
pub(crate) const MAGIC: [u8; 8] = *b"ABMETA05";
const HEADER: usize = 28;

#[derive(Clone, Debug)]
pub(crate) enum Status {
    Empty,
    Open,
    Quiesced,
    Sealed(TailReport),
    Clean,
}
codec_enum!(Status {0=>Empty, 1=>Open, 2=>Quiesced, 3=>Sealed(report), 4=>Clean});

#[derive(Clone, Debug)]
pub(crate) struct Saved {
    pub member: Member,
    pub status: Status,
    pub dirty: bool,
    pub fence: Option<FenceReceipt>,
    pub tail: Offset,
    pub committed: Offset,
    pub receipts: Vec<RepairReceipt>,
}
codec_struct!(Saved {
    member,
    status,
    dirty,
    fence,
    tail,
    committed,
    receipts
});

impl Saved {
    pub fn marker(&self) -> Marker {
        match self.status {
            Status::Empty => Marker::Empty,
            Status::Open => Marker::Open,
            Status::Quiesced => Marker::Quiesced { tail: self.tail },
            Status::Sealed(_) => Marker::Sealed,
            Status::Clean => Marker::Clean { tail: self.tail },
        }
    }
}

#[derive(Default)]
pub(crate) struct State {
    pub boot: Option<Incarnation>,
    // The generations before that of the boot. An ID does not say which of
    // two came first.
    pub left: BTreeSet<GenerationId>,
    pub clean: bool,
    pub high: Slot,
    pub estimate: u64,
    pub epochs: BTreeMap<EpochKey, Saved>,
    // What was vouched for of epochs that others wrote. A start knows by it
    // which copies it did not find.
    pub copies: BTreeMap<EpochKey, Vec<OffsetRange>>,
    pub confirmed: BTreeMap<u64, u64>,
    // Stretches of files with blocks that were not written to their end, from
    // where to where. A start found them in front of a whole one, and nobody
    // had been told of them. For all who look later there is nothing.
    pub torn: BTreeMap<u64, Vec<(u64, u64)>>,
    // Of those shards of which files went.
    pub floors: Floors,
    // Files that are given up and can still be there, or come back with a
    // crash. A start removes them first.
    pub dropped: BTreeSet<u64>,
    // The highest number of a file that is given up. None is used twice, or
    // a block of the one could be taken for one of the other.
    pub last: u64,
    // The steps in which the disk of the last boot could be written. With
    // larger ones there is no start, so all blocks begin and end at multiples
    // of this.
    pub steps: Option<u64>,
}
codec_struct!(State {
    boot,
    left,
    clean,
    high,
    estimate,
    epochs,
    copies,
    confirmed,
    torn,
    floors,
    dropped,
    last,
    steps
});

#[derive(Clone, Debug)]
pub(crate) enum Entry {
    // With the steps of the disk that is written on from here on.
    Boot(Incarnation, u64),
    Open(Member, Slot),
    Progress {
        tails: Vec<(Member, Offset, Offset)>,
        ends: Vec<(u64, u64)>,
        estimate: u64,
    },
    Quiesced(Member, Offset),
    Fence(Member, FenceReceipt),
    Sealed(Member, TailReport),
    Verified(RepairReceipt),
    CopyScan(Slot),
    // A mixed or copy-only receipt cannot raise an original member's
    // tail or turn a missing original record into a durable one.
    Installed {
        receipt: RepairReceipt,
        required_slot: Slot,
        ends: Vec<(u64, u64)>,
    },
    Clean(Incarnation, Vec<(Member, Offset)>),
    Rescanned {
        tails: Vec<(Member, Offset, Offset)>,
        copies: Vec<(EpochKey, Vec<OffsetRange>)>,
        ends: Vec<(u64, u64)>,
        // What is left out in front of these ends.
        torn: Vec<(u64, Vec<(u64, u64)>)>,
    },
    // Synced before any of the files goes, with all that a start would miss
    // in them otherwise.
    Dropped {
        applied: Slot,
        floors: Vec<(EpochKey, Offset)>,
        parts: Vec<u64>,
        // Trimmed whole. What is left of them in other files is passed over.
        retired: Vec<EpochKey>,
    },
    // These cannot come back.
    Removed(Vec<u64>),
}
codec_enum!(Entry {
    0=>Boot(boot,steps), 1=>Open(member,slot), 2=>Progress {tails,ends,estimate},
    3=>Quiesced(member,commit),4=>Fence(member,receipt),5=>Sealed(member,report),
    6=>Verified(receipt),7=>Clean(boot,commits),
    8=>Rescanned {tails,copies,ends,torn},
    9=>Installed {receipt,required_slot,ends},10=>CopyScan(slot),
    11=>Dropped {applied,floors,parts,retired},12=>Removed(parts),
});

impl State {
    fn epoch(&mut self, member: Member) -> io::Result<&mut Saved> {
        let e = self.epochs.entry(member.key).or_insert_with(|| Saved {
            member,
            status: Status::Empty,
            dirty: false,
            fence: None,
            tail: Offset::ZERO,
            committed: Offset::ZERO,
            receipts: Vec::new(),
        });
        if e.member != member {
            return Err(invalid("meta.journal: conflicting member"));
        }
        Ok(e)
    }

    fn copied(&mut self, key: EpochKey, ranges: Vec<OffsetRange>) {
        let known = self.copies.entry(key).or_default();
        known.extend(ranges);
        *known = union(std::mem::take(known));
    }

    fn mark_interrupted(&mut self) {
        for e in self.epochs.values_mut() {
            e.dirty |= matches!(e.status, Status::Open);
        }
    }

    fn apply(&mut self, entry: Entry) -> io::Result<()> {
        match entry {
            Entry::Boot(boot, steps) => {
                self.mark_interrupted();
                self.steps = Some(steps);
                let before = self.boot.replace(boot).map(|boot| boot.generation);
                self.left.extend(before.filter(|of| *of != boot.generation));
                self.clean = false;
            }
            Entry::Open(member, slot) => {
                self.high = self.high.max(slot);
                let e = self.epoch(member)?;
                if e.fence.is_some() || e.dirty {
                    return Err(invalid("meta.journal: invalid reopen"));
                }
                e.status = Status::Open;
            }
            Entry::Progress {
                tails,
                ends,
                estimate,
            } => {
                for (m, tail, commit) in tails {
                    let e = self.epoch(m)?;
                    if e.tail >= tail || !matches!(e.status, Status::Open) {
                        return Err(invalid("meta.journal: invalid tail"));
                    }
                    e.tail = tail;
                    e.committed = e.committed.max(commit);
                }
                self.estimate = self.estimate.max(estimate);
                self.confirmed.extend(ends);
            }
            Entry::Rescanned {
                tails,
                copies,
                ends,
                torn,
            } => {
                for (member, through, committed) in tails {
                    let e = self.epoch(member)?;
                    // Recovered bytes prove a historical sync, never that
                    // admission ended cleanly before the crash.
                    e.dirty = true;
                    e.tail = e.tail.max(through);
                    e.committed = e.committed.max(committed);
                }
                for (key, ranges) in copies {
                    self.copied(key, ranges);
                }
                self.confirmed.extend(ends);
                for (part, stretches) in torn {
                    self.torn.entry(part).or_default().extend(stretches);
                }
            }
            Entry::Quiesced(member, commit) => {
                let e = self.epoch(member)?;
                e.committed = e.committed.max(commit);
                e.status = Status::Quiesced;
            }
            Entry::Fence(m, r) => {
                self.high = self.high.max(r.applied);
                self.epoch(m)?.fence = Some(r);
            }
            Entry::Sealed(m, report) => {
                let e = self.epoch(m)?;
                e.dirty |= !report.clean;
                e.committed = e.committed.max(report.committed);
                e.tail = e.tail.max(report.tail);
                e.status = Status::Sealed(report);
            }
            Entry::CopyScan(high) => self.high = self.high.max(high),
            Entry::Installed {
                receipt,
                required_slot,
                ends,
            } => {
                if receipt.decided_at > required_slot || receipt.ranges.is_empty() {
                    return Err(invalid("meta.journal: invalid copy completion"));
                }
                self.high = self.high.max(required_slot);
                self.confirmed.extend(ends);
                self.copied(receipt.key, receipt.ranges);
            }
            Entry::Verified(receipt) => {
                self.high = self.high.max(receipt.decided_at);
                let e = self
                    .epochs
                    .get_mut(&receipt.key)
                    .ok_or_else(|| invalid("meta.journal: orphan receipt"))?;
                if !e.receipts.contains(&receipt) {
                    e.receipts.push(receipt);
                }
            }
            Entry::Dropped {
                applied,
                floors,
                parts,
                retired,
            } => {
                self.high = self.high.max(applied);
                for (key, floor) in floors {
                    self.floors.rise(key, floor);
                }
                self.copies.retain(|key, ranges| {
                    *ranges = above(self.floors.of(*key), ranges);
                    !ranges.is_empty()
                });
                for part in parts {
                    self.confirmed.remove(&part);
                    self.torn.remove(&part);
                    self.last = self.last.max(part);
                    self.dropped.insert(part);
                }
                for key in retired {
                    if !self.floors.whole(key) {
                        return Err(invalid("meta.journal: retired epoch is still needed"));
                    }
                    self.epochs.remove(&key);
                }
            }
            Entry::Removed(parts) => {
                for part in parts {
                    self.dropped.remove(&part);
                }
            }
            Entry::Clean(boot, commits) => {
                if self.boot != Some(boot) {
                    return Err(invalid("meta.journal: conflicting clean boot"));
                }
                for (m, c) in commits {
                    let e = self.epoch(m)?;
                    e.committed = e.committed.max(c);
                    if !e.dirty && !matches!(e.status, Status::Sealed(_)) {
                        e.status = Status::Clean;
                    }
                }
                self.clean = true;
            }
        }
        Ok(())
    }
}

fn frame(seq: u64, body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER + body.len() + 4);
    MAGIC.encode(&mut bytes);
    seq.encode(&mut bytes);
    (body.len() as u64).encode(&mut bytes);
    // A damaged length must not turn a complete open or fence into a torn tail.
    crc32c(&bytes).encode(&mut bytes);
    bytes.extend_from_slice(body);
    crc32c(&bytes).encode(&mut bytes);
    bytes
}

// The bytes are as they were written, so if they make no sense it is not
// because of damage.
fn read<T: Decode>(name: &str, body: &[u8]) -> io::Result<T> {
    T::from_slice(body).map_err(|e| {
        let why = match e {
            DecodeError::InvalidTag { .. } => "a newer version wrote this: ",
            _ => "",
        };
        invalid(format!("decode {name}: {why}{e}"))
    })
}

fn next(input: &mut &[u8], name: &str) -> io::Result<Option<(u64, Vec<u8>)>> {
    parse(input).map_err(|e| context("decode", name, e))
}

#[cfg(any(test, feature = "testing"))]
pub(crate) fn appended(mut bytes: &[u8]) -> Vec<Entry> {
    let (_, body) = parse(&mut bytes)
        .expect("the writer encoded this frame")
        .expect("the frame is complete");
    assert!(bytes.is_empty());
    Vec::<Entry>::from_slice(&body).expect("the writer encoded these entries")
}

/// Refuses what a build with another format wrote.
pub(crate) fn check_format(bytes: &[u8]) -> io::Result<()> {
    check_number(bytes, &MAGIC, 2)
}

/// Refuses what begins like `magic`, but has another number in its last
/// `digits`.
pub(crate) fn check_number(bytes: &[u8], magic: &[u8; 8], digits: usize) -> io::Result<()> {
    let (name, number) = magic.split_at(magic.len() - digits);
    match bytes.first_chunk::<8>() {
        Some(other)
            if other.starts_with(name)
                && other[name.len()..].iter().all(u8::is_ascii_digit)
                && other[name.len()..] != *number =>
        {
            Err(invalid(format!(
                "another build wrote this in format {}, and this one only reads {}",
                String::from_utf8_lossy(other),
                String::from_utf8_lossy(magic)
            )))
        }
        _ => Ok(()),
    }
}

fn parse(input: &mut &[u8]) -> io::Result<Option<(u64, Vec<u8>)>> {
    let data = *input;
    check_format(data)?;
    if data.len() < HEADER {
        return Ok(None);
    }
    if data[..8] != MAGIC || crc32c(&data[..24]).to_le_bytes() != data[24..HEADER] {
        return Err(invalid("metadata header CRC or magic mismatch"));
    }
    let seq = u64::from_le_bytes(data[8..16].try_into().expect("eight-byte sequence"));
    let len = u64::from_le_bytes(data[16..24].try_into().expect("eight-byte length"));
    let end = usize::try_from(len)
        .ok()
        .and_then(|n| n.checked_add(HEADER + 4))
        .ok_or_else(|| invalid("metadata length overflow"))?;
    if data.len() < end {
        return Ok(None);
    }
    if crc32c(&data[..end - 4]).to_le_bytes() != data[end - 4..end] {
        return Err(invalid("metadata CRC mismatch"));
    }
    *input = &data[end..];
    Ok(Some((seq, data[HEADER..end - 4].to_vec())))
}

pub(crate) struct Journal {
    pub state: State,
    seq: u64,
    bytes: usize,
    limit: usize,
    pub poisoned: bool,
}

/// What the journal says, as a start finds it.
pub(crate) struct Scan {
    pub state: State,
    /// Bytes of an entry that did not get to its end.
    pub cut: usize,
    seq: u64,
    // The frames that are whole.
    kept: Vec<u8>,
    // What is given up for certain, also after a power cut.
    safe: BTreeSet<u64>,
}

/// Reads the checkpoint and what was written after it.
pub(crate) fn scan(d: &dyn Reads) -> io::Result<Scan> {
    let (mut seq, mut state) = match d.read_meta(SNAP) {
        Err(e) if e.kind() == ErrorKind::NotFound => (0, State::default()),
        Err(e) => return Err(e),
        Ok(buf) => {
            let mut slice = buf.as_slice();
            let (s, b) =
                next(&mut slice, SNAP)?.ok_or_else(|| invalid("incomplete meta.checkpoint"))?;
            if !slice.is_empty() {
                return Err(invalid("trailing meta.checkpoint bytes"));
            }
            (s, read(SNAP, &b)?)
        }
    };
    let data = d.read_meta(LOG)?;
    let mut rest = data.as_slice();
    let (mut last, base) =
        next(&mut rest, LOG)?.ok_or_else(|| invalid("missing meta.journal base"))?;
    if !base.is_empty() || last > seq {
        return Err(invalid("meta.journal needs matching meta.checkpoint"));
    }
    // A frame is only written once the one before it is safe. The last
    // one can be in the cache and nowhere else.
    let mut safe = state.dropped.clone();
    while let Some((s, b)) = next(&mut rest, LOG)? {
        if Some(s) != last.checked_add(1) {
            return Err(invalid("meta.journal sequence gap"));
        }
        last = s;
        if s <= seq {
            continue;
        }
        let batch: Vec<Entry> = read(LOG, &b)?;
        safe.clone_from(&state.dropped);
        for entry in batch {
            state.apply(entry)?;
        }
        seq = s;
    }
    if last != seq {
        return Err(invalid("meta.journal ends before checkpoint"));
    }
    state.mark_interrupted();
    let cut = rest.len();
    let mut kept = data;
    kept.truncate(kept.len() - cut);
    Ok(Scan {
        state,
        cut,
        seq,
        kept,
        safe,
    })
}

impl Journal {
    // Provisioning may repeat a torn first write. Even one byte of a
    // later entry is evidence that somebody started using this store.
    #[cfg(target_os = "linux")]
    pub fn initial_prefix(bytes: &[u8]) -> bool {
        frame(0, &[]).starts_with(bytes)
    }

    pub fn init(d: &Device) -> io::Result<()> {
        d.write_meta(LOG, &frame(0, &[]), false)?;
        d.sync_data(LOG)?;
        d.sync_dir(false)
    }

    /// Goes on with what [`scan`] found.
    pub fn recover(d: &Device, found: Scan, limit: usize) -> io::Result<Self> {
        let Scan {
            state,
            seq,
            kept,
            safe,
            ..
        } = found;
        // Even a complete final frame could be in cache after a failed
        // sync. Persist the verified prefix on a fresh inode before use.
        if let Err(e) = finish(replace(d, LOG, &kept)) {
            if e.kind() != ErrorKind::StorageFull {
                return Err(e);
            }
            finish(make_room(d, safe));
            if let Err(e) = finish(replace(d, LOG, &kept)) {
                finish(make_room(d, BTreeSet::new()));
                return Err(e);
            }
        }
        Ok(Self {
            state,
            seq,
            bytes: kept.len(),
            limit,
            poisoned: false,
        })
    }

    pub async fn append(&mut self, d: &Device, batch: Vec<Entry>) -> io::Result<()> {
        // Every error after this point leaves the writer's history uncertain.
        self.poisoned = true;
        let seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| invalid("journal sequence exhausted"))?;
        let bytes = frame(seq, &batch.to_bytes());
        step().await;
        d.write_meta(LOG, &bytes, true)?;
        step().await;
        d.sync_data(LOG)?;
        for entry in batch {
            self.state.apply(entry)?;
        }
        self.seq = seq;
        self.bytes += bytes.len();
        if self.bytes >= self.limit {
            // The old log also replays against the new checkpoint. Only
            // retire it after the checkpoint name itself is durable.
            replace(d, SNAP, &frame(seq, &self.state.to_bytes())).await?;
            let base = frame(seq, &[]);
            replace(d, LOG, &base).await?;
            self.bytes = base.len();
        }
        self.poisoned = false;
        Ok(())
    }
}

// What was begun of a new file, and what is on its way out, can take the
// room that the journal needs. One that does not go is no reason to give up:
// the others may be enough.
async fn make_room(d: &Device, parts: BTreeSet<u64>) {
    for path in [LOG, SNAP] {
        step().await;
        if let Err(e) = d.remove(&tmp(path)) {
            eprintln!("remove {}: {e}", tmp(path));
        }
    }
    for part in parts {
        if let Err(e) = partition::remove(d, part).await {
            eprintln!("remove {}: {e}", partition::data_path(part));
        }
    }
}

fn tmp(path: &str) -> String {
    format!("{path}.tmp")
}

async fn replace(d: &Device, path: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = tmp(path);
    step().await;
    d.write_meta(&tmp, bytes, false)?;
    step().await;
    d.sync_data(&tmp)?;
    step().await;
    d.rename(&tmp, path)?;
    step().await;
    d.sync_dir(false)
}
