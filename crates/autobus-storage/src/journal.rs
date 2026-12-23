//! CRC-framed, sequenced metadata batches and the compacted replay base.

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{EpochKey, Incarnation, Member, Offset, Slot};
use autobus_core::registry::{FenceReceipt, RepairReceipt, TailReport};
use autobus_core::store::Marker;
use autobus_core::{codec_enum, codec_struct};
use crc32c::crc32c;

use crate::io::{Device, context, finish, invalid, step};

const LOG: &str = "meta.journal";
// A zero-filled append and a zeroed synced frame have the same bytes.
// Keep the acknowledged sequence in a separately installed file.
const HEAD: &str = "meta.head";
const SNAP: &str = "meta.checkpoint";
const MAGIC: [u8; 8] = *b"ABMETA01";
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
    pub clean: bool,
    pub high: Slot,
    pub estimate: u64,
    pub epochs: BTreeMap<EpochKey, Saved>,
    pub confirmed: BTreeMap<u64, u64>,
}
codec_struct!(State {
    boot,
    clean,
    high,
    estimate,
    epochs,
    confirmed
});

#[derive(Clone, Debug)]
pub(crate) enum Entry {
    Boot(Incarnation),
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
    Clean(Incarnation, Vec<(Member, Offset)>),
    Rescanned {
        tails: Vec<(Member, Offset, Offset)>,
        ends: Vec<(u64, u64)>,
    },
}
codec_enum!(Entry {
    0=>Boot(boot), 1=>Open(member,slot), 2=>Progress {tails,ends,estimate},
    3=>Quiesced(member,commit),4=>Fence(member,receipt),5=>Sealed(member,report),
    6=>Verified(receipt),7=>Clean(boot,commits),
    8=>Rescanned {tails,ends},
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

    fn mark_interrupted(&mut self) {
        for e in self.epochs.values_mut() {
            e.dirty |= matches!(e.status, Status::Open);
        }
    }

    fn apply(&mut self, entry: Entry) -> io::Result<()> {
        match entry {
            Entry::Boot(boot) => {
                self.mark_interrupted();
                self.boot = Some(boot);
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
            Entry::Rescanned { tails, ends } => {
                for (member, through, committed) in tails {
                    let e = self.epoch(member)?;
                    // Recovered bytes prove a historical sync, never that
                    // admission ended cleanly before the crash.
                    e.dirty = true;
                    e.tail = e.tail.max(through);
                    e.committed = e.committed.max(committed);
                }
                self.confirmed.extend(ends);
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
            Entry::Verified(receipt) => {
                let e = self
                    .epochs
                    .get_mut(&receipt.key)
                    .ok_or_else(|| invalid("meta.journal: orphan receipt"))?;
                if !e.receipts.contains(&receipt) {
                    e.receipts.push(receipt);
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

fn next(input: &mut &[u8], name: &str) -> io::Result<Option<(u64, Vec<u8>)>> {
    parse(input).map_err(|e| context("decode", name, e))
}

fn parse(input: &mut &[u8]) -> io::Result<Option<(u64, Vec<u8>)>> {
    let data = *input;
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

fn unwritten_tail(data: &[u8]) -> bool {
    let n = data.iter().rposition(|&b| b != 0).map_or(0, |at| at + 1);
    if n == data.len() || !MAGIC.starts_with(&data[..n.min(MAGIC.len())]) {
        return false;
    }
    if n < HEADER {
        return true;
    }
    // With a complete header, never skip nonzero bytes beyond the frame.
    let len = u64::from_le_bytes(data[16..24].try_into().expect("complete length"));
    crc32c(&data[..24]).to_le_bytes() == data[24..HEADER]
        && len.checked_add((HEADER + 4) as u64) == Some(data.len() as u64)
}

pub(crate) struct Journal {
    pub state: State,
    seq: u64,
    bytes: usize,
    limit: usize,
    pub poisoned: bool,
}

impl Journal {
    pub fn init(d: &Device) -> io::Result<()> {
        d.write_meta(LOG, &frame(0, &[]), false)?;
        d.sync_data(LOG)?;
        d.sync_dir(false)?;
        finish(replace(d, HEAD, &frame(0, &[])))
    }

    pub fn recover(d: &Device, limit: usize) -> io::Result<Self> {
        // Existing stores without a head must pass the original strict
        // checks before they gain a confirmed sequence.
        let confirmed = match d.read_meta(HEAD) {
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
            Ok(buf) => {
                let mut slice = buf.as_slice();
                let (s, body) =
                    next(&mut slice, HEAD)?.ok_or_else(|| invalid("incomplete meta.head"))?;
                if !slice.is_empty() || !body.is_empty() {
                    return Err(invalid("invalid meta.head"));
                }
                Some(s)
            }
        };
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
                (
                    s,
                    State::from_slice(&b).map_err(|e| invalid(format!("decode {SNAP}: {e}")))?,
                )
            }
        };
        let data = d.read_meta(LOG)?;
        let mut rest = data.as_slice();
        let (mut last, base) =
            next(&mut rest, LOG)?.ok_or_else(|| invalid("missing meta.journal base"))?;
        if !base.is_empty() || last > seq {
            return Err(invalid("meta.journal needs matching meta.checkpoint"));
        }
        loop {
            let (s, b) = match next(&mut rest, LOG) {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                // No later append can start before the previous head is
                // installed. A partial header or payload can end in zeros
                // when the file size survives ahead of buffered data.
                Err(_) if confirmed == Some(last) && unwritten_tail(rest) => break,
                Err(e) => return Err(e),
            };
            if Some(s) != last.checked_add(1) {
                return Err(invalid("meta.journal sequence gap"));
            }
            last = s;
            if s <= seq {
                continue;
            }
            let batch =
                Vec::<Entry>::from_slice(&b).map_err(|e| invalid(format!("decode {LOG}: {e}")))?;
            for entry in batch {
                state.apply(entry)?;
            }
            seq = s;
        }
        if last != seq {
            return Err(invalid("meta.journal ends before checkpoint"));
        }
        if confirmed.is_some_and(|s| s > last || last - s > 1) {
            return Err(invalid("meta.journal disagrees with meta.head"));
        }
        let bytes = data.len() - rest.len();
        if confirmed != Some(last) {
            // A complete unacknowledged frame could still be present
            // only in the page cache after a failed sync.
            finish(replace(d, LOG, &data[..bytes]))?;
            finish(replace(d, HEAD, &frame(last, &[])))?;
        } else if !rest.is_empty() {
            d.truncate(LOG, bytes as u64)?;
            d.sync_data(LOG)?;
        }
        state.mark_interrupted();
        Ok(Self {
            state,
            seq,
            bytes,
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
        replace(d, HEAD, &frame(seq, &[])).await?;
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

async fn replace(d: &Device, path: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = format!("{path}.tmp");
    step().await;
    d.write_meta(&tmp, bytes, false)?;
    step().await;
    d.sync_data(&tmp)?;
    step().await;
    d.rename(&tmp, path)?;
    step().await;
    d.sync_dir(false)
}
