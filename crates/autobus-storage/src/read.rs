//! A bounded scan of one contiguous interval, shared by hot and cold reads.

use std::sync::Arc;

use autobus_core::id::EpochKey;
use autobus_core::range::OffsetRange;
use autobus_core::record::Record;
use autobus_core::store::{IdHit, ReadItems, ReadOp, ReadPage, Select, StoreError};

use crate::block::{self, Keyed};
use crate::io::{Device, step};
use crate::partition::{Block, data_path};

pub(crate) enum Purpose {
    Page(ReadOp),
    Compare(Vec<Record>),
    Verify,
}

pub(crate) struct Scan {
    pub key: EpochKey,
    pub range: OffsetRange,
    pub blocks: Vec<Arc<Block>>,
    pub hot: Vec<Keyed>,
    pub purpose: Purpose,
}

pub(crate) type Result = std::result::Result<Option<ReadPage>, StoreError>;

struct Collector {
    next: u64,
    used: u64,
    page: Option<ReadPage>,
}

impl Collector {
    fn new(scan: &Scan) -> Self {
        let page = match &scan.purpose {
            Purpose::Page(op) => Some(empty(op)),
            _ => None,
        };
        Self {
            next: scan.range.first().get(),
            used: 0,
            page,
        }
    }

    fn push(&mut self, scan: &Scan, record: &Record) -> std::result::Result<bool, StoreError> {
        let off = record.position().offset();
        if off.get() < self.next {
            return Ok(false);
        }
        if off.get() != self.next {
            return Err(StoreError::Unavailable(scan.range));
        }
        match &scan.purpose {
            Purpose::Compare(expected) => {
                let index = (off.get() - scan.range.first().get()) as usize;
                if expected.get(index) != Some(record) {
                    return Err(StoreError::Conflict);
                }
            }
            Purpose::Verify => {}
            Purpose::Page(op) => {
                let page = self.page.as_mut().expect("page collector");
                let selected = op.start_ms.is_none_or(|ms| record.timestamp_ms() >= ms)
                    && match &op.select {
                        Select::Queue(q) => q == record.queue(),
                        Select::Ids => record.msg_id().is_some(),
                    };
                if selected {
                    let (size, count) = match &page.items {
                        ReadItems::Records(v) => (record.encoded_len(), v.len()),
                        ReadItems::Ids(v) => (hit(record).encoded_len(), v.len()),
                    };
                    if size as u64 > op.max_bytes - self.used {
                        if count == 0 {
                            return Err(StoreError::TooLarge {
                                required: size as u64,
                            });
                        }
                        return Ok(true);
                    }
                    self.used += size as u64;
                    match &mut page.items {
                        ReadItems::Records(v) => v.push(record.clone()),
                        ReadItems::Ids(v) => v.push(hit(record)),
                    }
                    if count + 1 == op.max_items as usize {
                        page.scanned_through = off;
                        return Ok(true);
                    }
                }
                page.scanned_through = off;
            }
        }
        self.next += 1;
        Ok(off == scan.range.last())
    }
}

fn hit(r: &Record) -> IdHit {
    IdHit {
        offset: r.position().offset(),
        queue: r.queue().clone(),
        msg_id: r.msg_id().expect("ID selected").clone(),
    }
}

pub(crate) fn empty(op: &ReadOp) -> ReadPage {
    ReadPage {
        items: match op.select {
            Select::Queue(_) => ReadItems::Records(Vec::new()),
            Select::Ids => ReadItems::Ids(Vec::new()),
        },
        scanned_through: op.after,
    }
}

impl Scan {
    pub async fn run(self, d: &Device) -> Result {
        let mut out = Collector::new(&self);
        for entry in &self.blocks {
            let addr = entry.addr;
            let range = entry.ranges[&self.key];
            let path = data_path(addr.part);
            step().await;
            let bytes = d.read(&path, addr.offset, addr.len as usize).map_err(|e| {
                eprintln!("{e}");
                StoreError::Io
            })?;
            let decoded = block::decode(&bytes, addr).map_err(|e| {
                eprintln!("decode {path} at {}: {e}", addr.offset);
                StoreError::Corrupt(range)
            })?;
            if let Some((_, off)) = decoded
                .bad
                .iter()
                .find(|(k, o)| *k == self.key && self.range.contains(*o))
            {
                return Err(StoreError::Corrupt(
                    OffsetRange::new(*off, *off).expect("record offset"),
                ));
            }
            for (k, r) in &decoded.records {
                if *k == self.key && out.push(&self, r)? {
                    return Ok(out.page);
                }
            }
        }
        for (_, r) in &self.hot {
            if out.push(&self, r)? {
                return Ok(out.page);
            }
        }
        Err(StoreError::Unavailable(self.range))
    }
}
