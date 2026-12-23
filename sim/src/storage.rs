use std::collections::BTreeMap;

use crate::model::Record;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Marker {
    Empty,
    Open,
    Quiesced(usize),
    Sealed,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Report {
    pub clean: bool,
    pub tail: usize,
}

#[derive(Debug)]
pub(crate) struct Store {
    // The tail beyond synced is volatile. Repair can start in the middle
    // of an epoch, so its synced ranges have a separate index.
    original: Vec<Record>,
    synced: usize,
    repairs: BTreeMap<usize, Record>,
    marker: Marker,
    opened_at: u64,
    pub opens: usize,
    pub highest_stored: usize,
    pub commit: usize,
    pub retired: bool,
    pub dirty: bool,
    pub fence: bool,
    pub report: Option<Report>,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            original: Vec::new(),
            synced: 0,
            repairs: BTreeMap::new(),
            marker: Marker::Empty,
            opened_at: 0,
            opens: 0,
            highest_stored: 0,
            commit: 0,
            retired: false,
            dirty: false,
            fence: false,
            report: None,
        }
    }
}

impl Store {
    pub fn append(&mut self, record: Record, now: u64, committed: usize) -> bool {
        if self.retired || self.fence || self.dirty {
            return false;
        }
        if self.marker != Marker::Open {
            self.marker = Marker::Open;
            self.opens += 1;
        }
        self.opened_at = now;
        self.original.push(record);
        self.highest_stored = self.original.len();
        self.commit = self.commit.max(committed.min(self.highest_stored));
        true
    }

    pub fn flush(&mut self, io_error: bool) -> bool {
        if io_error {
            self.dirty = true;
            return true;
        }
        self.synced = self.original.len();
        true
    }

    pub fn sync(&mut self) -> usize {
        self.synced = self.original.len();
        self.synced
    }

    pub fn synced(&self) -> usize {
        self.synced
    }

    pub fn quiesce(&mut self, now: u64) -> bool {
        if self.fence
            || self.dirty
            || self.marker != Marker::Open
            || self.original.len() != self.synced
            || now - self.opened_at < 30_000
        {
            return false;
        }
        self.marker = Marker::Quiesced(self.synced);
        true
    }

    pub fn crash(&mut self) {
        self.retired = true;
        self.original.truncate(self.synced);
        self.commit = self.commit.min(self.synced);
        self.dirty |= match self.marker {
            Marker::Open => true,
            Marker::Quiesced(tail) => self.synced != tail,
            _ => false,
        };
    }

    pub fn seal(&mut self, io_error: bool) -> Option<Report> {
        if !self.fence {
            return None;
        }
        if let Some(report) = self.report {
            return Some(report);
        }
        self.dirty |= io_error;
        if !io_error && !self.dirty {
            self.sync();
            self.marker = Marker::Sealed;
        }
        let report = Report {
            clean: !self.dirty,
            tail: self.synced,
        };
        self.report = Some(report);
        Some(report)
    }

    pub fn read(&self, offset: usize) -> Option<Record> {
        self.original
            .get(offset - 1)
            .copied()
            .or_else(|| self.repairs.get(&offset).copied())
    }

    pub fn durable(&self, offset: usize) -> Option<Record> {
        if offset <= self.synced {
            self.original.get(offset - 1).copied()
        } else {
            self.repairs.get(&offset).copied()
        }
    }

    pub fn repair(&mut self, offset: usize, record: Record) {
        self.repairs.insert(offset, record);
    }
}
