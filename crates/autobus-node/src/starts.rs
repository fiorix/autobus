//! The starts of a node that its store may not know of.
//!
//! The registry has the last boot of each node, and a store has the last one
//! that it began. If they differ, another process has run as this node since:
//! the store is a copy, or was set back, and lacks what that process
//! acknowledged. Only a node that was cut off between the two is no copy. So
//! each start leaves its nonce here right before it asks for its boot, and
//! they all go once the store has begun one, before the node takes part. If
//! they stayed, a store that was set back would pass for one that was cut off.
//!
//! This file outlives a backup that is unpacked over the directory. So beside
//! each nonce is the last boot that the store knew of, and the start excuses
//! only a store that still knows of that one as the last.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use autobus_core::id::{Incarnation, Slot};

use crate::core::{Errand, Start};
use crate::daemon::{Error, failed, hex, replace, sync_dir, unhex};
use crate::format::another;

const FILE: &str = "starts";
const STAGED: &str = "starts.tmp";

// What the file begins with, and the format behind that.
const HEAD: &str = "autobus-starts ";
const FORMAT: u32 = 1;

// More starts in a row that got no further are not all on record. Each of them
// had reached a majority of the voters, and none was refused its boot.
pub(crate) const KEPT: usize = 256;

// What stands for the last boot of a store that has begun none.
const NONE: &str = "none";

/// What earlier starts of the node in `meta` left, oldest first.
pub(crate) fn read(meta: &Path) -> Result<Vec<Start>, Error> {
    let path = meta.join(FILE);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(failed("read", &path, error)),
    };
    let mut lines = text.lines();
    let format = lines.next().and_then(|head| head.strip_prefix(HEAD));
    let format = format.and_then(|format| format.parse().ok());
    if let Some(other) = format.filter(|format| *format != FORMAT) {
        return Err(failed("read", &path, another(other, FORMAT)));
    }
    let known = lines.map(parse).collect::<Option<_>>();
    known.filter(|_| format.is_some()).ok_or_else(|| {
        let why = "it has no head, or a line that is no start. This file lists the starts of the \
                   node that were cut off before its store knew of them, and no record is lost if \
                   it is deleted. \
                   The node then goes on, unless its last start was one of those: the cluster \
                   takes it for a copy of itself in that case, and a new node has to join in its \
                   place";
        failed("read", &path, why)
    })
}

/// Whether `nonce` is that of an earlier start of the node in `meta` with this
/// very store, whose last boot is `last`.
pub(crate) fn has(meta: &Path, last: Option<Incarnation>, nonce: [u8; 16]) -> Result<bool, Error> {
    let after = last.map(|boot| boot.boot_slot);
    Ok(read(meta)?.contains(&Start { after, nonce }))
}

/// Adds `start`, the one under way.
pub(crate) fn note(meta: &Path, start: Start) -> Result<(), Error> {
    let mut known = read(meta)?;
    add(&mut known, start);
    write(meta, &known)
}

/// Adds `start` to those that are `known`. Those of another store stay: it can
/// be put back.
pub(crate) fn add(known: &mut Vec<Start>, start: Start) {
    known.drain(..(known.len() + 1).saturating_sub(KEPT));
    known.push(start);
}

/// Takes `start` out again. Its boot was refused.
fn take_back(meta: &Path, start: Start) -> Result<(), Error> {
    let mut known = read(meta)?;
    known.retain(|other| *other != start);
    if known.is_empty() {
        return forget(meta);
    }
    write(meta, &known)
}

fn write(meta: &Path, known: &[Start]) -> Result<(), Error> {
    let mut text = format!("{HEAD}{FORMAT}\n");
    text.extend(known.iter().map(line));
    replace(&meta.join(STAGED), &meta.join(FILE), text.as_bytes())
}

fn line(start: &Start) -> String {
    let after = start.after.map(|slot| slot.0.to_string());
    let after = after.as_deref().unwrap_or(NONE);
    format!("{after} {}\n", hex(&start.nonce))
}

fn parse(line: &str) -> Option<Start> {
    let (after, nonce) = line.split_once(' ')?;
    let after = match after {
        NONE => None,
        slot => Some(Slot(slot.parse().ok()?)),
    };
    let nonce = unhex(nonce)?;
    Some(Start { after, nonce })
}

/// Forgets all starts of the node in `meta`: its store has begun a boot.
pub(crate) fn forget(meta: &Path) -> Result<(), Error> {
    let path = meta.join(FILE);
    match fs::remove_file(&path) {
        Ok(()) => sync_dir(meta),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(failed("remove", &path, error)),
    }
}

/// The record of a node that runs. It is written for as long as the node has
/// the locks of its directories, and by one errand at a time.
pub(crate) struct Record {
    meta: PathBuf,
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    is_closed: bool,
    failed: Option<Error>,
}

impl Record {
    pub fn new(meta: &Path) -> Self {
        Self {
            meta: meta.to_owned(),
            kept: Mutex::default(),
        }
    }

    /// Carries out `errand` and tells whether that is done. Blocks on the disk.
    pub fn carry_out(&self, errand: Errand) -> bool {
        let mut kept = self.kept();
        if kept.is_closed {
            return false;
        }
        let done = match errand {
            Errand::Note(start) => note(&self.meta, start),
            // The node ends anyway, and why it does matters more. One that
            // stays only takes up room.
            Errand::TakeBack(start) => {
                let _ = take_back(&self.meta, start);
                Ok(())
            }
            Errand::Forget => forget(&self.meta),
        };
        let is_done = done.is_ok();
        kept.failed = done.err();
        is_done
    }

    /// Waits for the errand under way and has none carried out from now on.
    /// Once the locks are gone, the files can be those of the next process.
    pub fn close(&self) {
        self.kept().is_closed = true;
    }

    /// Why the last errand could not be carried out.
    pub fn failure(&self) -> Option<Error> {
        self.kept().failed.take()
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::thread;
    use std::time::Duration;

    use autobus_core::id::{GenerationId, NodeId};
    use rustix::fs::{CWD, Mode, mkfifoat};

    use super::*;
    use crate::scratch::Scratch;

    #[test]
    fn a_start_is_known_until_the_store_has_begun_a_boot() {
        let dir = std::env::temp_dir().join(format!("autobus-starts-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).expect("a directory");
        let start = |after: Option<u64>, nonce: u8| Start {
            after: after.map(Slot),
            nonce: [nonce; 16],
        };
        let read = || read(&dir).expect("readable");
        let add = |nonce: u8| note(&dir, start(Some(9), nonce)).expect("written");
        assert!(read().is_empty());
        note(&dir, start(None, 1)).expect("written");
        add(2);
        assert_eq!(read(), [start(None, 1), start(Some(9), 2)]);
        // Each is one of the store that it began with, and of no other.
        let has = |last: Option<u64>, nonce: u8| {
            let last = last.map(|slot| Incarnation {
                generation: GenerationId([9; 16]),
                node: NodeId(1),
                boot_slot: Slot(slot),
            });
            super::has(&dir, last, [nonce; 16]).expect("readable")
        };
        assert!(has(None, 1) && has(Some(9), 2));
        assert!(!has(Some(9), 1) && !has(None, 2) && !has(Some(8), 2) && !has(Some(9), 3));
        // One that was cut off while it wrote left the others as they were.
        fs::write(dir.join(STAGED), "half").expect("a file");
        add(3);
        let three = [start(None, 1), start(Some(9), 2), start(Some(9), 3)];
        assert_eq!(read(), three);
        forget(&dir).expect("removed");
        forget(&dir).expect("nothing to remove");
        assert!(read().is_empty());

        for nonce in 0..=u8::MAX {
            add(nonce);
        }
        add(7);
        let known = read();
        assert_eq!(known.len(), KEPT);
        assert_eq!(known[0], start(Some(9), 1));
        let last = [start(Some(9), u8::MAX), start(Some(9), 7)];
        assert_eq!(known[KEPT - 2..], last);

        let nonce = hex(&[7; 16]);
        let head = format!("{HEAD}{FORMAT}");
        for bad in [
            String::new(),
            format!("{head}\n9 0102"),
            format!("{head}\n{nonce}"),
            format!("{head}\nx {nonce}"),
            format!("{head}\n {nonce}"),
            format!("9 {nonce}"),
            format!("{HEAD}\n9 {nonce}"),
        ] {
            fs::write(dir.join(FILE), &bad).expect("a file");
            let error = super::read(&dir).expect_err("refused").to_string();
            assert!(error.contains("no start"), "{bad}: {error}");
            // Whoever reads that has to find the file and know what to do.
            let path = dir.join(FILE).display().to_string();
            assert!(error.contains(&path), "{error}");
            assert!(error.contains("if it is deleted"), "{error}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    // The files of version 1 are read by every later one. A change here needs
    // another format.
    #[test]
    fn the_file_is_what_version_1_wrote_and_another_format_is_named() {
        let place = Scratch::empty("starts-format");
        let start = |after: Option<u64>, nonce| Start {
            after: after.map(Slot),
            nonce: [nonce; 16],
        };
        let starts = [start(None, 1), start(Some(9), 0xab)];
        for start in starts {
            note(&place.0, start).expect("written");
        }
        let file = place.0.join(FILE);
        assert_eq!(
            fs::read_to_string(&file).expect("a file"),
            "autobus-starts 1\n\
             none 01010101010101010101010101010101\n\
             9 abababababababababababababababab\n"
        );
        fs::write(&file, "autobus-starts 2\n[more than this]\n").expect("a file");
        let error = read(&place.0).expect_err("refused").to_string();
        assert!(error.ends_with(&another(2, 1)), "{error}");
        assert!(!error.contains("deleted"), "{error}");
    }

    #[test]
    fn a_start_that_was_refused_leaves_the_others_and_no_trace() {
        let place = Scratch::empty("starts-refused");
        let record = Record::new(&place.0);
        let start = |nonce| Start {
            after: Some(Slot(9)),
            nonce: [nonce; 16],
        };
        assert!(record.carry_out(Errand::Note(start(0))));
        for refused in 1..=3 {
            assert!(record.carry_out(Errand::Note(start(refused))));
            assert!(record.carry_out(Errand::TakeBack(start(refused))));
            assert_eq!(read(&place.0).expect("readable"), [start(0)]);
        }
        // The last one takes the file with it.
        assert!(record.carry_out(Errand::TakeBack(start(0))));
        assert!(!place.0.join(FILE).exists());
        assert!(record.failure().is_none());
    }

    #[test]
    fn what_is_being_written_is_waited_for_and_nothing_comes_after_it() {
        let place = Scratch::empty("starts-closed");
        let start = |nonce| Start {
            after: None,
            nonce: [nonce; 16],
        };
        // A disk that does not answer: what is there cannot be read before
        // somebody writes it.
        let file = place.0.join(FILE);
        // The program of that name would not do. A process that is being
        // started has the locks of the others in here for a moment.
        mkfifoat(CWD, &file, Mode::RUSR | Mode::WUSR).expect("a pipe");
        let record = Record::new(&place.0);
        thread::scope(|scope| {
            let writing = scope.spawn(|| record.carry_out(Errand::Note(start(1))));
            while record.kept.try_lock().is_ok() {
                assert!(!writing.is_finished());
                thread::yield_now();
            }
            let closing = scope.spawn(|| record.close());
            thread::sleep(Duration::from_millis(50));
            let is_early = closing.is_finished() || writing.is_finished();
            let nothing = format!("{HEAD}{FORMAT}\n");
            fs::write(&file, nothing).expect("somebody reads it");
            assert!(writing.join().expect("no panic"));
            assert!(!is_early);
        });
        assert!(!record.carry_out(Errand::Note(start(2))));
        assert_eq!(read(&place.0).expect("readable"), [start(1)]);
    }
}
