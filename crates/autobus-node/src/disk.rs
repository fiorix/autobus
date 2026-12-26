//! Notices a disk that no longer answers.

use std::time::Duration;

use autobus_core::disk::DiskWork;
use autobus_core::time::MonoTime;

/// How long a disk may leave its calls open without answering one.
pub(crate) const SILENT: Duration = Duration::from_secs(60);

/// The most that counts between two looks. A process that was held up for
/// long, or its whole machine, says nothing of the disk in that time: what
/// the disk answered meanwhile is only counted once the process runs.
const BETWEEN_LOOKS: Duration = Duration::from_secs(1);

/// Watches the count of one disk.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    finished: u64,
    owes: bool,
    looked: Option<MonoTime>,
    // For how long calls have been open and none has returned.
    silent: Duration,
}

impl Watch {
    /// When to look again while the disk owes an answer. Time that passes
    /// without a look counts for little.
    pub fn next_look(&self) -> Option<MonoTime> {
        self.looked
            .filter(|_| self.owes)
            .map(|at| at + BETWEEN_LOOKS)
    }

    /// For how long calls have been open and none has returned, as of the last
    /// look.
    pub fn silent(&self) -> Duration {
        self.silent
    }

    /// Takes the count at `now`, and says whether the disk has stopped
    /// answering.
    pub fn stuck(&mut self, now: MonoTime, work: DiskWork) -> bool {
        let since = self.looked.replace(now).map(|at| now.saturating_since(at));
        if !work.owes() || work.finished != self.finished {
            self.silent = Duration::ZERO;
        } else {
            self.silent += since.unwrap_or_default().min(BETWEEN_LOOKS);
        }
        self.finished = work.finished;
        self.owes = work.owes();
        self.silent >= SILENT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The second at which the disk counts as stuck, when it is looked at
    // every `step` ms for ten minutes and `work` says what it has done.
    fn stuck_at(step: u64, work: impl Fn(u64) -> (u64, u64)) -> Option<u64> {
        let mut watch = Watch::default();
        (0..600_000).step_by(step as usize).find_map(|ms| {
            let (started, finished) = work(ms);
            let work = DiskWork { started, finished };
            let stuck = watch.stuck(MonoTime::from_millis(ms), work);
            stuck.then_some(ms / 1_000)
        })
    }

    #[test]
    fn a_disk_that_answers_nothing_for_a_minute_is_stuck() {
        assert_eq!(stuck_at(50, |_| (1, 0)), Some(60));
        // Its last answer came after ten seconds.
        assert_eq!(
            stuck_at(50, |ms| (5, 3 + u64::from(ms >= 10_000))),
            Some(70)
        );
        // Calls that are added are no answer.
        assert_eq!(stuck_at(50, |ms| (1 + ms / 100, 0)), Some(60));
    }

    #[test]
    fn a_disk_that_is_slow_or_has_nothing_to_do_is_not_stuck() {
        assert_eq!(stuck_at(50, |_| (7, 7)), None);
        // One answer every 59 seconds, with calls open all the time.
        assert_eq!(stuck_at(50, |ms| (100, ms / 59_000)), None);
    }

    #[test]
    fn time_in_which_nobody_could_look_does_not_count() {
        let mut watch = Watch::default();
        let open = DiskWork {
            started: 1,
            finished: 0,
        };
        assert!(!watch.stuck(MonoTime::from_millis(0), open));
        // The machine stood still for an hour.
        assert!(!watch.stuck(MonoTime::from_millis(3_600_000), open));
        let later = |s: u64| MonoTime::from_millis(3_600_000 + s * 1_000);
        assert!((1..59).all(|s| !watch.stuck(later(s), open)));
        assert_eq!(watch.next_look(), Some(later(59)));
        assert!(watch.stuck(later(59), open));
        // With no call open there is nothing to look for.
        let returned = DiskWork {
            started: 1,
            finished: 1,
        };
        assert!(!watch.stuck(later(60), returned));
        assert_eq!(watch.next_look(), None);
    }
}
