//! When to propose the next tick.

use std::time::Duration;

use autobus_core::registry::{Command, RegistryView};
use autobus_core::time::MonoTime;

/// Measures the time that the next tick can carry.
///
/// The interval starts when the previous tick applied locally, so registry
/// time leaves out the time a tick takes to be decided and can never run
/// ahead of this clock. The host calls [`observe`](Self::observe) after
/// every applied slot, wakes up at [`deadline`](Self::deadline) and submits
/// what [`poll`](Self::poll) returns.
///
/// `leads` says whether this node is the preferred proposer. Any other
/// voter waits twice as long, and so does a repeat for the same base. No
/// answer has to be reported back: apply accepts one tick per base, so a
/// repeat does no harm, and a lost one cannot stop the clock.
#[derive(Clone, Debug)]
pub struct TickTimer {
    base_seq: u64,
    applied_at: MonoTime,
    interval: Duration,
    /// When the current base was last proposed from.
    proposed_at: Option<MonoTime>,
}

impl TickTimer {
    /// Starts from the state that the node has caught up to at `now`. The
    /// time since the base tick applied elsewhere is unknown and not
    /// counted.
    pub fn new(now: MonoTime, view: &RegistryView) -> Self {
        Self {
            base_seq: view.tick_seq,
            applied_at: now,
            interval: interval(view),
            proposed_at: None,
        }
    }

    /// Notes that `view` applied at `now`. Calling late only makes registry
    /// time slower.
    pub fn observe(&mut self, now: MonoTime, view: &RegistryView) {
        if view.tick_seq == self.base_seq {
            self.interval = interval(view);
        } else {
            *self = Self::new(now, view);
        }
    }

    /// The time from which [`poll`](Self::poll) returns a tick.
    pub fn deadline(&self, leads: bool) -> MonoTime {
        match self.proposed_at {
            Some(at) => at + 2 * self.interval,
            None if leads => self.applied_at + self.interval,
            None => self.applied_at + 2 * self.interval,
        }
    }

    /// The tick to submit, once it is due.
    pub fn poll(&mut self, now: MonoTime, leads: bool) -> Option<Command> {
        if now < self.deadline(leads) {
            return None;
        }
        self.proposed_at = Some(now);
        let elapsed = now.saturating_since(self.applied_at);
        Some(Command::Tick {
            base_seq: self.base_seq,
            delta_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        })
    }
}

fn interval(view: &RegistryView) -> Duration {
    Duration::from_millis(view.cluster.settings.tick_interval_ms)
}
