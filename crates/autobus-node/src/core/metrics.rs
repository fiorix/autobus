//! What a node counts of its own work, for whoever runs it.

use std::collections::BTreeMap;

use autobus_core::ingress::{PublishAck, PublishError, ReadBatch, ReadError};
use autobus_core::metrics::{Histogram, Page};
use autobus_core::registry::RegistryClient;
use autobus_core::store::LocalStore;
use autobus_core::time::MonoTime;
use autobus_shard::sequencer::Token;

use super::{Alert, Clock, Core};

/// What can come of a publish at a sequencer. One that its edge finds invalid
/// does not get that far, except for its conditions.
const PUBLISHED: [&str; 11] = [
    "stored",
    "duplicate",
    "unsupported_condition",
    "generation_changed",
    "dedup_window_too_short",
    "shard_unavailable",
    "recovery_in_progress",
    "id_not_ready",
    "write_cap_reached",
    "capacity_exhausted",
    "unknown_outcome",
];

const READ: [&str; 6] = [
    "served",
    "invalid_request",
    "invalid_cursor",
    "history_unavailable",
    "unavailable",
    "too_large",
];

const ALERTS: [&str; 2] = ["digest_differs", "dials_few"];

/// How often each of a few things happened. All of them are on the page from
/// the start, so that the first time shows as a rise.
#[derive(Clone, Debug)]
struct Tally<const N: usize> {
    names: [&'static str; N],
    counts: [u64; N],
    other: u64,
}

impl<const N: usize> Tally<N> {
    fn new(names: [&'static str; N]) -> Self {
        Self {
            names,
            counts: [0; N],
            other: 0,
        }
    }

    fn count(&mut self, name: &str) {
        match self.names.iter().position(|known| *known == name) {
            Some(at) => self.counts[at] += 1,
            None => self.other += 1,
        }
    }

    fn values(&self) -> impl Iterator<Item = (&'static str, u64)> {
        let known = self.names.into_iter().zip(self.counts);
        known.chain([("other", self.other)])
    }
}

/// What the core counts as it happens.
#[derive(Clone, Debug)]
pub(super) struct Numbers {
    // When the sequencers of this process took the publishes that have no
    // outcome yet.
    taken: BTreeMap<Token, MonoTime>,
    commits: Histogram,
    publishes: Tally<11>,
    reads: Tally<6>,
    alerts: Tally<2>,
}

impl Default for Numbers {
    fn default() -> Self {
        Self {
            taken: BTreeMap::new(),
            commits: Histogram::default(),
            publishes: Tally::new(PUBLISHED),
            reads: Tally::new(READ),
            alerts: Tally::new(ALERTS),
        }
    }
}

impl Numbers {
    /// A sequencer here is handed the publish `token`.
    pub(super) fn takes(&mut self, token: Token, now: MonoTime) {
        self.taken.insert(token, now);
    }

    /// It has an outcome.
    pub(super) fn settles(
        &mut self,
        token: Token,
        result: &Result<PublishAck, PublishError>,
        now: MonoTime,
    ) {
        let taken = self.taken.remove(&token);
        self.publishes.count(match result {
            Ok(ack) if ack.duplicate => "duplicate",
            Ok(_) => "stored",
            Err(error) => error.reason(),
        });
        // A duplicate can be answered at once, and says nothing of the disks
        // and links that a record has to pass.
        if let (Some(taken), Ok(PublishAck { duplicate, .. })) = (taken, result)
            && !duplicate
        {
            self.commits.observe(now.saturating_since(taken));
        }
    }

    pub(super) fn read(&mut self, result: &Result<ReadBatch, ReadError>) {
        self.reads
            .count(result.as_ref().map_or_else(ReadError::reason, |_| "served"));
    }

    pub(super) fn alert(&mut self, alert: &Alert) {
        match alert {
            Alert::DigestDiffers { .. } => self.alerts.count("digest_differs"),
            Alert::DialsFew(Some(_)) => self.alerts.count("dials_few"),
            // That it is over is no alert.
            Alert::DialsFew(None) => {}
        }
    }
}

impl<S: LocalStore, R: RegistryClient, C: Clock> Core<S, R, C> {
    /// The numbers of the node, its store and its registry.
    pub fn metrics(&mut self) -> Page {
        self.tick();
        let mut page = Page::default();
        page.gauge(
            "autobus_node_ready",
            "Whether the node admits clients.",
            u64::from(self.is_ready()),
        );
        if let Some(from) = self.fresh_from {
            page.age(
                "autobus_node_majority_age_seconds",
                "Time since the last proof of contact with a majority of the voters.",
                self.now.saturating_since(from),
            );
        }
        page.gauge(
            "autobus_node_store_full",
            "Whether the store takes no more records for lack of room.",
            u64::from(self.full),
        );
        page.counters(
            "autobus_node_alerts_total",
            "Alerts that were raised.",
            "kind",
            self.numbers.alerts.values(),
        );
        page.gauge(
            "autobus_node_forwarded_publishes",
            "Publishes that wait for a sequencer of another node.",
            self.forwards.len() as u64,
        );
        page.gauge(
            "autobus_node_reads",
            "Reads that have not ended, also those that wait for records.",
            (self.reads.len() + self.asking.len() + self.doubted.len()) as u64,
        );
        page.counters(
            "autobus_node_reads_total",
            "Reads that ended.",
            "result",
            self.numbers.reads.values(),
        );

        let process = self.process.as_ref();
        page.gauge(
            "autobus_shard_sequencers",
            "Epochs whose sequencer runs here.",
            process.map_or(0, |process| process.sequencers.len()) as u64,
        );
        page.gauge(
            "autobus_shard_pending_publishes",
            "Publishes that a sequencer here has taken and not answered.",
            self.numbers.taken.len() as u64,
        );
        page.counters(
            "autobus_shard_publishes_total",
            "Publishes that a sequencer here has answered.",
            "result",
            self.numbers.publishes.values(),
        );
        page.histogram(
            "autobus_shard_commit_seconds",
            "Time from when a sequencer here took a record until all replicas had it.",
            &self.numbers.commits,
        );

        self.store.metrics(&mut page);
        self.registry.metrics(&mut page);
        page
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::GenerationId;
    use autobus_core::ingress::InvalidPublish;

    use super::*;

    // One that is not in the list would hide among the others.
    #[test]
    fn every_reason_for_a_refusal_has_its_own_line() {
        let mut numbers = Numbers::default();
        let publishes = [
            PublishError::Invalid(InvalidPublish::UnsupportedCondition),
            PublishError::GenerationChanged {
                active: GenerationId([1; 16]),
            },
            PublishError::DedupWindowTooShort { effective_ms: 1 },
            PublishError::ShardUnavailable,
            PublishError::RecoveryInProgress,
            PublishError::IdNotReady,
            PublishError::WriteCapReached,
            PublishError::CapacityExhausted,
            PublishError::UnknownOutcome,
        ];
        for error in publishes {
            numbers.settles(1, &Err(error), MonoTime::ZERO);
        }
        let reads = [
            ReadError::InvalidRequest,
            ReadError::InvalidCursor,
            ReadError::HistoryUnavailable,
            ReadError::Unavailable,
            ReadError::TooLarge { required: 1 },
        ];
        for error in reads {
            numbers.read(&Err(error));
        }
        assert_eq!(numbers.publishes.counts, [0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
        assert_eq!(numbers.reads.counts, [0, 1, 1, 1, 1, 1]);
        assert_eq!((numbers.publishes.other, numbers.reads.other), (0, 0));
        assert_eq!(numbers.commits.count(), 0);
    }
}
