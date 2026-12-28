//! What a node counts of its own work, for whoever runs it.

use std::collections::BTreeMap;

use autobus_core::id::{EpochKey, ShardId};
use autobus_core::ingress::{PublishAck, PublishError, ReadBatch, ReadError};
use autobus_core::metrics::{Histogram, Page};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{Command, RegistryClient};
use autobus_core::store::LocalStore;
use autobus_core::time::MonoTime;
use autobus_shard::sequencer::Token;

use super::{Alert, Clock, Core, Status};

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

/// Why a publish is refused before a sequencer has it.
const REFUSED: [&str; 5] = [
    // The node is starting or stopping.
    "not_running",
    // It cannot show that it is in contact with most of the voters.
    "no_contact",
    // Nobody is known to sequence the shard, or whoever sent it here is wrong
    // about this node.
    "no_sequencer",
    // Another node took too long to hand it over.
    "late",
    // Too many are on their way between two nodes.
    "full",
];

/// What can come of a publish that is for the sequencer of another node.
const FORWARDED: [&str; 9] = [
    "stored",
    "duplicate",
    // What that node said, for whatever reason.
    "refused",
    "unknown_outcome",
    // The node was silent for too long.
    "no_answer",
    "link_lost",
    // There was no link, or it did not take it.
    "not_sent",
    // Its time was up before it could leave.
    "late",
    // This node ended first.
    "given_up",
];

/// Why a sequencer asks for a new epoch. There is no room if the disk of a
/// replica is full, or if the offsets of the epoch ran out.
const RESEATS: [&str; 2] = ["replicas", "room"];

const READ: [&str; 7] = [
    "served",
    "invalid_request",
    "invalid_cursor",
    "history_unavailable",
    "unavailable",
    "too_large",
    "cancelled",
];

const ALERTS: [&str; 3] = ["digest_differs", "other_history", "dials_few"];

/// The calls that are watched, in the order in which the core has them.
const WATCHED: [&str; 6] = [
    "record_writes",
    "record_reads",
    "record_removals",
    "journal",
    "registry_log",
    // Small files that the node keeps beside the registry.
    "node_files",
];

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
    refused: Tally<5>,
    forwarded: Tally<9>,
    reseats: Tally<2>,
    // For which epoch of a shard a new one was last asked for.
    asked: BTreeMap<ShardId, EpochKey>,
    reads: Tally<7>,
    alerts: Tally<3>,
}

impl Default for Numbers {
    fn default() -> Self {
        Self {
            taken: BTreeMap::new(),
            commits: Histogram::default(),
            publishes: Tally::new(PUBLISHED),
            refused: Tally::new(REFUSED),
            forwarded: Tally::new(FORWARDED),
            reseats: Tally::new(RESEATS),
            asked: BTreeMap::new(),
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

    /// The sequencers are gone, and with them what they had taken.
    pub(super) fn lose(&mut self) {
        for _ in std::mem::take(&mut self.taken) {
            self.publishes.count(PublishError::UnknownOutcome.reason());
        }
    }

    /// A publish is refused before a sequencer has it.
    pub(super) fn refuse(&mut self, why: &str) {
        self.refused.count(why);
    }

    /// A publish for the sequencer of another node has an outcome.
    pub(super) fn forward(&mut self, how: &str) {
        self.forwarded.count(how);
    }

    /// A sequencer here puts `command` to the registry. It asks for a new
    /// epoch again and again until there is one, and that counts once.
    pub(super) fn propose(&mut self, command: &Command) {
        if let Command::Reseat { key, timed_out, .. } = command
            && self.asked.insert(key.shard, *key) != Some(*key)
        {
            self.reseats.count(match timed_out.is_empty() {
                true => "room",
                false => "replicas",
            });
        }
    }

    /// Whoever asked for a read has gone.
    pub(super) fn leave(&mut self) {
        self.reads.count("cancelled");
    }

    pub(super) fn read(&mut self, result: &Result<ReadBatch, ReadError>) {
        self.reads
            .count(result.as_ref().map_or_else(ReadError::reason, |_| "served"));
    }

    pub(super) fn alert(&mut self, alert: &Alert) {
        match alert {
            Alert::DigestDiffers { .. } => self.alerts.count("digest_differs"),
            Alert::OtherHistory { .. } => self.alerts.count("other_history"),
            Alert::DialsFew(Some(_)) => self.alerts.count("dials_few"),
            // That it is over is no alert, and a full disk and what the store
            // lacks have numbers of their own.
            Alert::DialsFew(None) | Alert::DiskFull(_) | Alert::Lacking(_) => {}
        }
    }
}

impl<S: LocalStore, R: RegistryClient, C: Clock> Core<S, R, C> {
    /// The host refused a publish itself, as the node is told to stop.
    pub(crate) fn turned_away_publish(&mut self) {
        self.numbers.refuse("not_running");
    }

    /// The same for a read.
    pub(crate) fn turned_away_read(&mut self) {
        self.numbers.read(&Err(ReadError::Unavailable));
    }

    /// The numbers of the node, its store and its registry.
    pub fn metrics(&mut self) -> Page {
        self.tick();
        let mut page = Page::default();
        page.gauge(
            "autobus_node_ready",
            "Whether the node admits clients.",
            u64::from(self.is_ready()),
        );
        let is_over = self.is_over() || self.status == Status::Stopping;
        let is_shut_out = match self.own_state() {
            Some(state) => !state.is_member(),
            None => self.status == Status::Running,
        };
        page.gauges(
            "autobus_node_not_ready",
            "What keeps the node from admitting clients. More than one can hold.",
            "reason",
            [
                ("starting", self.status == Status::Booting),
                ("stopping", is_over),
                ("no_contact", !self.in_contact(self.now)),
                ("blocked", is_shut_out),
            ]
            .map(|(reason, holds)| (reason, u64::from(holds))),
        );
        page.ages(
            "autobus_node_disk_silent_seconds",
            "For how long calls of a kind have been open without one that returned. After a minute the node ends.",
            "calls",
            WATCHED
                .into_iter()
                .zip(&self.disks)
                .map(|(calls, watch)| (calls, watch.silent())),
        );
        if let Some(from) = self.fresh_from {
            page.age(
                "autobus_node_majority_age_seconds",
                "Time since the last proof of contact with a majority of the voters.",
                self.now.saturating_since(from),
            );
        }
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
        page.counters(
            "autobus_node_forwarded_publishes_total",
            "Publishes that were for a sequencer of another node, by what came of them.",
            "result",
            self.numbers.forwarded.values(),
        );
        page.counters(
            "autobus_node_refused_publishes_total",
            "Publishes that this node refused before any sequencer had them.",
            "reason",
            self.numbers.refused.values(),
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
        let lacks = |key, ranges: &[OffsetRange]| self.store.lacks(key, ranges);
        let (mut epochs, mut copied) = (0, 0);
        if let Some(process) = process {
            let lacking = crate::mend::epochs_lacking(&self.view, self.config.node, &lacks);
            epochs = lacking.count() as u64;
            copied = process.mend.copied();
        }
        page.gauge(
            "autobus_node_lacking_epochs",
            "Epochs of which the store of this node lacks records that it had, open ones and ended \
             ones. Those of an ended epoch are copied from another node that has them.",
            epochs,
        );
        page.counter(
            "autobus_node_copied_records_total",
            "Records in the stretches that this node copied from others because it lacked them.",
            copied,
        );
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
            "Time from when a sequencer here took a record until all replicas had it in memory.",
            &self.numbers.commits,
        );
        page.counters(
            "autobus_shard_reseats_total",
            "Epochs that a sequencer here wanted replaced, as replicas did not answer or as there was no room: a full disk, or no offsets left.",
            "reason",
            self.numbers.reseats.values(),
        );

        self.store.metrics(&mut page);
        self.registry.metrics(&mut page);
        page
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, Incarnation, NodeId, Offset, Slot};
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
        assert_eq!(numbers.reads.counts, [0, 1, 1, 1, 1, 1, 0]);
        assert_eq!((numbers.publishes.other, numbers.reads.other), (0, 0));
        assert_eq!(numbers.commits.count(), 0);
    }

    #[test]
    fn an_epoch_is_wanted_replaced_once_however_often_that_is_asked() {
        let mut numbers = Numbers::default();
        let generation = GenerationId([1; 16]);
        let mut ask = |shard, epoch, timed_out: &[NodeId]| {
            numbers.propose(&Command::Reseat {
                key: EpochKey {
                    generation,
                    shard: ShardId(shard),
                    epoch: Epoch::new(epoch).expect("an epoch"),
                },
                sequencer: Incarnation {
                    generation,
                    node: NodeId(1),
                    boot_slot: Slot(1),
                },
                timed_out: timed_out.to_vec(),
                committed: Offset::ZERO,
                durable: Vec::new(),
                unreleased_bytes: 0,
            });
            numbers.reseats.counts
        };
        let silent = [NodeId(2)];
        assert_eq!(ask(0, 1, &silent), [1, 0]);
        assert_eq!(ask(1, 1, &[]), [1, 1]);
        // Again, and with another one that is silent by then.
        assert_eq!(ask(0, 1, &[NodeId(2), NodeId(3)]), [1, 1]);
        assert_eq!(ask(1, 1, &[]), [1, 1]);
        assert_eq!(ask(0, 2, &silent), [2, 1]);
    }
}
