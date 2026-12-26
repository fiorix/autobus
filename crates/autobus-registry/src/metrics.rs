//! What a registry shows of itself to whoever watches the node.
//!
//! The thread of a registry can wait for a disk, and nobody who asks should
//! wait with it. So it puts its [`Numbers`] down after every turn, and the
//! page shows them as of then.

use autobus_core::metrics::{Histogram, Page};
use autobus_core::registry::{Outcome, SubmitError};

use crate::counts::{Counts, NODE_STATES, PHASES};

/// What the thread of a registry knows after a turn.
#[derive(Clone, Debug, Default)]
pub(crate) struct Numbers {
    /// The last slot applied.
    pub applied: u64,
    /// The last slot known to be decided, with all before it.
    pub decided: u64,
    pub log_bytes: u64,
    pub snapshot_bytes: u64,
    pub counted: Counted,
    pub repeated: Repeated,
    /// Entries that this voter proposed itself, because the leader had not got
    /// them decided in time.
    pub leader_slow: u64,
    /// Times that it sent entries to the leader again, because that had not
    /// said that it got them.
    pub leader_silent: u64,
    pub voters: u64,
    /// The voters that this node heard within `node_timeout`, and itself.
    pub heard: u64,
    pub votes: bool,
    /// Whether a change of the voters is recorded and not in effect.
    pub changes_voters: bool,
    pub counts: Counts,
}

/// What an engine counts since it started.
#[derive(Clone, Debug, Default)]
pub(crate) struct Counted {
    /// Commands that took effect, whoever sent them.
    pub applied: u64,
    /// Commands that were rejected in their slot.
    pub refused: u64,
    /// How long it took to write a record to the log and sync it.
    pub syncs: Histogram,
    /// How long it took to put a snapshot in the place of the log.
    pub replaces: Histogram,
    /// Digests of other nodes that differ from the one here.
    pub digests_differ: u64,
}

impl Counted {
    /// Counts the commands of a proposal by their `outcomes`.
    pub fn count(&mut self, outcomes: &[Outcome]) {
        let applied = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        self.applied += applied as u64;
        self.refused += (outcomes.len() - applied) as u64;
    }
}

/// Why a proposal has to be handed to a voter once more.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Trouble {
    /// No voter had a link.
    NoLink,
    /// The voter said nothing in time.
    NoAnswer,
    /// The voter had no room.
    Busy,
    /// The voter did not take it for another reason, or cannot tell what
    /// became of it.
    Refused,
}

/// How often this node tried once more to hand a proposal to a voter, by what
/// was wrong the time before.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Repeated {
    pub no_link: u64,
    pub no_answer: u64,
    pub busy: u64,
    pub refused: u64,
}

impl Repeated {
    pub fn count(&mut self, trouble: Trouble) {
        *match trouble {
            Trouble::NoLink => &mut self.no_link,
            Trouble::NoAnswer => &mut self.no_answer,
            Trouble::Busy => &mut self.busy,
            Trouble::Refused => &mut self.refused,
        } += 1;
    }
}

/// What became of the requests of one kind.
#[derive(Clone, Debug, Default)]
pub(crate) struct Requests {
    /// From the hand-over until the answer, where that was not a failure.
    pub took: Histogram,
    unknown: u64,
    busy: u64,
    too_large: u64,
    not_booted: u64,
    running: u64,
    halted: u64,
}

impl Requests {
    /// Counts one of which nobody knows whether it is ever decided.
    pub fn lost(&mut self) {
        self.unknown += 1;
    }

    pub fn refused(&mut self, reason: &SubmitError) {
        let count = match reason {
            SubmitError::Busy => &mut self.busy,
            SubmitError::TooLarge { .. } => &mut self.too_large,
            SubmitError::NotBooted => &mut self.not_booted,
            SubmitError::Running { .. } => &mut self.running,
            SubmitError::Halted => &mut self.halted,
        };
        *count += 1;
    }
}

/// Writes what is known of requests, with how many are `open`.
pub(crate) fn write_requests(
    page: &mut Page,
    proposals: &Requests,
    barriers: &Requests,
    open: [u64; 2],
) {
    page.gauges(
        "autobus_registry_requests_open",
        "Requests of this node that have no answer yet.",
        "kind",
        ["proposal", "barrier"].into_iter().zip(open),
    );
    page.histogram(
        "autobus_registry_proposal_seconds",
        "Time from handing over a proposal until this node applied it.",
        &proposals.took,
    );
    page.counters(
        "autobus_registry_proposals_failed_total",
        "Proposals of this node that were not taken, or whose fate is unknown. \
         With the reason running, another process of this node still runs, and this one has \
         to end.",
        "reason",
        [
            ("unknown", proposals.unknown),
            ("busy", proposals.busy),
            ("too_large", proposals.too_large),
            ("not_booted", proposals.not_booted),
            ("running", proposals.running),
            ("halted", proposals.halted),
        ],
    );
    page.histogram(
        "autobus_registry_barrier_seconds",
        "Time from asking for a read barrier until this node had caught up.",
        &barriers.took,
    );
    page.counters(
        "autobus_registry_barriers_failed_total",
        "Read barriers that were not taken, or not reached in time.",
        "reason",
        [
            ("unknown", barriers.unknown),
            ("busy", barriers.busy),
            ("halted", barriers.halted),
        ],
    );
}

impl Numbers {
    pub fn write(&self, page: &mut Page) {
        self.write_log(page);
        self.write_voters(page);
        self.write_counts(page);
    }

    fn write_log(&self, page: &mut Page) {
        page.gauge(
            "autobus_registry_applied_slot",
            "The last slot that this node applied.",
            self.applied,
        );
        page.gauge(
            "autobus_registry_decided_slot",
            "The last slot that this node knows to be decided, with all before it.",
            self.decided,
        );
        page.counters(
            "autobus_registry_commands_total",
            "Commands of all nodes that took effect or were refused since this process started. \
             What it learned from its disk or from a snapshot does not count.",
            "outcome",
            [
                ("applied", self.counted.applied),
                ("refused", self.counted.refused),
            ],
        );
        page.gauge(
            "autobus_registry_log_bytes",
            "Size of the log since the last snapshot.",
            self.log_bytes,
        );
        page.gauge(
            "autobus_registry_snapshot_bytes",
            "Size of the last snapshot on the disk.",
            self.snapshot_bytes,
        );
        page.histogram(
            "autobus_registry_log_sync_seconds",
            "Time to write a record to the log and sync it.",
            &self.counted.syncs,
        );
        page.histogram(
            "autobus_registry_log_replace_seconds",
            "Time to write a snapshot and begin a new log after it. This node decides nothing \
             meanwhile.",
            &self.counted.replaces,
        );
        page.counter(
            "autobus_registry_digests_differ_total",
            "Digests of other nodes that differ from the one of this node.",
            self.counted.digests_differ,
        );
    }

    fn write_voters(&self, page: &mut Page) {
        let repeated = &self.repeated;
        page.counters(
            "autobus_registry_proposals_repeated_total",
            "Times that this node tried again to hand a proposal of its own to a voter, by what \
             was wrong the time before.",
            "reason",
            [
                ("no_link", repeated.no_link),
                ("no_answer", repeated.no_answer),
                ("busy", repeated.busy),
                ("refused", repeated.refused),
            ],
        );
        page.counters(
            "autobus_registry_leader_timeouts_total",
            "Times that this voter waited in vain for the leader: until a proposal was decided \
             (slow), or until the leader said that it got one (silent). Proposals that it \
             carries for other nodes count as well.",
            "reason",
            [("slow", self.leader_slow), ("silent", self.leader_silent)],
        );
        page.gauge(
            "autobus_registry_voters",
            "Voters of the cluster.",
            self.voters,
        );
        page.gauge(
            "autobus_registry_voters_heard",
            "Voters that this node heard within node_timeout, itself included if it votes.",
            self.heard,
        );
        page.gauge(
            "autobus_registry_votes",
            "Whether this node is a voter.",
            u64::from(self.votes),
        );
        page.gauge(
            "autobus_registry_voter_change_pending",
            "Whether a change of the voters is recorded and not in effect yet.",
            u64::from(self.changes_voters),
        );
    }

    fn write_counts(&self, page: &mut Page) {
        let Counts {
            nodes,
            down,
            epochs,
            moves,
            may_start,
        } = self.counts;
        page.gauges(
            "autobus_registry_nodes",
            "Nodes by administrative state.",
            "state",
            NODE_STATES.into_iter().zip(nodes),
        );
        page.gauge(
            "autobus_registry_nodes_down",
            "Active and draining nodes that do not run.",
            down,
        );
        page.gauges(
            "autobus_registry_epochs",
            "Retained epochs of all shards by phase.",
            "phase",
            PHASES.into_iter().zip(epochs),
        );
        page.gauge(
            "autobus_registry_recoveries",
            "Shards with an epoch that is superseded and not recovered, for whatever reason.",
            u64::from(moves.unresolved),
        );
        page.gauge(
            "autobus_registry_recoveries_stalled",
            "Those of the recoveries that made no step for a minute of registry time.",
            u64::from(moves.blocked),
        );
        page.gauge(
            "autobus_registry_moves_waiting",
            "Shards that have to move and have not begun to.",
            u64::from(moves.waiting),
        );
        page.gauge(
            "autobus_registry_moves_free",
            "How many more planned moves may start now.",
            u64::from(may_start),
        );
    }
}
