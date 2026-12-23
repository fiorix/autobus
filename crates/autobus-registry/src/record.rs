//! What became of the proposals of a process.
//!
//! A proposal can reach the log more than once: its sender asks one voter
//! after another, and a message can be repeated or late. A copy can also
//! come after its sender was told of a rejection and acted on it, when the
//! same commands would no longer be rejected. So only the first copy acts,
//! and every later one has the outcome of the first.

use std::collections::BTreeMap;

use autobus_core::codec::Encode;
use autobus_core::codec_struct;
use autobus_core::id::Slot;
use autobus_core::registry::{Outcome, Proposal};
use sha2::{Digest, Sha256};

/// How many submissions of a process, counted back from the latest that
/// applied, are kept. An earlier one never applies any more. It is a
/// multiple of what a process can have in flight at once, so this only
/// meets copies and what was overtaken by very many others.
const KEPT: u64 = 1_024;

/// The proposals of the current boot of a node, by the count in their names.
/// The next boot starts over, and then none of an earlier one applies.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Record {
    done: BTreeMap<u64, Done>,
}

codec_struct!(Record { done });

#[derive(Clone, Debug, Eq, PartialEq)]
struct Done {
    /// SHA-256 of the canonical proposal.
    sha256: [u8; 32],
    settled: Settled,
}

codec_struct!(Done { sha256, settled });

/// What became of a proposal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Settled {
    /// The slot that applied it. A later slot can hold another copy, which
    /// did nothing.
    pub slot: Slot,
    /// One outcome per command, in order.
    pub outcomes: Vec<Outcome>,
}

codec_struct!(Settled { slot, outcomes });

/// What a registry can tell of a proposal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Fate {
    /// It has not applied yet.
    Open,
    Settled(Settled),
    /// It never applies any more, and whether it did is forgotten.
    Lost,
}

impl Record {
    pub fn fate(&self, proposal: &Proposal) -> Fate {
        let seq = proposal.id.seq;
        match self.done.get(&seq) {
            Some(done) if done.sha256 == hash(proposal) => Fate::Settled(done.settled.clone()),
            // The name belongs to something else.
            Some(_) => Fate::Lost,
            None if self.is_past(seq) => Fate::Lost,
            None => Fate::Open,
        }
    }

    /// Notes what came of `proposal`, whose fate was open.
    pub fn settle(&mut self, proposal: &Proposal, settled: Settled) {
        let sha256 = hash(proposal);
        self.done.insert(proposal.id.seq, Done { sha256, settled });
        while let Some((first, _)) = self.done.first_key_value()
            && self.is_past(*first)
        {
            self.done.pop_first();
        }
    }

    fn is_past(&self, seq: u64) -> bool {
        let last = self.done.last_key_value();
        last.is_some_and(|(last, _)| last.saturating_sub(seq) >= KEPT)
    }

    /// Whether the log up to `applied` can have led to this, for a process
    /// that booted in `boot`.
    pub fn is_valid(&self, boot: Option<Slot>, applied: Slot) -> bool {
        self.done.iter().all(|(seq, done)| {
            let slot = done.settled.slot;
            boot.is_some_and(|boot| boot <= slot) && slot <= applied && !self.is_past(*seq)
        })
    }
}

fn hash(proposal: &Proposal) -> [u8; 32] {
    Sha256::digest(proposal.to_bytes()).into()
}
