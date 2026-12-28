//! Commands for the registry that go out together.
//!
//! Every decision takes a round among the voters and makes a new view, which
//! each node then goes through, shard by shard. A node that stops has something
//! to say about each of its shards, and the registry takes only so many
//! requests at once. What comes up together is therefore one request.
//!
//! A cluster that starts again has as much to say on all nodes at once, more
//! than the links between them take. So only a few bundles are out, and the
//! others wait until one of those has its answer.

use std::collections::{BTreeMap, VecDeque};

use autobus_core::codec::Encode;
use autobus_core::registry::{Command, RequestId};
use autobus_core::time::MonoTime;

/// How large a bundle gets, in bytes. The registry refuses what does not fit in
/// one entry of its log, and it would be made again just as large. An entry has
/// room for several times this.
const BUNDLE_BYTES: usize = 64 << 10;

/// How many bundles may be out. The voters decide on one entry after the other,
/// so more would only wait there, and on the links to them.
const AT_ONCE: usize = 4;

/// How many full bundles wait at most. A node without a majority goes on having
/// something to say, for as long as that lasts. What finds no room is dropped:
/// whoever said it finds that it did not come true, and says it again.
const WAITING: usize = 256;

/// Commands that wait to be proposed, in the order they came up, and what is
/// out.
#[derive(Debug)]
pub(crate) struct Bundle {
    // Those that have no room for more, each with the time at which the first
    // command in it came up.
    full: VecDeque<(MonoTime, Vec<Command>)>,
    commands: Vec<Command>,
    bytes: usize,
    since: MonoTime,
    out: BTreeMap<RequestId, MonoTime>,
    at_once: usize,
}

impl Default for Bundle {
    fn default() -> Self {
        Self::with_at_once(AT_ONCE)
    }
}

impl Bundle {
    /// With at most `at_once` bundles out.
    pub(crate) fn with_at_once(at_once: usize) -> Self {
        Self {
            full: VecDeque::new(),
            commands: Vec::new(),
            bytes: 0,
            since: MonoTime::ZERO,
            out: BTreeMap::new(),
            at_once,
        }
    }

    /// Adds commands that belong together, if there is room.
    pub(crate) fn add(&mut self, now: MonoTime, commands: Vec<Command>) {
        let bytes = commands.iter().map(|command| command.to_bytes().len());
        let bytes: usize = bytes.sum();
        if self.bytes + bytes > BUNDLE_BYTES {
            if self.full.len() >= WAITING {
                return;
            }
            let full = self.close();
            self.full.extend(full);
        }
        if self.commands.is_empty() {
            self.since = now;
        }
        self.commands.extend(commands);
        self.bytes += bytes;
    }

    /// Takes the next bundle, if there is anything and it may go out. It is
    /// out once [`sent`](Self::sent) says so.
    pub(crate) fn next(&mut self) -> Option<(MonoTime, Vec<Command>)> {
        if self.out.len() >= self.at_once {
            return None;
        }
        self.full.pop_front().or_else(|| self.close())
    }

    /// The bundle that came up at `since` is out as `request`.
    pub(crate) fn sent(&mut self, request: RequestId, since: MonoTime) {
        self.out.insert(request, since);
    }

    /// `request` has its answer, or there will be none.
    pub(crate) fn ended(&mut self, request: RequestId) {
        self.out.remove(&request);
    }

    /// Since when the oldest command waits, here or for its answer.
    pub(crate) fn open_since(&self) -> Option<MonoTime> {
        let waiting = self.full.front().map(|(since, _)| *since);
        let last = (!self.commands.is_empty()).then_some(self.since);
        let out = self.out.values().min().copied();
        [out, waiting, last].into_iter().flatten().min()
    }

    /// Forgets everything that waits.
    pub(crate) fn clear(&mut self) {
        *self = Self::with_at_once(self.at_once);
    }

    fn close(&mut self) -> Option<(MonoTime, Vec<Command>)> {
        self.bytes = 0;
        let commands = std::mem::take(&mut self.commands);
        (!commands.is_empty()).then_some((self.since, commands))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use autobus_core::id::Slot;
    use autobus_core::registry::RepairReceipt;

    use super::*;
    use crate::holdings::tests::{key, me};

    fn told(epoch: u32, receipts: usize) -> Command {
        let receipt = RepairReceipt {
            key: key(epoch),
            decided_at: Slot(7),
            holder: me(),
            ranges: Vec::new(),
        };
        Command::Repaired {
            key: key(epoch),
            receipts: vec![receipt; receipts],
        }
    }

    #[test]
    fn a_bundle_keeps_the_order_and_never_outgrows_its_room() {
        let mut bundle = Bundle::default();
        for epoch in 1..2_001 {
            bundle.add(at(1), vec![told(epoch, 1), told(epoch, 0)]);
        }
        let sent = all(&mut bundle);
        assert!((2..40).contains(&sent.len()), "{} bundles", sent.len());
        for commands in &sent {
            let bytes: usize = commands.iter().map(|c| c.to_bytes().len()).sum();
            assert!(bytes <= BUNDLE_BYTES, "{bytes}");
            // What came in together goes out together.
            assert_eq!(commands.len() % 2, 0);
        }
        let all: Vec<_> = (1..2_001)
            .flat_map(|at| [told(at, 1), told(at, 0)])
            .collect();
        assert_eq!(sent.concat(), all);
    }

    #[test]
    fn what_has_no_room_beside_anything_goes_alone() {
        let mut bundle = Bundle::default();
        let large = told(1, 4_000);
        assert!(large.to_bytes().len() > BUNDLE_BYTES);
        for commands in [told(3, 0), large.clone(), told(2, 0)] {
            bundle.add(at(1), vec![commands]);
        }
        let alone = [told(3, 0), large, told(2, 0)].map(|command| vec![command]);
        assert_eq!(all(&mut bundle), alone);
    }

    #[test]
    fn only_a_few_are_out_and_the_oldest_of_all_is_known() {
        let mut bundle = Bundle::default();
        assert_eq!(bundle.open_since(), None);
        // Each has no room for the next one.
        for epoch in 1..8 {
            bundle.add(at(epoch), vec![told(epoch, 4_000)]);
        }
        let mut order = Vec::new();
        let mut request = 0;
        let mut send = |bundle: &mut Bundle| {
            while let Some((since, commands)) = bundle.next() {
                request += 1;
                bundle.sent(RequestId(request), since);
                order.push(commands);
            }
            order.len()
        };
        assert_eq!(send(&mut bundle), AT_ONCE);
        assert_eq!(bundle.open_since(), Some(at(1)));
        // Somebody else's request ends.
        bundle.ended(RequestId(77));
        assert_eq!(send(&mut bundle), AT_ONCE);
        // One that is not the oldest.
        bundle.ended(RequestId(3));
        assert_eq!(bundle.open_since(), Some(at(1)));
        assert_eq!(send(&mut bundle), AT_ONCE + 1);
        for (ended, oldest) in [(1, 2), (2, 4), (4, 5), (5, 6)] {
            bundle.ended(RequestId(ended));
            assert_eq!(bundle.open_since(), Some(at(oldest)));
        }
        assert_eq!(send(&mut bundle), 7);
        bundle.ended(RequestId(6));
        bundle.ended(RequestId(7));
        assert_eq!(bundle.open_since(), None);
        let in_order = (1..8).map(|epoch| vec![told(epoch, 4_000)]);
        assert_eq!(order, Vec::from_iter(in_order));
    }

    #[test]
    fn without_answers_only_so_much_waits() {
        let mut bundle = Bundle::default();
        for epoch in 1..1_001 {
            bundle.add(at(epoch), vec![told(epoch, 4_000)]);
        }
        // The last one that found room is not full yet.
        let sent = all(&mut bundle);
        assert_eq!(sent.len(), WAITING + 1);
        assert_eq!(sent.last(), Some(&vec![told(WAITING as u32 + 1, 4_000)]));
        bundle.add(at(2_000), vec![told(2_000, 0)]);
        assert_eq!(all(&mut bundle), [[told(2_000, 0)]]);
    }

    fn at(ms: u32) -> MonoTime {
        MonoTime::ZERO + Duration::from_millis(ms.into())
    }

    // Everything that waits, each answered at once.
    fn all(bundle: &mut Bundle) -> Vec<Vec<Command>> {
        let sent = std::iter::from_fn(|| bundle.next().map(|(_, commands)| commands));
        sent.collect()
    }
}
