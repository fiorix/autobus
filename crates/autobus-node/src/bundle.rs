//! Commands for the registry that go out together.
//!
//! Every decision takes a round among the voters and makes a new view, which
//! each node then goes through, shard by shard. A node that stops has something
//! to say about each of its shards, and the registry takes only so many
//! requests at once. What comes up together is therefore one request.

use autobus_core::codec::Encode;
use autobus_core::registry::Command;

/// How large a bundle gets, in bytes. The registry refuses what does not fit in
/// one entry of its log, and it would be made again just as large. An entry has
/// room for several times this.
const BUNDLE_BYTES: usize = 64 << 10;

/// Commands that wait to be proposed, in the order they came up.
#[derive(Debug, Default)]
pub(crate) struct Bundle {
    commands: Vec<Command>,
    bytes: usize,
}

impl Bundle {
    /// Adds commands that belong together. Returns those before them if there
    /// is no room for both.
    pub(crate) fn add(&mut self, commands: Vec<Command>) -> Option<Vec<Command>> {
        let bytes = commands.iter().map(|command| command.to_bytes().len());
        let bytes: usize = bytes.sum();
        let full = (self.bytes + bytes > BUNDLE_BYTES).then(|| self.take());
        self.commands.extend(commands);
        self.bytes += bytes;
        full.flatten()
    }

    /// Takes everything that waits, if there is anything.
    pub(crate) fn take(&mut self) -> Option<Vec<Command>> {
        self.bytes = 0;
        let commands = std::mem::take(&mut self.commands);
        (!commands.is_empty()).then_some(commands)
    }
}

#[cfg(test)]
mod tests {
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
        let mut sent = Vec::new();
        for epoch in 1..2_001 {
            sent.extend(bundle.add(vec![told(epoch, 1), told(epoch, 0)]));
        }
        sent.extend(bundle.take());
        assert_eq!(bundle.take(), None);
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
        assert_eq!(bundle.add(vec![told(3, 0)]), None);
        assert_eq!(bundle.add(vec![large.clone()]), Some(vec![told(3, 0)]));
        assert_eq!(bundle.add(vec![told(2, 0)]), Some(vec![large]));
        assert_eq!(bundle.take(), Some(vec![told(2, 0)]));
    }
}
