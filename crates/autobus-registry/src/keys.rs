//! Deterministic apply: what each client may do.

use std::collections::BTreeSet;

use autobus_core::id::{ClientKey, NodeId, Permissions, Slot};
use autobus_core::registry::{Applied, KeyAuthor, MAX_KEY_NAME, NodeState, Outcome, Rejected};

use crate::apply::{Changes, is_text};
use crate::operator::Order;
use crate::state::{Key, State};

impl Key {
    /// The first key of a cluster, which came in `slot`. Permissions never
    /// imply each other, so it needs all of them to be of any use.
    pub fn first(slot: Slot) -> Self {
        Self {
            permissions: Permissions::ALL,
            name: None,
            by: None,
            changed: slot,
        }
    }

    pub fn is_admin(&self) -> bool {
        self.permissions.contains(Permissions::ADMIN)
    }
}

impl State {
    pub(crate) fn require_admin(&self, key: &ClientKey) -> Result<(), Rejected> {
        if self.keys.get(key).is_some_and(Key::is_admin) {
            Ok(())
        } else {
            Err(Rejected::NotPermitted)
        }
    }

    /// Lets `id` do what `permissions` says and nothing else. One that nobody
    /// set before is on record from then on, also if it is to do nothing:
    /// a command that would let it in can still be on its way.
    pub(crate) fn set_key(
        &mut self,
        slot: Slot,
        order: Order<'_>,
        id: ClientKey,
        permissions: Permissions,
        name: Option<&String>,
        changes: &mut Changes,
    ) -> Outcome {
        self.require_admin(order.by)?;
        if name.is_some_and(|name| !is_text(name, MAX_KEY_NAME)) {
            return Err(Rejected::Invalid);
        }
        let known = self.keys.get(&id);
        let is_named = |key: &Key| name.is_none() || key.name.as_ref() == name;
        if let Some(key) = known.filter(|key| key.permissions == permissions && is_named(key)) {
            let changed = key.changed;
            return Ok(Applied::SetKey { changed });
        }
        order.require_seen(known.map_or(Slot(0), |key| key.changed), slot)?;
        let key = Key {
            permissions,
            name: name.or(known.and_then(|key| key.name.as_ref())).cloned(),
            by: Some(KeyAuthor::Admin(*order.by)),
            changed: slot,
        };
        let mut others = self.keys.iter().filter(|(other, _)| **other != id);
        if !key.is_admin() && !others.any(|(_, key)| key.is_admin()) {
            return Err(Rejected::LastAdmin);
        }
        // Whoever loses the word of an admin may have made them for that.
        if !key.is_admin() {
            let tokens = self.tokens.values_mut();
            for token in tokens.filter(|token| token.by == id && token.uses_left > 0) {
                token.uses_left = 0;
                changes.tokens = true;
            }
        }
        self.keys.insert(id, key);
        changes.keys = true;
        Ok(Applied::SetKey { changed: slot })
    }

    /// Makes `id` the key of an admin, because an operator left it on the disk
    /// of the voter `from`. Whoever can write there could as well change what
    /// that node says, so nobody else is asked. The grant is used up from then
    /// on: its file can outlive this, and the key be revoked in between.
    pub(crate) fn node_grant(
        &mut self,
        slot: Slot,
        from: NodeId,
        grant: [u8; 16],
        (id, seen): (ClientKey, Slot),
        changes: &mut Changes,
    ) -> Outcome {
        let votes = self.is_voter(from);
        let node = self.nodes.get_mut(&from).ok_or(Rejected::UnknownNode)?;
        // This is all that a node wants to know that asks again.
        if node.used_grants.contains(&grant) {
            return Err(Rejected::GrantUsed);
        }
        if node.state != NodeState::Active {
            return Err(Rejected::NodeIs { state: node.state });
        }
        if !votes {
            return Err(Rejected::NotVoter);
        }
        let known = self.keys.get(&id);
        // A revoked key stays known, so this holds for good.
        if let Some(key) = known.filter(|key| key.changed > seen) {
            return Err(Rejected::Changed {
                current: key.changed,
            });
        }
        node.used_grants.insert(grant);
        if let Some(key) = known.filter(|key| key.is_admin()) {
            return Ok(Applied::NodeGrant {
                changed: key.changed,
            });
        }
        let may = known.map_or(Permissions::NONE, |key| key.permissions);
        let key = Key {
            permissions: may.union(Permissions::ADMIN),
            name: known.and_then(|key| key.name.clone()),
            by: Some(KeyAuthor::Node { node: from, grant }),
            changed: slot,
        };
        self.keys.insert(id, key);
        changes.keys = true;
        Ok(Applied::NodeGrant { changed: slot })
    }

    /// Checks what [`set_key`](Self::set_key) and
    /// [`node_grant`](Self::node_grant) maintain.
    pub(crate) fn check_keys(&self) -> Result<(), &'static str> {
        if !self.keys.values().any(Key::is_admin) {
            return Err("no key of an admin");
        }
        let unset = self.keys.values().filter(|key| key.by.is_none()).count();
        let is_known = |by: KeyAuthor| match by {
            KeyAuthor::Admin(by) => self.keys.contains_key(&by),
            KeyAuthor::Node { node, grant } => {
                let node = self.nodes.get(&node);
                node.is_some_and(|node| node.used_grants.contains(&grant))
            }
        };
        let is_sound = |key: &Key| {
            key.by.is_none_or(is_known)
                && key.name.as_ref().is_none_or(|n| is_text(n, MAX_KEY_NAME))
        };
        if unset > 1 || !self.keys.values().all(is_sound) {
            return Err("a key that nobody can have set");
        }
        let mut grants = BTreeSet::new();
        let mut authors = self.keys.values().filter_map(|key| key.by);
        let is_first = |by| match by {
            KeyAuthor::Admin(_) => true,
            KeyAuthor::Node { node, grant } => grants.insert((node, grant)),
        };
        if !authors.all(is_first) {
            return Err("a grant that brought in two keys");
        }
        let mut tokens = self.tokens.values().filter(|token| token.uses_left > 0);
        if !tokens.all(|token| self.keys.get(&token.by).is_some_and(Key::is_admin)) {
            return Err("a token of nobody who may make one");
        }
        Ok(())
    }
}
