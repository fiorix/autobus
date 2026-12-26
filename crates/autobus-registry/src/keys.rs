//! Deterministic apply: what each client may do.

use autobus_core::id::{ClientKey, Permissions, Slot};
use autobus_core::registry::{Applied, MAX_KEY_NAME, Outcome, Rejected};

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
            by: Some(*order.by),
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

    /// Checks what [`set_key`](Self::set_key) maintains.
    pub(crate) fn check_keys(&self) -> Result<(), &'static str> {
        if !self.keys.values().any(Key::is_admin) {
            return Err("no key of an admin");
        }
        let unset = self.keys.values().filter(|key| key.by.is_none()).count();
        let is_sound = |key: &Key| {
            key.by.is_none_or(|by| self.keys.contains_key(&by))
                && key.name.as_ref().is_none_or(|n| is_text(n, MAX_KEY_NAME))
        };
        if unset > 1 || !self.keys.values().all(is_sound) {
            return Err("a key that nobody can have set");
        }
        let mut tokens = self.tokens.values().filter(|token| token.uses_left > 0);
        if !tokens.all(|token| self.keys.get(&token.by).is_some_and(Key::is_admin)) {
            return Err("a token of nobody who may make one");
        }
        Ok(())
    }
}
