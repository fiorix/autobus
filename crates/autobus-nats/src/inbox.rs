//! Per-connection reply inbox subscription matching.
//!
//! Only `_INBOX.<literal>[.<literal>...]` and `_INBOX.<literal>.*` are
//! accepted, and subscriptions only ever match replies on the originating
//! connection.

use std::collections::BTreeMap;

/// Longest accepted subject string for reply inboxes.
const MAX_SUBJECT_BYTES: usize = 255;

/// Why a subscription was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubscribeError {
    /// Subject is outside the allowed `_INBOX.` patterns or carries a queue
    /// group.
    PermissionDenied,
    /// Connection reached its subscription limit.
    LimitExceeded,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum InboxPattern {
    Literal(String),
    SingleTrailingWildcard { prefix: String },
}

impl InboxPattern {
    fn parse(subject: &str) -> Option<Self> {
        if subject.is_empty() || subject.len() > MAX_SUBJECT_BYTES {
            return None;
        }
        if !subject.bytes().all(|b| b.is_ascii_graphic()) {
            return None;
        }
        let rest = subject.strip_prefix("_INBOX.")?;
        let tokens: Vec<&str> = rest.split('.').collect();
        if tokens.is_empty() || tokens.iter().any(|t| t.is_empty()) {
            return None;
        }
        if tokens.iter().any(|t| t.contains('>')) {
            return None;
        }
        if tokens.iter().all(|t| !t.contains('*')) {
            return Some(Self::Literal(subject.to_owned()));
        }
        if tokens.len() == 2 && !tokens[0].contains('*') && tokens[1] == "*" {
            return Some(Self::SingleTrailingWildcard {
                prefix: format!("_INBOX.{}.", tokens[0]),
            });
        }
        None
    }

    fn matches(&self, reply: &str) -> bool {
        match self {
            Self::Literal(exact) => reply == exact,
            Self::SingleTrailingWildcard { prefix } => {
                let Some(tail) = reply.strip_prefix(prefix.as_str()) else {
                    return false;
                };
                !tail.is_empty() && !tail.contains('.')
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Subscription {
    pattern: InboxPattern,
    delivered: u64,
    max_msgs: Option<u64>,
}

/// Active reply inbox subscriptions owned by one client connection.
#[derive(Clone, Debug)]
pub struct InboxTable {
    max_subs: usize,
    subs: BTreeMap<String, Subscription>,
}

impl InboxTable {
    /// Creates an empty table allowing at most `max_subs` subscriptions.
    pub fn new(max_subs: usize) -> Self {
        Self {
            max_subs,
            subs: BTreeMap::new(),
        }
    }

    /// Registers a reply inbox subscription.
    pub fn subscribe(
        &mut self,
        sid: String,
        subject: &str,
        queue: Option<&str>,
    ) -> Result<(), SubscribeError> {
        if queue.is_some() {
            return Err(SubscribeError::PermissionDenied);
        }
        let pattern = InboxPattern::parse(subject).ok_or(SubscribeError::PermissionDenied)?;
        if !self.subs.contains_key(&sid) && self.subs.len() >= self.max_subs {
            return Err(SubscribeError::LimitExceeded);
        }
        self.subs.insert(
            sid,
            Subscription {
                pattern,
                delivered: 0,
                max_msgs: None,
            },
        );
        Ok(())
    }

    /// Cancels `sid` immediately or after `max_msgs` total deliveries.
    pub fn unsubscribe(&mut self, sid: &str, max_msgs: Option<u64>) {
        match max_msgs {
            None => {
                self.subs.remove(sid);
            }
            Some(limit) => {
                let remove = match self.subs.get_mut(sid) {
                    Some(sub) => {
                        sub.max_msgs = Some(limit);
                        sub.delivered >= limit
                    }
                    None => false,
                };
                if remove {
                    self.subs.remove(sid);
                }
            }
        }
    }

    /// Returns whether any subscription on this connection currently matches
    /// `reply`.
    pub fn has_match(&self, reply: &str) -> bool {
        self.subs.values().any(|sub| sub.pattern.matches(reply))
    }

    /// Returns all matching subscription IDs for one outbound reply message,
    /// advancing auto-unsubscribe counts and retiring exhausted entries.
    pub fn take_matches(&mut self, reply: &str) -> Vec<String> {
        let mut matched = Vec::new();
        let mut expired = Vec::new();
        for (sid, sub) in &mut self.subs {
            if sub.pattern.matches(reply) {
                matched.push(sid.clone());
                sub.delivered = sub.delivered.saturating_add(1);
                if let Some(limit) = sub.max_msgs
                    && sub.delivered >= limit
                {
                    expired.push(sid.clone());
                }
            }
        }
        for sid in expired {
            self.subs.remove(&sid);
        }
        matched
    }

    /// Number of active subscriptions.
    pub fn len(&self) -> usize {
        self.subs.len()
    }

    /// Whether the table holds no active subscriptions.
    pub fn is_empty(&self) -> bool {
        self.subs.is_empty()
    }
}

/// Validates that a `PUB`/`HPUB` reply token is a syntactically valid literal
/// NATS subject (printable ASCII, non-empty tokens, no wildcards).
pub fn is_valid_reply_subject(subject: &str) -> bool {
    !subject.is_empty()
        && subject.len() <= MAX_SUBJECT_BYTES
        && subject.bytes().all(|b| b.is_ascii_graphic())
        && !subject.contains(['*', '>'])
        && !subject.split('.').any(str::is_empty)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_literal_and_single_trailing_wildcard_inboxes() {
        let mut table = InboxTable::new(8);
        assert_eq!(table.subscribe("1".into(), "_INBOX.abc", None), Ok(()));
        assert_eq!(table.subscribe("2".into(), "_INBOX.a.b.c", None), Ok(()));
        assert_eq!(table.subscribe("3".into(), "_INBOX.mux.*", None), Ok(()));

        assert_eq!(table.take_matches("_INBOX.abc"), vec!["1"]);
        assert_eq!(table.take_matches("_INBOX.mux.r1"), vec!["3"]);
        assert!(table.take_matches("_INBOX.mux.r1.extra").is_empty());
        assert!(table.take_matches("_INBOX.other").is_empty());
    }

    #[test]
    fn rejects_non_inbox_patterns_wildcards_and_queue_groups() {
        let mut table = InboxTable::new(8);
        for bad in [
            "orders",
            "orders.*",
            ">",
            "_INBOX",
            "_INBOX.",
            "_INBOX.*",
            "_INBOX.>",
            "_INBOX.a.>",
            "_INBOX.a.b.*",
            "_INBOX.*.b",
            "_INBOX..a",
            "$AB.API.READ.orders",
        ] {
            assert_eq!(
                table.subscribe("1".into(), bad, None),
                Err(SubscribeError::PermissionDenied),
                "{bad:?}"
            );
        }
        assert_eq!(
            table.subscribe("1".into(), "_INBOX.abc", Some("q1")),
            Err(SubscribeError::PermissionDenied)
        );
    }

    #[test]
    fn auto_unsub_removes_subscription_at_limit() {
        let mut table = InboxTable::new(8);
        table
            .subscribe("1".into(), "_INBOX.req", None)
            .expect("sub");
        table.unsubscribe("1", Some(2));
        assert_eq!(table.take_matches("_INBOX.req"), vec!["1"]);
        assert_eq!(table.len(), 1);
        assert_eq!(table.take_matches("_INBOX.req"), vec!["1"]);
        assert!(table.is_empty());
        assert!(table.take_matches("_INBOX.req").is_empty());
    }
}
