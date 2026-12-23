//! Queue names.

use std::fmt;
use std::sync::Arc;

use crate::codec::{Decode, DecodeError, Encode, Reader};

/// A queue name: a literal NATS subject.
///
/// Tokens are separated by `.` and none is empty. The name is printable
/// ASCII without spaces or wildcards (`*`, `>`), is at most
/// [`QueueName::MAX_BYTES`] long, and is neither `_INBOX` nor starts with
/// `$` or `_INBOX.`, which are reserved for the API and for reply subjects.
///
/// Cloning shares the name, so every record of a queue can carry it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QueueName(Arc<str>);

/// Why a subject is not a queue name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueNameError {
    /// The subject is empty.
    Empty,
    /// The subject is longer than [`QueueName::MAX_BYTES`].
    TooLong,
    /// A leading, trailing or doubled `.` leaves a token empty.
    EmptyToken,
    /// The subject holds `*` or `>`.
    Wildcard,
    /// The subject holds a byte outside printable ASCII: whitespace, a
    /// control character or anything above `~`.
    InvalidCharacter,
    /// The subject is `_INBOX` or starts with `$` or `_INBOX.`.
    Reserved,
}

impl fmt::Display for QueueNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "queue name is empty",
            Self::TooLong => "queue name is too long",
            Self::EmptyToken => "queue name has an empty token",
            Self::Wildcard => "queue name holds a wildcard",
            Self::InvalidCharacter => "queue name holds a byte outside printable ASCII",
            Self::Reserved => "queue name is reserved",
        })
    }
}

impl std::error::Error for QueueNameError {}

impl QueueName {
    /// The longest queue name, in bytes.
    pub const MAX_BYTES: usize = 255;

    /// Validates `subject` as a queue name.
    pub fn new(subject: &str) -> Result<Self, QueueNameError> {
        if subject.is_empty() {
            return Err(QueueNameError::Empty);
        }
        if subject.len() > Self::MAX_BYTES {
            return Err(QueueNameError::TooLong);
        }
        if !subject.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(QueueNameError::InvalidCharacter);
        }
        if subject.contains(['*', '>']) {
            return Err(QueueNameError::Wildcard);
        }
        if subject.split('.').any(str::is_empty) {
            return Err(QueueNameError::EmptyToken);
        }
        if subject == "_INBOX" || subject.starts_with('$') || subject.starts_with("_INBOX.") {
            return Err(QueueNameError::Reserved);
        }
        Ok(Self(Arc::from(subject)))
    }

    /// The name as a subject string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for QueueName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for QueueName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Encode for QueueName {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
}

impl Decode for QueueName {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        const INVALID: DecodeError = DecodeError::InvalidValue("queue name");
        // Check the length before touching the bytes, so an oversized name
        // is never copied.
        let len = reader.count(1)?;
        if len > Self::MAX_BYTES {
            return Err(INVALID);
        }
        let subject = std::str::from_utf8(reader.take(len)?).map_err(|_| INVALID)?;
        Self::new(subject).map_err(|_| INVALID)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_subjects_are_accepted() {
        for name in ["orders", "orders.eu.new", "a", "ORDERS-1_x", "!#%&~"] {
            assert_eq!(
                QueueName::new(name).map(|q| q.to_string()),
                Ok(name.to_owned())
            );
        }
        let longest = "q".repeat(QueueName::MAX_BYTES);
        assert!(QueueName::new(&longest).is_ok());
    }

    #[test]
    fn each_rule_has_its_own_rejection() {
        let too_long = "q".repeat(QueueName::MAX_BYTES + 1);
        let cases = [
            ("", QueueNameError::Empty),
            (too_long.as_str(), QueueNameError::TooLong),
            (".orders", QueueNameError::EmptyToken),
            ("orders.", QueueNameError::EmptyToken),
            ("orders..eu", QueueNameError::EmptyToken),
            (".", QueueNameError::EmptyToken),
            ("orders.*", QueueNameError::Wildcard),
            ("orders.>", QueueNameError::Wildcard),
            ("or*ders", QueueNameError::Wildcard),
            ("orders eu", QueueNameError::InvalidCharacter),
            ("orders\teu", QueueNameError::InvalidCharacter),
            ("orders\r\n", QueueNameError::InvalidCharacter),
            ("orders\0", QueueNameError::InvalidCharacter),
            ("orders\u{7f}", QueueNameError::InvalidCharacter),
            ("orders\u{a0}eu", QueueNameError::InvalidCharacter),
            ("caf\u{e9}", QueueNameError::InvalidCharacter),
            ("$AB.API.READ.orders", QueueNameError::Reserved),
            ("$orders", QueueNameError::Reserved),
            ("_INBOX.abc", QueueNameError::Reserved),
            ("_INBOX", QueueNameError::Reserved),
        ];
        for (name, error) in cases {
            assert_eq!(QueueName::new(name), Err(error), "{name:?}");
        }
    }

    #[test]
    fn only_the_reserved_prefixes_are_reserved() {
        for name in ["_INBOXES", "_INBOXES.abc", "x.$y", "a._INBOX.b", "_inbox.a"] {
            assert!(QueueName::new(name).is_ok(), "{name:?}");
        }
    }

    #[test]
    fn decoding_applies_the_same_rules() {
        let name = QueueName::new("orders.eu").expect("valid");
        assert_eq!(QueueName::from_slice(&name.to_bytes()), Ok(name));
        let too_long = "q".repeat(QueueName::MAX_BYTES + 1);
        for bad in ["orders.*", "", too_long.as_str()] {
            assert_eq!(
                QueueName::from_slice(&bad.to_bytes()),
                Err(DecodeError::InvalidValue("queue name")),
                "{bad:?}"
            );
        }
        assert_eq!(
            QueueName::from_slice(&[1, 0, 0, 0, 0xff]),
            Err(DecodeError::InvalidValue("queue name"))
        );
    }
}
