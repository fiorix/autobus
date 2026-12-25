//! Positions of records and the cursors clients hold.

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use crate::codec::{Decode, DecodeError, Encode, Reader};
use crate::id::{Epoch, EpochKey, GenerationId, Offset, ShardId, parse_canonical_u64};
use crate::{codec_enum, codec_struct};

/// The position of one record in a shard: generation, epoch and offset.
///
/// A full position is never reused. Positions of one generation compare by
/// epoch and offset; positions of different generations are ordered only by
/// registry history, so [`PartialOrd`] reports them as incomparable.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Position {
    generation: GenerationId,
    epoch: Epoch,
    offset: Offset,
}

impl Position {
    /// Returns the position of the record at `offset`, or `None` for offset
    /// zero, which precedes the first record of an epoch.
    pub fn new(generation: GenerationId, epoch: Epoch, offset: Offset) -> Option<Self> {
        (offset != Offset::ZERO).then_some(Self {
            generation,
            epoch,
            offset,
        })
    }

    /// The generation.
    pub fn generation(&self) -> GenerationId {
        self.generation
    }

    /// The epoch.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The offset, never zero.
    pub fn offset(&self) -> Offset {
        self.offset
    }

    /// The numeric sequence within the generation: the epoch in the high 24
    /// bits and the offset in the low 40. It is unique only together with
    /// the stream name, which carries the generation.
    pub fn seq(&self) -> u64 {
        u64::from(self.epoch.get()) << Offset::BITS | self.offset.get()
    }

    /// The key of the epoch that holds this position on `shard`.
    pub fn epoch_key(&self, shard: ShardId) -> EpochKey {
        EpochKey {
            generation: self.generation,
            shard,
            epoch: self.epoch,
        }
    }

    /// The cursor a reader holds after consuming this record.
    pub fn cursor(&self) -> Cursor {
        Cursor::At {
            generation: self.generation,
            epoch: self.epoch,
            offset: self.offset,
        }
    }
}

/// A place in the history of a shard: after every epoch before `epoch`,
/// with the gaps among them, and after `offset` in it.
///
/// Unlike a [`Position`] it need not name a record. An epoch can end
/// without one or be lost whole, and what lies before it can be gone all
/// the same.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LogPoint {
    /// The generation.
    pub generation: GenerationId,
    /// The epoch.
    pub epoch: Epoch,
    /// The offset in it, or zero for its start.
    pub offset: Offset,
}

codec_struct!(LogPoint {
    generation,
    epoch,
    offset
});

impl fmt::Display for LogPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.generation, self.epoch, self.offset)
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self.generation == other.generation).then(|| self.seq().cmp(&other.seq()))
    }
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.generation, self.epoch, self.offset)
    }
}

impl Position {
    /// Rebuilds a position from its generation and packed sequence, or
    /// `None` if the sequence holds epoch zero or offset zero.
    pub fn from_seq(generation: GenerationId, seq: u64) -> Option<Self> {
        let epoch = Epoch::new(u32::try_from(seq >> Offset::BITS).ok()?)?;
        let offset = Offset::new(seq & Offset::MAX.get())?;
        Self::new(generation, epoch, offset)
    }
}

/// Encoded as the 16 generation bytes followed by the packed sequence.
impl Encode for Position {
    fn encode(&self, out: &mut Vec<u8>) {
        self.generation.encode(out);
        self.seq().encode(out);
    }
}

impl Decode for Position {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let generation = GenerationId::decode(reader)?;
        let seq = u64::decode(reader)?;
        Self::from_seq(generation, seq).ok_or(DecodeError::InvalidValue("record position"))
    }
}

/// The JetStream stream name that scopes a numeric sequence:
/// `shard-<id>-<generation>`.
pub fn stream_name(shard: ShardId, generation: GenerationId) -> String {
    format!("shard-{shard}-{generation}")
}

/// A resume point within one queue, exchanged with clients as an exact
/// string. Reading resumes strictly after the cursor.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Cursor {
    /// Entry into a generation, before its first epoch: `generation:0:0`.
    GenerationStart(GenerationId),
    /// After `offset` in `epoch`: `generation:epoch:offset`. Offset zero is
    /// before the first record of the epoch.
    At {
        /// The generation.
        generation: GenerationId,
        /// The epoch.
        epoch: Epoch,
        /// The last offset consumed, or zero.
        offset: Offset,
    },
    /// After the unknown tail of a lossy epoch: `generation:epoch:end`.
    EpochEnd {
        /// The generation.
        generation: GenerationId,
        /// The lossy epoch.
        epoch: Epoch,
    },
}

codec_enum!(Cursor {
    0 => GenerationStart(generation),
    1 => At { generation, epoch, offset },
    2 => EpochEnd { generation, epoch },
});

/// Cursors of one generation compare by where they stand. Those of
/// different generations are ordered only by registry history.
impl PartialOrd for Cursor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let place = |cursor: &Self| match *cursor {
            Self::GenerationStart(_) => (0, 0),
            Self::At { epoch, offset, .. } => (epoch.get(), offset.get()),
            // Past every offset an epoch can have.
            Self::EpochEnd { epoch, .. } => (epoch.get(), u64::MAX),
        };
        (self.generation() == other.generation()).then(|| place(self).cmp(&place(other)))
    }
}

impl Cursor {
    /// The generation the cursor belongs to.
    pub fn generation(&self) -> GenerationId {
        match *self {
            Self::GenerationStart(generation)
            | Self::At { generation, .. }
            | Self::EpochEnd { generation, .. } => generation,
        }
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GenerationStart(generation) => write!(f, "{generation}:0:0"),
            Self::At {
                generation,
                epoch,
                offset,
            } => write!(f, "{generation}:{epoch}:{offset}"),
            Self::EpochEnd { generation, epoch } => write!(f, "{generation}:{epoch}:end"),
        }
    }
}

/// A cursor string that is malformed regardless of registry state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParseCursorError;

impl fmt::Display for ParseCursorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cursor is not GENERATION:EPOCH:OFFSET")
    }
}

impl std::error::Error for ParseCursorError {}

impl FromStr for Cursor {
    type Err = ParseCursorError;

    /// Accepts exactly the strings [`Cursor`] formats, so a cursor has one
    /// textual form and clients can compare them as opaque tokens.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut parts = text.split(':');
        let (Some(generation), Some(epoch), Some(offset), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ParseCursorError);
        };
        let generation: GenerationId = generation.parse().map_err(|_| ParseCursorError)?;
        let epoch = parse_canonical_u64(epoch).ok_or(ParseCursorError)?;
        if epoch == 0 {
            return if offset == "0" {
                Ok(Self::GenerationStart(generation))
            } else {
                Err(ParseCursorError)
            };
        }
        let epoch = u32::try_from(epoch)
            .ok()
            .and_then(Epoch::new)
            .ok_or(ParseCursorError)?;
        if offset == "end" {
            return Ok(Self::EpochEnd { generation, epoch });
        }
        let offset = parse_canonical_u64(offset)
            .and_then(Offset::new)
            .ok_or(ParseCursorError)?;
        Ok(Self::At {
            generation,
            epoch,
            offset,
        })
    }
}

crate::codec_enum!(Cursor {
    0 => GenerationStart(generation),
    1 => At { generation, epoch, offset },
    2 => EpochEnd { generation, epoch },
});

#[cfg(test)]
mod tests {
    use super::*;

    const GENERATION: &str = "7d91aa3f8e6d4920b65a741ac5500cef";

    fn generation() -> GenerationId {
        GENERATION.parse().expect("valid")
    }

    fn position(epoch: u32, offset: u64) -> Position {
        Position::new(
            generation(),
            Epoch::new(epoch).expect("epoch"),
            Offset::new(offset).expect("offset"),
        )
        .expect("record position")
    }

    #[test]
    fn cursors_of_one_generation_compare_by_where_they_stand() {
        let generation = |byte| GenerationId([byte; 16]);
        let at = |epoch, offset| Cursor::At {
            generation: generation(1),
            epoch: Epoch::new(epoch).expect("epoch"),
            offset: Offset::new(offset).expect("offset"),
        };
        let end = |epoch| Cursor::EpochEnd {
            generation: generation(1),
            epoch: Epoch::new(epoch).expect("epoch"),
        };
        let start = Cursor::GenerationStart(generation(1));
        let order = [start, at(1, 0), at(1, 7), end(1), at(2, 0), at(2, 1)];
        assert!(order.is_sorted_by(|a, b| a < b));
        let other = Cursor::GenerationStart(generation(2));
        assert_eq!(start.partial_cmp(&other), None);
        for cursor in order {
            assert_eq!(Cursor::from_slice(&cursor.to_bytes()), Ok(cursor));
        }
    }

    #[test]
    fn sequence_packs_epoch_above_a_40_bit_offset() {
        // The acknowledgement example of the client protocol.
        assert_eq!(position(7, 42).seq(), 7_696_581_394_474);
        assert_eq!(position(1, 1).seq(), (1 << 40) | 1);
        assert_eq!(position(0x00ff_ffff, 0xff_ffff_ffff).seq(), u64::MAX);
        assert_eq!(
            stream_name(ShardId(17), generation()),
            "shard-17-7d91aa3f8e6d4920b65a741ac5500cef"
        );
        assert_eq!(
            position(7, 42).to_string(),
            "7d91aa3f8e6d4920b65a741ac5500cef:7:42"
        );
    }

    #[test]
    fn a_record_position_has_neither_epoch_nor_offset_zero() {
        assert_eq!(
            Position::new(generation(), Epoch::FIRST, Offset::ZERO),
            None
        );
        let encoded = position(7, 42).to_bytes();
        assert_eq!(encoded.len(), 24);
        assert_eq!(encoded[..16], generation().0);
        assert_eq!(encoded[16..], 7_696_581_394_474_u64.to_le_bytes());
        assert_eq!(Position::from_slice(&encoded), Ok(position(7, 42)));

        for seq in [0, 42, 7 << 40] {
            assert_eq!(Position::from_seq(generation(), seq), None, "{seq:#x}");
            let mut bad = generation().0.to_vec();
            bad.extend_from_slice(&seq.to_le_bytes());
            assert_eq!(
                Position::from_slice(&bad),
                Err(DecodeError::InvalidValue("record position"))
            );
        }
        assert_eq!(
            Position::from_seq(generation(), u64::MAX),
            Some(position(0x00ff_ffff, 0xff_ffff_ffff))
        );
    }

    #[test]
    fn positions_compare_only_within_a_generation() {
        assert!(position(1, 9) < position(2, 1));
        assert!(position(2, 1) < position(2, 2));
        let other = Position::new(GenerationId([0; 16]), Epoch::FIRST, Offset::MAX)
            .expect("record position");
        assert_eq!(position(1, 1).partial_cmp(&other), None);
        assert!(position(1, 1) != other);
    }

    #[test]
    fn cursors_round_trip_as_exact_strings() {
        let cases = [
            (
                format!("{GENERATION}:0:0"),
                Cursor::GenerationStart(generation()),
            ),
            (format!("{GENERATION}:7:42"), position(7, 42).cursor()),
            (
                format!("{GENERATION}:7:0"),
                Cursor::At {
                    generation: generation(),
                    epoch: Epoch::new(7).expect("epoch"),
                    offset: Offset::ZERO,
                },
            ),
            (
                format!("{GENERATION}:7:end"),
                Cursor::EpochEnd {
                    generation: generation(),
                    epoch: Epoch::new(7).expect("epoch"),
                },
            ),
            (
                format!("{GENERATION}:16777215:1099511627775"),
                position(0x00ff_ffff, 0xff_ffff_ffff).cursor(),
            ),
            // Epoch 8192 is where the packed sequence leaves the range a
            // JavaScript number can hold exactly.
            (format!("{GENERATION}:8192:1"), position(8192, 1).cursor()),
        ];
        for (text, cursor) in cases {
            assert_eq!(text.parse(), Ok(cursor), "{text}");
            assert_eq!(cursor.to_string(), text);
            assert_eq!(Cursor::from_slice(&cursor.to_bytes()), Ok(cursor));
        }
    }

    #[test]
    fn malformed_cursors_are_rejected() {
        for bad in [
            String::new(),
            GENERATION.to_owned(),
            format!("{GENERATION}:7"),
            format!("{GENERATION}:7:42:1"),
            format!("{GENERATION}:07:42"),
            format!("{GENERATION}:7:042"),
            format!("{GENERATION}:7:+42"),
            format!("{GENERATION}:7: 42"),
            format!("{GENERATION}:7:END"),
            format!("{GENERATION}:0:1"),
            format!("{GENERATION}:0:end"),
            format!("{GENERATION}:16777216:1"),
            format!("{GENERATION}:7:1099511627776"),
            format!("{}:7:42", GENERATION.to_uppercase()),
            format!("{}:7:42", &GENERATION[1..]),
        ] {
            assert_eq!(bad.parse::<Cursor>(), Err(ParseCursorError), "{bad:?}");
        }
    }
}
