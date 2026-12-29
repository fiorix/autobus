//! Identifiers shared by every component.

use std::fmt;
use std::str::FromStr;

use crate::codec::{Decode, DecodeError, Encode, Reader};

macro_rules! numeric_id {
    ($(#[$doc:meta])* $name:ident($inner:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(pub $inner);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl Encode for $name {
            fn encode(&self, out: &mut Vec<u8>) {
                self.0.encode(out);
            }
        }

        impl Decode for $name {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(Self(<$inner>::decode(reader)?))
            }
        }
    };
}

numeric_id! {
    /// Permanent identity of a node, allocated by the registry at admission.
    NodeId(u64)
}

numeric_id! {
    /// A shard: the unit of ordering, placement and failover.
    ShardId(u32)
}

numeric_id! {
    /// A slot of the registry log.
    Slot(u64)
}

numeric_id! {
    /// A member of the consensus group. It is mapped to a [`NodeId`] by the
    /// registry and replaced when a node rejoins consensus with its store
    /// intact.
    ReplicaId(u32)
}

/// Why a textual identifier was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParseIdError(pub(crate) &'static str);

impl fmt::Display for ParseIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ParseIdError {}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn parse_lower_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let mut out = [0; N];
    let (pairs, _) = digits.as_chunks::<2>();
    for (byte, &[hi, lo]) in out.iter_mut().zip(pairs) {
        *byte = hex_digit(hi)? << 4 | hex_digit(lo)?;
    }
    Some(out)
}

fn write_lower_hex(bytes: &[u8], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for byte in bytes {
        write!(f, "{byte:02x}")?;
    }
    Ok(())
}

/// A recovery generation: the namespace of positions and incarnations,
/// created at init and again by each offline cluster recovery.
///
/// The value is random. Generations are ordered by the predecessor links the
/// registry records, never by comparing identifiers; the `Ord` of this type
/// exists only to give maps and encodings one canonical order.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct GenerationId(pub [u8; 16]);

impl GenerationId {
    /// Length of the textual form: 32 lowercase hexadecimal digits.
    pub const TEXT_LEN: usize = 32;
}

impl fmt::Display for GenerationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_lower_hex(&self.0, f)
    }
}

impl fmt::Debug for GenerationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GenerationId({self})")
    }
}

impl FromStr for GenerationId {
    type Err = ParseIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_lower_hex(text)
            .map(Self)
            .ok_or(ParseIdError("generation is not 32 lowercase hex digits"))
    }
}

impl Encode for GenerationId {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
}

impl Decode for GenerationId {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Self(reader.array()?))
    }
}

/// An epoch of one shard within a generation: one sequencer incarnation and
/// a fixed replica set. Epochs start at 1 and occupy 24 bits.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Epoch(u32);

impl Epoch {
    /// Bits an epoch occupies in a packed sequence.
    pub const BITS: u32 = 24;
    /// The first epoch of a shard in a generation.
    pub const FIRST: Self = Self(1);
    /// The last epoch a shard can be assigned in a generation.
    pub const MAX: Self = Self((1 << Self::BITS) - 1);

    /// Returns the epoch `value`, or `None` outside `1..=MAX`.
    pub const fn new(value: u32) -> Option<Self> {
        if value >= 1 && value <= Self::MAX.0 {
            Some(Self(value))
        } else {
            None
        }
    }

    /// The epoch number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// The following epoch, or `None` once the field is exhausted. Epochs
    /// never wrap.
    pub const fn next(self) -> Option<Self> {
        Self::new(self.0 + 1)
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Encode for Epoch {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
}

impl Decode for Epoch {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Self::new(u32::decode(reader)?).ok_or(DecodeError::InvalidValue("epoch out of range"))
    }
}

/// An offset within an epoch, occupying 40 bits. Records start at 1; zero
/// is the point before the first record, and the value of an empty tail.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Offset(u64);

impl Offset {
    /// Bits an offset occupies in a packed sequence.
    pub const BITS: u32 = 40;
    /// Before the first record of an epoch.
    pub const ZERO: Self = Self(0);
    /// The last offset an epoch can hold.
    pub const MAX: Self = Self((1 << Self::BITS) - 1);

    /// Returns the offset `value`, or `None` above `MAX`.
    pub const fn new(value: u64) -> Option<Self> {
        if value <= Self::MAX.0 {
            Some(Self(value))
        } else {
            None
        }
    }

    /// The offset number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The following offset, or `None` once the field is exhausted. Offsets
    /// never wrap; a new epoch is allocated before this happens.
    pub const fn next(self) -> Option<Self> {
        Self::new(self.0 + 1)
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Encode for Offset {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
}

impl Decode for Offset {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Self::new(u64::decode(reader)?).ok_or(DecodeError::InvalidValue("offset out of range"))
    }
}

macro_rules! byte_id {
    ($(#[$doc:meta])* $name:ident($len:literal)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(pub [u8; $len]);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write_lower_hex(&self.0, f)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({})"), self)
            }
        }

        impl Encode for $name {
            fn encode(&self, out: &mut Vec<u8>) {
                self.0.encode(out);
            }
        }

        impl Decode for $name {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(Self(reader.array()?))
            }
        }
    };
}

byte_id! {
    /// The logical cluster. It stays the same across recovery generations.
    ClusterId(16)
}

impl FromStr for ClusterId {
    type Err = ParseIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        parse_lower_hex(text)
            .map(Self)
            .ok_or(ParseIdError("cluster id is not 32 lowercase hex digits"))
    }
}

byte_id! {
    /// The Ed25519 public key pinned to a node at admission.
    NodeKey(32)
}

byte_id! {
    /// The Ed25519 public key of a client: the raw bytes of a NATS user
    /// NKey.
    ClientKey(32)
}

byte_id! {
    /// Names a join token. It is public: the registry holds it beside the
    /// hash of the token's secret.
    TokenId(16)
}

/// A join token as an admin hands it to a new node: the cluster it is
/// for, the token's name and its secret.
///
/// The text form is the three values in lowercase hexadecimal, joined by
/// dots. Only the hash of the secret ever enters the registry.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct JoinToken {
    /// The cluster the token admits to.
    pub cluster: ClusterId,
    /// The token's name.
    pub token: TokenId,
    /// The secret, 32 random bytes.
    pub secret: [u8; 32],
}

impl fmt::Display for JoinToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.", self.cluster, self.token)?;
        write_lower_hex(&self.secret, f)
    }
}

// The secret stays out of logs and panic messages.
impl fmt::Debug for JoinToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JoinToken({}.{}.<secret>)", self.cluster, self.token)
    }
}

impl FromStr for JoinToken {
    type Err = ParseIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const ERROR: ParseIdError =
            ParseIdError("a join token is <cluster id>.<token id>.<secret> in lowercase hex");
        let mut parts = text.split('.');
        let (Some(cluster), Some(token), Some(secret), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ERROR);
        };
        Ok(Self {
            cluster: ClusterId(parse_lower_hex(cluster).ok_or(ERROR)?),
            token: TokenId(parse_lower_hex(token).ok_or(ERROR)?),
            secret: parse_lower_hex(secret).ok_or(ERROR)?,
        })
    }
}

macro_rules! bit_set {
    (
        $(#[$doc:meta])* $name:ident: $what:literal {
            $( $(#[$flag_doc:meta])* $flag:ident = $bit:literal ),+ $(,)?
        }
    ) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(u8);

        impl $name {
            /// The empty set.
            pub const NONE: Self = Self(0);
            $( $(#[$flag_doc])* pub const $flag: Self = Self($bit); )+
            /// Every member.
            pub const ALL: Self = Self(0 $(| $bit)+);

            /// Returns the set with these bits, or `None` if one is not a
            /// member.
            pub const fn from_bits(bits: u8) -> Option<Self> {
                if bits & !Self::ALL.0 == 0 {
                    Some(Self(bits))
                } else {
                    None
                }
            }

            /// The members as bits.
            pub const fn bits(self) -> u8 {
                self.0
            }

            /// Whether every member of `other` is in `self`.
            pub const fn contains(self, other: Self) -> bool {
                self.0 & other.0 == other.0
            }

            /// The members of either set.
            pub const fn union(self, other: Self) -> Self {
                Self(self.0 | other.0)
            }
        }

        impl Encode for $name {
            fn encode(&self, out: &mut Vec<u8>) {
                self.0.encode(out);
            }
        }

        impl Decode for $name {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Self::from_bits(reader.u8()?).ok_or(DecodeError::InvalidValue($what))
            }
        }
    };
}

bit_set! {
    /// What a client key may do. No permission implies another.
    Permissions: "permissions" {
        /// Append records to queues.
        PUBLISH = 1,
        /// Read queues and cluster information.
        READ = 2,
        /// Change membership, credentials and configuration.
        ADMIN = 4,
    }
}

bit_set! {
    /// What a node may be assigned.
    Roles: "roles" {
        /// Hold replicas of shard epochs.
        STORAGE = 1,
        /// Sequence shard epochs.
        SEQUENCER = 2,
    }
}

bit_set! {
    /// The ways a voter and a node reach each other. A report of a silent
    /// node names the ones that failed.
    Paths: "paths" {
        /// The link the node dialed, which carries its heartbeats.
        HEARTBEAT = 1,
        /// The link the voter dialed, which carries its probes.
        PROBE = 2,
        /// A new connection with a new handshake.
        FRESH_DIAL = 4,
    }
}

/// The key of one shard epoch. Every assignment, store, commit, seal,
/// journal, index, repair and trim record is scoped by it.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct EpochKey {
    /// The generation that owns the epoch.
    pub generation: GenerationId,
    /// The shard.
    pub shard: ShardId,
    /// The epoch of that shard.
    pub epoch: Epoch,
}

crate::codec_struct!(EpochKey {
    generation,
    shard,
    epoch
});

impl fmt::Display for EpochKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.generation, self.shard, self.epoch)
    }
}

/// One run of a node process: a node within a generation at the registry
/// slot where its boot was applied. A restart is always a new incarnation.
///
/// Slots go on from one generation of the cluster to the next, so of two
/// boots of a node the one with the higher slot is the later one, whatever
/// their generations. The order of this type starts with the ID of the
/// generation and says nothing about time.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Incarnation {
    /// The generation the node booted into.
    pub generation: GenerationId,
    /// The node.
    pub node: NodeId,
    /// The registry slot that applied the boot.
    pub boot_slot: Slot,
}

crate::codec_struct!(Incarnation {
    generation,
    node,
    boot_slot
});

impl fmt::Display for Incarnation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.generation, self.node, self.boot_slot)
    }
}

/// One member of a shard epoch as its assignment names it: the epoch, the
/// incarnation that sequences it and the replica incarnation.
///
/// Membership is fixed when the epoch is created. A later boot of the same
/// node can answer for the member's stored data, but it never takes the
/// member's place for new writes.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Member {
    /// The epoch.
    pub key: EpochKey,
    /// The sequencer incarnation of the epoch.
    pub sequencer: Incarnation,
    /// The replica incarnation named by the assignment.
    pub replica: Incarnation,
}

crate::codec_struct!(Member {
    key,
    sequencer,
    replica
});

/// Parses a decimal number written without sign, padding or leading zeros,
/// so that every value has exactly one textual form.
pub(crate) fn parse_canonical_u64(text: &str) -> Option<u64> {
    let digits = text.as_bytes();
    let canonical = match digits {
        [] => false,
        [b'0'] => true,
        [b'0', ..] => false,
        _ => digits.iter().all(u8::is_ascii_digit),
    };
    if canonical { text.parse().ok() } else { None }
}

impl FromStr for Incarnation {
    type Err = ParseIdError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const ERROR: ParseIdError = ParseIdError("incarnation is not GENERATION:NODE:SLOT");
        let mut parts = text.split(':');
        let (Some(generation), Some(node), Some(slot), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ERROR);
        };
        Ok(Self {
            generation: generation.parse()?,
            node: NodeId(parse_canonical_u64(node).ok_or(ERROR)?),
            boot_slot: Slot(parse_canonical_u64(slot).ok_or(ERROR)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_join_token_is_three_hex_values_and_hides_its_secret() {
        let token = JoinToken {
            cluster: ClusterId([0x22; 16]),
            token: TokenId([0x77; 16]),
            secret: [0xcd; 32],
        };
        let text = token.to_string();
        assert_eq!(
            text,
            format!(
                "{}.{}.{}",
                "22".repeat(16),
                "77".repeat(16),
                "cd".repeat(32)
            )
        );
        assert_eq!(text.parse(), Ok(token));
        assert!(!format!("{token:?}").contains("cdcd"));
        for bad in [
            "",
            "22.77.cd",
            &text[..text.len() - 2],
            &format!("{text}.00"),
            &text.to_uppercase(),
            &text.replace('.', ":"),
        ] {
            assert!(bad.parse::<JoinToken>().is_err(), "{bad}");
        }
    }

    #[test]
    fn liveness_paths_are_a_closed_set() {
        let both = Paths::HEARTBEAT.union(Paths::PROBE);
        assert!(both.contains(Paths::PROBE) && !both.contains(Paths::FRESH_DIAL));
        assert_eq!(Paths::from_slice(&both.to_bytes()), Ok(both));
        assert_eq!(Paths::ALL.bits(), 7);
        assert!(Paths::from_slice(&[8]).is_err());
    }

    const GENERATION: &str = "7d91aa3f8e6d4920b65a741ac5500cef";

    #[test]
    fn generation_text_is_32_lowercase_hex_digits() {
        let generation: GenerationId = GENERATION.parse().expect("valid");
        assert_eq!(generation.0[0], 0x7d);
        assert_eq!(generation.0[15], 0xef);
        assert_eq!(generation.to_string(), GENERATION);
        assert_eq!(generation.to_bytes(), generation.0);

        for bad in [
            "",
            "7D91AA3F8E6D4920B65A741AC5500CEF",
            "7d91aa3f8e6d4920b65a741ac5500ce",
            "7d91aa3f8e6d4920b65a741ac5500cef0",
            "7d91aa3f8e6d4920b65a741ac5500ceg",
            "+d91aa3f8e6d4920b65a741ac5500cef",
        ] {
            assert!(bad.parse::<GenerationId>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn epoch_and_offset_stay_inside_their_bit_fields() {
        assert_eq!(Epoch::new(0), None);
        assert_eq!(Epoch::new(1), Some(Epoch::FIRST));
        assert_eq!(Epoch::MAX.get(), 0x00ff_ffff);
        assert_eq!(Epoch::new(0x0100_0000), None);
        assert_eq!(Epoch::MAX.next(), None);
        assert_eq!(Epoch::FIRST.next().map(Epoch::get), Some(2));

        assert_eq!(Offset::new(0), Some(Offset::ZERO));
        assert_eq!(Offset::MAX.get(), 0xff_ffff_ffff);
        assert_eq!(Offset::new(1 << 40), None);
        assert_eq!(Offset::MAX.next(), None);

        assert_eq!(
            Epoch::from_slice(&[0, 0, 0, 0]),
            Err(DecodeError::InvalidValue("epoch out of range"))
        );
        assert_eq!(
            Offset::from_slice(&[0, 0, 0, 0, 0, 1, 0, 0]),
            Err(DecodeError::InvalidValue("offset out of range"))
        );
    }

    #[test]
    fn incarnation_round_trips_through_text() {
        let text = format!("{GENERATION}:12:3456");
        let incarnation: Incarnation = text.parse().expect("valid");
        assert_eq!(incarnation.node, NodeId(12));
        assert_eq!(incarnation.boot_slot, Slot(3456));
        assert_eq!(incarnation.to_string(), text);

        for bad in [
            format!("{GENERATION}:12"),
            format!("{GENERATION}:12:3456:7"),
            format!("{GENERATION}:012:3456"),
            format!("{GENERATION}:+12:3456"),
            format!("{GENERATION}::3456"),
        ] {
            assert!(bad.parse::<Incarnation>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn bit_sets_reject_unknown_bits() {
        assert_eq!(Permissions::ALL.bits(), 7);
        assert!(Permissions::ALL.contains(Permissions::ADMIN));
        assert!(!Permissions::ADMIN.contains(Permissions::PUBLISH));
        assert_eq!(
            Permissions::PUBLISH.union(Permissions::READ),
            Permissions::from_bits(3).expect("members")
        );
        assert_eq!(Permissions::from_bits(8), None);
        assert_eq!(
            Permissions::from_slice(&[8]),
            Err(DecodeError::InvalidValue("permissions"))
        );
        assert_eq!(Roles::ALL.to_bytes(), [3]);
        assert_eq!(
            Roles::from_slice(&[4]),
            Err(DecodeError::InvalidValue("roles"))
        );
    }

    #[test]
    fn byte_ids_are_raw_and_print_as_hex() {
        let key = ClientKey([0xa5; 32]);
        assert_eq!(key.to_bytes(), [0xa5; 32]);
        assert_eq!(key.to_string(), "a5".repeat(32));
        assert_eq!(
            format!(
                "{:?}",
                "01".repeat(16).parse::<ClusterId>().expect("a cluster id")
            ),
            format!("ClusterId({})", "01".repeat(16))
        );
    }

    #[test]
    fn epoch_key_encodes_generation_shard_and_epoch_in_order() {
        let key = EpochKey {
            generation: GenerationId([0xab; 16]),
            shard: ShardId(17),
            epoch: Epoch::new(7).expect("in range"),
        };
        let mut expected = vec![0xab; 16];
        expected.extend_from_slice(&[17, 0, 0, 0, 7, 0, 0, 0]);
        assert_eq!(key.to_bytes(), expected);
        assert_eq!(EpochKey::from_slice(&expected), Ok(key));
    }
}
