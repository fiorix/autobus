//! Canonical binary encoding.
//!
//! One value has exactly one encoding, so equal state produces equal bytes
//! on every node and a digest of those bytes can be compared across the
//! cluster. The rules:
//!
//! - integers are fixed width and little-endian;
//! - a boolean is one byte, 0 or 1;
//! - identifiers are raw fixed-width bytes;
//! - an enum is a single tag byte in schema order followed by its fields;
//! - variable data carries a `u32` count of bytes or elements;
//! - sequences keep their order, maps and sets are sorted by key and never
//!   repeat one;
//! - a struct is its fields in schema order with no padding.
//!
//! Decoding rejects every input that encoding could not have produced.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;

/// A value with a canonical encoding.
pub trait Encode {
    /// Appends the canonical encoding of `self` to `out`.
    ///
    /// # Panics
    ///
    /// Panics if a variable-length field holds more than `u32::MAX` bytes or
    /// elements. Message and snapshot limits keep every field far below that.
    fn encode(&self, out: &mut Vec<u8>);

    /// Returns the canonical encoding of `self`.
    fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}

/// A value that can be read back from its canonical encoding.
pub trait Decode: Sized {
    /// Reads one value from the front of `reader`.
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError>;

    /// Decodes a value that must span all of `input`.
    fn from_slice(input: &[u8]) -> Result<Self, DecodeError> {
        let mut reader = Reader::new(input);
        let value = Self::decode(&mut reader)?;
        reader.finish()?;
        Ok(value)
    }

    /// Decodes a value that must span all of `input`. Byte strings in the
    /// result share the allocation of `input` instead of copying it.
    fn from_bytes(input: &Bytes) -> Result<Self, DecodeError> {
        let mut reader = Reader::shared(input);
        let value = Self::decode(&mut reader)?;
        reader.finish()?;
        Ok(value)
    }
}

/// Why an input is not a canonical encoding of the requested type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    /// The input ended before the value did.
    UnexpectedEnd {
        /// Bytes the next field required.
        needed: usize,
        /// Bytes that were left.
        remaining: usize,
    },
    /// An enum tag outside the schema.
    InvalidTag {
        /// The enum being decoded.
        type_name: &'static str,
        /// The tag byte found.
        tag: u8,
    },
    /// A boolean byte other than 0 or 1.
    InvalidBool(u8),
    /// A string that is not UTF-8.
    InvalidUtf8,
    /// Map or set keys that are not strictly increasing.
    UnsortedKeys,
    /// A field whose value breaks an invariant of its type.
    InvalidValue(&'static str),
    /// Bytes left over after a complete value.
    TrailingBytes(usize),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::UnexpectedEnd { needed, remaining } => {
                write!(f, "input ended: needed {needed} bytes, {remaining} left")
            }
            Self::InvalidTag { type_name, tag } => {
                write!(f, "invalid tag {tag} for {type_name}")
            }
            Self::InvalidBool(byte) => write!(f, "invalid boolean byte {byte}"),
            Self::InvalidUtf8 => f.write_str("string is not UTF-8"),
            Self::UnsortedKeys => f.write_str("keys are not strictly increasing"),
            Self::InvalidValue(what) => write!(f, "invalid value: {what}"),
            Self::TrailingBytes(count) => write!(f, "{count} trailing bytes"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// A cursor over encoded input.
#[derive(Debug)]
pub struct Reader<'a> {
    rest: &'a [u8],
    // When set, `rest` lies inside this buffer and byte strings are returned
    // as slices of it.
    parent: Option<&'a Bytes>,
}

impl<'a> Reader<'a> {
    /// Reads from a borrowed slice. Byte strings are copied out of it.
    pub fn new(input: &'a [u8]) -> Self {
        Self {
            rest: input,
            parent: None,
        }
    }

    /// Reads from a shared buffer. Byte strings alias it.
    pub fn shared(input: &'a Bytes) -> Self {
        Self {
            rest: input,
            parent: Some(input),
        }
    }

    /// Bytes not yet consumed.
    pub fn remaining(&self) -> usize {
        self.rest.len()
    }

    /// Fails unless the whole input was consumed.
    pub fn finish(&self) -> Result<(), DecodeError> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes(self.rest.len()))
        }
    }

    /// Consumes `len` bytes.
    pub fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let Some((head, tail)) = self.rest.split_at_checked(len) else {
            return Err(DecodeError::UnexpectedEnd {
                needed: len,
                remaining: self.rest.len(),
            });
        };
        self.rest = tail;
        Ok(head)
    }

    /// Consumes a fixed-width byte array.
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    /// Consumes one byte.
    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.array::<1>()?[0])
    }

    /// Consumes a `u32` count and checks that at least `unit` bytes per
    /// counted item remain, so a forged count can drive neither a large
    /// allocation nor a long loop.
    pub fn count(&mut self, unit: usize) -> Result<usize, DecodeError> {
        let count = u32::decode(self)? as usize;
        let needed = count.saturating_mul(unit);
        if needed > self.rest.len() {
            return Err(DecodeError::UnexpectedEnd {
                needed,
                remaining: self.rest.len(),
            });
        }
        Ok(count)
    }

    /// Consumes a counted byte string.
    pub fn bytes(&mut self) -> Result<Bytes, DecodeError> {
        let len = self.count(1)?;
        let slice = self.take(len)?;
        Ok(match self.parent {
            Some(parent) => parent.slice_ref(slice),
            None => Bytes::copy_from_slice(slice),
        })
    }
}

/// Appends a `u32` count.
///
/// # Panics
///
/// Panics if `len` exceeds `u32::MAX`.
pub fn encode_count(len: usize, out: &mut Vec<u8>) {
    let count = u32::try_from(len).expect("variable-length field exceeds u32::MAX");
    count.encode(out);
}

macro_rules! impl_uint {
    ($($ty:ty),*) => {$(
        impl Encode for $ty {
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }

        impl Decode for $ty {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(<$ty>::from_le_bytes(reader.array()?))
            }
        }
    )*};
}

impl_uint!(u8, u16, u32, u64, u128);

impl Encode for bool {
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}

impl Decode for bool {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match reader.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            byte => Err(DecodeError::InvalidBool(byte)),
        }
    }
}

impl<const N: usize> Encode for [u8; N] {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self);
    }
}

impl<const N: usize> Decode for [u8; N] {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        reader.array()
    }
}

impl Encode for Bytes {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_count(self.len(), out);
        out.extend_from_slice(self);
    }
}

impl Decode for Bytes {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        reader.bytes()
    }
}

impl Encode for str {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_count(self.len(), out);
        out.extend_from_slice(self.as_bytes());
    }
}

impl Encode for String {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_str().encode(out);
    }
}

impl Decode for String {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let len = reader.count(1)?;
        let bytes = reader.take(len)?;
        match std::str::from_utf8(bytes) {
            Ok(text) => Ok(text.to_owned()),
            Err(_) => Err(DecodeError::InvalidUtf8),
        }
    }
}

impl<T: Encode> Encode for Option<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                value.encode(out);
            }
        }
    }
}

impl<T: Decode> Decode for Option<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match reader.u8()? {
            0 => Ok(None),
            1 => Ok(Some(T::decode(reader)?)),
            tag => Err(DecodeError::InvalidTag {
                type_name: "Option",
                tag,
            }),
        }
    }
}

impl<T: Encode, E: Encode> Encode for Result<T, E> {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Ok(value) => {
                out.push(0);
                value.encode(out);
            }
            Err(error) => {
                out.push(1);
                error.encode(out);
            }
        }
    }
}

impl<T: Decode, E: Decode> Decode for Result<T, E> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match reader.u8()? {
            0 => Ok(Ok(T::decode(reader)?)),
            1 => Ok(Err(E::decode(reader)?)),
            tag => Err(DecodeError::InvalidTag {
                type_name: "Result",
                tag,
            }),
        }
    }
}

impl<T: Encode> Encode for [T] {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_count(self.len(), out);
        for item in self {
            item.encode(out);
        }
    }
}

/// A sequence in its own order. A byte string belongs in [`Bytes`], which
/// has the same encoding and avoids per-byte work.
impl<T: Encode> Encode for Vec<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_slice().encode(out);
    }
}

impl<T: Decode> Decode for Vec<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        // An item encodes to at least one byte, which bounds the count by
        // the input. The reservation is bounded in bytes as well: an item
        // in memory can be far larger than its encoding.
        let count = reader.count(1)?;
        let item_size = std::mem::size_of::<T>().max(1);
        let mut items = Vec::with_capacity(count.min(reader.remaining() / item_size));
        for _ in 0..count {
            items.push(T::decode(reader)?);
        }
        Ok(items)
    }
}

impl<K: Encode, V: Encode> Encode for BTreeMap<K, V> {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_count(self.len(), out);
        for (key, value) in self {
            key.encode(out);
            value.encode(out);
        }
    }
}

impl<K: Decode + Ord, V: Decode> Decode for BTreeMap<K, V> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let count = reader.count(1)?;
        let mut map = BTreeMap::new();
        for _ in 0..count {
            let key = K::decode(reader)?;
            if map.last_key_value().is_some_and(|(last, _)| *last >= key) {
                return Err(DecodeError::UnsortedKeys);
            }
            map.insert(key, V::decode(reader)?);
        }
        Ok(map)
    }
}

impl<T: Encode> Encode for BTreeSet<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_count(self.len(), out);
        for item in self {
            item.encode(out);
        }
    }
}

impl<T: Decode + Ord> Decode for BTreeSet<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let count = reader.count(1)?;
        let mut set = BTreeSet::new();
        for _ in 0..count {
            let item = T::decode(reader)?;
            if set.last().is_some_and(|last| *last >= item) {
                return Err(DecodeError::UnsortedKeys);
            }
            set.insert(item);
        }
        Ok(set)
    }
}

macro_rules! impl_tuple {
    ($($name:ident),+) => {
        impl<$($name: Encode),+> Encode for ($($name,)+) {
            fn encode(&self, out: &mut Vec<u8>) {
                #[allow(non_snake_case)]
                let ($($name,)+) = self;
                $($name.encode(out);)+
            }
        }

        impl<$($name: Decode),+> Decode for ($($name,)+) {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(($($name::decode(reader)?,)+))
            }
        }
    };
}

impl_tuple!(A, B);
impl_tuple!(A, B, C);
impl_tuple!(A, B, C, D);

impl<T: Encode + ?Sized> Encode for &T {
    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
}

impl<T: Encode + ?Sized> Encode for Box<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
}

impl<T: Decode> Decode for Box<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Box::new(T::decode(reader)?))
    }
}

/// Encoded as the value it shares.
impl<T: Encode + ?Sized> Encode for Arc<T> {
    fn encode(&self, out: &mut Vec<u8>) {
        (**self).encode(out);
    }
}

impl<T: Decode> Decode for Arc<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Arc::new(T::decode(reader)?))
    }
}

/// Implements [`Encode`] and [`Decode`] for a struct with named fields.
///
/// The fields are written in the order listed, which is the schema order of
/// the type and must never be rearranged once data has been written.
///
/// ```
/// use autobus_core::codec::{Decode, Encode};
///
/// #[derive(Debug, PartialEq)]
/// struct Range {
///     first: u64,
///     last: u64,
/// }
/// autobus_core::codec_struct!(Range { first, last });
///
/// let range = Range { first: 3, last: 9 };
/// assert_eq!(Range::from_slice(&range.to_bytes()), Ok(range));
/// ```
#[macro_export]
macro_rules! codec_struct {
    ($name:ident { $($field:ident),* $(,)? }) => {
        impl $crate::codec::Encode for $name {
            fn encode(&self, out: &mut ::std::vec::Vec<u8>) {
                $( $crate::codec::Encode::encode(&self.$field, out); )*
            }
        }

        impl $crate::codec::Decode for $name {
            fn decode(
                reader: &mut $crate::codec::Reader<'_>,
            ) -> ::core::result::Result<Self, $crate::codec::DecodeError> {
                ::core::result::Result::Ok(Self {
                    $( $field: $crate::codec::Decode::decode(reader)?, )*
                })
            }
        }
    };
}

/// Implements [`Encode`] and [`Decode`] for an enum.
///
/// Each variant is listed with its tag byte. Tags follow schema order: a
/// new variant takes the next unused tag and an existing tag is never
/// reused or renumbered. Unit, tuple and struct variants are supported;
/// tuple fields are given placeholder names.
///
/// ```
/// use autobus_core::codec::{Decode, Encode};
///
/// #[derive(Debug, PartialEq)]
/// enum Gap {
///     Trimmed,
///     Loss { first: u64, last: Option<u64> },
///     Boundary(u32),
/// }
/// autobus_core::codec_enum!(Gap {
///     0 => Trimmed,
///     1 => Loss { first, last },
///     2 => Boundary(generation),
/// });
///
/// let gap = Gap::Loss { first: 7, last: None };
/// assert_eq!(gap.to_bytes(), [1, 7, 0, 0, 0, 0, 0, 0, 0, 0]);
/// assert_eq!(Gap::from_slice(&gap.to_bytes()), Ok(gap));
/// ```
#[macro_export]
macro_rules! codec_enum {
    ($name:ident {
        $(
            $tag:literal => $variant:ident
            $( ( $($tuple_field:ident),+ $(,)? ) )?
            $( { $($struct_field:ident),+ $(,)? } )?
        ),+ $(,)?
    }) => {
        impl $crate::codec::Encode for $name {
            fn encode(&self, out: &mut ::std::vec::Vec<u8>) {
                match self {
                    $(
                        Self::$variant
                        $( ( $($tuple_field),+ ) )?
                        $( { $($struct_field),+ } )?
                        => {
                            out.push($tag);
                            $( $( $crate::codec::Encode::encode($tuple_field, out); )+ )?
                            $( $( $crate::codec::Encode::encode($struct_field, out); )+ )?
                        }
                    )+
                }
            }
        }

        impl $crate::codec::Decode for $name {
            fn decode(
                reader: &mut $crate::codec::Reader<'_>,
            ) -> ::core::result::Result<Self, $crate::codec::DecodeError> {
                match reader.u8()? {
                    $(
                        $tag => ::core::result::Result::Ok(
                            Self::$variant
                            $( ( $( {
                                let $tuple_field = $crate::codec::Decode::decode(reader)?;
                                $tuple_field
                            } ),+ ) )?
                            $( { $( $struct_field: $crate::codec::Decode::decode(reader)? ),+ } )?
                        ),
                    )+
                    tag => ::core::result::Result::Err($crate::codec::DecodeError::InvalidTag {
                        type_name: ::core::stringify!($name),
                        tag,
                    }),
                }
            }
        }
    };
}

/// What the tests of everything that is sent or stored check of its bytes.
#[cfg(test)]
pub(crate) mod fixed {
    use std::any::type_name;
    use std::collections::BTreeSet;
    use std::fmt::Debug;

    use super::{Decode, DecodeError, Encode};
    use crate::hash::xxh64;

    /// Checks that each of `samples` is read as it was written, and that their
    /// bytes are those that `sum` was taken of.
    #[track_caller]
    pub(crate) fn assert_bytes<T: Encode + Decode + PartialEq + Debug>(samples: &[T], sum: u64) {
        let mut all = Vec::new();
        for sample in samples {
            let encoded = sample.to_bytes();
            assert_eq!(T::from_slice(&encoded).as_ref(), Ok(sample));
            all.extend(encoded);
        }
        let found = xxh64(&all, 0);
        assert!(
            found == sum,
            "{found:#018x} for {}: during an update the nodes of a cluster run different \
             binaries, and each has to read what the other says. Take the change back, or give \
             the messages between nodes a new version, in which alone it is used.",
            type_name::<T>()
        );
    }

    /// Checks that there is one of every variant among `samples`.
    #[track_caller]
    pub(crate) fn assert_complete<T: Encode + Decode>(samples: &[T]) {
        // Behind a tag that is known, something is missing.
        let is_known = |tag: &u8| {
            let read = T::from_slice(&[*tag]);
            !matches!(read, Err(DecodeError::InvalidTag { .. }))
        };
        let known: BTreeSet<u8> = (0..=u8::MAX).filter(is_known).collect();
        let seen: BTreeSet<u8> = samples.iter().map(|value| value.to_bytes()[0]).collect();
        let missing = &known - &seen;
        assert!(missing.is_empty(), "{}: {missing:?}", type_name::<T>());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<T: Encode + Decode + PartialEq + fmt::Debug>(value: T, expected: &[u8]) {
        assert_eq!(value.to_bytes(), expected);
        assert_eq!(T::from_slice(expected), Ok(value));
    }

    #[test]
    fn integers_are_fixed_width_little_endian() {
        round_trip(0x12u8, &[0x12]);
        round_trip(0x1234u16, &[0x34, 0x12]);
        round_trip(0x1234_5678u32, &[0x78, 0x56, 0x34, 0x12]);
        round_trip(1u64 << 40, &[0, 0, 0, 0, 0, 1, 0, 0]);
        round_trip(
            1u128 << 120,
            &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
        );
    }

    #[test]
    fn booleans_and_options_accept_only_their_tags() {
        round_trip(true, &[1]);
        round_trip(false, &[0]);
        assert_eq!(bool::from_slice(&[2]), Err(DecodeError::InvalidBool(2)));
        round_trip(Some(7u8), &[1, 7]);
        round_trip(None::<u8>, &[0]);
        round_trip(Ok::<u8, bool>(7), &[0, 7]);
        round_trip(Err::<u8, bool>(true), &[1, 1]);
        assert_eq!(
            <Result<u8, bool>>::from_slice(&[2, 0]),
            Err(DecodeError::InvalidTag {
                type_name: "Result",
                tag: 2
            })
        );
        assert_eq!(
            Option::<u8>::from_slice(&[2, 7]),
            Err(DecodeError::InvalidTag {
                type_name: "Option",
                tag: 2
            })
        );
    }

    #[test]
    fn variable_data_carries_a_u32_count() {
        round_trip(Bytes::from_static(b"ab"), &[2, 0, 0, 0, b'a', b'b']);
        round_trip("hi".to_owned(), &[2, 0, 0, 0, b'h', b'i']);
        round_trip(vec![1u16, 2], &[2, 0, 0, 0, 1, 0, 2, 0]);
        round_trip((1u8, true), &[1, 1]);
        round_trip([9u8, 8, 7], &[9, 8, 7]);
        assert_eq!(
            String::from_slice(&[1, 0, 0, 0, 0xff]),
            Err(DecodeError::InvalidUtf8)
        );
    }

    #[test]
    fn maps_and_sets_are_sorted_and_reject_other_orders() {
        let map = BTreeMap::from([(2u8, 20u8), (1, 10)]);
        round_trip(map, &[2, 0, 0, 0, 1, 10, 2, 20]);
        let unsorted = [2, 0, 0, 0, 2, 20, 1, 10];
        assert_eq!(
            BTreeMap::<u8, u8>::from_slice(&unsorted),
            Err(DecodeError::UnsortedKeys)
        );
        let duplicate = [2, 0, 0, 0, 1, 10, 1, 11];
        assert_eq!(
            BTreeMap::<u8, u8>::from_slice(&duplicate),
            Err(DecodeError::UnsortedKeys)
        );

        round_trip(BTreeSet::from([3u8, 1]), &[2, 0, 0, 0, 1, 3]);
        assert_eq!(
            BTreeSet::<u8>::from_slice(&[2, 0, 0, 0, 3, 3]),
            Err(DecodeError::UnsortedKeys)
        );
    }

    #[test]
    fn tuple_keys_sort_lexicographically() {
        let map = BTreeMap::from([((1u8, 2u8), 0u8), ((0, 9), 0), ((1, 1), 0)]);
        assert_eq!(map.to_bytes(), [3, 0, 0, 0, 0, 9, 0, 1, 1, 0, 1, 2, 0]);
    }

    #[test]
    fn truncated_and_trailing_input_is_rejected() {
        assert_eq!(
            u32::from_slice(&[1, 2]),
            Err(DecodeError::UnexpectedEnd {
                needed: 4,
                remaining: 2
            })
        );
        assert_eq!(u8::from_slice(&[1, 2]), Err(DecodeError::TrailingBytes(1)));
    }

    #[test]
    fn a_forged_count_fails_before_allocating() {
        let forged = [0xff, 0xff, 0xff, 0xff, 1];
        assert_eq!(
            Bytes::from_slice(&forged),
            Err(DecodeError::UnexpectedEnd {
                needed: u32::MAX as usize,
                remaining: 1
            })
        );
        let too_many = DecodeError::UnexpectedEnd {
            needed: u32::MAX as usize,
            remaining: 1,
        };
        assert_eq!(Vec::<u64>::from_slice(&forged), Err(too_many));
        assert_eq!(BTreeMap::<u64, u64>::from_slice(&forged), Err(too_many));
        assert_eq!(BTreeSet::<u64>::from_slice(&forged), Err(too_many));
    }

    #[test]
    fn a_count_the_input_could_hold_reserves_no_more_than_the_input() {
        // 64 one-byte items are claimed and present, but each decodes into
        // a 4 KiB value. The reservation must follow the input size.
        #[derive(Debug, PartialEq)]
        struct Wide([u8; 4096]);
        impl Decode for Wide {
            fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(Self([reader.u8()?; 4096]))
            }
        }
        let mut input = vec![64, 0, 0, 0];
        input.extend_from_slice(&[7; 64]);
        let mut reader = Reader::new(&input);
        let count = reader.count(1).expect("count fits");
        let reserve = count.min(reader.remaining() / std::mem::size_of::<Wide>());
        assert_eq!((count, reserve), (64, 0));
        let items = Vec::<Wide>::from_slice(&input).expect("canonical");
        assert_eq!(items.len(), 64);
        assert_eq!(items[63], Wide([7; 4096]));
    }

    #[test]
    fn shared_values_encode_as_the_value() {
        let shared = Arc::new(0x0102_u16);
        assert_eq!(shared.to_bytes(), [2, 1]);
        assert_eq!(Arc::<u16>::from_slice(&[2, 1]), Ok(shared));
    }

    #[test]
    fn shared_input_is_aliased_and_borrowed_input_is_copied() {
        let input = Bytes::from(vec![3, 0, 0, 0, b'x', b'y', b'z']);
        let aliased = Bytes::from_bytes(&input).expect("canonical");
        assert_eq!(aliased.as_ptr(), input[4..].as_ptr());
        let copied = Bytes::from_slice(&input).expect("canonical");
        assert_ne!(copied.as_ptr(), input[4..].as_ptr());
        assert_eq!(aliased, copied);
    }

    #[derive(Debug, PartialEq)]
    struct Pair {
        left: u16,
        right: Option<bool>,
    }
    codec_struct!(Pair { left, right });

    #[derive(Debug, PartialEq)]
    enum Shape {
        Empty,
        Pair(Pair),
        Two(u8, u8),
        Named { id: u32, tags: Vec<u8> },
    }
    codec_enum!(Shape {
        0 => Empty,
        1 => Pair(pair),
        2 => Two(first, second),
        3 => Named { id, tags },
    });

    #[test]
    fn struct_and_enum_macros_follow_schema_order() {
        round_trip(
            Pair {
                left: 0x0102,
                right: Some(true),
            },
            &[2, 1, 1, 1],
        );
        round_trip(Shape::Empty, &[0]);
        round_trip(
            Shape::Pair(Pair {
                left: 1,
                right: None,
            }),
            &[1, 1, 0, 0],
        );
        round_trip(Shape::Two(5, 6), &[2, 5, 6]);
        round_trip(
            Shape::Named {
                id: 1,
                tags: vec![9],
            },
            &[3, 1, 0, 0, 0, 1, 0, 0, 0, 9],
        );
        assert_eq!(
            Shape::from_slice(&[4]),
            Err(DecodeError::InvalidTag {
                type_name: "Shape",
                tag: 4
            })
        );
    }
}
