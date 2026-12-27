//! Numbers that are mostly small, in as few bytes as they need.

use autobus_core::codec::{DecodeError, Reader};
use autobus_core::id::Offset;
use autobus_core::range::OffsetRange;

/// Seven bits in each byte, the lowest ones first.
pub(crate) fn put(bytes: &mut Vec<u8>, mut value: u64) {
    while value > 0x7f {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

pub(crate) fn take(reader: &mut Reader<'_>) -> Result<u64, DecodeError> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let byte = reader.u8()?;
        let bits = u64::from(byte & 0x7f);
        value |= bits << shift;
        // Of the last byte only one bit is left.
        if bits << shift >> shift != bits {
            break;
        }
        if byte & 0x80 == 0 {
            // Each number has one form only, without zeros behind it.
            if byte == 0 && shift > 0 {
                break;
            }
            return Ok(value);
        }
    }
    Err(DecodeError::InvalidValue("packed number"))
}

/// How many bytes `put` takes for this.
pub(crate) fn len(value: u64) -> usize {
    let bits = u64::BITS - (value | 1).leading_zeros();
    bits.div_ceil(7) as usize
}

/// How far `to` is from `from`, which mostly is a little ahead of it.
pub(crate) fn put_step(bytes: &mut Vec<u8>, from: u64, to: u64) {
    put(bytes, step(from, to));
}

/// What `put_step` puts.
pub(crate) fn step(from: u64, to: u64) -> u64 {
    let step = to.wrapping_sub(from) as i64;
    (step << 1 ^ step >> 63) as u64
}

pub(crate) fn take_step(reader: &mut Reader<'_>, from: u64) -> Result<u64, DecodeError> {
    let step = take(reader)?;
    let step = (step >> 1) ^ (step & 1).wrapping_neg();
    Ok(from.wrapping_add(step))
}

/// The offsets from `first` on, `len` of them.
pub(crate) fn range(first: u64, len: u64) -> Result<OffsetRange, DecodeError> {
    let last = len.checked_sub(1).and_then(|more| first.checked_add(more));
    let range = Offset::new(first).zip(last.and_then(Offset::new));
    let range = range.and_then(|(first, last)| OffsetRange::new(first, last));
    range.ok_or(DecodeError::InvalidValue("packed range"))
}

pub(crate) fn take_u32(reader: &mut Reader<'_>) -> Result<u32, DecodeError> {
    let value = u32::try_from(take(reader)?);
    value.map_err(|_| DecodeError::InvalidValue("packed number"))
}
