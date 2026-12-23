//! Monotonic time as an explicit input.

use std::ops::Add;
use std::time::Duration;

/// A reading of the local monotonic clock, in nanoseconds since an origin
/// the host picks when it starts.
///
/// Protocol code never reads a clock. The host passes the current reading
/// with each input, so the same code runs under a deterministic harness.
/// Readings are local: they are never replicated and never compared across
/// processes.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MonoTime(u64);

impl MonoTime {
    /// The origin.
    pub const ZERO: Self = Self(0);

    /// A reading `nanos` nanoseconds after the origin.
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// A reading `millis` milliseconds after the origin.
    pub const fn from_millis(millis: u64) -> Self {
        Self(millis.saturating_mul(1_000_000))
    }

    /// Nanoseconds since the origin.
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Whole milliseconds since the origin.
    pub const fn as_millis(self) -> u64 {
        self.0 / 1_000_000
    }

    /// Time elapsed since `earlier`, or zero if `earlier` is later.
    pub const fn saturating_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// Saturates at the largest representable reading.
impl Add<Duration> for MonoTime {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self {
        let nanos = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(nanos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_saturates_instead_of_wrapping() {
        let start = MonoTime::from_millis(1_500);
        assert_eq!(start.as_nanos(), 1_500_000_000);
        assert_eq!(start.as_millis(), 1_500);
        let later = start + Duration::from_millis(250);
        assert_eq!(later.saturating_since(start), Duration::from_millis(250));
        assert_eq!(start.saturating_since(later), Duration::ZERO);
        assert_eq!(
            MonoTime::from_nanos(u64::MAX) + Duration::from_secs(1),
            MonoTime::from_nanos(u64::MAX)
        );
        assert_eq!(start + Duration::MAX, MonoTime::from_nanos(u64::MAX));
        assert!(MonoTime::ZERO < start);
    }
}
