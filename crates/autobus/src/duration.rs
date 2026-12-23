//! Human-friendly duration, byte-size and `--since` timestamp parsers.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use autobus_nats::format_rfc3339_ms;
use autobus_nats::parse_rfc3339_ceil_ms;

/// Parses a duration such as `500ms`, `10s`, `5m`, `1h`, `2d` or compound
/// `1h30m`.
pub fn parse_duration(input: &str) -> Result<Duration, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("duration cannot be empty".into());
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut total_ms: u64 = 0;

    while i < bytes.len() {
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start {
            return Err(format!("invalid duration {input:?}"));
        }
        let value: u64 = s[num_start..i]
            .parse()
            .map_err(|_| format!("duration overflow in {input:?}"))?;

        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = &s[unit_start..i];
        let mult_ms: u64 = match unit {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "" => {
                return Err(format!(
                    "missing unit in duration {input:?} (use ms, s, m, h, d)"
                ));
            }
            other => return Err(format!("unknown duration unit {other:?} in {input:?}")),
        };
        let part = value
            .checked_mul(mult_ms)
            .ok_or_else(|| format!("duration overflow in {input:?}"))?;
        total_ms = total_ms
            .checked_add(part)
            .ok_or_else(|| format!("duration overflow in {input:?}"))?;
    }

    Ok(Duration::from_millis(total_ms))
}

/// Parses a byte size such as `1048576`, `64KiB`, `1MiB`, `4MB` or `1G`.
pub fn parse_byte_size(input: &str) -> Result<u64, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("byte size cannot be empty".into());
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if split == 0 {
        return Err(format!("invalid byte size {input:?}"));
    }
    let value: u64 = s[..split]
        .parse()
        .map_err(|_| format!("byte size overflow in {input:?}"))?;
    let unit = s[split..].trim();
    let mult: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kib" => 1024,
        "kb" => 1_000,
        "m" | "mib" => 1024 * 1024,
        "mb" => 1_000_000,
        "g" | "gib" => 1024 * 1024 * 1024,
        "gb" => 1_000_000_000,
        _ => return Err(format!("unknown byte size unit {unit:?} in {input:?}")),
    };
    value
        .checked_mul(mult)
        .ok_or_else(|| format!("byte size overflow in {input:?}"))
}

/// Resolves `--since` (either an RFC 3339 timestamp or a relative duration such
/// as `5m`) once into an RFC 3339 UTC timestamp string.
pub fn resolve_since(input: &str, now: SystemTime) -> Result<String, String> {
    let trimmed = input.trim();
    if parse_rfc3339_ceil_ms(trimmed).is_ok() {
        return Ok(trimmed.to_owned());
    }
    let rel = parse_duration(trimmed).map_err(|_| {
        format!("--since must be RFC 3339 or a relative duration (e.g. 5m): {input:?}")
    })?;
    let target = now
        .checked_sub(rel)
        .ok_or_else(|| format!("relative --since {input:?} precedes Unix epoch"))?;
    let ms = target
        .duration_since(UNIX_EPOCH)
        .map_err(|_| format!("relative --since {input:?} precedes Unix epoch"))?
        .as_millis();
    let ms_u64 = u64::try_from(ms).map_err(|_| "timestamp overflow".to_owned())?;
    Ok(format_rfc3339_ms(ms_u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations_and_byte_sizes() {
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(parse_duration("1h30m"), Ok(Duration::from_secs(5400)));
        assert!(parse_duration("10").is_err());
        assert!(parse_duration("").is_err());

        assert_eq!(parse_byte_size("1024"), Ok(1024));
        assert_eq!(parse_byte_size("1MiB"), Ok(1024 * 1024));
        assert_eq!(parse_byte_size("4MB"), Ok(4_000_000));
        assert_eq!(parse_byte_size("64k"), Ok(64 * 1024));
        assert!(parse_byte_size("abc").is_err());
    }

    #[test]
    fn resolves_absolute_and_relative_since() {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(
            resolve_since("2026-01-01T00:00:00Z", now),
            Ok("2026-01-01T00:00:00Z".into())
        );
        let five_min_ago = resolve_since("5m", now).expect("valid");
        let parsed = parse_rfc3339_ceil_ms(&five_min_ago).expect("rfc3339");
        assert_eq!(parsed, (1_700_000_000 - 300) * 1_000);
    }
}
