//! Admin API JSON wire types, token hashing, and role/hex helpers shared
//! between the NATS edge server, client, and CLI.

use autobus_core::id::{JoinToken, Roles, TokenId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Computes the canonical SHA-256 digest stored in `Command::TokenCreate`:
/// `SHA-256("autobus-token-v1\0" || cluster_id || token_id || secret)`.
pub fn token_hash(token: &JoinToken) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"autobus-token-v1\0");
    hasher.update(token.cluster.0);
    hasher.update(token.token.0);
    hasher.update(token.secret);
    hasher.finalize().into()
}

/// JSON request payload for `$AB.API.TOKEN.CREATE`.
///
/// The client generates the secret locally and sends only its SHA-256 hash; the
/// plaintext secret never crosses the wire or enters the registry.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenCreateRequest {
    /// Public token identifier (32 lowercase hex characters).
    pub token_id: String,
    /// SHA-256 digest of the token secret (64 lowercase hex characters).
    pub secret_sha256: String,
    /// Token validity duration in milliseconds (`> 0`).
    pub ttl_ms: u64,
    /// Number of nodes this token may admit (`>= 1`).
    pub uses: u32,
    /// Node roles permitted by this token (`"storage"`, `"sequencer"`).
    pub roles: Vec<String>,
}

/// JSON reply payload for `$AB.API.TOKEN.CREATE`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenCreateResponse {
    /// Public token identifier.
    pub token_id: String,
    /// Token validity duration in milliseconds.
    pub ttl_ms: u64,
    /// Remaining admissions granted at creation.
    pub uses: u32,
    /// Node roles permitted by this token.
    pub roles: Vec<String>,
}

/// Validated fields extracted from [`TokenCreateRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedTokenCreate {
    /// Public token identifier.
    pub token: TokenId,
    /// Canonical SHA-256 digest of the token secret.
    pub secret_sha256: [u8; 32],
    /// Token validity duration in milliseconds.
    pub ttl_ms: u64,
    /// Number of admissions allowed.
    pub uses: u32,
    /// Allowed node roles.
    pub roles: Roles,
}

impl TokenCreateRequest {
    /// Builds a [`TokenCreateRequest`] from a locally generated [`JoinToken`]
    /// without exposing the plaintext secret.
    pub fn from_join_token(token: &JoinToken, ttl_ms: u64, uses: u32, roles: Roles) -> Self {
        let digest = token_hash(token);
        Self {
            token_id: token.token.to_string(),
            secret_sha256: encode_lower_hex(&digest),
            ttl_ms,
            uses,
            roles: roles_to_strings(roles),
        }
    }

    /// Parses and validates the JSON request fields before proposing
    /// `Command::TokenCreate`.
    pub fn parse_and_validate(&self) -> Result<ParsedTokenCreate, String> {
        let token_bytes = parse_lower_hex::<16>(&self.token_id)
            .ok_or_else(|| "token_id must be 32 lowercase hex digits".to_owned())?;
        let secret_sha256 = parse_lower_hex::<32>(&self.secret_sha256)
            .ok_or_else(|| "secret_sha256 must be 64 lowercase hex digits".to_owned())?;
        if self.ttl_ms == 0 {
            return Err("ttl_ms must be greater than zero".into());
        }
        if self.uses == 0 {
            return Err("uses must be at least 1".into());
        }
        let roles = parse_roles(&self.roles)?;
        Ok(ParsedTokenCreate {
            token: TokenId(token_bytes),
            secret_sha256,
            ttl_ms: self.ttl_ms,
            uses: self.uses,
            roles,
        })
    }
}

/// Parses role names (`"storage"`, `"sequencer"`) into a [`Roles`] bit set.
pub fn parse_roles(names: &[String]) -> Result<Roles, String> {
    if names.is_empty() {
        return Err("at least one role (storage, sequencer) is required".into());
    }
    let mut roles = Roles::NONE;
    for raw in names {
        match raw.trim() {
            "storage" => roles = roles.union(Roles::STORAGE),
            "sequencer" => roles = roles.union(Roles::SEQUENCER),
            other => return Err(format!("unknown node role {other:?}")),
        }
    }
    if roles == Roles::NONE {
        return Err("at least one role (storage, sequencer) is required".into());
    }
    Ok(roles)
}

/// Formats a [`Roles`] bit set into canonical sorted role strings.
pub fn roles_to_strings(roles: Roles) -> Vec<String> {
    let mut out = Vec::new();
    if roles.contains(Roles::STORAGE) {
        out.push("storage".to_owned());
    }
    if roles.contains(Roles::SEQUENCER) {
        out.push("sequencer".to_owned());
    }
    out
}

/// Encodes `bytes` as lowercase hexadecimal text.
pub fn encode_lower_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Decodes exactly `2 * N` lowercase hexadecimal digits into `[u8; N]`.
pub fn parse_lower_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let mut out = [0u8; N];
    for (byte, pair) in out.iter_mut().zip(digits.chunks_exact(2)) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        *byte = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::ClusterId;

    use super::*;

    #[test]
    fn token_hash_matches_canonical_domain_separated_sha256() {
        let token = JoinToken {
            cluster: ClusterId([0x22; 16]),
            token: TokenId([0x77; 16]),
            secret: [0xcd; 32],
        };
        let digest = token_hash(&token);

        // Independently assemble the exact 81-byte input specified in Command::TokenCreate.
        let mut expected_input = Vec::new();
        expected_input.extend_from_slice(b"autobus-token-v1");
        expected_input.push(0);
        expected_input.extend_from_slice(&[0x22; 16]);
        expected_input.extend_from_slice(&[0x77; 16]);
        expected_input.extend_from_slice(&[0xcd; 32]);
        assert_eq!(expected_input.len(), 81);
        let expected: [u8; 32] = Sha256::digest(&expected_input).into();
        assert_eq!(digest, expected);

        // Request constructed from JoinToken omits the plaintext secret.
        let req = TokenCreateRequest::from_join_token(&token, 3_600_000, 2, Roles::ALL);
        let json = serde_json::to_string(&req).expect("json");
        assert!(!json.contains(&"cd".repeat(32)));
        let parsed = req.parse_and_validate().expect("valid");
        assert_eq!(parsed.token, token.token);
        assert_eq!(parsed.secret_sha256, digest);
        assert_eq!(parsed.ttl_ms, 3_600_000);
        assert_eq!(parsed.uses, 2);
        assert_eq!(parsed.roles, Roles::ALL);
    }

    #[test]
    fn token_create_request_rejects_bad_fields() {
        let valid = TokenCreateRequest {
            token_id: "11".repeat(16),
            secret_sha256: "22".repeat(32),
            ttl_ms: 1_000,
            uses: 1,
            roles: vec!["storage".into()],
        };
        assert!(valid.parse_and_validate().is_ok());

        let mut bad_ttl = valid.clone();
        bad_ttl.ttl_ms = 0;
        assert!(bad_ttl.parse_and_validate().is_err());

        let mut bad_uses = valid.clone();
        bad_uses.uses = 0;
        assert!(bad_uses.parse_and_validate().is_err());

        let mut bad_role = valid.clone();
        bad_role.roles = vec!["bogus".into()];
        assert!(bad_role.parse_and_validate().is_err());

        let mut bad_hex = valid;
        bad_hex.token_id = "ZZ".repeat(16);
        assert!(bad_hex.parse_and_validate().is_err());
    }
}
