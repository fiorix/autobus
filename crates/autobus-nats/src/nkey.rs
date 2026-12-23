//! NATS user NKey decoding, nonce signing and verification.

use std::fmt;
use std::fs;
use std::path::Path;

use autobus_core::id::ClientKey;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use nkeys::{KeyPair, KeyPairType};

/// Length of an Ed25519 signature in bytes.
const SIGNATURE_LEN: usize = 64;

/// Failure decoding, signing or verifying a NATS user NKey.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NKeyError {
    /// The encoded key or seed is malformed, fails its checksum or is not a
    /// user NKey.
    InvalidKey(String),
    /// The signature is not valid unpadded URL-safe base64 or does not verify
    /// against the nonce.
    InvalidSignature,
    /// Random bytes could not be read from the operating system.
    Entropy(String),
    /// A seed file could not be read from disk.
    Io(String),
}

impl fmt::Display for NKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKey(detail) => write!(f, "invalid user NKey: {detail}"),
            Self::InvalidSignature => f.write_str("invalid NKey nonce signature"),
            Self::Entropy(detail) => write!(f, "random generator failed: {detail}"),
            Self::Io(detail) => write!(f, "failed to read NKey seed file: {detail}"),
        }
    }
}

impl std::error::Error for NKeyError {}

/// A validated NATS user public NKey (`U...`), carrying both the raw 32-byte
/// Ed25519 key used by the backend and the verifying key pair.
#[derive(Clone, Debug)]
pub struct UserPublicKey {
    client_key: ClientKey,
    keypair: KeyPair,
}

impl UserPublicKey {
    /// Decodes a NATS user public key (`U...`), rejecting wrong prefixes,
    /// checksum mismatches and weak Ed25519 points.
    pub fn parse(encoded: &str) -> Result<Self, NKeyError> {
        let keypair =
            KeyPair::from_public_key(encoded).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        if keypair.key_pair_type() != KeyPairType::User {
            return Err(NKeyError::InvalidKey("expected a user NKey (U...)".into()));
        }
        let (_, raw) =
            nkeys::from_public_key(encoded).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        Ok(Self {
            client_key: ClientKey(raw),
            keypair,
        })
    }

    /// The raw 32-byte Ed25519 public key.
    pub fn client_key(&self) -> ClientKey {
        self.client_key
    }

    /// Verifies a base64-encoded Ed25519 signature over `nonce`.
    ///
    /// Accepts both unpadded URL-safe base64 (sent by `nats.go` and the
    /// `autobus` CLI) and standard padded base64 (sent by `nats.js` 3.5.0 via
    /// `btoa`), matching `nats-server`.
    pub fn verify_nonce(&self, nonce: &str, sig_b64: &str) -> Result<(), NKeyError> {
        let sig = decode_signature_b64(sig_b64).ok_or(NKeyError::InvalidSignature)?;
        if sig.len() != SIGNATURE_LEN {
            return Err(NKeyError::InvalidSignature);
        }
        self.keypair
            .verify(nonce.as_bytes(), &sig)
            .map_err(|_| NKeyError::InvalidSignature)
    }
}

/// A NATS user NKey seed (`SU...`) used by clients to authenticate.
#[derive(Clone)]
pub struct NKeySeed {
    keypair: KeyPair,
    client_key: ClientKey,
}

impl fmt::Debug for NKeySeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NKeySeed({})", self.public_key())
    }
}

impl NKeySeed {
    /// Generates a fresh random user NKey seed.
    pub fn generate_user() -> Self {
        let keypair = KeyPair::new_user();
        let pk = keypair.public_key();
        let (_, raw) =
            nkeys::from_public_key(&pk).expect("KeyPair::new_user produces a valid user key");
        Self {
            keypair,
            client_key: ClientKey(raw),
        }
    }

    /// Parses a user NKey seed from text, ignoring blank lines and `#`
    /// comment lines so seed files match standard NATS tooling.
    pub fn parse(text: &str) -> Result<Self, NKeyError> {
        let seed_line = text
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty() && !line.starts_with('#'))
            .ok_or_else(|| NKeyError::InvalidKey("seed file is empty".into()))?;
        let keypair =
            KeyPair::from_seed(seed_line).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        if keypair.key_pair_type() != KeyPairType::User {
            return Err(NKeyError::InvalidKey(
                "expected a user NKey seed (SU...)".into(),
            ));
        }
        let pk = keypair.public_key();
        let (_, raw) =
            nkeys::from_public_key(&pk).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        Ok(Self {
            keypair,
            client_key: ClientKey(raw),
        })
    }

    /// Loads a user NKey seed from `path`. On Unix, warns on stderr if the
    /// file permissions expose the seed to group or other users.
    pub fn from_file(path: &Path) -> Result<Self, NKeyError> {
        #[cfg(unix)]
        if let Ok(meta) = fs::metadata(path) {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                eprintln!(
                    "autobus: warning: NKey seed file {} has mode {:04o}; recommend 0600",
                    path.display(),
                    mode
                );
            }
        }
        let content = fs::read_to_string(path)
            .map_err(|e| NKeyError::Io(format!("{}: {e}", path.display())))?;
        Self::parse(&content)
    }

    /// The encoded `U...` public key.
    pub fn public_key(&self) -> String {
        self.keypair.public_key()
    }

    /// The raw 32-byte Ed25519 public key.
    pub fn client_key(&self) -> ClientKey {
        self.client_key
    }

    /// The encoded `SU...` seed string.
    pub fn seed_string(&self) -> String {
        self.keypair
            .seed()
            .expect("NKeySeed always holds a private seed")
    }

    /// Signs `nonce` and encodes the 64-byte signature in unpadded URL-safe
    /// base64 as expected by NATS `CONNECT.sig`.
    pub fn sign_nonce(&self, nonce: &str) -> Result<String, NKeyError> {
        let sig = self
            .keypair
            .sign(nonce.as_bytes())
            .map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        Ok(URL_SAFE_NO_PAD.encode(sig))
    }
}

fn decode_signature_b64(encoded: &str) -> Option<Vec<u8>> {
    let bytes = encoded.as_bytes();
    URL_SAFE_NO_PAD
        .decode(bytes)
        .or_else(|_| STANDARD.decode(bytes))
        .or_else(|_| URL_SAFE.decode(bytes))
        .or_else(|_| STANDARD_NO_PAD.decode(bytes))
        .ok()
}

/// Generates a fresh per-connection authentication nonce (32 random bytes,
/// unpadded URL-safe base64).
pub fn generate_nonce() -> Result<String, NKeyError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| NKeyError::Entropy(e.to_string()))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// Generates a random literal subject token (16 random bytes, unpadded
/// URL-safe base64) suitable for reply inboxes and message IDs.
pub fn generate_token() -> Result<String, NKeyError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| NKeyError::Entropy(e.to_string()))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_nkey_signs_and_verifies_nonce() {
        let seed = NKeySeed::generate_user();
        let nonce = generate_nonce().expect("entropy");
        let sig = seed.sign_nonce(&nonce).expect("sign");
        assert!(!sig.contains('='));
        let public = UserPublicKey::parse(&seed.public_key()).expect("public");
        assert_eq!(public.client_key(), seed.client_key());
        assert_eq!(public.verify_nonce(&nonce, &sig), Ok(()));
        assert_eq!(
            public.verify_nonce("different-nonce", &sig),
            Err(NKeyError::InvalidSignature)
        );
    }

    #[test]
    fn non_user_nkeys_rejected_and_both_go_and_js_sig_encodings_accepted() {
        let account = KeyPair::new_account();
        assert!(UserPublicKey::parse(&account.public_key()).is_err());
        assert!(NKeySeed::parse(&account.seed().expect("seed")).is_err());

        let seed = NKeySeed::generate_user();
        let public = UserPublicKey::parse(&seed.public_key()).expect("valid");
        let nonce = "test-nonce";
        // Unpadded URL-safe base64 (nats.go).
        let url_sig = seed.sign_nonce(nonce).expect("sign");
        assert_eq!(public.verify_nonce(nonce, &url_sig), Ok(()));
        // Standard padded base64 (nats.js 3.5.0 btoa).
        let raw_sig = URL_SAFE_NO_PAD.decode(&url_sig).expect("raw sig");
        let std_sig = STANDARD.encode(&raw_sig);
        assert_eq!(public.verify_nonce(nonce, &std_sig), Ok(()));
        // Truncated or corrupted base64 fails.
        assert_eq!(
            public.verify_nonce(nonce, &url_sig[..10]),
            Err(NKeyError::InvalidSignature)
        );
        assert_eq!(
            public.verify_nonce(nonce, "!!!not-base64!!!"),
            Err(NKeyError::InvalidSignature)
        );
    }

    #[test]
    fn seed_parser_ignores_comments_and_blank_lines() {
        let seed = NKeySeed::generate_user();
        let text = format!("\n# autobus admin key\n  {}\n", seed.seed_string());
        let parsed = NKeySeed::parse(&text).expect("valid");
        assert_eq!(parsed.client_key(), seed.client_key());
    }
}
