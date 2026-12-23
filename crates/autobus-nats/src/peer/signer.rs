//! Ed25519 node identity signing and strict verification for peer handshakes.
//!
//! Nodes persist an `nkeys` server key pair (`SN...` seed, `N...` public key)
//! whose raw 32-byte Ed25519 public key is pinned in [`RegistryView`][rv] as
//! [`NodeKey`]. This module signs transcripts with the caller-supplied signer
//! and verifies remote signatures against raw [`NodeKey`] values using
//! `nkeys`'s strict Ed25519 verification without adding cryptographic
//! dependencies or reading files from disk.
//!
//! [rv]: autobus_core::registry::RegistryView

use std::fmt;

use autobus_core::id::NodeKey;
use nkeys::{KeyPair, KeyPairType};

use crate::nkey::{NKeyError, encode_nkey_public};

const SIGNATURE_LEN: usize = 64;

/// Prefix byte for an `nkeys` server public key (`'N'`, 0-based index 13 << 3).
const PREFIX_BYTE_SERVER: u8 = 13 << 3;

/// Signing handle for a node's Ed25519 key pair (`SN...`).
///
/// The node reads its key file and passes a [`NodeSigner`] into the peer
/// transport; `autobus-nats` never touches node key files directly.
#[derive(Clone)]
pub struct NodeSigner {
    keypair: KeyPair,
    node_key: NodeKey,
}

impl fmt::Debug for NodeSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeSigner({})", self.node_key)
    }
}

impl NodeSigner {
    /// Generates a fresh random server Ed25519 key pair (useful for tests).
    pub fn generate() -> Self {
        let keypair = KeyPair::new_server();
        let pk = keypair.public_key();
        let (_, raw) =
            nkeys::from_public_key(&pk).expect("KeyPair::new_server produces a valid server key");
        Self {
            keypair,
            node_key: NodeKey(raw),
        }
    }

    /// Builds a signer from an `nkeys` server seed string (`SN...`).
    pub fn from_seed(seed: &str) -> Result<Self, NKeyError> {
        let seed_line = seed
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty() && !line.starts_with('#'))
            .ok_or_else(|| NKeyError::InvalidKey("node seed is empty".into()))?;
        let keypair =
            KeyPair::from_seed(seed_line).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        if keypair.key_pair_type() != KeyPairType::Server {
            return Err(NKeyError::InvalidKey(
                "expected a server NKey seed (SN...)".into(),
            ));
        }
        let pk = keypair.public_key();
        let (_, raw) =
            nkeys::from_public_key(&pk).map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        Ok(Self {
            keypair,
            node_key: NodeKey(raw),
        })
    }

    /// The raw 32-byte Ed25519 public key pinned in the registry.
    pub fn node_key(&self) -> NodeKey {
        self.node_key
    }

    /// Encodes this signer's `SN...` seed string (tests only).
    #[cfg(test)]
    pub(crate) fn seed_string(&self) -> String {
        self.keypair
            .seed()
            .expect("NodeSigner always holds a private seed")
    }

    /// Signs `message` and returns the 64-byte Ed25519 signature.
    pub fn sign(&self, message: &[u8]) -> Result<[u8; SIGNATURE_LEN], NKeyError> {
        let sig = self
            .keypair
            .sign(message)
            .map_err(|e| NKeyError::InvalidKey(e.to_string()))?;
        sig.try_into().map_err(|_| NKeyError::InvalidSignature)
    }
}

/// Verifies a 64-byte Ed25519 signature over `message` against a raw 32-byte
/// pinned [`NodeKey`], using strict Ed25519 verification via `nkeys`.
pub fn verify_node_signature(
    key: NodeKey,
    message: &[u8],
    signature: &[u8; SIGNATURE_LEN],
) -> Result<(), NKeyError> {
    let encoded = encode_server_public_key(key);
    let verifier = KeyPair::from_public_key(&encoded).map_err(|_| NKeyError::InvalidSignature)?;
    verifier
        .verify(message, signature)
        .map_err(|_| NKeyError::InvalidSignature)
}

/// Encodes a raw 32-byte Ed25519 public key into the canonical `nkeys` server
/// public key string (`N...` with CRC16-XMODEM checksum and unpadded base32).
fn encode_server_public_key(key: NodeKey) -> String {
    encode_nkey_public(PREFIX_BYTE_SERVER, &key.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_signer_signs_and_verifies_strictly_against_raw_node_key() {
        let signer = NodeSigner::generate();
        let reloaded = NodeSigner::from_seed(&signer.seed_string()).expect("reload");
        assert_eq!(signer.node_key(), reloaded.node_key());

        // Encoded public key must match nkeys' own canonical N... encoding.
        let encoded = encode_server_public_key(signer.node_key());
        assert_eq!(encoded, signer.keypair.public_key());
        let (_, decoded) = nkeys::from_public_key(&encoded).expect("decode");
        assert_eq!(NodeKey(decoded), signer.node_key());

        let msg = b"autobus-peer-v1\0test-transcript";
        let sig = signer.sign(msg).expect("sign");
        assert_eq!(verify_node_signature(signer.node_key(), msg, &sig), Ok(()));
        assert_eq!(
            verify_node_signature(signer.node_key(), b"tampered", &sig),
            Err(NKeyError::InvalidSignature)
        );
        let other = NodeSigner::generate();
        assert_eq!(
            verify_node_signature(other.node_key(), msg, &sig),
            Err(NKeyError::InvalidSignature)
        );
    }

    #[test]
    fn node_signer_rejects_user_nkey_seeds() {
        let user = KeyPair::new_user();
        let seed = user.seed().expect("seed");
        assert!(NodeSigner::from_seed(&seed).is_err());
    }
}
