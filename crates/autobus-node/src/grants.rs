//! Admin keys that a voter lets in on its own word.
//!
//! An operator who has lost every admin key writes one into the metadata
//! directory of a voter that does not run. Whoever can do that could as well
//! take the key of the node. The voter proposes it on its next start, and
//! removes the file once the registry has it on record: the key can be
//! revoked later, and must not come back with a start after that.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use autobus_core::id::{ClientKey, ClusterId, NodeId};
use autobus_nats::nkey::{decode_user_public_key, encode_user_public_key};
use autobus_nats::peer::{NodeSigner, verify_node_signature};
use serde::{Deserialize, Serialize};

use crate::daemon::{Error, failed, hex, random, sync_dir, write_private};

const GRANTS_DIR: &str = "grants";
const SUFFIX: &str = "json";
const FORMAT: u32 = 1;
const DOMAIN: &[u8] = b"autobus-grant-v1\0";

/// An admin key that waits for the next start of a voter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Grant {
    pub(crate) id: [u8; 16],
    pub(crate) key: ClientKey,
    pub(crate) path: PathBuf,
}

/// The node that vouches for a grant.
pub(crate) struct Voucher<'a> {
    pub(crate) cluster: ClusterId,
    pub(crate) node: NodeId,
    pub(crate) signer: &'a NodeSigner,
}

#[derive(Debug, Serialize, Deserialize)]
struct GrantFile {
    format: u32,
    grant_id: String,
    pubkey: String,
    signature: String,
}

impl Voucher<'_> {
    // What the node signs. A file that is copied to another node, or kept
    // from another cluster, does not fit there.
    fn message(&self, id: &[u8; 16], key: ClientKey) -> Vec<u8> {
        let node = self.node.0.to_be_bytes();
        [DOMAIN, &self.cluster.0, &node, id, &key.0].concat()
    }

    /// Puts `key` into the metadata directory `meta` for the next start. A
    /// key that waits there already is left as it is.
    pub(crate) fn write(&self, meta: &Path, key: ClientKey) -> Result<Grant, Error> {
        let (waiting, _) = self.read(meta)?;
        if let Some(grant) = waiting.into_iter().find(|grant| grant.key == key) {
            return Ok(grant);
        }
        let dir = meta.join(GRANTS_DIR);
        match fs::DirBuilder::new().mode(0o700).create(&dir) {
            Err(error) if error.kind() != ErrorKind::AlreadyExists => {
                return Err(failed("create", &dir, error));
            }
            _ => sync_dir(meta)?,
        }
        let id = random()?;
        let signature = self.signer.sign(&self.message(&id, key));
        let signature = signature.map_err(|error| failed("sign a grant in", &dir, error))?;
        let file = GrantFile {
            format: FORMAT,
            grant_id: hex(&id),
            pubkey: encode_user_public_key(key),
            signature: hex(&signature),
        };
        let path = dir.join(&file.grant_id).with_extension(SUFFIX);
        let text = serde_json::to_vec_pretty(&file);
        let text = text.map_err(|error| failed("write", &path, error))?;
        write_private(&path, &text)?;
        Ok(Grant { id, key, path })
    }

    /// The keys that wait below `meta`, and what is wrong with files that
    /// this node did not write, or not to their end. Those stay where they are.
    pub(crate) fn read(&self, meta: &Path) -> Result<(Vec<Grant>, Vec<Error>), Error> {
        let dir = meta.join(GRANTS_DIR);
        let (mut grants, mut wrong) = (Vec::new(), Vec::new());
        let entries = match fs::read_dir(&dir) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok((grants, wrong)),
            entries => entries.map_err(|error| failed("read", &dir, error))?,
        };
        for entry in entries {
            let path = entry.map_err(|error| failed("read", &dir, error))?.path();
            if path.extension().is_none_or(|suffix| suffix != SUFFIX) {
                continue;
            }
            match self.read_one(&path) {
                Ok((id, key)) => grants.push(Grant { id, key, path }),
                Err(why) => wrong.push(failed("use the grant in", &path, why)),
            }
        }
        grants.sort_by(|a, b| a.path.cmp(&b.path));
        Ok((grants, wrong))
    }

    fn read_one(&self, path: &Path) -> Result<([u8; 16], ClientKey), String> {
        let bytes = fs::read(path).map_err(|error| error.to_string())?;
        let file: GrantFile = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        if file.format != FORMAT {
            return Err(format!("unsupported format {}", file.format));
        }
        let id = unhex(&file.grant_id).ok_or("its ID is not one")?;
        let key = decode_user_public_key(&file.pubkey).map_err(|error| error.to_string())?;
        let signature = unhex(&file.signature).ok_or("its signature is not one")?;
        verify_node_signature(self.signer.node_key(), &self.message(&id, key), &signature)
            .map_err(|_| "this node did not sign it")?;
        Ok((id, key))
    }
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(digits.chunks_exact(2)) {
        let digit = |at: usize| char::from(pair[at]).to_digit(16);
        *byte = u8::try_from(digit(0)? << 4 | digit(1)?).ok()?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use autobus_nats::nkey::NKeySeed;

    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
            let dir = root.join(format!("autobus-grants-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn some_key() -> ClientKey {
        NKeySeed::generate_user().client_key()
    }

    #[test]
    fn a_key_waits_until_its_file_is_removed_and_is_not_written_twice() {
        let meta = Scratch::new("waits");
        let signer = NodeSigner::generate();
        let voucher = Voucher {
            cluster: ClusterId([7; 16]),
            node: NodeId(3),
            signer: &signer,
        };
        assert!(voucher.read(&meta.0).expect("read").0.is_empty());
        let (one, two) = (some_key(), some_key());
        let first = voucher.write(&meta.0, one).expect("written");
        assert_eq!(voucher.write(&meta.0, one).expect("there"), first);
        let second = voucher.write(&meta.0, two).expect("written");
        assert_ne!(first.id, second.id);

        let (mut waiting, wrong) = voucher.read(&meta.0).expect("read");
        assert!(wrong.is_empty(), "{wrong:?}");
        waiting.sort_by_key(|grant| grant.key != one);
        assert_eq!(waiting, [first.clone(), second.clone()]);

        fs::remove_file(&first.path).expect("removed");
        assert_eq!(voucher.read(&meta.0).expect("read").0, [second]);
        // The key can be let in once more, and that is another grant.
        assert_ne!(voucher.write(&meta.0, one).expect("written").id, first.id);
    }

    #[test]
    fn a_file_that_the_node_did_not_sign_for_itself_is_left_alone() {
        let meta = Scratch::new("strange");
        let (signer, other) = (NodeSigner::generate(), NodeSigner::generate());
        let voucher = |cluster, node, signer| Voucher {
            cluster: ClusterId([cluster; 16]),
            node: NodeId(node),
            signer,
        };
        let grant = voucher(7, 3, &signer).write(&meta.0, some_key());
        let grant = grant.expect("written");
        let whole = fs::read_to_string(&grant.path).expect("read");
        let refused = |voucher: Voucher<'_>, why: &str| {
            let (waiting, wrong) = voucher.read(&meta.0).expect("read");
            assert!(waiting.is_empty(), "{why}: {waiting:?}");
            let [wrong] = &wrong[..] else {
                panic!("{why}: {wrong:?}")
            };
            assert!(wrong.to_string().contains(why), "{why}: {wrong}");
        };
        for strange in [
            voucher(8, 3, &signer),
            voucher(7, 4, &signer),
            voucher(7, 3, &other),
        ] {
            refused(strange, "did not sign");
        }
        // Another key or another ID under the same signature.
        let key = encode_user_public_key(grant.key);
        let id = hex(&grant.id);
        for (from, to, why) in [
            (&*key, &*encode_user_public_key(some_key()), "did not sign"),
            (&id, &hex(&[9; 16]), "did not sign"),
            (&id, "9", "its ID"),
            ("\"format\": 1", "\"format\": 2", "unsupported format 2"),
            (&whole[40..], "", "EOF"),
        ] {
            let changed = whole.replacen(from, to, 1);
            assert_ne!(changed, whole);
            fs::write(&grant.path, changed).expect("written");
            refused(voucher(7, 3, &signer), why);
        }
        fs::write(&grant.path, whole).expect("written");
        let (waiting, wrong) = voucher(7, 3, &signer).read(&meta.0).expect("read");
        assert_eq!((waiting, wrong.len()), (vec![grant], 0));
    }
}
