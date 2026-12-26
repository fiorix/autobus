//! Admin keys that a voter lets in on its own word.
//!
//! An operator who has lost every admin key writes one into the metadata
//! directory of a voter that does not run. Whoever can do that could as well
//! take the key of the node. The voter proposes it on its next start, and
//! removes the file once the registry has it on record: the key can be
//! revoked later, and must not come back with a start after that.

use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autobus_core::id::{ClientKey, ClusterId, GenerationId, NodeId};
use autobus_core::registry::Rejected;
use autobus_nats::nkey::{decode_user_public_key, encode_user_public_key};
use autobus_nats::peer::{NodeSigner, verify_node_signature};
use serde::{Deserialize, Serialize};

use crate::daemon::{Error, Notice, failed, hex, random, replace, sync_dir};

const GRANTS_DIR: &str = "grants";
const SUFFIX: &str = "json";
// Not a grant yet: nobody reads it.
const STAGED: &str = "grant.tmp";
const FORMAT: u32 = 1;
const DOMAIN: &[u8] = b"autobus-grant-v1\0";

// How soon a grant is tried again, and how slowly in the end: a cluster can
// take long to have its majority back.
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// An admin key that waits for the next start of a voter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Grant {
    pub(crate) id: [u8; 16],
    pub(crate) key: ClientKey,
    pub(crate) path: PathBuf,
}

/// What the registry made of a grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Fate {
    /// It is on record, from now on or from an earlier try.
    Used,
    /// Nobody knows yet. It is safe to try again.
    Open,
    /// It does not count as things are, for this reason.
    Refused(Rejected),
}

/// Proposes each grant until there is an answer. The file goes once its grant
/// is on record and not before: a node that ends in between proposes it again,
/// and the registry takes none twice.
pub(crate) async fn hand_in<W>(
    grants: Vec<Grant>,
    propose: impl Fn([u8; 16], ClientKey) -> W,
    tell: impl Fn(Notice),
) where
    W: Future<Output = Fate>,
{
    for grant in grants {
        let key = grant.key;
        let mut pause = FIRST_PAUSE;
        let fate = loop {
            match propose(grant.id, key).await {
                Fate::Open => tokio::time::sleep(pause).await,
                fate => break fate,
            }
            pause = (2 * pause).min(LONGEST_PAUSE);
        };
        if let Fate::Refused(reason) = fate {
            tell(Notice::KeyWaits { key, reason });
            continue;
        }
        // A disk that hangs holds up this and nothing else.
        let removed = tokio::task::spawn_blocking(move || grant.remove()).await;
        let error = match removed {
            Ok(removed) => removed.err().map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        tell(Notice::KeyTaken { key, error });
    }
}

impl Grant {
    // Removes the file, for good.
    fn remove(&self) -> Result<(), Error> {
        match fs::remove_file(&self.path) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(failed("remove", &self.path, error))
            }
            _ => self.path.parent().map_or(Ok(()), sync_dir),
        }
    }
}

/// The node that vouches for a grant.
pub(crate) struct Voucher<'a> {
    pub(crate) cluster: ClusterId,
    pub(crate) generation: GenerationId,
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
    // from another cluster, does not fit there. Neither does one from before
    // a recovery of the cluster, which may not know that it was used.
    fn message(&self, id: &[u8; 16], key: ClientKey) -> Vec<u8> {
        let node = self.node.0.to_be_bytes();
        let place = [DOMAIN, &self.cluster.0, &self.generation.0, &node].concat();
        [&place, &id[..], &key.0].concat()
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
        replace(&dir.join(STAGED), &path, &text)?;
        Ok(Grant { id, key, path })
    }

    /// The keys that wait below `meta`, and what is wrong with files that
    /// this node did not write. Those stay where they are.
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
        // Who removes a grant that was used removes this file, and no copy.
        if path.file_stem() != Some(OsStr::new(&hex(&id))) {
            return Err("it does not have the name of its ID".to_owned());
        }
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
    use std::cell::RefCell;
    use std::collections::VecDeque;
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
            generation: GenerationId([1; 16]),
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
        let voucher = |cluster, generation, node, signer| Voucher {
            cluster: ClusterId([cluster; 16]),
            generation: GenerationId([generation; 16]),
            node: NodeId(node),
            signer,
        };
        let grant = voucher(7, 1, 3, &signer).write(&meta.0, some_key());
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
            voucher(8, 1, 3, &signer),
            voucher(7, 2, 3, &signer),
            voucher(7, 1, 4, &signer),
            voucher(7, 1, 3, &other),
        ] {
            refused(strange, "did not sign");
        }
        // Another key under the same signature, and other faults.
        let key = encode_user_public_key(grant.key);
        let id = hex(&grant.id);
        for (from, to, why) in [
            (&*key, &*encode_user_public_key(some_key()), "did not sign"),
            (&id, &hex(&[9; 16]), "the name of its ID"),
            (&id, "9", "its ID"),
            ("\"format\": 1", "\"format\": 2", "unsupported format 2"),
            (&whole[40..], "", "EOF"),
        ] {
            let changed = whole.replacen(from, to, 1);
            assert_ne!(changed, whole);
            fs::write(&grant.path, changed).expect("written");
            refused(voucher(7, 1, 3, &signer), why);
        }
        // Another ID under the same signature, with the name that fits.
        let renamed = grant
            .path
            .with_file_name(hex(&[9; 16]))
            .with_extension(SUFFIX);
        let changed = whole.replacen(&id, &hex(&[9; 16]), 1);
        fs::remove_file(&grant.path).expect("removed");
        fs::write(&renamed, changed).expect("written");
        refused(voucher(7, 1, 3, &signer), "did not sign");
        fs::remove_file(&renamed).expect("removed");

        // A copy beside it is no second grant, and neither is what a run
        // left that was cut off.
        fs::write(&grant.path, &whole).expect("written");
        fs::write(grant.path.with_file_name("copy.json"), &whole).expect("written");
        fs::write(grant.path.with_file_name(STAGED), &whole[..40]).expect("written");
        let (waiting, wrong) = voucher(7, 1, 3, &signer).read(&meta.0).expect("read");
        assert_eq!((waiting, wrong.len()), (vec![grant], 1));
        let next = voucher(7, 1, 3, &signer).write(&meta.0, some_key());
        next.expect("written");
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_goes_once_its_key_is_on_record_and_not_before() {
        let meta = Scratch::new("handed");
        let signer = NodeSigner::generate();
        let voucher = Voucher {
            cluster: ClusterId([7; 16]),
            generation: GenerationId([1; 16]),
            node: NodeId(3),
            signer: &signer,
        };
        let write = || voucher.write(&meta.0, some_key()).expect("written");
        let grants = [write(), write(), write()];
        // The first has to be tried often, the second does not count, and
        // the file of the third is gone when it is to be removed.
        let open = std::iter::repeat_n(Fate::Open, 8);
        let answers = open.chain([Fate::Used, Fate::Refused(Rejected::NotVoter), Fate::Used]);
        let answers = RefCell::new(answers.collect::<VecDeque<_>>());
        let (tried, told) = (RefCell::new(Vec::new()), RefCell::new(Vec::new()));
        let started = tokio::time::Instant::now();
        let propose = async |id, key| {
            tried.borrow_mut().push((started.elapsed(), id, key));
            // Nothing is removed as long as there is no answer.
            assert_eq!(grants[0].path.exists(), told.borrow().is_empty());
            if id == grants[2].id {
                fs::remove_file(&grants[2].path).expect("removed");
            }
            answers.borrow_mut().pop_front().expect("no more tries")
        };
        let tell = |notice| told.borrow_mut().push(notice);
        hand_in(grants.to_vec(), propose, tell).await;

        let tried = tried.into_inner();
        let ids = tried.iter().map(|(_, id, key)| (*id, *key));
        let [first, second, third] = grants.each_ref().map(|grant| (grant.id, grant.key));
        let expected = std::iter::repeat_n(first, 9).chain([second, third]);
        assert!(ids.eq(expected), "{tried:?}");
        let at = tried.iter().map(|(at, ..)| at.as_millis());
        let at = at.take(9).collect::<Vec<_>>();
        assert_eq!(at, [0, 200, 600, 1400, 3000, 6200, 11200, 16200, 21200]);
        let told = told.into_inner();
        let taken = |notice: &Notice, of: ClientKey| matches!(notice, Notice::KeyTaken { key, error: None } if *key == of);
        assert!(
            taken(&told[0], first.1) && taken(&told[2], third.1),
            "{told:?}"
        );
        assert!(
            matches!(&told[1], Notice::KeyWaits { key, reason } if *key == second.1 && *reason == Rejected::NotVoter),
            "{told:?}"
        );
        assert_eq!(told.len(), 3);
        assert_eq!(voucher.read(&meta.0).expect("read").0, [grants[1].clone()]);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_removed_is_told() {
        let meta = Scratch::new("stuck");
        let grant = Grant {
            id: [1; 16],
            key: some_key(),
            path: meta.0.join("a-directory"),
        };
        fs::create_dir(&grant.path).expect("a directory");
        let told = RefCell::new(Vec::new());
        let tell = |notice| told.borrow_mut().push(notice);
        hand_in(vec![grant], async |_, _| Fate::Used, tell).await;
        let told = told.into_inner();
        let [
            Notice::KeyTaken {
                error: Some(error), ..
            },
        ] = &told[..]
        else {
            panic!("{told:?}")
        };
        assert!(error.contains("a-directory"), "{error}");
    }
}
