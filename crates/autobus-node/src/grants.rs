//! Admin keys that a voter lets in on its own word.
//!
//! An operator who has lost every admin key writes one into the metadata
//! directory of a voter that does not run. Whoever can do that could as well
//! take the key of the node. The voter proposes it on its next start, and
//! removes the file once the registry has answered: the key can be revoked
//! later, and must not come back with a start after that. A grant says up to
//! where the voter knew the registry when the key was left, and the registry
//! takes none for a key that was changed after that. So another voter that
//! got the same key brings it back no more than a copy of the file does.

use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autobus_core::id::{ClientKey, ClusterId, GenerationId, NodeId, Slot};
use autobus_core::registry::Rejected;
use autobus_nats::nkey::{decode_user_public_key, encode_user_public_key};
use autobus_nats::peer::{NodeSigner, verify_node_signature};
use serde::{Deserialize, Serialize};

use crate::daemon::{Error, Notice, failed, hex, random, replace, sync_dir, unhex};
use crate::format::from_json;

const GRANTS_DIR: &str = "grants";
const SUFFIX: &str = "json";
// Not a grant yet: nobody reads it.
const STAGED: &str = "grant.tmp";
const FORMAT: u32 = 2;
const DOMAIN: &[u8] = b"autobus-grant-v2\0";

// How soon a grant is tried again, and how slowly in the end: a cluster can
// take long to have its majority back.
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// An admin key that waits for the next start of a voter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Grant {
    pub(crate) id: [u8; 16],
    pub(crate) key: ClientKey,
    /// What the node knew of the registry when the key was left.
    pub(crate) seen: Slot,
    pub(crate) path: PathBuf,
}

/// What the registry made of a grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Fate {
    /// It is on record, from now on or from an earlier try.
    Used,
    /// Nobody knows yet. It is safe to try again.
    Open,
    /// It does not count, for this reason.
    Refused(Rejected),
}

/// Proposes each grant until there is an answer. The file goes with the answer
/// and not before: a node that ends in between proposes it again, and the
/// registry takes none twice. One that is refused goes as well. Whoever left it
/// has given up on it long before the node votes again, say.
pub(crate) async fn hand_in<W>(
    grants: Vec<Grant>,
    propose: impl Fn(Grant) -> W,
    tell: impl Fn(Notice),
) where
    W: Future<Output = Fate>,
{
    for grant in grants {
        let key = grant.key;
        let mut pause = FIRST_PAUSE;
        let fate = loop {
            match propose(grant.clone()).await {
                Fate::Open => tokio::time::sleep(pause).await,
                fate => break fate,
            }
            pause = (2 * pause).min(LONGEST_PAUSE);
        };
        // A disk that hangs holds up this and nothing else.
        let removed = tokio::task::spawn_blocking(move || grant.remove()).await;
        let error = match removed {
            Ok(removed) => removed.err().map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        tell(match fate {
            Fate::Refused(reason) => Notice::KeyRefused { key, reason, error },
            _ => Notice::KeyTaken { key, error },
        });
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
    seen: u64,
    signature: String,
}

impl Voucher<'_> {
    // What the node signs. A file that is copied to another node, or kept
    // from another cluster, does not fit there. Neither does one from before
    // a recovery of the cluster, which may not know that it was used.
    fn message(&self, id: &[u8; 16], key: ClientKey, seen: Slot) -> Vec<u8> {
        let node = self.node.0.to_be_bytes();
        let place = [DOMAIN, &self.cluster.0, &self.generation.0, &node].concat();
        [&place, &id[..], &key.0, &seen.0.to_be_bytes()].concat()
    }

    /// Puts `key` into the metadata directory `meta` for the next start of the
    /// node, which knows the registry up to `seen`. A key that waits there
    /// already is left as it is, unless the node has learned something since.
    pub(crate) fn write(&self, meta: &Path, key: ClientKey, seen: Slot) -> Result<Grant, Error> {
        let (waiting, _) = self.read(meta)?;
        let (same, older): (Vec<_>, Vec<_>) = waiting
            .into_iter()
            .filter(|grant| grant.key == key)
            .partition(|grant| grant.seen == seen);
        if let Some(grant) = same.into_iter().next() {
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
        let signature = self.signer.sign(&self.message(&id, key, seen));
        let signature = signature.map_err(|error| failed("sign a grant in", &dir, error))?;
        let file = GrantFile {
            format: FORMAT,
            grant_id: hex(&id),
            pubkey: encode_user_public_key(key),
            seen: seen.0,
            signature: hex(&signature),
        };
        let path = dir.join(&file.grant_id).with_extension(SUFFIX);
        let text = serde_json::to_vec_pretty(&file);
        let text = text.map_err(|error| failed("write", &path, error))?;
        replace(&dir.join(STAGED), &path, &text)?;
        older.iter().try_for_each(Grant::remove)?;
        Ok(Grant {
            id,
            key,
            seen,
            path,
        })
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
                Ok(grant) => grants.push(grant),
                Err(why) => wrong.push(failed("use the grant in", &path, why)),
            }
        }
        grants.sort_by(|a, b| a.path.cmp(&b.path));
        Ok((grants, wrong))
    }

    fn read_one(&self, path: &Path) -> Result<Grant, String> {
        let bytes = fs::read(path).map_err(|error| error.to_string())?;
        let file: GrantFile = from_json(&bytes, FORMAT)?;
        let id = unhex(&file.grant_id).ok_or("its ID is not one")?;
        // Who removes a grant that was used removes this file, and no copy.
        if path.file_stem() != Some(OsStr::new(&hex(&id))) {
            return Err("it does not have the name of its ID".to_owned());
        }
        let key = decode_user_public_key(&file.pubkey).map_err(|error| error.to_string())?;
        let signature = unhex(&file.signature).ok_or("its signature is not one")?;
        let seen = Slot(file.seen);
        let message = self.message(&id, key, seen);
        verify_node_signature(self.signer.node_key(), &message, &signature)
            .map_err(|_| "this node did not sign it")?;
        Ok(Grant {
            id,
            key,
            seen,
            path: path.to_path_buf(),
        })
    }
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
    fn the_file_of_a_grant_is_what_version_1_wrote() {
        let text = r#"{
  "format": 2,
  "grant_id": "01010101010101010101010101010101",
  "pubkey": "UABC",
  "seen": 5,
  "signature": "0202"
}"#;
        crate::format::assert_fixed::<GrantFile>(FORMAT, text);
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
        let first = voucher.write(&meta.0, one, Slot(5)).expect("written");
        let again = voucher.write(&meta.0, one, Slot(5));
        assert_eq!(again.expect("there"), first);
        let second = voucher.write(&meta.0, two, Slot(5)).expect("written");
        assert_ne!(first.id, second.id);

        let (mut waiting, wrong) = voucher.read(&meta.0).expect("read");
        assert!(wrong.is_empty(), "{wrong:?}");
        waiting.sort_by_key(|grant| grant.key != one);
        assert_eq!(waiting, [first.clone(), second.clone()]);

        // The node has learned something since, which can be about the key.
        let later = voucher.write(&meta.0, one, Slot(9)).expect("written");
        assert_ne!(later.id, first.id);
        assert_eq!(later.seen, Slot(9));
        let (mut waiting, _) = voucher.read(&meta.0).expect("read");
        waiting.sort_by_key(|grant| grant.key != one);
        assert_eq!(waiting, [later.clone(), second.clone()]);

        fs::remove_file(&later.path).expect("removed");
        assert_eq!(voucher.read(&meta.0).expect("read").0, [second]);
        // The key can be let in once more, and that is another grant.
        let again = voucher.write(&meta.0, one, Slot(9)).expect("written");
        assert_ne!(again.id, later.id);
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
        let grant = voucher(7, 1, 3, &signer).write(&meta.0, some_key(), Slot(5));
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
            ("\"seen\": 5", "\"seen\": 6", "did not sign"),
            ("\"format\": 2", "\"format\": 3", "it is in format 3"),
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
        let next = voucher(7, 1, 3, &signer).write(&meta.0, some_key(), Slot(5));
        next.expect("written");
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_goes_with_the_answer_and_not_before() {
        let meta = Scratch::new("handed");
        let signer = NodeSigner::generate();
        let voucher = Voucher {
            cluster: ClusterId([7; 16]),
            generation: GenerationId([1; 16]),
            node: NodeId(3),
            signer: &signer,
        };
        let write = || {
            voucher
                .write(&meta.0, some_key(), Slot(5))
                .expect("written")
        };
        let grants = [write(), write(), write()];
        // The first has to be tried often, the second does not count, and
        // the file of the third is gone when it is to be removed.
        let open = std::iter::repeat_n(Fate::Open, 8);
        let answers = open.chain([Fate::Used, Fate::Refused(Rejected::NotVoter), Fate::Used]);
        let answers = RefCell::new(answers.collect::<VecDeque<_>>());
        let (tried, told) = (RefCell::new(Vec::new()), RefCell::new(Vec::new()));
        let started = tokio::time::Instant::now();
        let propose = async |grant: Grant| {
            tried
                .borrow_mut()
                .push((started.elapsed(), grant.id, grant.key));
            // Nothing is removed as long as there is no answer.
            assert_eq!(grants[0].path.exists(), told.borrow().is_empty());
            if grant == grants[2] {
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
            matches!(&told[1], Notice::KeyRefused { key, reason, error: None } if *key == second.1 && *reason == Rejected::NotVoter),
            "{told:?}"
        );
        assert_eq!(told.len(), 3);
        // One that was refused does not come back when the node votes again.
        assert_eq!(voucher.read(&meta.0).expect("read").0, []);
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_removed_is_told() {
        let meta = Scratch::new("stuck");
        let grant = Grant {
            id: [1; 16],
            key: some_key(),
            seen: Slot(5),
            path: meta.0.join("a-directory"),
        };
        fs::create_dir(&grant.path).expect("a directory");
        let told = RefCell::new(Vec::new());
        let tell = |notice| told.borrow_mut().push(notice);
        hand_in(vec![grant], async |_| Fate::Used, tell).await;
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
