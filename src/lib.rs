//! Fixed-membership, crash-fault quorum certificates for one ownership change.
//! See PROTOCOL.md for persistence, authorization and liveness assumptions.
use atto_object_store::{Condition, Error as StorageError, ObjectStore};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Stale,
    UnknownMember,
    Duplicate,
    NoMajority,
    BadSignature,
    Conflict,
    Storage(StorageError),
}
impl From<StorageError> for Error {
    fn from(e: StorageError) -> Self {
        Self::Storage(e)
    }
}
pub struct Membership {
    cluster: [u8; 32],
    members: [VerifyingKey; 3],
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transition {
    pub actor: String,
    pub owner: String,
    pub next_epoch: u64,
    /// Digest of the exact current authority record.
    pub parent: [u8; 32],
    /// Digest of the complete proposed replacement, including snapshot selection.
    pub replacement: [u8; 32],
}
#[derive(Clone)]
pub struct Vote {
    pub member: u8,
    pub signature: Signature,
}
fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
impl Membership {
    pub fn new(cluster: [u8; 32], members: [VerifyingKey; 3]) -> Result<Self, Error> {
        for (i, key) in members.iter().enumerate() {
            if key.is_weak() || members[..i].contains(key) {
                return Err(Error::Invalid);
            }
        }
        Ok(Self { cluster, members })
    }
    fn message(&self, t: &Transition) -> Result<Vec<u8>, Error> {
        let mut bytes = b"atto/fencing/v1".to_vec();
        bytes.extend_from_slice(&self.cluster);
        for k in &self.members {
            bytes.extend_from_slice(k.as_bytes())
        }
        for s in [&t.actor, &t.owner] {
            if s.is_empty() || s.len() > 128 || s.contains('\0') {
                return Err(Error::Invalid);
            }
            bytes.push(s.len() as u8);
            bytes.extend_from_slice(s.as_bytes());
        }
        bytes.extend_from_slice(&t.next_epoch.to_be_bytes());
        bytes.extend_from_slice(&t.parent);
        bytes.extend_from_slice(&t.replacement);
        Ok(bytes)
    }
    /// Each signer must use one durable, non-rollbackable journal for its entire lifetime.
    /// The caller authorizes the proposed transition before asking for a vote.
    pub fn vote(
        &self,
        journal: &mut impl ObjectStore,
        signer: &SigningKey,
        current_epoch: u64,
        current_record: &[u8],
        t: &Transition,
    ) -> Result<Vote, Error> {
        if current_epoch.checked_add(1) != Some(t.next_epoch) || hash(current_record) != t.parent {
            return Err(Error::Stale);
        }
        let member = self
            .members
            .iter()
            .position(|k| k == &signer.verifying_key())
            .ok_or(Error::UnknownMember)? as u8;
        let msg = self.message(t)?;
        let mut slot = self.cluster.to_vec();
        slot.extend_from_slice(signer.verifying_key().as_bytes());
        slot.extend_from_slice(&t.next_epoch.to_be_bytes());
        slot.extend_from_slice(t.actor.as_bytes());
        use std::fmt::Write;
        let mut key = String::from("votes/v1/");
        for byte in hash(&slot) {
            write!(key, "{byte:02x}").map_err(|_| Error::Invalid)?;
        }
        match journal.put(&key, msg.clone(), Condition::Absent) {
            Ok(_) => {}
            Err(StorageError::PreconditionFailed) => {
                if journal.get(&key)?.ok_or(Error::Conflict)?.bytes != msg {
                    return Err(Error::Conflict);
                }
            }
            Err(e) => return Err(e.into()),
        }
        Ok(Vote {
            member,
            signature: signer.sign(&msg),
        })
    }
    /// The consuming authority must atomically compare the verified parent at commit.
    pub fn verify(
        &self,
        t: &Transition,
        votes: &[Vote],
        current_epoch: u64,
        current_record: &[u8],
        replacement: &[u8],
    ) -> Result<(), Error> {
        if current_epoch.checked_add(1) != Some(t.next_epoch)
            || hash(current_record) != t.parent
            || hash(replacement) != t.replacement
        {
            return Err(Error::Stale);
        }
        if !(2..=3).contains(&votes.len()) {
            return Err(Error::NoMajority);
        }
        let msg = self.message(t)?;
        let mut seen = [false; 3];
        for vote in votes {
            let i = usize::from(vote.member);
            let k = self.members.get(i).ok_or(Error::UnknownMember)?;
            if seen[i] {
                return Err(Error::Duplicate);
            }
            k.verify_strict(&msg, &vote.signature)
                .map_err(|_| Error::BadSignature)?;
            seen[i] = true;
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_storage_sqlite::cas::SqliteCas;
    #[test]
    fn quorum_binds_identity_parent_and_successor_across_restart() {
        let keys = [1u8, 2, 3].map(|n| SigningKey::from_bytes(&[n; 32]));
        let members = keys.each_ref().map(|k| k.verifying_key());
        let config = Membership::new([9; 32], members).unwrap();
        assert!(Membership::new([9; 32], [members[0]; 3]).is_err());
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("a.db");
        let mut a = SqliteCas::open(&path).unwrap();
        let mut b = SqliteCas::open(d.path().join("b.db")).unwrap();
        let t = Transition {
            actor: "a".into(),
            owner: "west".into(),
            next_epoch: 2,
            parent: hash(b"before"),
            replacement: hash(b"after"),
        };
        let v = config.vote(&mut a, &keys[0], 1, b"before", &t).unwrap();
        drop(a);
        let mut a = SqliteCas::open(&path).unwrap();
        let mut other = t.clone();
        other.owner = "east".into();
        assert!(matches!(
            config.vote(&mut a, &keys[0], 1, b"before", &other),
            Err(Error::Conflict)
        ));
        let replay = config.vote(&mut a, &keys[0], 1, b"before", &t).unwrap();
        assert_eq!(
            config.verify(&t, &[v.clone(), replay], 1, b"before", b"after"),
            Err(Error::Duplicate)
        );
        let votes = [v, config.vote(&mut b, &keys[1], 1, b"before", &t).unwrap()];
        config.verify(&t, &votes, 1, b"before", b"after").unwrap();
        assert_eq!(
            config.verify(&t, &votes[..1], 1, b"before", b"after"),
            Err(Error::NoMajority)
        );
        assert_eq!(
            config.verify(&other, &votes, 1, b"before", b"after"),
            Err(Error::BadSignature)
        );
        assert_eq!(
            config.verify(&t, &votes, 2, b"before", b"after"),
            Err(Error::Stale)
        );
        assert_eq!(
            config.verify(&t, &votes, 1, b"before", b"other"),
            Err(Error::Stale)
        );
        let different = Membership::new([8; 32], members).unwrap();
        assert_eq!(
            different.verify(&t, &votes, 1, b"before", b"after"),
            Err(Error::BadSignature)
        );
    }
}

#[cfg(feature = "etcd")]
pub mod etcd;
