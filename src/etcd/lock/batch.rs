//! Bounded, single-cluster transactions. Use on a dedicated blocking worker.
use super::{
    blocking, failed, Compare, CompareOp, Duration, Error, EtcdStore, Grant, Result, Txn, TxnOp,
    Value, LIMIT,
};
use sha2::{Digest, Sha256};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed(i64),
    Aborted,
    // A timed-out transaction may still be in flight.
    Pending,
}

#[derive(Debug)]
pub struct Operation {
    id: u128,
    intent: [u8; 32],
}
impl Operation {
    /// Supply the canonical business request, including principal and ordered keys.
    /// Persist the ID and request before dispatch. IDs are namespace-wide.
    pub fn new(id: u128, request: &[u8]) -> Result<Self> {
        if id == 0 || request.is_empty() || request.len() > LIMIT {
            return Err(Error::Backend("invalid operation".into()));
        }
        Ok(Self {
            id,
            intent: Sha256::digest(request).into(),
        })
    }
    fn record(&self, status: u8) -> Vec<u8> {
        let mut bytes = vec![status];
        bytes.extend_from_slice(&self.intent);
        bytes
    }
}

#[must_use = "dropping a guard cancels its unpublished writes"]
pub struct BatchGuard<'a> {
    store: &'a mut EtcdStore,
    grants: Vec<Grant>,
}
impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        // A failed release is bounded by the server TTL. Never delete a successor.
        for g in self.grants.drain(..) {
            let _ = self.store.release(g);
        }
    }
}

pub struct Write<'a> {
    pub key: &'a str,
    pub expected: i64,
    pub bytes: Vec<u8>,
}

impl EtcdStore {
    fn outcome_key(&self, op: &Operation) -> Result<String> {
        self.lock_path("outcome", &format!("{:032x}", op.id))
    }
    pub fn resolve(&self, op: &Operation) -> Result<Outcome> {
        blocking()?;
        let key = self.outcome_key(op)?;
        let mut client = self.client.clone();
        let r = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), client.get(key, None)).await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        if r.header().ok_or_else(failed)?.cluster_id() != self.cluster {
            return Err(failed());
        }
        let Some(kv) = r.kvs().first() else {
            return Ok(Outcome::Pending);
        };
        if kv.version() != 1 || kv.mod_revision() <= 0 {
            return Err(failed());
        }
        if kv.value() == op.record(1) {
            Ok(Outcome::Committed(kv.mod_revision()))
        } else if kv.value() == op.record(0) {
            Ok(Outcome::Aborted)
        } else {
            Err(Error::PreconditionFailed)
        }
    }
    /// Race a possibly late commit using the same absent-record condition.
    pub fn cancel_or_resolve(&mut self, op: &Operation) -> Result<Outcome> {
        let key = self.outcome_key(op)?;
        let txn = Txn::new()
            .when([Compare::version(key.clone(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(key, op.record(0), None)]);
        match self.checked_txn(txn) {
            Ok(_) => Ok(Outcome::Aborted),
            Err(Error::PreconditionFailed) => self.resolve(op),
            Err(e) => Err(e),
        }
    }
    /// Canonical ordering and fail-fast acquisition. Partial acquisition unwinds on drop.
    pub fn lock_batch(&mut self, keys: &[&str], owner: u64, ttl: i64) -> Result<BatchGuard<'_>> {
        if keys.is_empty() || keys.len() > 32 {
            return Err(Error::PreconditionFailed);
        }
        let mut names = keys.to_vec();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err(Error::PreconditionFailed);
        }
        for k in &names {
            self.lock_path("lease", k)?;
        }
        let mut batch = BatchGuard {
            store: self,
            grants: Vec::with_capacity(names.len()),
        };
        for k in names {
            batch.grants.push(batch.store.try_acquire(k, owner, ttl)?);
        }
        Ok(batch)
    }
}
impl BatchGuard<'_> {
    pub fn read(&self, key: &str) -> Result<Option<Value>> {
        if !self.grants.iter().any(|g| g.resource == key) {
            return Err(Error::PreconditionFailed);
        }
        self.store.read_value(key)
    }
    pub fn renew(&mut self, ttl: i64) -> Result<()> {
        for g in &mut self.grants {
            self.store.renew(g, ttl)?;
        }
        Ok(())
    }
    /// Consumes the only guard. All keys, generations and revisions are checked
    /// at the same linearization point as the durable decision and lease removal.
    pub fn commit(mut self, op: &Operation, mut writes: Vec<Write<'_>>) -> Result<i64> {
        if writes.len() != self.grants.len() {
            return Err(Error::PreconditionFailed);
        }
        writes.sort_unstable_by_key(|w| w.key);
        let receipt = self.store.outcome_key(op)?;
        let mut checks = vec![Compare::version(receipt.clone(), CompareOp::Equal, 0)];
        let mut actions = vec![TxnOp::put(receipt, op.record(1), None)];
        let mut remaining = LIMIT;
        for (g, w) in self.grants.iter().zip(writes) {
            if w.key != g.resource || w.expected < 0 {
                return Err(Error::PreconditionFailed);
            }
            remaining = remaining
                .checked_sub(w.bytes.len())
                .ok_or(Error::PreconditionFailed)?;
            let key = self.store.lock_path("value", w.key)?;
            checks.push(self.store.guarded(g)?);
            checks.push(Compare::mod_revision(
                key.clone(),
                CompareOp::Equal,
                w.expected,
            ));
            actions.push(TxnOp::put(key, w.bytes, None));
            actions.push(TxnOp::delete(self.store.lock_path("lease", w.key)?, None));
        }
        let rev = self
            .store
            .checked_txn(Txn::new().when(checks).and_then(actions))?;
        self.grants.clear();
        Ok(rev)
    }
}
