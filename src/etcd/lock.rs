//! One lease key and one durable value per resource. Calls run on a blocking
//! worker. An RPC failure means unknown outcome. Never replay blindly.
use super::{blocking, failed, EtcdStore, LIMIT};
use atto_object_store::Error;
use etcd_client::{Compare, CompareOp, PutOptions, Txn, TxnOp};
use std::time::Duration;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
#[must_use = "release explicitly or wait for server-side expiry"]
pub struct Grant {
    scope: String,
    resource: String,
    owner: u64,
    epoch: i64,
    generation: i64,
}
impl Grant {
    pub fn epoch(&self) -> i64 {
        self.epoch
    }
    pub fn owner(&self) -> u64 {
        self.owner
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Value {
    pub revision: i64,
    pub bytes: Vec<u8>,
}
impl EtcdStore {
    fn lock_path(&self, kind: &str, resource: &str) -> Result<String> {
        if resource.is_empty()
            || resource.len() > 256
            || !resource
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(Error::Backend("invalid resource".into()));
        }
        // Separate from ObjectStore keys, including keys with arbitrary slashes.
        Ok(format!("/atto-lock{}{kind}/{resource}", self.prefix))
    }
    fn guarded(&self, g: &Grant) -> Result<Compare> {
        if g.scope != self.prefix {
            return Err(Error::PreconditionFailed);
        }
        Ok(Compare::mod_revision(
            self.lock_path("lease", &g.resource)?,
            CompareOp::Equal,
            g.generation,
        ))
    }
    fn checked_txn(&mut self, txn: Txn) -> Result<i64> {
        blocking()?;
        let r = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), self.client.txn(txn)).await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        let h = r.header().ok_or_else(failed)?;
        if h.cluster_id() != self.cluster || h.revision() <= 0 {
            return Err(failed());
        }
        if !r.succeeded() {
            return Err(Error::PreconditionFailed);
        }
        Ok(h.revision())
    }
    fn install(&mut self, resource: &str, owner: u64, ttl: i64, condition: Compare) -> Result<i64> {
        blocking()?;
        if owner == 0 || !(1..=300).contains(&ttl) {
            return Err(Error::Backend("invalid owner or TTL".into()));
        }
        let key = self.lock_path("lease", resource)?;
        let lease = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), self.client.lease_grant(ttl, None))
                    .await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        if lease.header().ok_or_else(failed)?.cluster_id() != self.cluster
            || lease.id() == 0
            || lease.ttl() <= 0
        {
            return Err(failed());
        }
        let op = TxnOp::put(
            key,
            owner.to_be_bytes().to_vec(),
            Some(PutOptions::new().with_lease(lease.id())),
        );
        let result = self.checked_txn(Txn::new().when([condition]).and_then([op]));
        // Only a definitive comparison failure proves the new lease was unused.
        if matches!(result, Err(Error::PreconditionFailed)) {
            let _ = self.runtime.as_ref().ok_or_else(failed)?.block_on(async {
                tokio::time::timeout(Duration::from_secs(2), self.client.lease_revoke(lease.id()))
                    .await
            });
        }
        result
    }
    pub fn try_acquire(&mut self, resource: &str, owner: u64, ttl_seconds: i64) -> Result<Grant> {
        let key = self.lock_path("lease", resource)?;
        let epoch = self.install(
            resource,
            owner,
            ttl_seconds,
            Compare::version(key, CompareOp::Equal, 0),
        )?;
        Ok(Grant {
            scope: self.prefix.clone(),
            resource: resource.into(),
            owner,
            epoch,
            generation: epoch,
        })
    }
    /// Replace the backing lease only while the old grant is still current.
    /// The old lease loses its key and expires independently.
    pub fn renew(&mut self, g: &mut Grant, ttl_seconds: i64) -> Result<()> {
        let condition = self.guarded(g)?;
        g.generation = self.install(&g.resource, g.owner, ttl_seconds, condition)?;
        Ok(())
    }
    pub fn release(&mut self, g: Grant) -> Result<()> {
        let condition = self.guarded(&g)?;
        let key = self.lock_path("lease", &g.resource)?;
        self.checked_txn(
            Txn::new()
                .when([condition])
                .and_then([TxnOp::delete(key, None)]),
        )?;
        Ok(())
    }
    /// Expected revision zero requires an absent value. The value outlives its lease.
    pub fn publish(&mut self, g: &Grant, expected: i64, bytes: Vec<u8>) -> Result<i64> {
        if expected < 0 || bytes.len() > LIMIT {
            return Err(Error::Backend("invalid revision or size".into()));
        }
        let key = self.lock_path("value", &g.resource)?;
        let current = Compare::mod_revision(key.clone(), CompareOp::Equal, expected);
        self.checked_txn(
            Txn::new()
                .when([self.guarded(g)?, current])
                .and_then([TxnOp::put(key, bytes, None)]),
        )
    }
    pub fn read_value(&self, resource: &str) -> Result<Option<Value>> {
        blocking()?;
        let key = self.lock_path("value", resource)?;
        let mut client = self.client.clone();
        let response = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), client.get(key, None)).await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        if response.header().ok_or_else(failed)?.cluster_id() != self.cluster {
            return Err(failed());
        }
        let Some(kv) = response.kvs().first() else {
            return Ok(None);
        };
        if kv.mod_revision() <= 0 || kv.value().len() > LIMIT {
            return Err(failed());
        }
        Ok(Some(Value {
            revision: kv.mod_revision(),
            bytes: kv.value().to_vec(),
        }))
    }
}
pub mod batch;
