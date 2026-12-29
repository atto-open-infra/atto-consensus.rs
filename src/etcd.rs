//! Small conditional records for a dedicated, authenticated etcd cluster.
//! Call from a blocking worker. An RPC failure can mean a committed write.
use atto_object_store::{Condition, Error, Object, ObjectStore, Version};
use etcd_client::{
    Certificate, Client, Compare, CompareOp, ConnectOptions, Identity, TlsOptions, Txn, TxnOp,
};
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

const LIMIT: usize = 256 * 1024;
fn failed() -> Error {
    Error::Backend("etcd unavailable or outcome unknown; reconcile before retry".into())
}
fn blocking() -> Result<(), Error> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::Backend("use a blocking thread outside Tokio".into()));
    }
    Ok(())
}
pub struct EtcdStore {
    client: Client,
    runtime: Option<Runtime>,
    cluster: u64,
    prefix: String,
}
impl Drop for EtcdStore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
impl EtcdStore {
    /// Endpoints must belong to one cluster with a dedicated trust root. The caller
    /// supplies a trusted cluster ID obtained during provisioning, never from a token.
    pub fn connect(
        endpoints: &[String],
        cluster: u64,
        namespace: &str,
        ca: &[u8],
        cert: &[u8],
        private_key: &[u8],
    ) -> Result<Self, Error> {
        blocking()?;
        if endpoints.is_empty()
            || endpoints.len() > 9
            || cluster == 0
            || namespace.is_empty()
            || namespace.len() > 64
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            || endpoints
                .iter()
                .any(|e| !e.starts_with("https://") || e.len() > 512 || e.contains('@'))
        {
            return Err(Error::Backend("invalid etcd configuration".into()));
        }
        let timeout = Duration::from_secs(4);
        let tls = TlsOptions::new()
            .ca_certificate(Certificate::from_pem(ca.to_vec()))
            .identity(Identity::from_pem(cert.to_vec(), private_key.to_vec()));
        let options = ConnectOptions::new()
            .with_tls(tls)
            .with_connect_timeout(timeout)
            .with_timeout(timeout)
            .with_require_leader(true);
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|_| failed())?;
        let client = runtime
            .block_on(Client::connect(endpoints, Some(options)))
            .map_err(|_| failed())?;
        let store = Self {
            client,
            runtime: Some(runtime),
            cluster,
            prefix: format!("/atto/v1/{cluster}/{namespace}/"),
        };
        store.get("cluster-probe")?;
        Ok(store)
    }
    fn key(&self, key: &str) -> Result<Vec<u8>, Error> {
        if key.is_empty() || key.len() > 1024 || key.contains('\0') {
            return Err(Error::Backend("invalid key".into()));
        }
        Ok(format!("{}{key}", self.prefix).into_bytes())
    }
    fn version(&self, key: &str, revision: i64) -> Version {
        Version(format!("{}{key}#{revision}", self.prefix))
    }
    fn compare(&self, key: &str, condition: Condition) -> Result<Compare, Error> {
        let name = self.key(key)?;
        match condition {
            Condition::Absent => Ok(Compare::version(name, CompareOp::Equal, 0)),
            Condition::Match(v) => {
                let revision =
                    v.0.rsplit_once('#')
                        .and_then(|(_, v)| v.parse::<i64>().ok())
                        .filter(|r| *r > 0)
                        .ok_or(Error::PreconditionFailed)?;
                if self.version(key, revision) != v {
                    return Err(Error::PreconditionFailed);
                }
                Ok(Compare::mod_revision(name, CompareOp::Equal, revision))
            }
        }
    }
}
impl ObjectStore for EtcdStore {
    fn get(&self, key: &str) -> Result<Option<Object>, Error> {
        blocking()?;
        let name = self.key(key)?;
        let mut client = self.client.clone();
        let r = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), client.get(name, None)).await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        if r.header().ok_or_else(failed)?.cluster_id() != self.cluster {
            return Err(failed());
        }
        let Some(kv) = r.kvs().first() else {
            return Ok(None);
        };
        if kv.value().len() > LIMIT || kv.mod_revision() <= 0 {
            return Err(failed());
        }
        Ok(Some(Object {
            bytes: kv.value().to_vec(),
            version: self.version(key, kv.mod_revision()),
        }))
    }
    fn put(&mut self, key: &str, bytes: Vec<u8>, condition: Condition) -> Result<Version, Error> {
        blocking()?;
        if bytes.len() > LIMIT {
            return Err(Error::Backend("etcd control record too large".into()));
        }
        let txn = Txn::new()
            .when([self.compare(key, condition)?])
            .and_then([TxnOp::put(self.key(key)?, bytes, None)]);
        let r = self
            .runtime
            .as_ref()
            .ok_or_else(failed)?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(6), self.client.txn(txn)).await
            })
            .map_err(|_| failed())?
            .map_err(|_| failed())?;
        let header = r.header().ok_or_else(failed)?;
        if header.cluster_id() != self.cluster || header.revision() <= 0 {
            return Err(failed());
        }
        if !r.succeeded() {
            return Err(Error::PreconditionFailed);
        }
        Ok(self.version(key, header.revision()))
    }
}
