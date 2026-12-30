//! One trusted host request per process. No guest access to TLS or lock data.
use atto_consensus::etcd::{
    lock::batch::{Operation, Outcome, Write},
    EtcdStore,
};
use atto_object_store::Error;
use std::{env, fs, path::PathBuf};

fn report(outcome: Outcome) {
    match outcome {
        Outcome::Committed(rev) => println!("committed {rev}"),
        Outcome::Aborted => println!("aborted"),
        Outcome::Pending => println!("pending"),
    }
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [mode, id, owner, from, to, amount] = args.as_slice() else {
        return Err("arguments".into());
    };
    let owner: u64 = owner.parse()?;
    let amount: i64 = amount.parse()?;
    let from = from.parse::<u64>()?.to_string();
    let to = to.parse::<u64>()?.to_string();
    if owner == 0 || amount <= 0 || from == to {
        return Err("invalid transfer".into());
    }
    let intent = format!("transfer-v1/{owner}/{from}/{to}/{amount}");
    let op = Operation::new(id.parse()?, intent.as_bytes()).map_err(|_| "operation")?;
    let dir = PathBuf::from(env::var("ATTO_TLS_DIR")?);
    let mut store = EtcdStore::connect(
        &env::var("ATTO_ENDPOINTS")?
            .split(',')
            .map(str::to_owned)
            .collect::<Vec<_>>(),
        env::var("ATTO_CLUSTER_ID")?.parse()?,
        &env::var("ATTO_NAMESPACE")?,
        &fs::read(dir.join("client-ca.pem"))?,
        &fs::read(dir.join("probe.pem"))?,
        &fs::read(dir.join("probe.key"))?,
    )
    .map_err(|_| "unavailable")?;
    let status = match mode.as_str() {
        "cancel" => store.cancel_or_resolve(&op),
        "transfer" | "resolve" => store.resolve(&op),
        _ => return Err("mode".into()),
    };
    match status {
        Ok(Outcome::Pending) if mode == "transfer" => {}
        Ok(outcome) => {
            report(outcome);
            return Ok(());
        }
        Err(Error::PreconditionFailed) => {
            println!("mismatch");
            return Ok(());
        }
        Err(_) => return Err("unknown".into()),
    }
    let mut guard = store
        .lock_batch(&[&from, &to], owner, 15)
        .map_err(|_| "unavailable")?;
    let point = |key: &str| -> Option<(i64, i64)> {
        let p = guard.read(key).ok()??;
        Some((p.revision, i64::from_be_bytes(p.bytes.try_into().ok()?)))
    };
    let (ra, a) = point(&from).ok_or("source")?;
    let (rb, b) = point(&to).ok_or("destination")?;
    if a < amount || b < 0 || b.checked_add(amount).is_none() {
        drop(guard);
        report(store.cancel_or_resolve(&op).map_err(|_| "unknown")?);
        return Ok(());
    }
    guard.renew(15).map_err(|_| "renew")?;
    let result = guard.commit(
        &op,
        vec![
            Write {
                key: &from,
                expected: ra,
                bytes: (a - amount).to_be_bytes().to_vec(),
            },
            Write {
                key: &to,
                expected: rb,
                bytes: (b + amount).to_be_bytes().to_vec(),
            },
        ],
    );
    match result {
        Ok(rev) => report(Outcome::Committed(rev)),
        Err(_) => report(store.resolve(&op).map_err(|_| "unknown")?),
    }
    Ok(())
}
fn main() {
    if run().is_err() {
        std::process::exit(1)
    }
}
