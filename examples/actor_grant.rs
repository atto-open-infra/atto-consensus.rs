//! Private stdio protocol for one short-lived grant. No network listener.
use atto_consensus::etcd::EtcdStore;
use atto_object_store::Error;
use std::{
    env, fs,
    io::{self, BufRead, Read, Write},
    path::PathBuf,
};

fn reply(value: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{value}")?;
    out.flush()
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [resource, owner, ttl] = args.as_slice() else {
        return Err("invalid arguments".into());
    };
    let dir = PathBuf::from(env::var("ATTO_TLS_DIR")?);
    let endpoints = env::var("ATTO_ENDPOINTS")?
        .split(',')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut store = EtcdStore::connect(
        &endpoints,
        env::var("ATTO_CLUSTER_ID")?.parse()?,
        &env::var("ATTO_NAMESPACE")?,
        &fs::read(dir.join("client-ca.pem"))?,
        &fs::read(dir.join("probe.pem"))?,
        &fs::read(dir.join("probe.key"))?,
    )
    .map_err(|_| "unavailable")?;
    let guard = match store.try_acquire(resource, owner.parse()?, ttl.parse()?) {
        Ok(g) => g,
        Err(Error::PreconditionFailed) => {
            reply("busy")?;
            return Ok(());
        }
        Err(_) => return Err("unknown grant".into()),
    };
    let mut input = io::stdin().lock();
    let mut used = false;
    let mut read = false;
    let result = (|| -> io::Result<()> {
        reply(&format!("grant {}", guard.epoch()))?;
        loop {
            let mut line = String::new();
            if input.by_ref().take(96).read_line(&mut line)? == 0 {
                return Ok(());
            }
            if !line.ends_with('\n') {
                return reply("invalid");
            }
            let fields: Vec<_> = line.split_whitespace().collect();
            match fields.as_slice() {
                ["snapshot"] if !used && !read => {
                    read = true;
                    match store.read_value(resource) {
                        Ok(None) => reply("point 0 0")?,
                        Ok(Some(point)) => {
                            let Ok(raw) = <[u8; 8]>::try_from(point.bytes) else {
                                return reply("invalid");
                            };
                            reply(&format!(
                                "point {} {}",
                                point.revision,
                                i64::from_be_bytes(raw)
                            ))?;
                        }
                        Err(_) => return reply("unknown"),
                    }
                }
                ["release"] => return Ok(()),
                ["write", rev, value] if !used => {
                    let (Ok(revision), Ok(amount)) = (rev.parse::<i64>(), value.parse::<i64>())
                    else {
                        return reply("invalid");
                    };
                    used = true;
                    match store.publish(&guard, revision, amount.to_be_bytes().to_vec()) {
                        Ok(next) => reply(&format!("written {next}"))?,
                        Err(Error::PreconditionFailed) => reply("stale")?,
                        Err(_) => reply("unknown")?,
                    }
                }
                _ => return reply("invalid"),
            }
        }
    })();
    let released = store.release(guard);
    result?;
    match released {
        Ok(()) => reply("released")?,
        Err(Error::PreconditionFailed) => reply("expired")?,
        Err(_) => reply("unknown")?,
    }
    Ok(())
}
fn main() {
    if run().is_err() {
        std::process::exit(1)
    }
}
