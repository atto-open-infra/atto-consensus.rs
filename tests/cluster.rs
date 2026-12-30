#![cfg(feature = "etcd")]
use atto_consensus::etcd::EtcdStore;
use atto_fencing::authority;
use atto_object_store::{Condition, Error, ObjectStore};
use std::{env, fs, path::PathBuf};
#[test]
#[ignore = "only on the ephemeral mTLS cluster"]
fn cluster() {
    let dir = PathBuf::from(env::var("ATTO_FIXTURES").unwrap());
    let read = |file: &str| fs::read(dir.join(file)).unwrap();
    let node = env::var("ATTO_NODE").unwrap();
    let phase = env::var("ATTO_PHASE").unwrap();
    let cluster_id = env::var("ATTO_CLUSTER_ID").unwrap().parse().unwrap();
    let connect = |id| {
        EtcdStore::connect(
            &[format!("https://127.0.0.1:1237{node}")],
            id,
            "qualification",
            &read("client-ca.pem"),
            &read("probe.pem"),
            &read("probe.key"),
        )
    };
    let store = connect(cluster_id);
    if phase == "minority" {
        assert!(
            store.is_err(),
            "minority unexpectedly served a linearizable probe"
        );
        println!("minority refused admission");
        return;
    }
    let mut store = store.unwrap();
    match phase.as_str() {
        "create" => {
            let mut rival = connect(cluster_id).unwrap();
            qualify_batch(&mut store, &mut rival);
            let mut old = store.try_acquire("balance", 1, 30).unwrap();
            assert!(matches!(
                rival.try_acquire("balance", 2, 5),
                Err(Error::PreconditionFailed)
            ));
            let epoch = old.epoch();
            let revision = store.publish(&old, 0, b"before".to_vec()).unwrap();
            assert_eq!(
                store.publish(&old, 0, vec![]),
                Err(Error::PreconditionFailed)
            );
            store.renew(&mut old, 2).unwrap();
            assert_eq!(old.epoch(), epoch);
            let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
            let next = loop {
                match rival.try_acquire("balance", 2, 30) {
                    Ok(g) => break g,
                    Err(Error::PreconditionFailed) if std::time::Instant::now() < until => {
                        std::thread::sleep(std::time::Duration::from_millis(500))
                    }
                    _ => panic!("lease takeover failed"),
                }
            };
            assert!(next.epoch() > epoch);
            assert_eq!(
                store.publish(&old, revision, b"stale".to_vec()),
                Err(Error::PreconditionFailed)
            );
            assert_eq!(store.renew(&mut old, 5), Err(Error::PreconditionFailed));
            assert_eq!(store.release(old), Err(Error::PreconditionFailed));
            rival.publish(&next, revision, b"after".to_vec()).unwrap();
            rival.release(next).unwrap();
            println!("lease contention, renewal, expiry, takeover and stale operations verified");
            assert!(connect(cluster_id ^ 1).is_err());
            let a = authority::create(&mut store, "order", "a", b"pending".to_vec()).unwrap();
            assert_eq!(a.epoch, 1);
            let token = store.put("aba", vec![1], Condition::Absent).unwrap();
            let b = store
                .put("aba", vec![2], Condition::Match(token.clone()))
                .unwrap();
            store.put("aba", vec![1], Condition::Match(b)).unwrap();
            assert_eq!(
                store.put("aba", vec![3], Condition::Match(token)),
                Err(Error::PreconditionFailed)
            );
        }
        "majority" => {
            let a = authority::read(&store, "order").unwrap();
            let b = authority::transfer(&mut store, "order", &a.guard(), "b").unwrap();
            assert_eq!(
                authority::commit(&mut store, "order", &a.guard(), vec![]),
                Err(authority::Error::Stale)
            );
            authority::commit(&mut store, "order", &b.guard(), b"committed".to_vec()).unwrap();
        }
        "recover" => {
            if env::var_os("ATTO_ACTOR_HOST").is_some() {
                let host = EtcdStore::connect(
                    &[format!("https://127.0.0.1:1237{node}")],
                    cluster_id,
                    "actor-host",
                    &read("client-ca.pem"),
                    &read("probe.pem"),
                    &read("probe.key"),
                )
                .unwrap();
                use atto_consensus::etcd::lock::batch::{Operation, Outcome};
                let op = Operation::new(101, b"transfer-v1/1/42/43/10").unwrap();
                let Outcome::Committed(rev) = host.resolve(&op).unwrap() else {
                    panic!("missing receipt")
                };
                assert_eq!(host.read_value("42").unwrap().unwrap().revision, rev);
                assert_eq!(host.read_value("43").unwrap().unwrap().revision, rev);
                for (key, value) in [("42", 50_i64), ("43", 17_i64)] {
                    assert_eq!(
                        host.read_value(key).unwrap().unwrap().bytes,
                        value.to_be_bytes()
                    );
                }
                println!("actor host values recovered on member {node}");
            }
            assert_eq!(
                store.read_value("balance").unwrap().unwrap().bytes,
                b"after"
            );
            let a = authority::read(&store, "order").unwrap();
            assert_eq!(
                (a.owner.as_str(), a.epoch, a.payload.as_slice()),
                ("b", 2, b"committed".as_slice())
            );
            assert!(store.get("forbidden").unwrap().is_none());
        }
        _ => panic!("unknown phase"),
    }
    println!("{phase} verified on node {node}");
}

fn qualify_batch(store: &mut EtcdStore, rival: &mut EtcdStore) {
    use atto_consensus::etcd::lock::batch::{Operation, Outcome, Write};
    let op = Operation::new(91, b"bounded batch").unwrap();
    let keys = ["ledger-a", "ledger-b"];
    let writes = |rev| {
        vec![
            Write {
                key: "ledger-a",
                expected: 0,
                bytes: vec![1],
            },
            Write {
                key: "ledger-b",
                expected: rev,
                bytes: vec![2],
            },
        ]
    };
    assert!(store.lock_batch(&["ledger-a", "ledger-a"], 1, 15).is_err());
    let held = rival.try_acquire(keys[1], 2, 15).unwrap();
    assert!(store.lock_batch(&keys, 1, 15).is_err());
    let free = rival.try_acquire(keys[0], 2, 15).unwrap();
    rival.release(free).unwrap();
    rival.release(held).unwrap();
    let guard = store.lock_batch(&keys, 1, 15).unwrap();
    assert_eq!(guard.commit(&op, writes(1)), Err(Error::PreconditionFailed));
    assert_eq!(store.read_value(keys[0]).unwrap(), None);
    assert_eq!(store.resolve(&op).unwrap(), Outcome::Pending);
    let stale = store.lock_batch(&keys, 1, 1).unwrap();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let successor = loop {
        match rival.try_acquire(keys[0], 2, 15) {
            Ok(g) => break g,
            Err(Error::PreconditionFailed) if std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(250))
            }
            _ => panic!("batch lease did not expire"),
        }
    };
    assert_eq!(stale.commit(&op, writes(0)), Err(Error::PreconditionFailed));
    assert!(store.try_acquire(keys[0], 1, 15).is_err());
    rival.release(successor).unwrap();
    assert_eq!(store.read_value(keys[1]).unwrap(), None);
    let late = store.lock_batch(&keys, 1, 15).unwrap();
    assert_eq!(rival.cancel_or_resolve(&op).unwrap(), Outcome::Aborted);
    assert_eq!(late.commit(&op, writes(0)), Err(Error::PreconditionFailed));
    assert_eq!(store.read_value(keys[0]).unwrap(), None);
    assert_eq!(store.read_value(keys[1]).unwrap(), None);
    println!(
        "partial acquisition cleanup, stale revisions, expired batch and late commit rejected"
    );
}
