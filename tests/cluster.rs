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
                for (key, value) in [("42", 60_i64), ("43", 7_i64)] {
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
