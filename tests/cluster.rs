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
