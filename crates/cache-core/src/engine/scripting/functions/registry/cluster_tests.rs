use super::Registry;
use crate::{
    engine::{
        scripting::{limits, routing},
        Engine,
    },
    protocol::Reply,
};
use std::sync::atomic::AtomicBool;

#[test]
fn function_routing_matches_native_cluster_and_migration() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../function-cluster-fixtures.json")).unwrap();
    assert_eq!(fixture["redis_version"], "8.2.11");
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 87);
    let slot = fixture["moving_slot"].as_u64().unwrap() as u16;
    for case in fixture["cases"].as_array().unwrap() {
        let node = case["node"].as_u64().unwrap() as usize;
        let mut cluster = routing::tests::cluster(node);
        if case["phase"] == "migration" {
            if node == 0 {
                cluster.topology.migrating.insert(slot, 1);
            } else {
                cluster.topology.importing.insert(slot, 0);
            }
        }
        let mut engine = Engine::new(1024 * 1024);
        for initial in case["initial"].as_array().unwrap() {
            engine.execute(
                &[
                    b"SET",
                    initial[0].as_str().unwrap().as_bytes(),
                    initial[1].as_str().unwrap().as_bytes(),
                ],
                1000,
                |_| true,
            );
        }
        let mut registry = Registry::new().unwrap();
        let source = case["source"].as_str().unwrap().as_bytes();
        assert!(matches!(
            registry
                .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
                .unwrap(),
            Reply::Bulk(Some(_))
        ));
        let owned: Vec<Vec<u8>> = case["command"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                value.as_str().map_or_else(
                    || value.to_string().into_bytes(),
                    |value| value.as_bytes().to_vec(),
                )
            })
            .collect();
        let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
        let cancel = AtomicBool::new(false);
        let reply = registry
            .execute_cluster(
                &mut engine,
                &args,
                Some((&cluster, case["asking"].as_bool().unwrap())),
                1000,
                limits::Limits {
                    instructions: Some(100_000),
                    deadline: None,
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                |_| true,
            )
            .unwrap();
        let mut wire = Vec::new();
        reply.encode(&mut wire);
        let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
    }
}
