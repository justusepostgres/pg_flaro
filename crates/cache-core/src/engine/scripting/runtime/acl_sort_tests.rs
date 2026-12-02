use super::*;
use crate::engine::Engine;
use std::sync::atomic::AtomicBool;
fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
#[test]
fn sort_indirect_acl_reads_and_probes_match_native_redis() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../acl-sort-fixtures.json")).unwrap();
    assert_eq!(fixture["redis_version"], "8.2.11");
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 1260);
    let mut runtime = Runtime::new().unwrap();
    for case in cases {
        let rules: Vec<_> = case["rules"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| bytes(v.as_str().unwrap()))
            .collect();
        let rules: Vec<_> = rules.iter().map(Vec::as_slice).collect();
        let policy = crate::acl::Policy::from_rules(b"probe", &rules);
        let owned: Vec<_> = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| bytes(v.as_str().unwrap()))
            .collect();
        let args: Vec<_> = owned.iter().map(Vec::as_slice).collect();
        let mut engine = Engine::new(1024 * 1024);
        for args in [
            vec![b"RPUSH".as_slice(), b"source", b"2", b"1"],
            vec![b"SET", b"dest", b"unchanged"],
            vec![b"MSET", b"w:1", b"5", b"w:2", b"3"],
            vec![b"HSET", b"h:1", b"field", b"hello"],
        ] {
            engine.execute(&args, 1000, |_| true);
        }
        let reply = if case["mode"] == "direct" {
            policy
                .error(&args)
                .or_else(|| policy.command_error(&args))
                .unwrap_or_else(|| engine.execute(&args, 1000, |_| true))
        } else {
            let source = if case["mode"] == "lua" {
                b"return redis.pcall(unpack(ARGV))".as_slice()
            } else {
                b"return redis.acl_check_cmd(unpack(ARGV))".as_slice()
            };
            match runtime.run(
                source,
                &[],
                &args,
                limits::Limits {
                    instructions: Some(100000),
                    deadline: None,
                    cancel: &AtomicBool::new(false),
                    policy: Some(&policy),
                    control: None,
                    service: None,
                },
                false,
                |args| engine.execute(args, 1000, |_| true),
            ) {
                Ok(reply) | Err(limits::Error::Script(reply)) => reply,
                Err(error) => panic!("{error:?}"),
            }
        };
        let mut wire = Vec::new();
        reply.encode(&mut wire);
        assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
        let mut destination = Vec::new();
        let kind = engine.execute(&[b"TYPE", b"dest"], 1000, |_| true);
        kind.encode(&mut destination);
        let args: &[&[u8]] = if kind == Reply::Simple("list") {
            &[b"LRANGE", b"dest", b"0", b"-1"]
        } else {
            &[b"GET", b"dest"]
        };
        engine
            .execute(args, 1000, |_| true)
            .encode(&mut destination);
        assert_eq!(
            destination,
            bytes(case["destination"].as_str().unwrap()),
            "{case}"
        );
    }
}
