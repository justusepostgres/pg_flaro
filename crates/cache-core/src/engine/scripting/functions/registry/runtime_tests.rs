use super::Registry;
use crate::{
    engine::{scripting::limits, Engine},
    protocol::Reply,
};
use std::{
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};
fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
fn wire(reply: Reply) -> Vec<u8> {
    let mut out = Vec::new();
    reply.encode(&mut out);
    out
}

#[test]
fn function_invocations_reset_protocol_and_release_scoped_dispatch() {
    let mut registry = Registry::new().unwrap();
    let source = b"#!lua name=reuse\nredis.register_function('three',function() redis.setresp(3); return 1 end)\nredis.register_function('fail',function() error('failure') end)\nredis.register_function('get',function() return type(redis.call('GET','missing')) end)";
    registry
        .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
        .unwrap();
    let cancel = AtomicBool::new(false);
    for name in [b"three".as_slice(), b"get", b"fail", b"get"] {
        let mut calls = 0;
        let result = registry.call(
            &[b"FCALL", name, b"0"],
            false,
            limits::Limits {
                instructions: Some(100_000),
                deadline: None,
                cancel: &cancel,
                policy: None,
                control: None,
                service: None,
            },
            |_| {
                calls += 1;
                Reply::Bulk(None)
            },
        );
        if name == b"get" {
            assert_eq!(wire(result.unwrap()), b"$7\r\nboolean\r\n");
            assert_eq!(calls, 1);
        } else if name == b"fail" {
            assert!(matches!(result, Err(limits::Error::Script(_))));
        } else {
            assert_eq!(wire(result.unwrap()), b":1\r\n");
        }
    }
}

#[test]
fn function_runtime_calls_and_errors_match_native_redis() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../function-call-fixtures.json")).unwrap();
    assert_eq!(fixture["runtime"].as_array().unwrap().len(), 68);
    for case in fixture["runtime"].as_array().unwrap() {
        let mut registry = Registry::new().unwrap();
        let source = bytes(case["source"].as_str().unwrap());
        assert!(matches!(
            registry
                .load(&[b"FUNCTION", b"LOAD", &source], |_, _| Ok(()))
                .unwrap(),
            Reply::Bulk(Some(_))
        ));
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"k", b"old"], 1000, |_| true);
        let owned: Vec<_> = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| bytes(s.as_str().unwrap()))
            .collect();
        let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
        let cancel = AtomicBool::new(false);
        let result = registry.call(
            &args,
            false,
            limits::Limits {
                instructions: Some(1_000_000),
                deadline: Some(Instant::now() + Duration::from_secs(1)),
                cancel: &cancel,
                policy: None,
                control: None,
                service: None,
            },
            |command| engine.execute(command, 1000, |_| true),
        );
        let reply = match result {
            Ok(reply) | Err(limits::Error::Script(reply)) => reply,
            Err(error) => panic!("{error:?}"),
        };
        assert_eq!(wire(reply), bytes(case["wire"].as_str().unwrap()), "{case}");
        assert_eq!(
            wire(engine.execute(&[b"GET", b"k"], 1000, |_| true)),
            bytes(case["after"].as_str().unwrap()),
            "{case}"
        );
    }
}
