use super::Registry;
use crate::{
    engine::{
        scripting::{
            control::Control,
            execution::{EngineService, Run},
            limits,
        },
        Engine,
    },
    protocol::Reply,
};
use std::{
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};
fn fixture() -> serde_json::Value {
    serde_json::from_str(include_str!("../../function-control-fixtures.json")).unwrap()
}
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
fn limits<'a>(cancel: &'a AtomicBool, control: &'a Control) -> limits::Limits<'a> {
    limits::Limits {
        instructions: Some(1_000_000),
        deadline: Some(Instant::now() + Duration::from_secs(1)),
        cancel,
        policy: None,
        control: Some(control),
        service: None,
    }
}

#[test]
fn kill_command_distinction_and_write_priority_match_native() {
    let fixture = fixture();
    let control = Control::default();
    assert_eq!(fixture["modes"].as_array().unwrap().len(), 8);
    for case in fixture["idle"].as_array().unwrap() {
        let reply = if case["kind"] == "FUNCTION" {
            control.kill_function()
        } else {
            control.kill()
        };
        assert_eq!(wire(reply), bytes(case["wire"].as_str().unwrap()));
    }
    for case in fixture["modes"].as_array().unwrap() {
        let _invocation = if case["function"].as_bool().unwrap() {
            control.begin_function()
        } else {
            control.begin()
        }
        .unwrap();
        assert!(control.before_command(case["dirty"].as_bool().unwrap()));
        let reply = if case["kill_function"].as_bool().unwrap() {
            control.kill_function()
        } else {
            control.kill()
        };
        assert_eq!(wire(reply), bytes(case["wire"].as_str().unwrap()), "{case}");
    }
    let _invocation = control.begin_function().unwrap();
    assert_eq!(control.kill_function(), Reply::Simple("OK"));
    assert!(control.before_native_command(true));
    assert!(matches!(control.kill(),Reply::Error(message) if message.starts_with("UNKILLABLE ")));
    assert!(
        matches!(control.kill_function(),Reply::Error(message) if message.starts_with("UNKILLABLE "))
    );
}

#[test]
fn function_write_attempts_determine_native_kill_eligibility() {
    let fixture = fixture();
    assert_eq!(fixture["eligibility"].as_array().unwrap().len(), 16);
    for case in fixture["eligibility"].as_array().unwrap() {
        let mut registry = Registry::new().unwrap();
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
        let readonly = case["readonly"].as_bool().unwrap();
        let source=format!("#!lua name=control\nredis.register_function{{function_name='f',flags={{{}}},callback=function(keys,args) {}; for i=1,10000 do end;return 42 end}}",if readonly {"'no-writes'"}else{""},case["prefix"].as_str().unwrap());
        registry
            .load(&[b"FUNCTION", b"LOAD", source.as_bytes()], |_, _| Ok(()))
            .unwrap();
        let cancel = AtomicBool::new(false);
        let control = Control::default();
        let mut observed = None;
        let mut callback = |_: &mut Engine| {
            if observed.is_none() {
                observed = Some(wire(control.kill_function()));
            }
            Ok(())
        };
        registry
            .execute_serviced(
                &mut engine,
                &[
                    if readonly {
                        b"FCALL_RO".as_slice()
                    } else {
                        b"FCALL"
                    },
                    b"f",
                    b"0",
                ],
                None,
                1000,
                Run {
                    limits: limits(&cancel, &control),
                    service: Some(EngineService {
                        busy_after: Duration::ZERO,
                        interval: Duration::ZERO,
                        callback: &mut callback,
                    }),
                },
                |_| true,
            )
            .unwrap();
        assert_eq!(
            observed.unwrap(),
            bytes(case["wire"].as_str().unwrap()),
            "{case}"
        );
    }
}

#[test]
fn killed_function_errors_and_surviving_coroutines_match_native() {
    let fixture = fixture();
    assert_eq!(fixture["killed"].as_array().unwrap().len(), 6);
    let mut registry = Registry::new().unwrap();
    let mut engine = Engine::new(1024 * 1024);
    let control = Control::default();
    let cancel = AtomicBool::new(false);
    for case in fixture["killed"].as_array().unwrap() {
        registry.clear(|| Ok(()));
        engine.execute(&[b"DEL", b"after-kill"], 1000, |_| true);
        let source = case["source"].as_str().unwrap().as_bytes();
        assert!(matches!(
            registry
                .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
                .unwrap(),
            Reply::Bulk(Some(_))
        ));
        let mut killed = false;
        let mut callback = |_: &mut Engine| {
            if !killed {
                assert_eq!(control.kill_function(), Reply::Simple("OK"));
                killed = true;
            }
            Ok(())
        };
        let reply = registry
            .execute_serviced(
                &mut engine,
                &[b"FCALL", b"f", b"0"],
                None,
                1000,
                Run {
                    limits: limits(&cancel, &control),
                    service: Some(EngineService {
                        busy_after: Duration::ZERO,
                        interval: Duration::ZERO,
                        callback: &mut callback,
                    }),
                },
                |_| true,
            )
            .unwrap();
        assert!(killed);
        assert_eq!(wire(reply), bytes(case["wire"].as_str().unwrap()), "{case}");
        assert_eq!(
            wire(engine.execute(&[b"GET", b"after-kill"], 1000, |_| true)),
            bytes(case["after"].as_str().unwrap())
        );
        assert_eq!(
            control.kill_function(),
            Reply::Error("NOTBUSY No scripts in execution right now.")
        );
    }
}
