use super::*;

#[test]
fn function_help_is_callable_from_eval_and_registered_functions() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../function-management-fixtures.json")).unwrap();
    let bytes = |hex: &str| -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    };
    let mut session = Session::default();
    let mut engine = Engine::new(1024 * 1024);
    assert_eq!(
        session.manage_functions(&[
            b"FUNCTION",
            b"LOAD",
            &bytes(fixture["help_source"].as_str().unwrap())
        ]),
        Reply::Bulk(Some(b"help_probe".to_vec()))
    );
    let cases = fixture["help_calls"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        let owned: Vec<_> = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| bytes(value.as_str().unwrap()))
            .collect();
        let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
        let reply = session.execute(&mut engine, &args, None, 1000, |_| {
            panic!("HELP must not write")
        });
        for protocol in [2, 3] {
            let mut wire = Vec::new();
            if protocol == 2 {
                reply.encode(&mut wire);
            } else {
                crate::protocol::resp3::encode(&args, &reply, &mut wire);
            }
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
        }
    }
}

fn session() -> Session {
    let mut session = Session::default();
    let source = b"#!lua name=session\nlocal n=0; redis.register_function('write',function(keys,args) n=n+1; redis.call('SET',keys[1],n); redis.call('SET',keys[2],args[1]); return n end); redis.register_function{function_name='read',flags={'no-writes'},callback=function(keys,args) return redis.call('GET',keys[1]) end}; redis.register_function('loop',function() while true do end end)";
    assert_eq!(
        session.manage_functions(&[b"FUNCTION", b"LOAD", source]),
        Reply::Bulk(Some(b"session".to_vec()))
    );
    session
}

#[test]
fn session_routes_functions_and_eval_without_replaying_rejected_writes() {
    let mut session = session();
    let mut engine = Engine::new(1024 * 1024);
    let args: &[&[u8]] = &[b"FCALL", b"write", b"2", b"a", b"b", b"value"];
    let mut admissions = 0;
    assert_eq!(
        session.execute(&mut engine, args, None, 1000, |_| {
            admissions += 1;
            false
        }),
        Reply::Error("MISCONF persistence backlog full or unavailable")
    );
    assert_eq!(admissions, 1);
    assert_eq!(
        engine.execute(&[b"GET", b"a"], 1000, |_| true),
        Reply::Bulk(None)
    );
    assert_eq!(
        engine.execute(&[b"GET", b"b"], 1000, |_| true),
        Reply::Bulk(None)
    );
    assert_eq!(
        session.execute(&mut engine, args, None, 1000, |_| {
            admissions += 1;
            true
        }),
        Reply::Integer(2)
    );
    assert_eq!(admissions, 2);
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"FCALL_RO", b"read", b"1", b"a"],
            None,
            1000,
            |_| panic!("read admission")
        ),
        Reply::Bulk(Some(b"2".to_vec()))
    );
    let reply = session.execute(
        &mut engine,
        &[b"FCALL_RO", b"write", b"2", b"a", b"b", b"new"],
        None,
        1000,
        |_| panic!("read-only rejection must not admit"),
    );
    assert!(matches!(reply, Reply::Error(_) | Reply::BinaryError(_)));
    assert_eq!(
        engine.execute(&[b"GET", b"b"], 1000, |_| true),
        Reply::Bulk(Some(b"value".to_vec()))
    );
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"EVAL", b"return ARGV[1]", b"0", b"eval"],
            None,
            1000,
            |_| true
        ),
        Reply::Bulk(Some(b"eval".to_vec()))
    );
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"fCaLl", b"WRITE", b"2", b"a", b"b", b"last"],
            None,
            1000,
            |_| true
        ),
        Reply::Integer(3)
    );
    for name in [b"FCALL".as_slice(), b"fcall_ro", b"EVAL", b"EVALSHA_RO"] {
        assert!(is_invocation(name));
    }
    assert!(!is_invocation(b"FCALL\0"));
    assert!(!is_invocation(b"GET"));
}

#[test]
fn session_service_uses_function_control_and_recovers_after_kill() {
    let mut session = session();
    let mut engine = Engine::new(1024 * 1024);
    let mut callbacks = 0;
    let mut callback = |_: &mut Engine, control: &super::super::control::Control, now| {
        assert_eq!(now, 1000);
        callbacks += 1;
        assert!(matches!(control.kill(), Reply::Error(message) if message.starts_with("BUSY")));
        assert_eq!(control.kill_function(), Reply::Simple("OK"));
        Ok(())
    };
    let reply = session.execute_serviced(
        &mut engine,
        &[b"FCALL", b"loop", b"0"],
        None,
        1000,
        |_| panic!("read-only loop"),
        Some(BusyService {
            busy_after: Duration::ZERO,
            interval: Duration::ZERO,
            callback: &mut callback,
        }),
    );
    let mut wire = Vec::new();
    reply.encode(&mut wire);
    assert!(
        wire.starts_with(b"-ERR Script killed by user with SCRIPT KILL..."),
        "{reply:?}"
    );
    assert!(callbacks > 0);
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"FCALL_RO", b"read", b"1", b"missing"],
            None,
            1000,
            |_| true
        ),
        Reply::Bulk(None)
    );
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"EVAL", b"return 42", b"0"],
            None,
            1000,
            |_| true
        ),
        Reply::Integer(42)
    );
}

#[test]
fn missing_function_does_not_initialize_eval_vm() {
    let mut session = Session::default();
    let mut engine = Engine::new(1024 * 1024);
    assert_eq!(
        session.execute(
            &mut engine,
            &[b"FCALL", b"missing", b"0"],
            None,
            1000,
            |_| true
        ),
        Reply::Error("ERR Function not found")
    );
    assert!(session.runtime.is_none());
    assert!(session.functions.is_some());
}
