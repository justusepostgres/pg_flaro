//! Inject validated queues until public ACL mutation metadata is enabled.
use super::*;
use crate::engine::scripting::Session;
use std::{cell::RefCell, rc::Rc, sync::atomic::Ordering};

const SOURCE: &[u8] = b"#!lua name=lib\nredis.register_function('f',function() return 42 end)";
fn queue(state: &mut State, functions: bool) {
    let mut commands: Vec<Vec<Vec<u8>>> = vec![
        vec![
            b"ACL".to_vec(),
            b"SETUSER".to_vec(),
            b"bob".to_vec(),
            b"on".to_vec(),
            b"nopass".to_vec(),
            b"+@all".to_vec(),
            b"~*".to_vec(),
        ],
        vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()],
        vec![b"AUTH".to_vec(), b"bob".to_vec(), vec![]],
        vec![b"ACL".to_vec(), b"WHOAMI".to_vec()],
    ];
    if functions {
        commands.insert(
            1,
            vec![b"FUNCTION".to_vec(), b"LOAD".to_vec(), SOURCE.to_vec()],
        );
    }
    state.transaction = Some(Transaction {
        commands,
        ..Default::default()
    });
}
fn execute(
    state: &mut State,
    engine: &mut Engine,
    sink: &mut Sink,
    session: &RefCell<Session>,
) -> Outcome {
    exec(
        state,
        engine,
        sink,
        &None,
        false,
        super::super::busy_network::Scripts {
            policy: None,
            session,
            network: None,
        },
    )
}

#[test]
fn acl_exec_commits_with_data_and_optional_function_catalog() {
    for functions in [false, true] {
        let (acl_catalog, acl_rx) = crate::acl_store::channel(None);
        let observer = crate::acl::Connection::new(Rc::new(RefCell::new(
            crate::acl::persistence::Store::restore(acl_catalog).unwrap(),
        )));
        let (function_catalog, function_rx) = crate::function_store::channel(None);
        let session = RefCell::new(Session::default());
        session
            .borrow_mut()
            .restore_functions(function_catalog)
            .unwrap();
        let mut state = State::new();
        state.acl = Some(observer.clone());
        queue(&mut state, functions);
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _rx) = super::super::channel(0);
        let committed = sink.committed.clone();
        let saves = if functions { function_rx } else { acl_rx };
        std::thread::scope(|threads| {
            threads.spawn(move || {
                let request = saves.recv().unwrap();
                let payload = if functions {
                    request.acl.unwrap()
                } else {
                    assert!(request.acl.is_none());
                    request.payload
                };
                let (catalog, _rx) = crate::acl_store::channel(Some(payload));
                assert!(crate::acl::persistence::Store::restore(catalog).is_ok());
                let batch = request.data.unwrap();
                assert_eq!(batch.sequence, 1);
                assert_eq!(batch.mutations.len(), 1);
                assert_eq!(batch.mutations[0].key.as_ref(), b"key");
                drop(batch);
                committed.store(1, Ordering::Release);
                request.done.send(()).unwrap();
            });
            let Outcome::Encoded(output) = execute(&mut state, &mut engine, &mut sink, &session)
            else {
                panic!("EXEC failed")
            };
            assert!(output.ends_with(b"+OK\r\n$3\r\nbob\r\n"));
        });
        assert_eq!(
            state.acl.as_ref().unwrap().username(),
            Some(b"bob".as_slice())
        );
        assert_eq!(observer.username(), Some(b"default".as_slice()));
        assert!(observer.users().contains(&b"bob".to_vec()));
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 0, |_| true),
            Reply::Bulk(Some(b"value".to_vec()))
        );
        assert_eq!(sink.accepted, 1);
    }
}

#[test]
fn acl_exec_rejection_rolls_back_auth_policy_data_and_functions() {
    for functions in [false, true] {
        let (acl_catalog, acl_rx) = crate::acl_store::channel(None);
        let observer = crate::acl::Connection::new(Rc::new(RefCell::new(
            crate::acl::persistence::Store::restore(acl_catalog).unwrap(),
        )));
        let (function_catalog, function_rx) = crate::function_store::channel(None);
        drop(acl_rx);
        drop(function_rx);
        let session = RefCell::new(Session::default());
        session
            .borrow_mut()
            .restore_functions(function_catalog)
            .unwrap();
        let mut state = State::new();
        state.acl = Some(observer.clone());
        queue(&mut state, functions);
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _rx) = super::super::channel(0);
        assert!(matches!(
            execute(&mut state, &mut engine, &mut sink, &session),
            Outcome::Reply(_)
        ));
        assert_eq!(
            state.acl.as_ref().unwrap().username(),
            Some(b"default".as_slice())
        );
        assert!(!observer.users().contains(&b"bob".to_vec()));
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 0, |_| true),
            Reply::Bulk(None)
        );
        assert_eq!(
            session
                .borrow_mut()
                .manage_functions(&[b"FUNCTION", b"LIST"]),
            Reply::Array(vec![])
        );
        assert_eq!(sink.accepted, 0);
    }
}

#[test]
fn queued_acl_update_changes_later_command_permissions() {
    let observer = crate::acl::Connection::testing();
    let mut state = State::new();
    state.acl = Some(observer.clone());
    state.transaction = Some(Transaction {
        commands: vec![
            vec![
                b"ACL".to_vec(),
                b"SETUSER".to_vec(),
                b"default".to_vec(),
                b"-set".to_vec(),
            ],
            vec![b"SET".to_vec(), b"key".to_vec(), b"value".to_vec()],
        ],
        ..Default::default()
    });
    let mut engine = Engine::new(1024 * 1024);
    let (mut sink, _rx) = super::super::channel(0);
    let session = RefCell::new(Session::default());
    let Outcome::Encoded(output) = execute(&mut state, &mut engine, &mut sink, &session) else {
        panic!("EXEC failed")
    };
    assert!(output.starts_with(b"*2\r\n+OK\r\n-NOPERM ACLs rules changed"));
    assert!(observer.authorize(&[b"SET", b"key", b"value"]).is_some());
    assert_eq!(
        engine.execute(&[b"GET", b"key"], 0, |_| true),
        Reply::Bulk(None)
    );
    assert_eq!(sink.accepted, 0);
}

#[test]
fn native_self_deletion_exec_replies_and_side_effects() {
    fn decode(value: &serde_json::Value) -> Vec<u8> {
        value
            .as_str()
            .unwrap()
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("acl-self-delete-fixtures.json")).unwrap();
    for case in fixtures["cases"].as_array().unwrap() {
        let observer = crate::acl::Connection::testing();
        for name in [b"alice".as_slice(), b"bob"] {
            observer.set_user(name, &[b"on", b"nopass", b"+@all", b"~*"]);
        }
        let rules: Vec<_> = case["default_rules"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        observer.set_user(
            b"default",
            &rules.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        );
        let mut state = State::new();
        state.protocol = case["protocol"].as_u64().unwrap() as u8;
        let mut caller = observer.clone();
        caller.authenticate(b"alice", b"");
        state.acl = Some(caller);
        state.transaction = Some(Transaction {
            commands: case["commands"]
                .as_array()
                .unwrap()
                .iter()
                .map(|command| command.as_array().unwrap().iter().map(decode).collect())
                .collect(),
            ..Default::default()
        });
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _rx) = super::super::channel(0);
        let session = RefCell::new(Session::default());
        let Outcome::Encoded(output) = execute(&mut state, &mut engine, &mut sink, &session) else {
            panic!("EXEC failed: {case}")
        };
        assert_eq!(output, decode(&case["wire"]), "{case}");
        assert!(state.close_after_reply, "{case}");
        let expected = (!case["after"].is_null()).then(|| decode(&case["after"]));
        assert_eq!(
            engine.execute(&[b"GET", b"after"], 0, |_| true),
            Reply::Bulk(expected),
            "{case}"
        );
    }
}

#[test]
fn native_acl_argument_memory_during_queue_and_exec() {
    fn decode(value: &serde_json::Value) -> Vec<u8> {
        value
            .as_str()
            .unwrap()
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("acl-argument-memory-fixtures.json")).unwrap();
    assert_eq!(
        fixtures["pointer_bytes"].as_u64().unwrap() as usize,
        std::mem::size_of::<usize>()
    );
    for case in fixtures["cases"].as_array().unwrap() {
        let observer = crate::acl::Connection::testing();
        observer.set_user(
            b"reader",
            &[
                b"on",
                b"nopass",
                b"+get",
                b"+eval",
                b"+multi",
                b"+exec",
                b"~allowed:*",
            ],
        );
        let mut caller = observer.clone();
        caller.authenticate(b"reader", b"");
        let mut state = State::new();
        state.acl = Some(caller);
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _rx) = super::super::channel(0);
        let session = RefCell::new(Session::default());
        let queue = case["queue"].as_array().unwrap();
        if !queue.is_empty() {
            assert!(matches!(
                prepare(
                    &mut state,
                    &[b"MULTI"],
                    &mut engine,
                    None,
                    false,
                    now_ms(),
                    false
                ),
                Some(Preparation::Reply(Reply::Simple("OK")))
            ));
            for command in queue {
                let args: Vec<_> = command.as_array().unwrap().iter().map(decode).collect();
                let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
                assert!(matches!(
                    prepare(&mut state, &args, &mut engine, None, false, now_ms(), false),
                    Some(Preparation::Reply(Reply::Simple("QUEUED")))
                ));
            }
        }
        if case["execute"].as_bool().unwrap() {
            assert!(matches!(
                execute(&mut state, &mut engine, &mut sink, &session),
                Outcome::Encoded(_)
            ));
            assert_eq!(state.exec_argument_memory, 0);
            assert_eq!(state.exec_allocated_memory, 0);
        } else {
            let args: Vec<_> = case["denial"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            assert!(state
                .authorize(&args.iter().map(Vec::as_slice).collect::<Vec<_>>())
                .is_some());
        }
        let Reply::Array(entries) = observer.log_reply(&[b"ACL", b"LOG"]) else {
            panic!("log")
        };
        let Reply::Map(entry) = &entries[0] else {
            panic!("entry")
        };
        let (_, Reply::Bulk(Some(info))) = entry
            .iter()
            .find(|(key, _)| key == &Reply::Bulk(Some(b"client-info".to_vec())))
            .unwrap()
        else {
            panic!("info")
        };
        for (key, expected) in case["expected"].as_object().unwrap() {
            let field = format!("{key}={}", expected.as_str().unwrap());
            assert!(
                info.split(|byte| *byte == b' ')
                    .any(|value| value == field.as_bytes()),
                "{}: missing {field} in {}",
                case["name"],
                String::from_utf8_lossy(info)
            );
        }
    }
}
