use super::*;
use std::cell::RefCell;

#[test]
fn only_retained_commands_contribute_pause_flags() {
    for invalidation in ["none", "dirty", "watch"] {
        let mut engine = Engine::new(1024 * 1024);
        let mut state = State::new();
        let (mut sink, _receiver) = super::super::channel(0);
        let session = RefCell::default();
        if invalidation == "watch" {
            handle(
                &mut state,
                &[b"WATCH", b"key"],
                &mut engine,
                &mut sink,
                &None,
                false,
                &session,
            );
        }
        handle(
            &mut state,
            &[b"MULTI"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        handle(
            &mut state,
            &[b"GET", b"key"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        assert!(!state.transaction.as_ref().unwrap().may_replicate());
        match invalidation {
            "dirty" => {
                handle(
                    &mut state,
                    &[b"INVALID"],
                    &mut engine,
                    &mut sink,
                    &None,
                    false,
                    &session,
                );
            }
            "watch" => {
                engine.execute(&[b"SET", b"key", b"changed"], now_ms(), |_| true);
            }
            _ => {}
        }
        assert!(matches!(
            handle(
                &mut state,
                &[b"SET", b"key", b"value"],
                &mut engine,
                &mut sink,
                &None,
                false,
                &session
            ),
            Some(Outcome::Reply(Reply::Simple("QUEUED")))
        ));
        let tx = state.transaction.as_ref().unwrap();
        assert_eq!(tx.may_replicate(), invalidation == "none");
        assert_eq!(
            tx.command_count(),
            if invalidation == "none" { 2 } else { 1 }
        );
        handle(
            &mut state,
            &[b"GET", b"key"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        assert_eq!(
            state.transaction.as_ref().unwrap().may_replicate(),
            invalidation == "none"
        );
    }
}

fn decode(value: &serde_json::Value) -> Vec<u8> {
    value
        .as_str()
        .unwrap()
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn queued_flags_survive_function_replacement_and_script_flush_like_redis() {
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("../client-pause-fixtures.json")).unwrap();
    for case in fixtures["transactions"].as_array().unwrap() {
        let mut engine = Engine::new(1024 * 1024);
        let session = RefCell::new(crate::engine::scripting::Session::default());
        let mut state = State::new();
        let (mut sink, _receiver) = super::super::channel(0);
        let initial = decode(&case["initial"]);
        let function = case["kind"] == "function";
        let loaded = if function {
            session
                .borrow_mut()
                .manage_functions(&[b"FUNCTION", b"LOAD", &initial])
        } else {
            engine.execute(&[b"SCRIPT", b"LOAD", &initial], 0, |_| true)
        };
        assert!(matches!(loaded, Reply::Bulk(Some(_))));
        let args: Vec<_> = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        let borrowed: Vec<_> = args.iter().map(Vec::as_slice).collect();
        handle(
            &mut state,
            &[b"MULTI"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        assert!(matches!(
            handle(
                &mut state,
                &borrowed,
                &mut engine,
                &mut sink,
                &None,
                false,
                &session
            ),
            Some(Outcome::Reply(Reply::Simple("QUEUED")))
        ));
        let expected = case["blocked"].as_bool().unwrap();
        assert_eq!(
            state.transaction.as_ref().unwrap().may_replicate(),
            expected
        );
        if function {
            let replacement = decode(&case["replacement"]);
            assert!(matches!(
                session.borrow_mut().manage_functions(&[
                    b"FUNCTION",
                    b"LOAD",
                    b"REPLACE",
                    &replacement
                ]),
                Reply::Bulk(Some(_))
            ));
        } else {
            assert_eq!(
                engine.execute(&[b"SCRIPT", b"FLUSH"], 0, |_| true),
                Reply::Simple("OK")
            );
        }
        // Reclassification would give the opposite result in each native case.
        assert_ne!(
            super::super::client_pause::may_replicate(&engine, &session.borrow(), &borrowed),
            expected
        );
        assert_eq!(
            state.transaction.as_ref().unwrap().may_replicate(),
            expected
        );
        handle(
            &mut state,
            &[b"DISCARD"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        handle(
            &mut state,
            &[b"MULTI"],
            &mut engine,
            &mut sink,
            &None,
            false,
            &session,
        );
        assert!(!state.transaction.as_ref().unwrap().may_replicate());
    }
}
