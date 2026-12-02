//! Coordinator tests inject validated queues; Function command advertisement is
//! intentionally independent of this transaction/admission layer.
use super::*;
use crate::engine::scripting::Session;
use std::{cell::RefCell, sync::atomic::Ordering, time::Duration};

const SOURCE: &[u8] = b"#!lua name=lib\nredis.register_function('f',function(keys,args) if #keys>0 then redis.call('SET',keys[1],args[1]); return redis.call('GET',keys[1]) end; return 42 end)";

fn queue(state: &mut State, commands: &[&[&[u8]]]) {
    state.transaction = Some(Transaction {
        commands: commands
            .iter()
            .map(|args| args.iter().map(|arg| arg.to_vec()).collect())
            .collect(),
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
fn exec_commits_catalog_and_data_after_the_earlier_write_barrier() {
    for write_data in [false, true] {
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, receiver) = super::super::channel(0);
        engine.execute(&[b"SET", b"earlier", b"before"], 1000, |mutations| {
            sink.submit(mutations)
        });
        let (catalog, saves) = crate::function_store::channel(None);
        let session = RefCell::new(Session::default());
        session.borrow_mut().restore_functions(catalog).unwrap();
        let mut state = State::new();
        let call: &[&[u8]] = if write_data {
            &[b"FCALL", b"f", b"1", b"key", b"value"]
        } else {
            &[b"FCALL", b"f", b"0"]
        };
        queue(
            &mut state,
            &[
                &[b"FUNCTION", b"LOAD", SOURCE],
                call,
                &[b"CLIENT", b"SETNAME", b"committed"],
            ],
        );
        let committed = sink.committed.clone();
        let payload = std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let earlier = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(earlier.sequence, 1);
                assert_eq!(earlier.mutations[0].key.as_ref(), b"earlier");
                drop(earlier);
                committed.store(1, Ordering::Release);
                let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(request.data.is_some(), write_data);
                if let Some(data) = request.data {
                    assert_eq!(data.sequence, 2);
                    assert_eq!(data.mutations.len(), 1);
                    assert_eq!(data.mutations[0].key.as_ref(), b"key");
                    assert_eq!(
                        data.mutations[0].entry.as_ref().unwrap().value.as_ref(),
                        b"value"
                    );
                    drop(data);
                    committed.store(2, Ordering::Release);
                }
                request.done.send(()).unwrap();
                request.payload
            });
            let Outcome::Encoded(reply) = execute(&mut state, &mut engine, &mut sink, &session)
            else {
                panic!("EXEC failed")
            };
            assert_eq!(
                reply,
                if write_data {
                    b"*3\r\n$3\r\nlib\r\n$5\r\nvalue\r\n+OK\r\n".as_slice()
                } else {
                    b"*3\r\n$3\r\nlib\r\n:42\r\n+OK\r\n"
                }
            );
            worker.join().unwrap()
        });
        assert_eq!(sink.accepted, if write_data { 2 } else { 1 });
        assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        assert!(state.transaction.is_none());
        assert_eq!(
            state.execute(&[b"CLIENT", b"GETNAME"]),
            Reply::Bulk(Some(b"committed".to_vec()))
        );
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(write_data.then(|| b"value".to_vec()))
        );
        let (catalog, _receiver) = crate::function_store::channel(Some(payload));
        let mut recovered = Session::default();
        recovered.restore_functions(catalog).unwrap();
        assert_eq!(
            recovered.execute(&mut engine, &[b"FCALL", b"f", b"0"], None, 1000, |_| true),
            Reply::Integer(42)
        );
    }
}

#[test]
fn failed_combined_commit_rolls_back_catalog_keys_and_connection_state_without_retry() {
    for uncertain in [false, true] {
        let mut engine = Engine::new(1024 * 1024);
        let (mut sink, _receiver) = super::super::channel(0);
        let (catalog, saves) = crate::function_store::channel(None);
        let session = RefCell::new(Session::default());
        session.borrow_mut().restore_functions(catalog).unwrap();
        let mut state = State::new();
        queue(
            &mut state,
            &[
                &[b"FUNCTION", b"LOAD", SOURCE],
                &[b"FCALL", b"f", b"1", b"key", b"value"],
                &[b"CLIENT", b"SETNAME", b"rejected"],
            ],
        );
        std::thread::scope(|scope| {
            let worker = if uncertain {
                Some(scope.spawn(move || {
                    let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert!(request.data.is_some());
                    drop(request);
                }))
            } else {
                drop(saves);
                None
            };
            assert!(matches!(
                execute(&mut state, &mut engine, &mut sink, &session),
                Outcome::Reply(Reply::OwnedError(_))
            ));
            if let Some(worker) = worker {
                worker.join().unwrap();
            }
        });
        assert!(state.transaction.is_none());
        assert_eq!(sink.accepted, 0);
        assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(None)
        );
        assert_eq!(state.execute(&[b"CLIENT", b"GETNAME"]), Reply::Bulk(None));
        assert_eq!(session.borrow().is_stopping(), uncertain);
        if !uncertain {
            assert_eq!(
                session.borrow_mut().execute(
                    &mut engine,
                    &[b"FCALL", b"f", b"0"],
                    None,
                    1000,
                    |_| true
                ),
                Reply::Error("ERR Function not found")
            );
        }
    }
}

#[test]
fn oversized_combined_batch_rolls_back_without_sending_a_catalog_request() {
    let mut engine = Engine::new(1024 * 1024);
    let (mut sink, _receiver) = super::super::channel_with_limit(0, false, 1);
    let (catalog, saves) = crate::function_store::channel(None);
    let session = RefCell::new(Session::default());
    session.borrow_mut().restore_functions(catalog).unwrap();
    let mut state = State::new();
    queue(
        &mut state,
        &[&[b"FUNCTION", b"LOAD", SOURCE], &[b"SET", b"key", b"value"]],
    );
    assert!(matches!(
        execute(&mut state, &mut engine, &mut sink, &session),
        Outcome::Reply(Reply::Error(
            "ERR transaction persistence batch exceeds maximum size"
        ))
    ));
    assert!(saves.try_recv().is_err());
    assert!(engine.snapshot(b"key").is_none());
    assert_eq!(
        session
            .borrow_mut()
            .execute(&mut engine, &[b"FCALL", b"f", b"0"], None, 1000, |_| true),
        Reply::Error("ERR Function not found")
    );
}
