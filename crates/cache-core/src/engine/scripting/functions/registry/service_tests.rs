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
use std::{cell::Cell, sync::atomic::AtomicBool, time::Duration};

fn setup() -> (Registry, Engine) {
    let mut registry = Registry::new().unwrap();
    let source=b"#!lua name=service\nlocal n=0; redis.register_function('f',function() n=n+1; redis.call('SET','key',n); for i=1,10000 do end; return n end)";
    registry
        .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
        .unwrap();
    let mut engine = Engine::new(1024 * 1024);
    engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
    (registry, engine)
}
fn limits<'a>(cancel: &'a AtomicBool, control: &'a Control) -> limits::Limits<'a> {
    limits::Limits {
        instructions: Some(100_000),
        deadline: None,
        cancel,
        policy: None,
        control: Some(control),
        service: None,
    }
}
fn get(engine: &mut Engine) -> Reply {
    engine.execute(&[b"GET", b"key"], 1000, |_| panic!("unexpected admission"))
}

#[test]
fn serviced_functions_share_outer_checkpoint_until_admission() {
    for accept in [false, true] {
        let (mut registry, mut engine) = setup();
        let cancel = AtomicBool::new(false);
        let control = Control::default();
        let admissions = Cell::new(0);
        let polls = Cell::new(0);
        let result = engine.transact(
            |engine, admit| {
                engine.execute(&[b"SET", b"key", b"outer"], 1000, &mut *admit);
                let mut callback = |engine: &mut Engine| {
                    polls.set(polls.get() + 1);
                    assert_eq!(admissions.get(), 0);
                    assert!(control.begin().is_none());
                    assert_eq!(get(engine), Reply::Bulk(Some(b"1".to_vec())));
                    Ok(())
                };
                let reply = registry
                    .execute_serviced(
                        engine,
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
                        &mut *admit,
                    )
                    .unwrap();
                assert_eq!(reply, Reply::Integer(1));
                assert!(polls.get() > 0);
                engine.execute(&[b"SET", b"key", b"after"], 1000, &mut *admit);
                vec![reply]
            },
            |batch| {
                admissions.set(admissions.get() + 1);
                assert_eq!(batch.len(), 1);
                accept
            },
        );
        assert_eq!(result.is_ok(), accept);
        assert_eq!(admissions.get(), 1);
        assert_eq!(
            get(&mut engine),
            Reply::Bulk(Some(if accept {
                b"after".to_vec()
            } else {
                b"original".to_vec()
            }))
        );
        assert!(control.begin().is_some());
    }
}

#[test]
fn service_failure_releases_engine_and_vm_without_replaying_callback() {
    let (mut registry, mut engine) = setup();
    let cancel = AtomicBool::new(false);
    let control = Control::default();
    let mut polls = 0;
    let mut admissions = 0;
    let mut callback = |engine: &mut Engine| {
        polls += 1;
        assert_eq!(get(engine), Reply::Bulk(Some(b"1".to_vec())));
        Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "function service failed",
        ))
    };
    let result = registry.execute_serviced(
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
        |_| {
            admissions += 1;
            true
        },
    );
    assert!(
        matches!(result,Err(limits::Error::Service(error)) if error.kind()==std::io::ErrorKind::ConnectionReset)
    );
    assert_eq!(polls, 1);
    assert_eq!(admissions, 1);
    let reply = registry
        .execute(
            &mut engine,
            &[b"FCALL", b"f", b"0"],
            1000,
            limits(&cancel, &control),
            |_| true,
        )
        .unwrap();
    assert_eq!(reply, Reply::Integer(2));
    assert_eq!(get(&mut engine), Reply::Bulk(Some(b"2".to_vec())));
}

#[test]
fn service_panic_rolls_back_engine_and_clears_polling_state() {
    let (mut registry, mut engine) = setup();
    let cancel = AtomicBool::new(false);
    let control = Control::default();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut callback =
            |_: &mut Engine| -> std::io::Result<()> { std::panic::panic_any(73usize) };
        registry.execute_serviced(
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
            |_| panic!("panic must not admit writes"),
        )
    }));
    assert_eq!(*result.unwrap_err().downcast::<usize>().unwrap(), 73);
    assert_eq!(get(&mut engine), Reply::Bulk(Some(b"original".to_vec())));
    let reply = registry
        .execute(
            &mut engine,
            &[b"FCALL", b"f", b"0"],
            1000,
            limits(&cancel, &control),
            |_| true,
        )
        .unwrap();
    assert_eq!(reply, Reply::Integer(2));
}
