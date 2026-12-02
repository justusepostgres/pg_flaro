//! Engine-side script execution and atomic persistence admission. The network
//! caller still owns cluster routing, server-state checks and error formatting.
use super::{limits, request, runtime::Runtime};
use crate::{
    engine::{Engine, Mutations},
    protocol::Reply,
};

pub(super) struct EngineService<'a> {
    pub busy_after: std::time::Duration,
    pub interval: std::time::Duration,
    pub callback: &'a mut dyn FnMut(&mut Engine) -> std::io::Result<()>,
}
pub(super) struct Run<'a> {
    pub limits: limits::Limits<'a>,
    pub service: Option<EngineService<'a>>,
}

pub(super) fn execute(
    engine: &mut Engine,
    runtime: &mut Runtime,
    args: &[&[u8]],
    cluster: Option<(&crate::cluster::Cluster, bool)>,
    now: i64,
    limits: limits::Limits<'_>,
    submit: impl FnMut(Mutations) -> bool,
) -> Result<Reply, limits::Error> {
    execute_serviced(
        engine,
        runtime,
        args,
        cluster,
        now,
        Run {
            limits,
            service: None,
        },
        submit,
    )
}

pub(super) fn execute_serviced(
    engine: &mut Engine,
    runtime: &mut Runtime,
    args: &[&[u8]],
    cluster: Option<(&crate::cluster::Cluster, bool)>,
    now: i64,
    run: Run<'_>,
    submit: impl FnMut(Mutations) -> bool,
) -> Result<Reply, limits::Error> {
    if run.service.is_some() && run.limits.service.is_some() {
        return Err(limits::Error::Nested);
    }
    let mut routing = match super::routing::Routing::new(cluster, args, engine, now) {
        Ok(routing) => routing,
        Err(error) => return Ok(error),
    };
    let request = match request::prepare(&mut engine.scripts, args, cluster.is_some()) {
        Ok(request) => request,
        Err(error) => return Ok(error),
    };
    routing.configure(&request);
    let policy = run.limits.policy;
    let perform = |engine: &mut Engine, admit: &mut dyn FnMut(Mutations) -> bool| {
        // Only one borrower can touch the staged engine. Lua command execution
        // releases this borrow before reply conversion or further VM polling.
        let engine = std::cell::RefCell::new(engine);
        let dispatch = |args: &[&[u8]]| {
            let mut engine = engine.borrow_mut();
            routing.check(args, &engine, now).unwrap_or_else(|| {
                let reply = dispatch(
                    &mut engine,
                    cluster.map(|(cluster, _)| cluster),
                    args,
                    now,
                    admit,
                );
                if let Some(policy) = policy {
                    policy.refresh_watch_status(&engine);
                    policy.command_completed();
                }
                reply
            })
        };
        match run.service {
            None => runtime.run_prepared(&request, run.limits, dispatch),
            Some(service) => {
                let mut callback = || {
                    let mut engine = engine
                        .try_borrow_mut()
                        .map_err(|_| std::io::Error::other("script engine is already borrowed"))?;
                    (service.callback)(&mut engine)
                };
                let service = super::service::Service::new(
                    service.busy_after,
                    service.interval,
                    &mut callback,
                );
                runtime.run_prepared(
                    &request,
                    limits::Limits {
                        service: Some(&service),
                        ..run.limits
                    },
                    dispatch,
                )
            }
        }
    };
    admit(engine, perform, submit)
}

/// Shared admission for EVAL and registered Functions. Lua state is not rolled
/// back, so rejection must never rerun the invocation.
pub(super) fn admit(
    engine: &mut Engine,
    perform: impl FnOnce(&mut Engine, &mut dyn FnMut(Mutations) -> bool) -> Result<Reply, limits::Error>,
    mut submit: impl FnMut(Mutations) -> bool,
) -> Result<Reply, limits::Error> {
    // EXEC owns its checkpoint. Servicing must use that same staged engine,
    // rather than cloning stale state or opening a nested transaction.
    if engine.undo.is_some() {
        return script_reply(perform(engine, &mut submit));
    }
    let mut outcome = None;
    let admission = engine.transact(
        |engine, admit| {
            outcome = Some(perform(engine, admit));
            Vec::new()
        },
        submit,
    );
    match admission {
        Err(error) => Ok(error),
        Ok(_) => script_reply(outcome.expect("transaction executes the script closure")),
    }
}

fn script_reply(result: Result<Reply, limits::Error>) -> Result<Reply, limits::Error> {
    match result {
        Err(limits::Error::Script(reply)) => Ok(reply),
        other => other,
    }
}

// The Lua policy layer has already checked command existence and arity.
pub(super) fn dispatch(
    engine: &mut Engine,
    cluster: Option<&crate::cluster::Cluster>,
    args: &[&[u8]],
    now: i64,
    submit: &mut dyn FnMut(Mutations) -> bool,
) -> Reply {
    if args[0].eq_ignore_ascii_case(b"CLUSTER") {
        cluster.map_or(
            Reply::Error("ERR This instance has cluster support disabled"),
            |cluster| {
                cluster
                    .execute_read(args, engine, now)
                    .unwrap_or(Reply::Error(
                        "ERR cluster mutation from scripts is not supported",
                    ))
            },
        )
    } else if args[0].eq_ignore_ascii_case(b"FUNCTION")
        && args.len() == 2
        && args[1].eq_ignore_ascii_case(b"HELP")
    {
        super::functions::registry::help_reply()
    } else if args[0].eq_ignore_ascii_case(b"ACL")
        && args.len() == 2
        && args[1].eq_ignore_ascii_case(b"HELP")
    {
        crate::acl::help_reply()
    } else if args[0].eq_ignore_ascii_case(b"CLIENT")
        && args
            .get(1)
            .is_some_and(|sub| sub.eq_ignore_ascii_case(b"HELP"))
    {
        crate::cluster::client_help_reply()
    } else if args[0].eq_ignore_ascii_case(b"COMMAND") {
        crate::cluster::command(args)
    } else if args[0].eq_ignore_ascii_case(b"TIME") {
        crate::time_reply()
    } else {
        engine.execute(args, now, submit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    #[test]
    fn serviced_script_inside_exec_keeps_one_checkpoint_and_admission() {
        use super::super::control::Control;
        use std::{cell::Cell, time::Duration};
        for accept in [false, true] {
            let mut engine = Engine::new(1024 * 1024);
            engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
            let baseline = engine.watch(b"key", 1000);
            let mut observer = None;
            let admissions = Cell::new(0);
            let mut runtime = Runtime::new().unwrap();
            let control = Control::default();
            let result = engine.transact(
                |staged, admit| {
                    let mut callback = |engine: &mut Engine| {
                        assert_eq!(admissions.get(), 0, "script escaped outer admission");
                        if observer.is_none() {
                            assert_eq!(
                                engine
                                    .execute(&[b"GET", b"key"], 1000, |_| panic!("read submitted")),
                                Reply::Bulk(Some(b"script".to_vec()))
                            );
                            observer = Some(engine.watch(b"key", 1000));
                        }
                        Ok(())
                    };
                    let reply = execute_serviced(
                        staged,
                        &mut runtime,
                        &[
                            b"EVAL",
                            b"redis.call('SET','key','script');for i=1,10000 do end;return 42",
                            b"0",
                        ],
                        None,
                        1000,
                        Run {
                            limits: limits::Limits {
                                instructions: Some(100000),
                                deadline: None,
                                cancel: &AtomicBool::new(false),
                                policy: None,
                                control: Some(&control),
                                service: None,
                            },
                            service: Some(EngineService {
                                busy_after: Duration::ZERO,
                                interval: Duration::ZERO,
                                callback: &mut callback,
                            }),
                        },
                        &mut *admit,
                    )
                    .unwrap();
                    assert_eq!(reply, Reply::Integer(42));
                    assert!(observer.is_some());
                    staged.execute(&[b"SET", b"key", b"after"], 1000, &mut *admit);
                    vec![]
                },
                |_| {
                    admissions.set(admissions.get() + 1);
                    accept
                },
            );
            assert_eq!(admissions.get(), 1);
            assert_eq!(result.is_ok(), accept);
            assert_eq!(
                engine.execute(&[b"GET", b"key"], 1000, |_| true),
                Reply::Bulk(Some(if accept {
                    b"after".to_vec()
                } else {
                    b"original".to_vec()
                }))
            );
            assert_eq!(engine.watch_dirty(b"key", &baseline, 1000), accept);
            assert!(engine.watch_dirty(b"key", observer.as_ref().unwrap(), 1000));
        }
    }
    #[test]
    fn script_time_uses_the_live_clock_without_persistence() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let before = crate::now_ms() / 1000;
        let response = eval(
            &mut engine,
            &mut runtime,
            b"return redis.call('TIME')",
            |_| panic!("TIME submitted mutations"),
        )
        .unwrap();
        let after = crate::now_ms() / 1000;
        let Reply::Array(parts) = response else {
            panic!("TIME must return an array")
        };
        assert_eq!(parts.len(), 2);
        let parse = |part: &Reply| {
            let Reply::Bulk(Some(bytes)) = part else {
                panic!("TIME fields must be bulk strings")
            };
            std::str::from_utf8(bytes).unwrap().parse::<i64>().unwrap()
        };
        assert!((before..=after).contains(&parse(&parts[0])));
        assert!((0..1_000_000).contains(&parse(&parts[1])));
    }
    #[test]
    fn persistence_unwind_restores_data_and_runtime_remains_reusable() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
        let body = b"redis.call('SET','key','new');return redis.call('GET','key')";
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = eval(&mut engine, &mut runtime, body, |_| {
                panic!("admission unwind")
            });
        }));
        assert!(panic.is_err());
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"original".to_vec()))
        );
        assert_eq!(
            eval(&mut engine, &mut runtime, body, |_| true).unwrap(),
            Reply::Bulk(Some(b"new".to_vec()))
        );
    }
    fn eval(
        engine: &mut Engine,
        runtime: &mut Runtime,
        body: &[u8],
        submit: impl FnMut(Mutations) -> bool,
    ) -> Result<Reply, limits::Error> {
        execute(
            engine,
            runtime,
            &[b"EVAL", body, b"0"],
            None,
            1000,
            limits::Limits {
                instructions: Some(10000),
                deadline: None,
                cancel: &AtomicBool::new(false),
                policy: None,
                control: None,
                service: None,
            },
            submit,
        )
    }
    #[test]
    fn standalone_scripts_coalesce_writes_and_restore_state_on_rejection() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        engine.execute(&[b"SET", b"key", b"original", b"PX", b"5000"], 1000, |_| {
            true
        });
        let body = b"redis.call('SET','key','new');redis.call('APPEND','key','!');redis.call('SET','other','value');return redis.call('GET','key')";
        let mut submissions = 0;
        let rejected = eval(&mut engine, &mut runtime, body, |mutations| {
            submissions += 1;
            assert_eq!(mutations.len(), 2);
            false
        })
        .unwrap();
        assert_eq!(
            rejected,
            Reply::Error("MISCONF persistence backlog full or unavailable")
        );
        assert_eq!(submissions, 1);
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"original".to_vec()))
        );
        assert_eq!(
            engine.execute(&[b"PTTL", b"key"], 1000, |_| true),
            Reply::Integer(5000)
        );
        assert_eq!(
            engine.execute(&[b"EXISTS", b"other"], 1000, |_| true),
            Reply::Integer(0)
        );
        // Compilation happens before the data checkpoint and survives rejection.
        assert_eq!(engine.scripts.scripts.len(), 1);
        let result = eval(&mut engine, &mut runtime, body, |mutations| {
            submissions += 1;
            assert_eq!(mutations.len(), 2);
            true
        })
        .unwrap();
        assert_eq!(result, Reply::Bulk(Some(b"new!".to_vec())));
        assert_eq!(submissions, 2);
    }
    #[test]
    fn runtime_errors_admit_prior_writes_and_admission_failure_takes_precedence() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let body = b"redis.call('SET','key','before-error');error('stop')";
        let mut submissions = 0;
        assert!(matches!(
            eval(&mut engine, &mut runtime, body, |mutations| {
                submissions += 1;
                assert_eq!(mutations.len(), 1);
                true
            }),
            Ok(Reply::BinaryError(_))
        ));
        assert_eq!(submissions, 1);
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"before-error".to_vec()))
        );
        let result = eval(
            &mut engine,
            &mut runtime,
            b"redis.call('SET','key','rejected');error('stop')",
            |_| false,
        )
        .unwrap();
        assert_eq!(
            result,
            Reply::Error("MISCONF persistence backlog full or unavailable")
        );
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"before-error".to_vec()))
        );
        assert_eq!(
            eval(
                &mut engine,
                &mut runtime,
                b"return redis.call('GET','key')",
                |_| panic!("read-only script submitted mutations")
            )
            .unwrap(),
            Reply::Bulk(Some(b"before-error".to_vec()))
        );
    }
    #[test]
    fn scripts_inside_exec_share_its_checkpoint_and_single_admission() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let body = b"return redis.call('INCR','counter')";
        for accept in [false, true] {
            let mut submissions = 0;
            let result = engine.transact(
                |engine, admit| {
                    vec![
                        eval(engine, &mut runtime, body, &mut *admit).unwrap(),
                        eval(engine, &mut runtime, body, &mut *admit).unwrap(),
                    ]
                },
                |mutations| {
                    submissions += 1;
                    assert_eq!(mutations.len(), 1);
                    accept
                },
            );
            assert_eq!(submissions, 1);
            if accept {
                assert_eq!(result.unwrap(), vec![Reply::Integer(1), Reply::Integer(2)]);
            } else {
                assert!(result.is_err());
                assert_eq!(
                    engine.execute(&[b"EXISTS", b"counter"], 1000, |_| true),
                    Reply::Integer(0)
                );
                assert!(engine.scripts.scripts.is_empty());
            }
        }
    }
    #[test]
    fn validation_and_read_only_policy_cannot_mutate_the_engine() {
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        for args in [
            vec![b"EVAL".as_slice(), b"return 1", b"-1"],
            vec![b"EVALSHA".as_slice(), b"missing", b"0"],
            vec![b"EVAL_RO".as_slice(), b"#!lua\nreturn 1", b"0"],
        ] {
            let result = execute(
                &mut engine,
                &mut runtime,
                &args,
                None,
                1000,
                limits::Limits {
                    instructions: Some(10000),
                    deadline: None,
                    cancel: &AtomicBool::new(false),
                    policy: None,
                    control: None,
                    service: None,
                },
                |_| panic!("validation failure submitted mutations"),
            )
            .unwrap();
            assert!(matches!(result, Reply::Error(_) | Reply::OwnedError(_)));
        }
        let response = eval(
            &mut engine,
            &mut runtime,
            b"#!lua flags=no-writes\nreturn redis.pcall('SET','key','value')",
            |_| panic!("read-only rejection submitted mutations"),
        )
        .unwrap();
        assert_eq!(
            response,
            Reply::BinaryError(
                b"ERR Write commands are not allowed from read-only scripts.".to_vec()
            )
        );
        assert_eq!(
            engine.execute(&[b"EXISTS", b"key"], 1000, |_| true),
            Reply::Integer(0)
        );
    }
}
