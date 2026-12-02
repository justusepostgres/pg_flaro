//! Standalone Function execution with one engine checkpoint and write admission.
use super::Registry;
use crate::{
    engine::{
        scripting::{execution, limits, routing::Routing},
        Engine, Mutations,
    },
    protocol::Reply,
};

impl Registry {
    pub fn execute(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        now: i64,
        limits: limits::Limits<'_>,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Result<Reply, limits::Error> {
        self.execute_cluster(engine, args, None, now, limits, submit)
    }

    pub fn execute_cluster(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&crate::cluster::Cluster, bool)>,
        now: i64,
        limits: limits::Limits<'_>,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Result<Reply, limits::Error> {
        self.execute_serviced(
            engine,
            args,
            cluster,
            now,
            execution::Run {
                limits,
                service: None,
            },
            submit,
        )
    }

    pub fn execute_serviced(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&crate::cluster::Cluster, bool)>,
        now: i64,
        run: execution::Run<'_>,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Result<Reply, limits::Error> {
        if run.service.is_some() && run.limits.service.is_some() {
            return Err(limits::Error::Nested);
        }
        let mut routing = match Routing::new(cluster, args, engine, now) {
            Ok(routing) => routing,
            Err(error) => return Ok(error),
        };
        let prepared = match self.prepare(args, cluster.is_some()) {
            Ok(prepared) => prepared,
            Err(error) => return Ok(error),
        };
        routing.set_cross_slot_allowed(prepared.allow_cross_slot_keys());
        let policy = run.limits.policy;
        execution::admit(
            engine,
            |engine, admit| {
                let engine = std::cell::RefCell::new(engine);
                let dispatch = |command: &[&[u8]]| {
                    let mut engine = engine.borrow_mut();
                    routing.check(command, &engine, now).unwrap_or_else(|| {
                        let reply = execution::dispatch(
                            &mut engine,
                            cluster.map(|(cluster, _)| cluster),
                            command,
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
                let counts = (self.libraries.len(), self.function_count);
                let runtime = self
                    .runtime
                    .as_mut()
                    .expect("published registry has a runtime");
                let function = (prepared.callback, crate::engine::Bytes::from(prepared.name));
                match run.service {
                    None => runtime.run_function(
                        function,
                        prepared.keys,
                        prepared.args,
                        run.limits,
                        prepared.read_only,
                        dispatch,
                    ),
                    Some(service) => {
                        let name = function.1.clone();
                        let started = std::time::Instant::now();
                        let mut observation =
                            crate::engine::scripting::function_stats::Observation::new(
                                run.limits.control,
                            );
                        let mut callback = || {
                            observation.publish(|| {
                                crate::engine::scripting::function_stats::Running {
                                    name: name.to_vec(),
                                    command: args.iter().map(|arg| arg.to_vec()).collect(),
                                    started,
                                    counts,
                                }
                            });
                            let mut engine = engine.try_borrow_mut().map_err(|_| {
                                std::io::Error::other("function engine is already borrowed")
                            })?;
                            (service.callback)(&mut engine)
                        };
                        let service = crate::engine::scripting::service::Service::new(
                            service.busy_after,
                            service.interval,
                            &mut callback,
                        );
                        runtime.run_function(
                            function,
                            prepared.keys,
                            prepared.args,
                            limits::Limits {
                                service: Some(&service),
                                ..run.limits
                            },
                            prepared.read_only,
                            dispatch,
                        )
                    }
                }
            },
            submit,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    fn limits(cancel: &AtomicBool) -> limits::Limits<'_> {
        limits::Limits {
            instructions: Some(100_000),
            deadline: None,
            cancel,
            policy: None,
            control: None,
            service: None,
        }
    }
    fn get(engine: &mut Engine, key: &[u8]) -> Vec<u8> {
        match engine.execute(&[b"GET", key], 1000, |_| true) {
            Reply::Bulk(Some(value)) => value,
            reply => panic!("{reply:?}"),
        }
    }
    fn setup() -> (Registry, Engine) {
        let mut registry = Registry::new().unwrap();
        let source=b"#!lua name=atomic\nlocal count=0; redis.register_function('write',function(keys,args) count=count+1; redis.call('SET',keys[1],'first'); redis.call('SET',keys[1],count); redis.call('SET',keys[2],'second'); if args[1]=='fail' then error('after write') end; return count end)\nredis.register_function{function_name='read',flags={'no-writes'},callback=function(keys,args) return redis.call('GET',keys[1]) end}";
        registry
            .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
            .unwrap();
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"a", b"old-a"], 1000, |_| true);
        engine.execute(&[b"SET", b"b", b"old-b"], 1000, |_| true);
        (registry, engine)
    }
    #[test]
    fn rejection_rolls_back_keys_without_replaying_upvalues() {
        let (mut registry, mut engine) = setup();
        let cancel = AtomicBool::new(false);
        let mut admissions = 0;
        let result = registry
            .execute(
                &mut engine,
                &[b"FCALL", b"write", b"2", b"a", b"b"],
                1000,
                limits(&cancel),
                |batch| {
                    admissions += 1;
                    assert_eq!(batch.len(), 2);
                    false
                },
            )
            .unwrap();
        assert!(matches!(
            result,
            Reply::Error("MISCONF persistence backlog full or unavailable")
        ));
        assert_eq!(admissions, 1);
        assert_eq!(get(&mut engine, b"a"), b"old-a");
        assert_eq!(get(&mut engine, b"b"), b"old-b");
        let result = registry
            .execute(
                &mut engine,
                &[b"FCALL", b"write", b"2", b"a", b"b"],
                1000,
                limits(&cancel),
                |batch| {
                    admissions += 1;
                    assert_eq!(batch.len(), 2);
                    true
                },
            )
            .unwrap();
        assert!(matches!(result, Reply::Integer(2)));
        assert_eq!(admissions, 2);
        assert_eq!(get(&mut engine, b"a"), b"2");
        assert_eq!(get(&mut engine, b"b"), b"second");
    }
    #[test]
    fn ordinary_errors_keep_writes_and_read_only_calls_need_no_admission() {
        let (mut registry, mut engine) = setup();
        let cancel = AtomicBool::new(false);
        let mut admissions = 0;
        let result = registry
            .execute(
                &mut engine,
                &[b"FCALL", b"write", b"2", b"a", b"b", b"fail"],
                1000,
                limits(&cancel),
                |batch| {
                    admissions += 1;
                    assert_eq!(batch.len(), 2);
                    true
                },
            )
            .unwrap();
        assert!(matches!(result, Reply::BinaryError(_)));
        assert_eq!(admissions, 1);
        assert_eq!(get(&mut engine, b"a"), b"1");
        assert_eq!(get(&mut engine, b"b"), b"second");
        let result = registry
            .execute(
                &mut engine,
                &[b"FCALL_RO", b"read", b"1", b"a"],
                1000,
                limits(&cancel),
                |_| panic!("read must not submit"),
            )
            .unwrap();
        assert!(matches!(result,Reply::Bulk(Some(value)) if value==b"1"));
    }
    #[test]
    fn functions_join_outer_transaction_checkpoint() {
        for accept in [false, true] {
            let (mut registry, mut engine) = setup();
            let cancel = AtomicBool::new(false);
            let mut admissions = 0;
            let result = engine.transact(
                |engine, admit| {
                    engine.execute(&[b"SET", b"a", b"outer"], 1000, &mut *admit);
                    let reply = registry
                        .execute(
                            engine,
                            &[b"FCALL", b"write", b"2", b"a", b"b"],
                            1000,
                            limits(&cancel),
                            &mut *admit,
                        )
                        .unwrap();
                    assert!(matches!(reply, Reply::Integer(1)));
                    vec![reply]
                },
                |batch| {
                    admissions += 1;
                    assert_eq!(batch.len(), 2);
                    accept
                },
            );
            assert_eq!(result.is_ok(), accept);
            assert_eq!(admissions, 1);
            assert_eq!(
                get(&mut engine, b"a"),
                if accept { b"1".as_slice() } else { b"old-a" }
            );
            assert_eq!(
                get(&mut engine, b"b"),
                if accept {
                    b"second".as_slice()
                } else {
                    b"old-b"
                }
            );
        }
    }
}
