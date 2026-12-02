//! Owner-thread EVAL and Function runtimes, shared by client connections.
use super::{execution, limits, runtime::Runtime};
#[cfg(test)]
mod function_execution_tests;
#[cfg(test)]
mod function_store_tests;
mod transaction;
use crate::{
    cluster::Cluster,
    engine::{Engine, Mutations},
    protocol::Reply,
};
use std::{
    sync::{atomic::AtomicBool, Arc},
    time::{Duration, Instant},
};
pub(crate) struct BusyService<'a> {
    pub busy_after: Duration,
    pub interval: Duration,
    pub callback:
        &'a mut dyn FnMut(&mut Engine, &super::control::Control, i64) -> std::io::Result<()>,
}
#[derive(Default)]
pub(crate) struct Invocation<'a> {
    pub policy: Option<&'a crate::acl::Policy>,
    pub service: Option<BusyService<'a>>,
}
#[derive(Default)]
pub(crate) struct Session {
    runtime: Option<Runtime>,
    functions: Option<super::functions::registry::Registry>,
    function_writer: Option<crate::function_store::Writer>,
    catalog_staging: bool,
    catalog_changed: bool,
    stop: Arc<AtomicBool>,
    control: super::control::Control,
}
pub(crate) fn is_kill(args: &[&[u8]]) -> bool {
    args.len() == 2
        && args[0].eq_ignore_ascii_case(b"SCRIPT")
        && args[1].eq_ignore_ascii_case(b"KILL")
}
pub(crate) fn is_eval(name: &[u8]) -> bool {
    [b"EVAL".as_slice(), b"EVALSHA", b"EVAL_RO", b"EVALSHA_RO"]
        .iter()
        .any(|candidate| name.eq_ignore_ascii_case(candidate))
}
pub(crate) fn is_invocation(name: &[u8]) -> bool {
    is_eval(name) || is_function_call(name)
}
fn is_function_call(name: &[u8]) -> bool {
    name.eq_ignore_ascii_case(b"FCALL") || name.eq_ignore_ascii_case(b"FCALL_RO")
}
impl Session {
    #[allow(dead_code)]
    pub(crate) fn function_may_write(&self, args: &[&[u8]]) -> Option<bool> {
        if !is_function_call(args.first()?) {
            return None;
        }
        self.functions
            .as_ref()?
            .function_flags(args.get(1)?)
            .map(|flags| flags & 1 == 0)
    }
    pub(crate) fn catalog_persistent(&self) -> bool {
        self.function_writer.is_some()
    }
    pub(crate) fn request_stop(&self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn is_stopping(&self) -> bool {
        self.stop.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn new(stop: Arc<AtomicBool>) -> Self {
        Self {
            runtime: None,
            functions: None,
            function_writer: None,
            catalog_staging: false,
            catalog_changed: false,
            stop,
            control: Default::default(),
        }
    }
    pub(crate) fn restore_functions(
        &mut self,
        catalog: crate::function_store::Catalog,
    ) -> std::io::Result<()> {
        if self.catalog_staging {
            return Err(std::io::Error::other(
                "cannot replace the Function VM during a transaction",
            ));
        }
        if let Some(payload) = catalog.initial {
            let mut functions = super::functions::registry::Registry::new()
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            let reply = functions
                .restore_dump(&[b"FUNCTION", b"RESTORE", &payload, b"FLUSH"], |_| Ok(()))
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            if reply != Reply::Simple("OK") {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid stored Function catalog: {reply:?}"),
                ));
            }
            self.functions = Some(functions);
        } else {
            self.functions = None;
        }
        self.function_writer = Some(catalog.writer);
        Ok(())
    }
    pub(crate) fn kill(&self) -> Reply {
        self.control.kill()
    }
    // EXEC stages these changes until its combined commit. Standalone core
    // sessions without a writer remain ephemeral.
    pub(crate) fn manage_functions(&mut self, args: &[&[u8]]) -> Reply {
        if let Err(error) = crate::cluster::validate_command(args) {
            return error;
        }
        if args[1].eq_ignore_ascii_case(b"KILL") {
            return self.control.kill_function();
        }

        if self
            .function_writer
            .as_ref()
            .is_some_and(|writer| writer.is_uncertain())
        {
            return Reply::Error("MISCONF Function catalog commit uncertain; restart required");
        }
        if self.functions.is_none() {
            match super::functions::registry::Registry::new() {
                Ok(registry) => self.functions = Some(registry),
                Err(error) => return failure(limits::Error::Lua(error)),
            }
        }
        let writer = &mut self.function_writer;
        let stop = &self.stop;
        let staging = self.catalog_staging;
        let changed = &mut self.catalog_changed;
        let result = self.functions.as_mut().unwrap().manage(args, |payload| {
            if staging {
                *changed = true;
                return Ok(());
            }
            if let Some(writer) = writer {
                if let Err(error) = writer.save(payload) {
                    if writer.is_uncertain() {
                        // A commit may have succeeded after the acknowledgement
                        // was lost. Do not serve the previous in-memory catalog.
                        stop.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    return Err(Reply::OwnedError(format!("MISCONF {error}")));
                }
            }
            Ok(())
        });
        result.unwrap_or_else(|error| failure(limits::Error::Lua(error)))
    }
    pub(crate) fn synchronize(&mut self, engine: &Engine) {
        if let Some(runtime) = &mut self.runtime {
            runtime.synchronize(&engine.scripts);
        }
    }
    #[cfg(test)]
    pub(crate) fn execute(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&Cluster, bool)>,
        now: i64,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Reply {
        self.execute_serviced(engine, args, cluster, now, submit, None)
    }
    #[cfg(test)]
    pub(crate) fn execute_serviced(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&Cluster, bool)>,
        now: i64,
        submit: impl FnMut(Mutations) -> bool,
        service: Option<BusyService<'_>>,
    ) -> Reply {
        self.execute_authorized(
            engine,
            args,
            cluster,
            now,
            submit,
            Invocation {
                policy: None,
                service,
            },
        )
    }
    pub(crate) fn execute_authorized(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&Cluster, bool)>,
        now: i64,
        submit: impl FnMut(Mutations) -> bool,
        invocation: Invocation<'_>,
    ) -> Reply {
        let Invocation { policy, service } = invocation;
        let function = args.first().is_some_and(|name| is_function_call(name));
        if function {
            if self
                .function_writer
                .as_ref()
                .is_some_and(|writer| writer.is_uncertain())
            {
                return Reply::Error("MISCONF Function catalog commit uncertain; restart required");
            }
            if self.functions.is_none() {
                match super::functions::registry::Registry::new() {
                    Ok(registry) => self.functions = Some(registry),
                    Err(error) => return failure(limits::Error::Lua(error)),
                }
            }
        } else if self.runtime.is_none() {
            match Runtime::new() {
                Ok(runtime) => self.runtime = Some(runtime),
                Err(error) => return failure(limits::Error::Lua(error)),
            }
        }
        // Network servicing replaces the hard deadline with Redis-style busy
        // handling. Internal callers without a service retain bounded execution.
        let bounded = service.is_none();
        let limits = limits::Limits {
            instructions: bounded.then_some(10_000_000),
            deadline: bounded.then(|| Instant::now() + Duration::from_secs(5)),
            cancel: &self.stop,
            policy,
            control: Some(&self.control),
            service: None,
        };
        let invoke = |run| {
            if function {
                self.functions
                    .as_mut()
                    .unwrap()
                    .execute_serviced(engine, args, cluster, now, run, submit)
            } else {
                execution::execute_serviced(
                    engine,
                    self.runtime.as_mut().unwrap(),
                    args,
                    cluster,
                    now,
                    run,
                    submit,
                )
            }
        };
        let result = match service {
            None => invoke(execution::Run {
                limits,
                service: None,
            }),
            Some(service) => {
                let control = &self.control;
                let mut callback = |engine: &mut Engine| (service.callback)(engine, control, now);
                invoke(execution::Run {
                    limits,
                    service: Some(execution::EngineService {
                        busy_after: service.busy_after,
                        interval: service.interval,
                        callback: &mut callback,
                    }),
                })
            }
        };
        match result {
            Ok(reply) => reply,
            Err(error) => failure(error),
        }
    }
}
fn failure(error: limits::Error) -> Reply {
    match error {
        limits::Error::Script(reply) => reply,
        limits::Error::Interrupted(limits::Reason::Instructions) => {
            Reply::Error("ERR Script exceeded configured instruction limit")
        }
        limits::Error::Interrupted(limits::Reason::Deadline) => {
            Reply::Error("ERR Script exceeded configured execution deadline")
        }
        limits::Error::Interrupted(limits::Reason::Cancelled) => {
            Reply::Error("ERR Script execution interrupted by server shutdown")
        }
        limits::Error::Interrupted(limits::Reason::Killed) => {
            Reply::Error("ERR Script killed by user with SCRIPT KILL...")
        }
        limits::Error::Nested => Reply::Error("ERR nested script execution is not supported"),
        limits::Error::Service(_) | limits::Error::Interrupted(limits::Reason::Service) => {
            Reply::Error("ERR Script interrupted by server control failure")
        }
        limits::Error::Lua(mlua::Error::MemoryError(_)) => {
            Reply::Error("OOM Lua runtime memory limit exceeded")
        }
        limits::Error::Lua(error) => Reply::OwnedError(
            format!("ERR Lua runtime failure: {error}").replace(['\r', '\n'], " "),
        ),
    }
}

#[cfg(test)]
mod authorization_tests {
    use super::*;
    #[test]
    fn cached_scripts_use_each_invocations_policy_and_denied_writes_never_commit() {
        let mut session = Session::new(Arc::new(AtomicBool::new(false)));
        let mut engine = Engine::new(1024 * 1024);
        let denied = crate::acl::Policy::from_rules(b"reader", &[b"+get", b"~*"]);
        let allowed = crate::acl::Policy::from_rules(b"writer", &[b"+set", b"~*"]);
        let source = b"return redis.pcall('SET','key','value').err";
        let sha = super::super::digest(source);
        for (policy, args) in [
            (&denied, vec![b"EVAL".as_slice(), source, b"0"]),
            (&allowed, vec![b"EVALSHA".as_slice(), &sha, b"0"]),
            (&denied, vec![b"EVALSHA".as_slice(), &sha, b"0"]),
        ] {
            let mut admitted = false;
            let reply = session.execute_authorized(
                &mut engine,
                &args,
                None,
                1000,
                |_| {
                    admitted = true;
                    true
                },
                Invocation {
                    policy: Some(policy),
                    service: None,
                },
            );
            if std::ptr::eq(policy, &denied) {
                assert_eq!(reply, Reply::Bulk(Some(b"ERR ACL failure in script: User reader has no permissions to run the 'set' command".to_vec())));
                assert!(!admitted);
            } else {
                assert_eq!(reply, Reply::Bulk(None));
                assert!(admitted);
            }
        }
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"value".to_vec()))
        );
    }
}
