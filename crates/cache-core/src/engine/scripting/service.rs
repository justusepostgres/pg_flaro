//! Cooperative, bounded server work at interpreter polling boundaries.
//! Callbacks must never enter Lua or retain references into its stack. They may
//! service permitted network controls, with their own per-poll work limits.
use std::{
    cell::{Cell, RefCell},
    io,
    time::{Duration, Instant},
};

pub(super) struct Service<'a> {
    started: Cell<Instant>,
    busy_after: Duration,
    interval: Duration,
    last: Cell<Option<Instant>>,
    callback: RefCell<&'a mut dyn FnMut() -> io::Result<()>>,
}
impl<'a> Service<'a> {
    pub(super) fn new(
        busy_after: Duration,
        interval: Duration,
        callback: &'a mut dyn FnMut() -> io::Result<()>,
    ) -> Self {
        Self {
            started: Cell::new(Instant::now()),
            busy_after,
            interval,
            last: Cell::new(None),
            callback: RefCell::new(callback),
        }
    }
    pub(super) fn poll(&self) -> io::Result<()> {
        self.poll_at(Instant::now())
    }
    pub(super) fn restart(&self) {
        self.started.set(Instant::now());
        self.last.set(None);
    }
    fn poll_at(&self, now: Instant) -> io::Result<()> {
        if now.saturating_duration_since(self.started.get()) < self.busy_after
            || self
                .last
                .get()
                .is_some_and(|last| now.saturating_duration_since(last) < self.interval)
        {
            return Ok(());
        }
        self.last.set(Some(now));
        let mut callback = self
            .callback
            .try_borrow_mut()
            .map_err(|_| io::Error::other("nested script service callback"))?;
        callback()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{control::Control, limits, runtime::Runtime};
    use super::*;
    use crate::protocol::Reply;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn service_child_probe() {
        let Ok(mode) = std::env::var("PG_FLARO_LUA_SERVICE_PROBE") else {
            return;
        };
        let control = Control::default();
        let stop = AtomicBool::new(false);
        let calls = Cell::new(0);
        let mut callback = || {
            calls.set(calls.get() + 1);
            match mode.as_str() {
                "kill" | "kill-parent" => {
                    assert_eq!(control.kill(), Reply::Simple("OK"));
                    Ok(())
                }
                "error" => Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "service failure",
                )),
                "kill-error" => {
                    assert_eq!(control.kill(), Reply::Simple("OK"));
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "failure after kill",
                    ))
                }
                "panic" => std::panic::panic_any(73usize),
                "shutdown" => {
                    stop.store(true, Ordering::Release);
                    Ok(())
                }
                "continue" => Ok(()),
                _ => panic!("unknown probe"),
            }
        };
        let service = Service::new(Duration::ZERO, Duration::ZERO, &mut callback);
        let mut runtime = Runtime::new().unwrap();
        let source = if mode == "continue" {
            "local n=0;for i=1,10000 do n=n+i end;return n"
        } else if mode == "kill-parent" {
            "local co=coroutine.create(function() while true do end end);coroutine.resume(co);while true do end"
        } else {
            "local co=coroutine.create(function() while true do pcall(function() while true do end end) end end);coroutine.resume(co)"
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.run(
                source.as_bytes(),
                &[],
                &[],
                limits::Limits {
                    instructions: None,
                    deadline: None,
                    cancel: &stop,
                    policy: None,
                    control: Some(&control),
                    service: Some(&service),
                },
                false,
                |_| panic!("unexpected command"),
            )
        }));
        match mode.as_str() {
            "kill" => assert!(matches!(result, Ok(Ok(Reply::Bulk(None))))),
            "kill-parent" => assert!(matches!(result, Ok(Err(error)) if error.is_killed())),
            "shutdown" => assert!(matches!(
                result,
                Ok(Err(limits::Error::Interrupted(limits::Reason::Cancelled)))
            )),
            "error" | "kill-error" => assert!(
                matches!(result, Ok(Err(limits::Error::Service(error))) if error.kind() == io::ErrorKind::ConnectionReset)
            ),
            "panic" => assert_eq!(result.unwrap_err().downcast_ref::<usize>(), Some(&73)),
            "continue" => assert_eq!(result.unwrap().unwrap(), Reply::Integer(50_005_000)),
            _ => unreachable!(),
        }
        if mode == "continue" || mode == "kill-parent" {
            assert!(calls.get() > 1);
        } else {
            assert_eq!(calls.get(), 1);
        }
        stop.store(false, Ordering::Release);
        // Both the Lua callback and invocation guard must be gone, including on panic.
        assert!(matches!(control.kill(), Reply::Error(message) if message.starts_with("NOTBUSY")));
        assert_eq!(
            runtime
                .run(
                    b"return 42",
                    &[],
                    &[],
                    limits::Limits {
                        instructions: Some(1000),
                        deadline: None,
                        cancel: &stop,
                        policy: None,
                        control: Some(&control),
                        service: None,
                    },
                    false,
                    |_| panic!("unexpected command")
                )
                .unwrap(),
            Reply::Integer(42)
        );
    }
    #[test]
    fn service_failures_and_kills_cannot_wedge_or_poison_lua() {
        use std::process::{Command, Stdio};
        for mode in [
            "kill",
            "kill-parent",
            "error",
            "kill-error",
            "panic",
            "shutdown",
            "continue",
        ] {
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "engine::scripting::service::tests::service_child_probe",
                    "--nocapture",
                ])
                .env("PG_FLARO_LUA_SERVICE_PROBE", mode)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while child.try_wait().unwrap().is_none() {
                if Instant::now() >= deadline {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    panic!("service probe {mode} hung");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "{mode}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    #[test]
    fn short_scripts_and_preexisting_shutdown_do_not_service_connections() {
        let calls = Cell::new(0);
        let mut callback = || {
            calls.set(calls.get() + 1);
            Ok(())
        };
        let service = Service::new(Duration::from_secs(60), Duration::ZERO, &mut callback);
        let mut runtime = Runtime::new().unwrap();
        let stop = AtomicBool::new(false);
        for cancelled in [false, true] {
            stop.store(cancelled, Ordering::Release);
            let result = runtime.run(
                b"return 42",
                &[],
                &[],
                limits::Limits {
                    instructions: Some(10000),
                    deadline: None,
                    cancel: &stop,
                    policy: None,
                    control: None,
                    service: Some(&service),
                },
                false,
                |_| panic!("unexpected command"),
            );
            if cancelled {
                assert!(matches!(
                    result,
                    Err(limits::Error::Interrupted(limits::Reason::Cancelled))
                ));
            } else {
                assert_eq!(result.unwrap(), Reply::Integer(42));
            }
        }
        assert_eq!(calls.get(), 0);
    }
    #[test]
    fn service_failures_preserve_transaction_and_write_dirty_guarantees() {
        use super::super::execution;
        use crate::engine::Engine;
        let mut runtime = Runtime::new().unwrap();
        for mode in ["panic", "error", "kill-after-write"] {
            let control = Control::default();
            let stop = AtomicBool::new(false);
            let mut engine = Engine::new(1024 * 1024);
            engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
            let watch = engine.watch(b"key", 1000);
            let calls = Cell::new(0);
            let mut callback = || {
                calls.set(calls.get() + 1);
                match mode {
                    "panic" => panic!("server service panicked"),
                    "error" => Err(io::Error::other("server service failed")),
                    _ => {
                        assert!(
                            matches!(control.kill(), Reply::Error(message) if message.starts_with("UNKILLABLE"))
                        );
                        Ok(())
                    }
                }
            };
            let service = Service::new(Duration::ZERO, Duration::ZERO, &mut callback);
            let mut admissions = 0;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                execution::execute(
                &mut engine, &mut runtime,
                &[b"EVAL", b"redis.call('SET','key','changed');local n=0;for i=1,10000 do n=n+i end;return n", b"0"],
                None, 1000, limits::Limits { instructions: Some(100000), deadline: None, cancel: &stop, policy: None, control: Some(&control), service: Some(&service) },
                |_| { admissions += 1; true },
            )
            }));
            assert!(calls.get() > 0);
            let value = engine.execute(&[b"GET", b"key"], 1000, |_| true);
            if mode == "panic" {
                assert!(result.is_err());
                assert_eq!(admissions, 0);
                assert_eq!(value, Reply::Bulk(Some(b"original".to_vec())));
                assert!(!engine.watch_dirty(b"key", &watch, 1000));
            } else {
                assert_eq!(admissions, 1);
                assert_eq!(value, Reply::Bulk(Some(b"changed".to_vec())));
                assert!(engine.watch_dirty(b"key", &watch, 1000));
                if mode == "error" {
                    assert!(matches!(result, Ok(Err(limits::Error::Service(_)))));
                } else {
                    assert_eq!(result.unwrap().unwrap(), Reply::Integer(50_005_000));
                }
            }
            assert!(
                matches!(control.kill(), Reply::Error(message) if message.starts_with("NOTBUSY"))
            );
        }
    }
    #[test]
    fn busy_threshold_and_service_interval_do_not_replay_missed_ticks() {
        let calls = Cell::new(0);
        let mut callback = || {
            calls.set(calls.get() + 1);
            Ok(())
        };
        let service = Service::new(
            Duration::from_secs(5),
            Duration::from_millis(1),
            &mut callback,
        );
        for elapsed in [0, 4999, 5000, 5000, 5001, 9000] {
            service
                .poll_at(service.started.get() + Duration::from_millis(elapsed))
                .unwrap();
        }
        assert_eq!(calls.get(), 3);
        service.restart();
        service.poll().unwrap();
        assert_eq!(
            calls.get(),
            3,
            "a new invocation gets its own busy threshold"
        );
    }
}
