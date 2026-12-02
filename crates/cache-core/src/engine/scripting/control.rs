//! Script lifecycle. Bounded host execution rejects commands after a kill;
//! serviced Redis execution allows surviving coroutines until their own hook.
use crate::protocol::Reply;
use std::sync::atomic::{AtomicU8, Ordering};

const IDLE: u8 = 0;
const RUNNING: u8 = 1;
const DIRTY: u8 = 2;
const KILLED: u8 = 3;
const KILLED_DIRTY: u8 = 4;
const FUNCTION: u8 = 128;

#[derive(Default)]
pub(crate) struct Control(
    AtomicU8,
    pub(super) std::sync::Mutex<Option<super::function_stats::Running>>,
);
pub(super) struct Invocation<'a> {
    control: &'a Control,
    active: bool,
}
impl Control {
    pub(crate) fn function_stats(&self) -> Reply {
        if self.0.load(Ordering::Acquire) & FUNCTION == 0 {
            return Reply::Error(self.busy_message());
        }
        let running = self.1.lock().unwrap();
        let running = running
            .as_ref()
            .expect("busy Function publishes statistics before servicing clients");
        super::function_stats::reply(Some(running), running.counts)
    }
    pub(crate) fn busy_message(&self) -> &'static str {
        if self.0.load(Ordering::Acquire) & FUNCTION != 0 {
            "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE."
        } else {
            "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."
        }
    }
    pub(super) fn begin(&self) -> Option<Invocation<'_>> {
        self.begin_mode(false)
    }
    pub(super) fn begin_function(&self) -> Option<Invocation<'_>> {
        self.begin_mode(true)
    }
    fn begin_mode(&self, function: bool) -> Option<Invocation<'_>> {
        self.0
            .compare_exchange(
                IDLE,
                RUNNING | if function { FUNCTION } else { 0 },
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .ok()?;
        Some(Invocation {
            control: self,
            active: true,
        })
    }
    pub(super) fn killed(&self) -> bool {
        matches!(
            self.0.load(Ordering::Acquire) & !FUNCTION,
            KILLED | KILLED_DIRTY
        )
    }
    fn transition(&self, from: u8, to: u8) -> Result<u8, u8> {
        let kind = self.0.load(Ordering::Acquire) & FUNCTION;
        self.0
            .compare_exchange(from | kind, to | kind, Ordering::AcqRel, Ordering::Acquire)
            .map(|state| state & !FUNCTION)
            .map_err(|state| state & !FUNCTION)
    }
    pub(super) fn before_native_command(&self, write: bool) -> bool {
        if self.before_command(write) {
            return true;
        }
        if !write {
            return self.killed();
        }
        matches!(
            self.transition(KILLED, KILLED_DIRTY),
            Ok(_) | Err(KILLED_DIRTY)
        )
    }
    /// Called after script command policy checks, before routing or execution.
    pub(super) fn before_command(&self, write: bool) -> bool {
        if !write {
            return !self.killed();
        }
        match self.transition(RUNNING, DIRTY) {
            Ok(_) | Err(DIRTY) => true,
            Err(_) => false,
        }
    }
    // Network busy-mode servicing will use this handle without borrowing Lua
    // or the engine. The network SCRIPT KILL handler uses this controller.
    #[allow(dead_code)]
    pub(crate) fn kill(&self) -> Reply {
        self.kill_mode(false)
    }
    #[allow(dead_code)] // The Function network control handler is not connected yet.
    pub(crate) fn kill_function(&self) -> Reply {
        self.kill_mode(true)
    }
    fn kill_mode(&self, function: bool) -> Reply {
        loop {
            let state = self.0.load(Ordering::Acquire);
            match state & !FUNCTION {
                DIRTY | KILLED_DIRTY => return Reply::Error("UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command."),
                RUNNING | KILLED => {},
                _ => return Reply::Error("NOTBUSY No scripts in execution right now."),
            }
            if (state & FUNCTION != 0) != function {
                return Reply::Error(self.busy_message());
            }
            if self
                .0
                .compare_exchange(
                    state,
                    (state & FUNCTION) | KILLED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return Reply::Simple("OK");
            }
        }
    }
}
impl Drop for Invocation<'_> {
    fn drop(&mut self) {
        if self.active {
            self.control.0.store(IDLE, Ordering::Release);
        }
    }
}
impl Invocation<'_> {
    /// Reset the lifecycle and report a pending kill. Bounded execution uses
    /// this to close its last kill-vs-return race; Redis hooks preserve the Lua
    /// outcome when a surviving coroutine returns before its own hook fires.
    pub(super) fn finish(mut self) -> bool {
        self.active = false;
        matches!(
            self.control.0.swap(IDLE, Ordering::AcqRel) & !FUNCTION,
            KILLED | KILLED_DIRTY
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::{limits, runtime::Runtime};
    use super::*;
    use crate::engine::Engine;
    use std::sync::atomic::AtomicBool;
    #[test]
    fn killed_error_locations_match_native_redis_and_do_not_leak_between_runs() {
        use super::super::session::{BusyService, Session};
        use std::time::Duration;
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("control-fixtures.json")).unwrap();
        assert_eq!(fixtures["killed_cases"].as_array().unwrap().len(), 8);
        assert_eq!(fixtures["killed_return_cases"].as_array().unwrap().len(), 4);
        let mut session = Session::default();
        let mut engine = Engine::new(1024 * 1024);
        for case in fixtures["killed_cases"]
            .as_array()
            .unwrap()
            .iter()
            .chain(fixtures["killed_return_cases"].as_array().unwrap())
        {
            let source = case["source"].as_str().unwrap().as_bytes();
            let mut callback = |_: &mut Engine, control: &Control, _| {
                assert_eq!(control.kill(), Reply::Simple("OK"));
                Ok(())
            };
            let reply = session.execute_serviced(
                &mut engine,
                &[b"EVAL", source, b"0"],
                None,
                1000,
                |_| true,
                Some(BusyService {
                    busy_after: Duration::ZERO,
                    interval: Duration::ZERO,
                    callback: &mut callback,
                }),
            );
            let mut bytes = Vec::new();
            reply.encode(&mut bytes);
            let wire: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
            if source.windows(10).any(|part| part == b"after-kill") {
                assert_eq!(
                    engine.execute(&[b"GET", b"after-kill"], 1000, |_| true),
                    Reply::Bulk(Some(b"written".to_vec()))
                );
            }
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
    }
    #[test]
    fn surviving_coroutine_write_marks_pending_kill_unkillable() {
        let control = Control::default();
        let invocation = control.begin().unwrap();
        assert_eq!(control.kill(), Reply::Simple("OK"));
        assert!(control.before_native_command(false));
        assert!(control.before_native_command(true));
        assert!(control.killed());
        assert!(
            matches!(control.kill(), Reply::Error(message) if message.starts_with("UNKILLABLE"))
        );
        assert!(invocation.finish());
        assert!(matches!(control.kill(), Reply::Error(message) if message.starts_with("NOTBUSY")));
    }
    #[test]
    fn post_kill_write_still_requires_persistence_admission() {
        use super::super::session::{BusyService, Session};
        use std::time::Duration;
        let mut engine = Engine::new(1024 * 1024);
        let mut session = Session::default();
        let source = b"local co=coroutine.create(function() while true do end end);coroutine.resume(co);return redis.call('SET','after-kill','written')";
        let mut callback = |_: &mut Engine, control: &Control, _| {
            assert_eq!(control.kill(), Reply::Simple("OK"));
            Ok(())
        };
        let mut admissions = 0;
        let reply = session.execute_serviced(
            &mut engine,
            &[b"EVAL", source, b"0"],
            None,
            1000,
            |_| {
                admissions += 1;
                false
            },
            Some(BusyService {
                busy_after: Duration::ZERO,
                interval: Duration::ZERO,
                callback: &mut callback,
            }),
        );
        assert!(matches!(reply, Reply::Error(message) if message.starts_with("MISCONF")));
        assert_eq!(admissions, 1);
        assert_eq!(
            engine.execute(&[b"GET", b"after-kill"], 1000, |_| true),
            Reply::Bulk(None)
        );
        assert!(matches!(session.kill(), Reply::Error(message) if message.starts_with("NOTBUSY")));
    }
    #[test]
    fn kill_eligibility_matches_native_commands_including_failed_writes() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("control-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 16);
        let mut runtime = Runtime::new().unwrap();
        for case in cases {
            let control = Control::default();
            let mut engine = Engine::new(1024 * 1024);
            engine.execute(&[b"SET", b"key", b"original"], 1000, |_| true);
            let body = format!(
                "{};redis.call('PING');return 42",
                case["source"].as_str().unwrap()
            );
            let mut reply = None;
            let result = runtime.run(
                body.as_bytes(),
                &[],
                &[],
                limits::Limits {
                    instructions: Some(10000),
                    deadline: None,
                    cancel: &AtomicBool::new(false),
                    policy: None,
                    control: Some(&control),
                    service: None,
                },
                case["read_only"].as_bool().unwrap(),
                |args| {
                    if args[0] == b"PING" {
                        reply = Some(control.kill());
                    }
                    engine.execute(args, 1000, |_| true)
                },
            );
            let reply = reply.expect("test script reaches kill checkpoint");
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["kill_wire"].as_str().unwrap(), "{case}");
            if reply == Reply::Simple("OK") {
                assert!(matches!(
                    result,
                    Err(error) if error.is_killed()
                ));
            } else {
                assert_eq!(result.unwrap(), Reply::Integer(42));
            }
            assert!(
                matches!(control.kill(), Reply::Error(message) if message.starts_with("NOTBUSY"))
            );
        }
    }
    #[test]
    fn accepted_kill_prevents_later_writes_and_escapes_protected_loops() {
        let control = Control::default();
        let mut runtime = Runtime::new().unwrap();
        for body in [
            "redis.call('PING');redis.pcall('SET','key','value');return 42",
            "redis.call('PING');while true do pcall(function() while true do end end) end",
            "redis.call('PING');local co=coroutine.create(function() while true do end end);coroutine.resume(co)",
        ] {
            let mut dispatched = 0;
            let result = runtime.run(body.as_bytes(), &[], &[], limits::Limits {
                instructions: Some(10000), deadline: None, cancel: &AtomicBool::new(false), policy: None, control: Some(&control), service: None,
            }, false, |args| {
                assert_eq!(args[0], b"PING", "write dispatched after accepted kill");
                dispatched += 1;
                assert_eq!(control.kill(), Reply::Simple("OK"));
                Reply::Simple("PONG")
            });
            assert_eq!(dispatched, 1);
            assert!(matches!(result, Err(error) if error.is_killed()));
        }
    }
    #[test]
    fn kill_and_first_write_have_one_winner() {
        for _ in 0..100 {
            let control = Control::default();
            let invocation = control.begin().unwrap();
            let barrier = &std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let killer = scope.spawn(|| {
                    barrier.wait();
                    control.kill()
                });
                barrier.wait();
                let wrote = control.before_command(true);
                let killed = killer.join().unwrap() == Reply::Simple("OK");
                assert_ne!(wrote, killed);
                if killed {
                    assert!(!control.before_command(true));
                }
            });
            drop(invocation);
            assert!(
                matches!(control.kill(), Reply::Error(message) if message.starts_with("NOTBUSY"))
            );
        }
    }
    #[test]
    fn acknowledged_kill_cannot_be_lost_at_completion() {
        for _ in 0..100 {
            let control = Control::default();
            let invocation = control.begin().unwrap();
            let barrier = &std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let killer = scope.spawn(|| {
                    barrier.wait();
                    control.kill()
                });
                barrier.wait();
                let killed_at_completion = invocation.finish();
                assert_eq!(
                    killed_at_completion,
                    killer.join().unwrap() == Reply::Simple("OK")
                );
            });
        }
    }
    #[test]
    fn unwind_clears_control_and_nested_runs_cannot_reset_it() {
        let control = Control::default();
        let result = std::panic::catch_unwind(|| {
            let _invocation = control.begin().unwrap();
            assert!(control.begin().is_none());
            assert!(control.before_command(true));
            panic!("host panic");
        });
        assert!(result.is_err());
        let _next = control.begin().unwrap();
        assert_eq!(control.kill(), Reply::Simple("OK"));
        assert_eq!(control.kill(), Reply::Simple("OK"));
    }
}
