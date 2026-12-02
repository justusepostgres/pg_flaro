//! Hard host limits stop the whole VM across protected calls and coroutines.
//! Serviced SCRIPT KILL uses Redis's per-thread Lua hooks instead.
use mlua::Lua;
use std::{
    cell::Cell,
    ffi::c_void,
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reason {
    Instructions,
    Deadline,
    Cancelled,
    Killed,
    Service,
}
#[derive(Debug)]
pub(super) enum Error {
    Lua(mlua::Error),
    Script(crate::protocol::Reply),
    Interrupted(Reason),
    Nested,
    Service(std::io::Error),
}
#[cfg(test)]
impl Error {
    pub(super) fn is_killed(&self) -> bool {
        matches!(self, Self::Interrupted(Reason::Killed))
            || matches!(self, Self::Script(crate::protocol::Reply::BinaryError(message))
                if message.starts_with(b"ERR Script killed by user with SCRIPT KILL... script: "))
    }
}
pub(super) struct Limits<'a> {
    pub instructions: Option<u64>,
    pub deadline: Option<Instant>,
    pub cancel: &'a AtomicBool,
    pub policy: Option<&'a crate::acl::Policy>,
    pub control: Option<&'a super::control::Control>,
    pub service: Option<&'a super::service::Service<'a>>,
}
struct Context<'a> {
    limits: Limits<'a>,
    remaining: Cell<Option<u64>>,
    reason: Cell<Option<Reason>>,
    failure: Cell<Option<ServiceFailure>>,
    location: Cell<Option<Location>>,
    kill_delivered: Cell<bool>,
}
pub(super) struct Location {
    pub source: Vec<u8>,
    pub line: i32,
}
enum ServiceFailure {
    Io(std::io::Error),
    Panic(Box<dyn std::any::Any + Send>),
}
impl Context<'_> {
    fn external_stop(&self) -> Option<Reason> {
        if self.limits.cancel.load(Ordering::Acquire) {
            Some(Reason::Cancelled)
        } else if self
            .limits
            .control
            .is_some_and(super::control::Control::killed)
            && !self.kill_delivered.get()
        {
            Some(Reason::Killed)
        } else if self
            .limits
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Some(Reason::Deadline)
        } else {
            None
        }
    }
    fn period(&self) -> u32 {
        self.remaining.get().unwrap_or(1000).min(1000) as u32
    }
}
unsafe extern "C" {
    fn lua_pgcache_setpoll(
        state: *mut mlua::ffi::lua_State,
        poll: unsafe extern "C" fn(*mut c_void, u32) -> u32,
        context: *mut c_void,
        period: u32,
        interrupted: unsafe extern "C" fn(*mut c_void, *const std::ffi::c_char, i32),
        native_kill: i32,
    ) -> i32;
    fn lua_pgcache_clearpoll(state: *mut mlua::ffi::lua_State);
}
unsafe extern "C" fn interrupted(context: *mut c_void, source: *const std::ffi::c_char, line: i32) {
    // SAFETY: the installed context is live and Lua's frame metadata supplies a
    // valid NUL-terminated source for this callback. No Lua API is called here.
    let context = unsafe { &*context.cast::<Context<'_>>() };
    let source = unsafe { std::ffi::CStr::from_ptr(source) }.to_bytes();
    let mut location = context.location.take().unwrap_or(Location {
        source: Vec::new(),
        line,
    });
    if location.source != source {
        location.source.clear();
        location.source.extend_from_slice(source);
    }
    location.line = line;
    context.location.set(Some(location));
}
// The service may allocate and perform I/O, but must never call Lua. All service
// failures and panics are retained until Lua returns and its poll is removed.
// No Rust unwind or Lua longjmp may cross this callback's stack frame.
unsafe extern "C" fn poll(context: *mut c_void, consumed: u32) -> u32 {
    // SAFETY: Guard owns the boxed context for the installed callback's lifetime.
    let context = unsafe { &*context.cast::<Context<'_>>() };
    if context.reason.get().is_some() {
        return 0;
    }
    if let Some(left) = context.remaining.get() {
        context
            .remaining
            .set(Some(left.saturating_sub(u64::from(consumed))));
    }
    let mut reason = context
        .external_stop()
        .or_else(|| (context.remaining.get() == Some(0)).then_some(Reason::Instructions));
    if reason.is_none() {
        if let Some(service) = context.limits.service {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| service.poll()));
            let failure = match result {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(ServiceFailure::Io(error)),
                Err(panic) => Some(ServiceFailure::Panic(panic)),
            };
            if let Some(failure) = failure {
                context.failure.set(Some(failure));
                reason = Some(Reason::Service);
            } else {
                reason = context.external_stop();
            }
        }
    }
    if reason == Some(Reason::Killed) && context.limits.service.is_some() {
        // The C interpreter delivers SCRIPT KILL through a per-thread Lua hook.
        // Other coroutines may run until their own hook, as in native Redis.
        context.kill_delivered.set(true);
        return u32::MAX;
    }
    context.reason.set(reason);
    if reason.is_some() {
        0
    } else {
        context.period()
    }
}
struct Guard<'a> {
    lua: &'a Lua,
}
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        // SAFETY: clearpoll does not allocate or raise and removes every stored
        // pointer before the boxed context is released, including on unwinding.
        self.lua
            .exec_raw_lua(|lua| unsafe { lua_pgcache_clearpoll(lua.state()) });
    }
}
#[cfg(test)]
pub(super) fn run<T>(
    lua: &Lua,
    limits: Limits<'_>,
    execute: impl FnOnce() -> mlua::Result<T>,
) -> Result<T, Error> {
    run_recorded(lua, limits, execute).0
}
pub(super) fn run_recorded<T>(
    lua: &Lua,
    limits: Limits<'_>,
    execute: impl FnOnce() -> mlua::Result<T>,
) -> (Result<T, Error>, Option<Location>) {
    let context = Box::new(Context {
        remaining: Cell::new(limits.instructions),
        limits,
        reason: Cell::new(None),
        failure: Cell::new(None),
        location: Cell::new(None),
        kill_delivered: Cell::new(false),
    });
    if let Some(reason) = context
        .external_stop()
        .or_else(|| (context.remaining.get() == Some(0)).then_some(Reason::Instructions))
    {
        return (Err(Error::Interrupted(reason)), None);
    }
    let address = (&*context as *const Context<'_>)
        .cast_mut()
        .cast::<c_void>();
    // SAFETY: the stable boxed context outlives Guard. Both host APIs only
    // access global-state fields: no Lua stack use, allocation or longjmp.
    let installed = lua.exec_raw_lua(|lua| unsafe {
        lua_pgcache_setpoll(
            lua.state(),
            poll,
            address,
            context.period(),
            interrupted,
            i32::from(context.limits.service.is_some()),
        )
    });
    if installed == 0 {
        return (Err(Error::Nested), None);
    }
    let guard = Guard { lua };
    if let Some(service) = context.limits.service {
        service.restart();
    }
    let result = execute();
    drop(guard);
    let location = context.location.take();
    if let Some(failure) = context.failure.take() {
        return match failure {
            ServiceFailure::Io(error) => (Err(Error::Service(error)), location),
            ServiceFailure::Panic(panic) => std::panic::resume_unwind(panic),
        };
    }
    // C library calls are not preempted by the bytecode poll. Detect a deadline
    // or cancellation crossed inside one before publishing a successful return.
    if let Some(reason) = context.reason.get().or_else(|| context.external_stop()) {
        (Err(Error::Interrupted(reason)), location)
    } else {
        (result.map_err(Error::Lua), location)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        sync::Arc,
        time::Duration,
    };
    const LOOPS:&[&str]=&[
        "while true do end",
        "while true do pcall(function() while true do end end) end",
        "pcall(function() while true do pcall(function() while true do end end) end end)",
        "while true do xpcall(function() while true do end end,function() while true do end end) end",
        "local co=coroutine.create(function() while true do end end);while true do coroutine.resume(co) end",
        "local co=coroutine.wrap(function() while true do end end);while true do pcall(co) end",
        "while true do local co=coroutine.create(function() for i=1,100 do end end);coroutine.resume(co) end",
        "local function f() return f() end;f()",
        "loadstring('while true do end')()",
        "xpcall(function() while true do end end, math.random)",
    ];
    fn vm() -> Lua {
        let lua = super::super::sandbox::new().unwrap();
        super::super::sandbox::seal(&lua).unwrap();
        lua
    }
    // Run hang-sensitive probes in child processes. A regression cannot wedge the
    // unit-test process; the parent enforces a separate wall-clock watchdog.
    #[test]
    fn interruption_child_probe() {
        let Ok(probe) = std::env::var("PG_CACHE_LUA_INTERRUPT_PROBE") else {
            return;
        };
        let index: usize = probe.parse().unwrap();
        let lua = vm();
        let cancel = Arc::new(AtomicBool::new(false));
        let (source, limits, expected, writer) = if index < LOOPS.len() {
            (
                LOOPS[index],
                Limits {
                    instructions: Some(10000),
                    deadline: None,
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                Reason::Instructions,
                None,
            )
        } else if index == LOOPS.len() {
            (
                LOOPS[1],
                Limits {
                    instructions: None,
                    deadline: Some(Instant::now() + Duration::from_millis(10)),
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                Reason::Deadline,
                None,
            )
        } else {
            let signal = cancel.clone();
            let writer = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(10));
                signal.store(true, Ordering::Release)
            });
            (
                LOOPS[4],
                Limits {
                    instructions: None,
                    deadline: None,
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                Reason::Cancelled,
                Some(writer),
            )
        };
        let result = run(&lua, limits, || lua.load(source).exec());
        assert!(
            matches!(result,Err(Error::Interrupted(reason)) if reason==expected),
            "{result:?}"
        );
        if let Some(writer) = writer {
            writer.join().unwrap();
        }
        // Limits do not poison the VM or leave host-context pointers installed.
        assert_eq!(lua.load("return 42").eval::<i64>().unwrap(), 42);
        // A C xpcall handler must not run after interruption either. random()
        // consumes a sample even when given the invalid error-string argument.
        let draw = "return string.format('%.17g',math.random())";
        assert_eq!(
            lua.load(draw).eval::<String>().unwrap(),
            vm().load(draw).eval::<String>().unwrap()
        );
    }
    #[test]
    fn protected_calls_coroutines_and_tail_calls_cannot_suppress_interruption() {
        let executable = std::env::current_exe().unwrap();
        for index in 0..LOOPS.len() + 2 {
            let mut child = Command::new(&executable)
                .args([
                    "--exact",
                    "engine::scripting::limits::tests::interruption_child_probe",
                    "--nocapture",
                ])
                .env("PG_CACHE_LUA_INTERRUPT_PROBE", index.to_string())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if child.try_wait().unwrap().is_some() {
                    break;
                }
                if Instant::now() >= deadline {
                    child.kill().unwrap();
                    let output = child.wait_with_output().unwrap();
                    panic!(
                        "interruption probe {index} timed out: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "probe {index}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    #[test]
    fn limits_preserve_results_errors_and_cleanup_on_host_unwind() {
        let lua = vm();
        let cancel = AtomicBool::new(false);
        let limits = || Limits {
            instructions: Some(10000),
            deadline: None,
            cancel: &cancel,
            policy: None,
            control: None,
            service: None,
        };
        assert_eq!(
            run(&lua, limits(), || lua
                .load("local n=0;for i=1,100 do n=n+i end;return n")
                .eval::<i64>())
            .unwrap(),
            5050
        );
        assert!(matches!(
            run(&lua, limits(), || lua
                .load("error('ordinary error')")
                .exec()),
            Err(Error::Lua(_))
        ));
        run(&lua, limits(), || {
            assert!(matches!(run(&lua, limits(), || Ok(())), Err(Error::Nested)));
            Ok(())
        })
        .unwrap();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = run::<()>(&lua, limits(), || panic!("host unwind probe"));
        }));
        assert!(panic.is_err());
        assert_eq!(
            run(&lua, limits(), || lua.load("return 43").eval::<i64>()).unwrap(),
            43
        );
    }
    #[test]
    fn stopped_contexts_skip_execution_and_native_call_overruns_are_reported() {
        let lua = vm();
        let cancel = AtomicBool::new(false);
        for limits in [
            Limits {
                instructions: Some(0),
                deadline: None,
                cancel: &cancel,
                policy: None,
                control: None,
                service: None,
            },
            Limits {
                instructions: None,
                deadline: Some(Instant::now()),
                cancel: &cancel,
                policy: None,
                control: None,
                service: None,
            },
        ] {
            assert!(matches!(
                run::<()>(&lua, limits, || panic!("must not execute")),
                Err(Error::Interrupted(_))
            ));
        }
        cancel.store(true, Ordering::Release);
        assert!(matches!(
            run::<()>(
                &lua,
                Limits {
                    instructions: None,
                    deadline: None,
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                || panic!("must not execute")
            ),
            Err(Error::Interrupted(Reason::Cancelled))
        ));
        cancel.store(false, Ordering::Release);
        assert!(matches!(
            run(
                &lua,
                Limits {
                    instructions: None,
                    deadline: Some(Instant::now() + Duration::from_millis(5)),
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                || {
                    std::thread::sleep(Duration::from_millis(10));
                    Ok(42)
                }
            ),
            Err(Error::Interrupted(Reason::Deadline))
        ));
        assert_eq!(lua.load("return 44").eval::<i64>().unwrap(), 44);
    }
}
