//! Reusable interpreter and scoped host-command bridge. Command authorization,
//! cluster routing and persistence admission belong to the caller. Command
//! metadata enforces noscript and the invocation's read-only policy.
use super::{
    limits,
    reply::{self, Resp},
    sandbox,
};
use crate::protocol::{Reply, MAX_FRAME};
use mlua::{Function, Lua, Value, Variadic};
use std::{cell::Cell, rc::Rc};

enum Program<'a> {
    Source(&'a [u8]),
    Compiled(Function, crate::engine::Bytes),
    Registered(Function, crate::engine::Bytes),
}

const DISPATCH: &str = "pgflaro.script.dispatch";
pub(super) struct Runtime {
    lua: Lua,
    resp: Rc<Cell<Resp>>,
    compiled: super::compiled::Cache,
    runner: Function,
}
unsafe extern "C" {
    fn pgflaro_fpconv_dtoa(value: f64, output: *mut std::ffi::c_char) -> i32;
}
fn number(value: f64) -> Vec<u8> {
    if value.is_nan() {
        return b"nan".to_vec();
    }
    // Redis's double2ll intentionally uses half the signed integer range.
    let bound = (i64::MAX / 2) as f64;
    if value >= -bound && value <= bound && value.trunc() == value {
        return (value as i64).to_string().into_bytes();
    }
    let mut buffer = [0u8; 24];
    // SAFETY: pinned fpconv writes at most 24 bytes, has no allocation/callbacks.
    let length = unsafe { pgflaro_fpconv_dtoa(value, buffer.as_mut_ptr().cast()) };
    buffer[..length as usize].to_vec()
}
pub(super) fn arguments(values: Variadic<Value>) -> Result<Vec<Vec<u8>>, &'static str> {
    if values.is_empty() {
        return Err("ERR Please specify at least one argument for this redis lib call");
    }
    let mut remaining = MAX_FRAME;
    values
        .into_iter()
        .map(|value| {
            let bytes = match value {
                Value::String(s) => s.as_bytes().to_vec(),
                Value::Integer(n) => number(n as f64),
                Value::Number(n) => number(n),
                _ => return Err("ERR Lua redis lib command arguments must be strings or integers"),
            };
            remaining = remaining
                .checked_sub(bytes.len().saturating_add(16))
                .ok_or("ERR Lua command exceeds configured memory limit")?;
            Ok(bytes)
        })
        .collect()
}
impl Runtime {
    pub(super) fn new() -> mlua::Result<Self> {
        let lua = sandbox::new()?;
        Self::initialize(lua, false)
    }
    pub(super) fn for_functions(lua: Lua) -> mlua::Result<Self> {
        Self::initialize(lua, true)
    }
    fn initialize(lua: Lua, functions: bool) -> mlua::Result<Self> {
        let resp = Rc::new(Cell::new(Resp::Two));
        let redis = lua.create_table()?;
        super::helpers::install(&lua, &redis)?;
        if functions {
            for name in ["replicate_commands", "debug", "breakpoint"] {
                redis.raw_set(name, Value::Nil)?;
            }
        }
        super::acl_check::install(&lua, &redis)?;
        let bridge = lua.create_function(|lua, args: Variadic<Value>| {
            let dispatch: Function = lua.named_registry_value(DISPATCH)?;
            dispatch.call::<Value>(args)
        })?;
        redis.raw_set("call", super::errors::raising(&lua, bridge.clone(), false)?)?;
        redis.raw_set("pcall", bridge)?;
        let selected = resp.clone();
        let setresp = lua.create_function(move |lua, args: Variadic<Value>| {
            let error = if args.len() != 1 {
                Some("ERR redis.setresp() requires one argument.")
            } else {
                let n = lua.coerce_number(args[0].clone())?.unwrap_or(0.0);
                match n.trunc() {
                    2.0 => {
                        selected.set(Resp::Two);
                        None
                    }
                    3.0 => {
                        selected.set(Resp::Three);
                        None
                    }
                    _ => Some("ERR RESP version must be 2 or 3."),
                }
            };
            match error {
                Some(message) => reply::to_lua(lua, &Reply::Error(message), Resp::Two),
                None => Ok(Value::Nil),
            }
        })?;
        redis.raw_set("setresp", super::errors::raising(&lua, setresp, true)?)?;
        lua.globals().raw_set("redis", redis)?;
        if functions {
            sandbox::seal_functions(&lua)?;
        } else {
            sandbox::seal(&lua)?;
        }
        let runner = super::errors::runner(&lua)?;
        Ok(Self {
            runner,
            lua,
            resp,
            compiled: super::compiled::Cache::default(),
        })
    }

    pub(super) fn synchronize(&mut self, source: &super::Cache) {
        self.compiled.synchronize(source);
    }
    pub(super) fn run_function(
        &mut self,
        function: (Function, crate::engine::Bytes),
        keys: &[&[u8]],
        args: &[&[u8]],
        limits: limits::Limits<'_>,
        read_only: bool,
        dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, limits::Error> {
        self.run_program(
            Program::Registered(function.0, function.1),
            keys,
            args,
            limits,
            read_only,
            dispatch,
        )
    }
    pub(super) fn run_prepared(
        &mut self,
        request: &super::request::Prepared<'_>,
        limits: limits::Limits<'_>,
        dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, limits::Error> {
        let function = self
            .compiled
            .get(&self.lua, request)
            .map_err(limits::Error::Lua)?;
        self.run_program(
            Program::Compiled(function, request.sha.clone()),
            request.keys,
            request.args,
            limits,
            request.read_only,
            dispatch,
        )
    }
    pub(super) fn run(
        &mut self,
        source: &[u8],
        keys: &[&[u8]],
        args: &[&[u8]],
        limits: limits::Limits<'_>,
        read_only: bool,
        dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, limits::Error> {
        self.run_program(
            Program::Source(source),
            keys,
            args,
            limits,
            read_only,
            dispatch,
        )
    }
    fn run_program(
        &mut self,
        program: Program<'_>,
        keys: &[&[u8]],
        args: &[&[u8]],
        limits: limits::Limits<'_>,
        read_only: bool,
        mut dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, limits::Error> {
        let control = limits.control;
        let policy = limits.policy;
        let native_kill = limits.service.is_some();
        let registered = matches!(&program, Program::Registered(..));
        let invocation = match control {
            Some(control) => Some(
                (if registered {
                    control.begin_function()
                } else {
                    control.begin()
                })
                .ok_or(limits::Error::Nested)?,
            ),
            None => None,
        };
        self.resp.set(Resp::Two);
        let sha = match &program {
            Program::Source(source) => super::digest(source),
            Program::Compiled(_, sha) | Program::Registered(_, sha) => sha.clone(),
        };
        let (outcome, location) = limits::run_recorded(&self.lua, limits, || {
            if !registered {
                sandbox::set_arguments(&self.lua, keys, args)?;
            }
            self.lua.scope(|scope| {
                let permission = scope.create_function(|_, args: Vec<mlua::LuaString>| {
                    let owned: Vec<_> = args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
                    let refs: Vec<_> = owned.iter().map(Vec::as_slice).collect();
                    Ok(policy.is_none_or(|policy| policy.allows(&refs)))
                })?;
                self.lua
                    .set_named_registry_value(super::acl_check::POLICY, permission)?;
                let callback = scope.create_function_mut(|lua, values: Variadic<Value>| {
                    let owned = match arguments(values) {
                        Ok(args) => args,
                        Err(error) => {
                            return reply::to_lua(lua, &Reply::Error(error), self.resp.get())
                        }
                    };
                    let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
                    let write = match crate::cluster::validate_script_command(&args, false) {
                        Ok(write) => write,
                        Err(error) => return reply::to_lua(lua, &error, self.resp.get()),
                    };
                    if let Some(error) = policy.and_then(|policy| policy.script_error(&args)) {
                        return reply::to_lua(lua, &error, self.resp.get());
                    }
                    if read_only {
                        if let Err(error) = crate::cluster::validate_script_command(&args, true) {
                            return reply::to_lua(lua, &error, self.resp.get());
                        }
                    }
                    if control.is_some_and(|control| {
                        !(if native_kill {
                            control.before_native_command(write)
                        } else {
                            control.before_command(write)
                        })
                    }) {
                        return reply::to_lua(
                            lua,
                            &Reply::Error("ERR Script killed by user with SCRIPT KILL..."),
                            self.resp.get(),
                        );
                    }
                    let response = if let Some(error) =
                        policy.and_then(|policy| policy.command_error(&args))
                    {
                        if let Some(policy) = policy {
                            policy.command_completed();
                        }
                        error
                    } else {
                        dispatch(&args)
                    };
                    reply::command::to_lua_command(lua, &args, &response, self.resp.get())
                })?;
                self.lua.set_named_registry_value(DISPATCH, callback)?;
                let function = match program {
                    Program::Source(source) => self
                        .lua
                        .load(source)
                        .set_name("@user_script")
                        .into_function(),
                    Program::Compiled(function, _) | Program::Registered(function, _) => {
                        Ok(function)
                    }
                };
                let result = function.and_then(|function| {
                    let (success, value): (bool, Value) = if registered {
                        self.runner.call((
                            function,
                            sandbox::argument_table(&self.lua, keys)?,
                            sandbox::argument_table(&self.lua, args)?,
                        ))?
                    } else {
                        self.runner.call(function)?
                    };
                    if success {
                        reply::from_lua(value, self.resp.get()).map(Ok)
                    } else {
                        super::errors::format(&self.lua, value, &sha).map(Err)
                    }
                });
                self.lua.unset_named_registry_value(DISPATCH)?;
                self.lua
                    .unset_named_registry_value(super::acl_check::POLICY)?;
                result
            })
        });
        let killed = invocation.is_some_and(|invocation| invocation.finish());
        // A callback can accept KILL and then encounter a server I/O failure.
        // Preserve that failure for the caller rather than masking it as a kill.
        if killed && !native_kill && !matches!(&outcome, Err(limits::Error::Service(_))) {
            if let Some(location) = location {
                return Err(limits::Error::Script(super::errors::killed(&sha, location)));
            }
            return Err(limits::Error::Interrupted(limits::Reason::Killed));
        }
        match outcome {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(reply)) => Err(limits::Error::Script(reply)),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use std::sync::atomic::AtomicBool;
    #[test]
    fn runtime_matches_native_redis_8211_in_both_protocols() {
        compare_fixtures(include_str!("runtime-fixtures.json"), 102);
    }
    #[test]
    fn reply_and_hash_helpers_match_native_redis_8211() {
        compare_fixtures(include_str!("helper-fixtures.json"), 442);
    }
    #[test]
    fn acl_probes_match_the_native_default_user_catalog() {
        compare_fixtures(include_str!("acl-fixtures.json"), 1858);
        let mut runtime = Runtime::new().unwrap();
        for read_only in [false, true] {
            assert_eq!(
                runtime
                    .run(
                        b"return redis.acl_check_cmd('SET','key','value')",
                        &[],
                        &[],
                        limits::Limits {
                            instructions: Some(10000),
                            deadline: None,
                            cancel: &AtomicBool::new(false),
                            policy: None,
                            control: None,
                            service: None
                        },
                        read_only,
                        |_| panic!("permission probe must not dispatch a command")
                    )
                    .unwrap(),
                Reply::Integer(1)
            );
        }
    }
    fn compare_fixtures(source: &str, count: usize) {
        let fixtures: serde_json::Value = serde_json::from_str(source).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), count);
        let mut runtime = Runtime::new().unwrap();
        for case in cases {
            let mut engine = Engine::new(1024 * 1024);
            let response = run(&mut runtime, case["script"].as_str().unwrap(), |args| {
                engine.execute(args, 1000, |_| true)
            })
            .unwrap();
            let mut wire = Vec::new();
            if case["client_resp"] == 3 {
                crate::protocol::resp3::encode(&[b"EVAL"], &response, &mut wire);
            } else {
                response.encode(&mut wire);
            }
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn restricted_lua_policies_match_native_and_do_not_leak_between_invocations() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("acl-policy-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 288);
        let mut runtime = Runtime::new().unwrap();
        let mut functions = Runtime::for_functions(sandbox::new().unwrap()).unwrap();
        for case in cases {
            let rules: Vec<_> = case["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| bytes(v.as_str().unwrap()))
                .collect();
            let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
            let policy = crate::acl::Policy::from_rules(b"probe", &refs);
            let mut engine = Engine::new(1024 * 1024);
            for key in [b"abc", b"bcd"] {
                engine.execute(&[b"SET", key, b"value"], 1000, |_| true);
            }
            let source = case["script"].as_str().unwrap();
            let limits = limits::Limits {
                instructions: Some(100000),
                deadline: None,
                cancel: &AtomicBool::new(false),
                policy: Some(&policy),
                control: None,
                service: None,
            };
            let mut dispatched = 0;
            let mut dispatch = |args: &[&[u8]]| {
                assert!(policy.allows(args), "unauthorized command reached engine");
                dispatched += 1;
                engine.execute(args, 1000, |_| true)
            };
            let readonly = case["readonly"].as_bool().unwrap();
            let result = if case["function"].as_bool().unwrap() {
                let function = functions
                    .lua
                    .load(format!("return function(keys,args) {source} end"))
                    .eval::<Function>()
                    .unwrap();
                functions.run_function(
                    (function, b"probe".as_slice().into()),
                    &[],
                    &[],
                    limits,
                    readonly,
                    &mut dispatch,
                )
            } else {
                runtime.run(source.as_bytes(), &[], &[], limits, readonly, &mut dispatch)
            };
            let reply = match result {
                Ok(reply) | Err(limits::Error::Script(reply)) => reply,
                Err(error) => panic!("{error:?}"),
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
            if source.contains("acl_check_cmd") {
                assert_eq!(dispatched, 0);
            }
            // The same cached VM must return to its caller-supplied default policy.
            assert_eq!(
                run(
                    &mut runtime,
                    "return redis.acl_check_cmd('SET','any','v')",
                    |_| panic!("probe dispatched")
                )
                .unwrap(),
                Reply::Integer(1)
            );
        }
    }
    fn run(
        runtime: &mut Runtime,
        source: &str,
        dispatch: impl FnMut(&[&[u8]]) -> Reply,
    ) -> Result<Reply, limits::Error> {
        runtime.run(
            source.as_bytes(),
            &[b"key"],
            &[b"value\0\xff"],
            limits::Limits {
                instructions: Some(100000),
                deadline: None,
                cancel: &AtomicBool::new(false),
                policy: None,
                control: None,
                service: None,
            },
            false,
            dispatch,
        )
    }
    #[test]
    fn rejected_script_commands_never_reach_the_host_and_policy_resets() {
        let mut runtime = Runtime::new().unwrap();
        for (script, read_only, expected) in [
            (
                "return redis.pcall('SET','key','value')",
                true,
                "ERR Write commands are not allowed from read-only scripts.",
            ),
            (
                "return redis.pcall('SCRIPT','LOAD','return 1')",
                false,
                "ERR This Redis command is not allowed from script",
            ),
            (
                "return redis.pcall('CLIENT','ID')",
                true,
                "ERR This Redis command is not allowed from script",
            ),
            (
                "return redis.pcall('SCRIPT','LOAD')",
                false,
                "ERR Wrong number of args calling Redis command from script",
            ),
        ] {
            let response = runtime
                .run(
                    script.as_bytes(),
                    &[],
                    &[],
                    limits::Limits {
                        instructions: Some(10000),
                        deadline: None,
                        cancel: &AtomicBool::new(false),
                        policy: None,
                        control: None,
                        service: None,
                    },
                    read_only,
                    |_| panic!("forbidden command reached host"),
                )
                .unwrap();
            assert_eq!(response, Reply::BinaryError(expected.as_bytes().to_vec()));
        }
        assert_eq!(
            run(
                &mut runtime,
                "return redis.call('SET','key','value')",
                |_| Reply::Simple("OK")
            )
            .unwrap(),
            Reply::BinarySimple(b"OK".to_vec())
        );
    }

    #[test]
    fn scripts_read_their_writes_and_persistence_admission_is_atomic() {
        let mut runtime = Runtime::new().unwrap();
        let mut engine = Engine::new(1024 * 1024);
        let source = "redis.call('SET',KEYS[1],ARGV[1]);redis.call('APPEND',KEYS[1],'!');return redis.call('GET',KEYS[1])";
        let mut submissions = 0;
        let replies = engine
            .transact(
                |engine, admit| {
                    vec![run(&mut runtime, source, |args| {
                        engine.execute(args, 1000, &mut *admit)
                    })
                    .unwrap()]
                },
                |mutations| {
                    submissions += 1;
                    assert_eq!(mutations.len(), 1);
                    true
                },
            )
            .unwrap();
        assert_eq!(submissions, 1);
        assert_eq!(replies, vec![Reply::Bulk(Some(b"value\0\xff!".to_vec()))]);
        assert!(engine
            .transact(
                |engine, admit| {
                    vec![run(
                        &mut runtime,
                        "redis.call('SET','key','rejected');return 1",
                        |args| engine.execute(args, 1000, &mut *admit),
                    )
                    .unwrap()]
                },
                |_| false
            )
            .is_err());
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            replies[0]
        );
        // Redis script errors preserve successful preceding writes. The caller
        // still admits their coalesced persistence record before returning error.
        engine
            .transact(
                |engine, admit| {
                    assert!(matches!(
                        run(
                            &mut runtime,
                            "redis.call('SET','key','before-error');error('stop')",
                            |args| engine.execute(args, 1000, &mut *admit)
                        ),
                        Err(limits::Error::Script(_))
                    ));
                    vec![]
                },
                |_| true,
            )
            .unwrap();
        assert_eq!(
            engine.execute(&[b"GET", b"key"], 1000, |_| true),
            Reply::Bulk(Some(b"before-error".to_vec()))
        );
    }
    #[test]
    fn command_errors_invalid_arguments_and_callback_lifetimes_are_contained() {
        let mut runtime = Runtime::new().unwrap();
        assert_eq!(
            run(&mut runtime, "return redis.pcall('GET','key')", |_| {
                Reply::Error("WRONGTYPE test")
            })
            .unwrap(),
            Reply::BinaryError(b"WRONGTYPE test".to_vec())
        );
        assert!(run(&mut runtime, "redis.call('GET','key');return 1", |_| {
            Reply::Error("WRONGTYPE test")
        })
        .is_err());
        assert_eq!(
            run(
                &mut runtime,
                "local ok,e=pcall(redis.call,'GET','key');return e",
                |_| Reply::Error("WRONGTYPE test")
            )
            .unwrap(),
            Reply::Bulk(Some(b"WRONGTYPE test".to_vec()))
        );
        for source in [
            "return redis.pcall()",
            "return redis.pcall('SET','key',{})",
            "return redis.pcall('SET','key',true)",
        ] {
            assert!(matches!(
                run(&mut runtime, source, |_| panic!(
                    "invalid arguments reached dispatcher"
                ))
                .unwrap(),
                Reply::BinaryError(_)
            ));
        }
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = run(&mut runtime, "return redis.call('GET','key')", |_| {
                panic!("host callback unwind")
            });
        }));
        assert!(unwind.is_err());
        assert_eq!(
            run(&mut runtime, "return redis.call('GET','key')", |_| {
                Reply::Integer(42)
            })
            .unwrap(),
            Reply::Integer(42)
        );
    }
    #[test]
    fn script_protocol_changes_command_shapes_and_resets_for_each_call() {
        let mut runtime = Runtime::new().unwrap();
        assert_eq!(
            run(
                &mut runtime,
                "redis.setresp(3);return redis.call('GET','key')==nil",
                |_| Reply::Bulk(None)
            )
            .unwrap(),
            Reply::Boolean(true)
        );
        assert_eq!(
            run(
                &mut runtime,
                "return redis.call('GET','key')==false",
                |_| Reply::Bulk(None)
            )
            .unwrap(),
            Reply::Integer(1)
        );
        assert!(run(&mut runtime, "redis.setresp(4)", |_| panic!("no command")).is_err());
        let values = || {
            Reply::Array(vec![
                Reply::Bulk(Some(b"field".to_vec())),
                Reply::Bulk(Some(b"value".to_vec())),
            ])
        };
        assert_eq!(
            run(
                &mut runtime,
                "redis.setresp(3);return redis.call('HGETALL','key').map.field",
                |_| values()
            )
            .unwrap(),
            Reply::Bulk(Some(b"value".to_vec()))
        );
    }
    #[test]
    fn lua_command_numbers_use_redis_decimal_conversion() {
        let mut runtime = Runtime::new().unwrap();
        let expected = [
            "0",
            "0",
            "1",
            "-1",
            "1.25",
            "1000000000",
            "1e+20",
            "1e-10",
            "inf",
            "-inf",
            "nan",
        ];
        let mut seen = 0;
        run(&mut runtime,"for _,n in ipairs({0,-0,1,-1,1.25,1e9,1e20,1e-10,math.huge,-math.huge,0/0}) do redis.call('ECHO',n) end", |args| {
            assert_eq!(args[1], expected[seen].as_bytes()); seen+=1; Reply::Bulk(Some(args[1].to_vec()))
        }).unwrap();
        assert_eq!(seen, expected.len());
    }
}

#[cfg(test)]
mod acl_sort_tests;
