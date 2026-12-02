//! Busy-script admission, separate from execution so no data command can sneak
//! through a transaction queue while the Lua owner has borrowed the engine.
use super::client_state::State;
use crate::protocol::Reply;

pub(super) struct Controls<'a> {
    pub engine: &'a mut super::Engine,
    pub cluster: Option<&'a crate::cluster::Cluster>,
    pub control: &'a crate::engine::scripting::Control,
    pub now: i64,
}
impl Controls<'_> {
    /// Only called after admission has accepted a supported control command.
    pub(super) fn execute(&mut self, args: &[&[u8]], state: &mut State, asking: bool) -> Reply {
        if let Some(prepared) = super::transaction::prepare(
            state,
            args,
            self.engine,
            self.cluster,
            asking,
            self.now,
            true,
        ) {
            return match prepared {
                super::transaction::Preparation::Reply(reply) => reply,
                super::transaction::Preparation::Execute => {
                    unreachable!("EXEC must be rejected at busy admission")
                }
            };
        }
        let reply = if args[0].eq_ignore_ascii_case(b"AUTH") {
            state.auth(args, self.cluster.is_some())
        } else if args[0].eq_ignore_ascii_case(b"HELLO") {
            state.hello(args, self.cluster.is_some())
        } else if args[0].eq_ignore_ascii_case(b"RESET") {
            state.reset()
        } else if args[0].eq_ignore_ascii_case(b"QUIT") {
            Reply::Simple("OK")
        } else if args[0].eq_ignore_ascii_case(b"SCRIPT") && args[1].eq_ignore_ascii_case(b"KILL") {
            self.control.kill()
        } else if args[0].eq_ignore_ascii_case(b"FUNCTION") && args[1].eq_ignore_ascii_case(b"KILL")
        {
            self.control.kill_function()
        } else if args[0].eq_ignore_ascii_case(b"FUNCTION")
            && args[1].eq_ignore_ascii_case(b"STATS")
        {
            self.control.function_stats()
        } else {
            unreachable!("busy admission allowed an unsupported control")
        };
        state.command_counter.completed();
        reply
    }
}

/// Process a bounded batch without dataset access. The caller supplies handlers
/// for permitted controls. Partial frames and previously encoded replies remain
/// intact across HELLO/RESET and polling rounds.
#[cfg(test)]
pub(super) fn process(
    input: &mut Vec<u8>,
    output: &mut Vec<u8>,
    state: &mut State,
    closing: &mut bool,
    allowed: impl FnMut(&[&[u8]], &mut State) -> Reply,
) -> std::io::Result<bool> {
    process_with_completion(input, output, state, closing, allowed, |_| {})
}
#[cfg(test)]
pub(super) fn process_with_completion(
    input: &mut Vec<u8>,
    output: &mut Vec<u8>,
    state: &mut State,
    closing: &mut bool,
    allowed: impl FnMut(&[&[u8]], &mut State) -> Reply,
    completed: impl FnMut(&State),
) -> std::io::Result<bool> {
    process_with_busy_message(input, output, state, closing, BUSY, allowed, completed)
}
pub(super) fn process_with_busy_message(
    input: &mut Vec<u8>,
    output: &mut Vec<u8>,
    state: &mut State,
    closing: &mut bool,
    busy_message: &'static str,
    mut allowed: impl FnMut(&[&[u8]], &mut State) -> Reply,
    mut completed: impl FnMut(&State),
) -> std::io::Result<bool> {
    let mut consumed = 0;
    let mut more = false;
    for index in 0..64 {
        if *closing {
            break;
        }
        state.transport.buffers(
            input.len(),
            input.capacity(),
            output.len(),
            output.capacity(),
            state.transport.output_written,
        );
        let mut storage = Vec::new();
        match crate::protocol::parse_command(&input[consumed..], &mut storage) {
            Ok(Some((args, length))) => {
                state.transport.arguments(&args, input[consumed] != b'*');
                consumed += length;
                if !args.is_empty() {
                    let response = match admission_with_message(&args, state, busy_message) {
                        Some(error) => error,
                        None => {
                            let reply = allowed(&args, state);
                            if args[0].eq_ignore_ascii_case(b"QUIT") {
                                *closing = true;
                            }
                            reply
                        }
                    };
                    completed(state);
                    state.encode(&args, &response, output);
                    if output.len() > super::MAX_OUTPUT {
                        return Err(std::io::Error::other("slow client output limit"));
                    }
                }
                state.transport.finish_command();
                more = index == 63 && consumed < input.len();
            }
            Ok(None) => break,
            Err(error) => {
                state.encode(
                    &[],
                    &Reply::OwnedError(format!("ERR Protocol error: {error}")),
                    output,
                );
                *closing = true;
                break;
            }
        };
    }
    input.drain(..consumed);
    Ok(more && !*closing)
}

#[cfg(test)]
const BUSY: &str =
    "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";

/// None means an allowed control command may reach its ordinary handler.
/// In particular, this does not bypass transaction queueing for SCRIPT KILL,
/// HELLO or UNWATCH. The caller must preserve normal connection semantics.
#[cfg(test)]
pub(super) fn admission(args: &[&[u8]], state: &mut State) -> Option<Reply> {
    admission_with_message(args, state, BUSY)
}
fn admission_with_message(
    args: &[&[u8]],
    state: &mut State,
    busy_message: &'static str,
) -> Option<Reply> {
    let checked = crate::cluster::busy_allowed(args);
    let error = if checked.is_ok() {
        if let Some(error) = state.authorize(args) {
            error
        } else {
            match checked {
                Ok(true) => return None,
                Ok(false) => Reply::Error(busy_message),
                Err(_) => unreachable!(),
            }
        }
    } else {
        match checked {
            Ok(true) => return None,
            Ok(false) => Reply::Error(busy_message),
            Err(error) => error,
        }
    };
    if let Some(transaction) = &mut state.transaction {
        transaction.reject();
    }
    if args
        .first()
        .is_some_and(|arg| arg.eq_ignore_ascii_case(b"EXEC"))
    {
        state.transaction = None;
        state.clear_watches();
        let message = match error {
            Reply::Error(message) => message.to_string(),
            Reply::OwnedError(message) => message,
            Reply::BinaryError(message) => String::from_utf8_lossy(&message).into_owned(),
            _ => unreachable!("admission errors are text"),
        };
        let message = message.strip_prefix("ERR ").unwrap_or(&message);
        return Some(Reply::OwnedError(format!(
            "EXECABORT Transaction discarded because of: {message}"
        )));
    }
    Some(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::scripting::{session::BusyService, Control, Session};
    use crate::engine::Engine;
    use std::time::Duration;
    #[test]
    fn busy_controls_apply_current_acl_before_busy_admission() {
        let acl = crate::acl::Connection::testing();
        acl.set_user(b"reader", &[b"on", b"nopass", b"+get", b"~*"]);
        let mut state = State::new();
        state.acl = Some(acl.clone());
        assert_eq!(
            state.auth(&[b"AUTH", b"reader", b""], false),
            Reply::Simple("OK")
        );
        assert!(
            matches!(admission(&[b"SCRIPT",b"KILL"],&mut state),Some(Reply::BinaryError(message)) if message.starts_with(b"NOPERM"))
        );
        assert_eq!(
            admission(&[b"GET", b"key"], &mut state),
            Some(Reply::Error(BUSY))
        );
        assert!(admission(&[b"AUTH", b"default", b""], &mut state).is_none());
        acl.set_user(b"reader", &[b"+script|kill"]);
        assert!(admission(&[b"SCRIPT", b"KILL"], &mut state).is_none());
    }
    #[test]
    fn busy_function_replies_and_transaction_abort_use_active_invocation_kind() {
        for function in [false, true] {
            let mut session = Session::default();
            let mut engine = Engine::new(1024 * 1024);
            let mut state = State::new();
            let source = b"#!lua name=busy\nredis.register_function('spin',function() while true do end end)";
            session.manage_functions(&[b"FUNCTION", b"LOAD", source]);
            let mut input = b"PING\r\nMULTI\r\nPING\r\nEXEC\r\n".to_vec();
            let mut output = Vec::new();
            let mut closing = false;
            let mut callback = |engine: &mut Engine, control: &Control, now| {
                let mut controls = Controls {
                    engine,
                    cluster: None,
                    control,
                    now,
                };
                process_with_busy_message(
                    &mut input,
                    &mut output,
                    &mut state,
                    &mut closing,
                    control.busy_message(),
                    |args, state| controls.execute(args, state, false),
                    |_| {},
                )
                .unwrap();
                let expected = if function {
                    "FUNCTION KILL"
                } else {
                    "SCRIPT KILL"
                };
                let message = format!("BUSY Redis is busy running a script. You can only call {expected} or SHUTDOWN NOSAVE.");
                assert_eq!(output, format!("-{message}\r\n+OK\r\n-{message}\r\n-EXECABORT Transaction discarded because of: {message}\r\n").as_bytes());
                assert!(state.transaction.is_none());
                // Exercise the control handler independently of command catalog
                // advertisement, which is still pending for FUNCTION KILL.
                let name = if function {
                    b"FUNCTION".as_slice()
                } else {
                    b"SCRIPT"
                };
                assert_eq!(
                    controls.execute(&[name, b"KILL"], &mut state, false),
                    Reply::Simple("OK")
                );
                Ok(())
            };
            let args: &[&[u8]] = if function {
                &[b"FCALL", b"spin", b"0"]
            } else {
                &[b"EVAL", b"while true do end", b"0"]
            };
            let result = session.execute_serviced(
                &mut engine,
                args,
                None,
                1000,
                |_| true,
                Some(BusyService {
                    busy_after: Duration::ZERO,
                    interval: Duration::ZERO,
                    callback: &mut callback,
                }),
            );
            let mut wire = Vec::new();
            result.encode(&mut wire);
            assert!(wire.starts_with(b"-ERR Script killed by user with SCRIPT KILL..."));
        }
    }
    #[test]
    fn busy_watch_expiry_uses_observer_time_without_changing_script_time() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("busy-watch-fixtures.json")).unwrap();
        assert_eq!(fixtures["expiry_cases"].as_array().unwrap().len(), 4);
        let wire = |reply: Reply| {
            let mut bytes = Vec::new();
            reply.encode(&mut bytes);
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        for case in fixtures["expiry_cases"].as_array().unwrap() {
            let mut engine = Engine::new(1024 * 1024);
            let mut observer = State::new();
            let mut session = Session::default();
            let field = case["field"].as_bool().unwrap();
            let setup = if field {
                "redis.call('HSET','watched','f','before');redis.call('HPEXPIRE','watched',100,'FIELDS',1,'f');"
            } else {
                "redis.call('SET','watched','before','PX',100);"
            };
            let update = if case["write_after"].as_bool().unwrap() {
                if field {
                    "redis.call('HSET','watched','f','after');"
                } else {
                    "redis.call('SET','watched','after');"
                }
            } else {
                ""
            };
            let read = if field {
                "redis.call('HGET','watched','f')"
            } else {
                "redis.call('GET','watched')"
            };
            let body = format!("{setup}local n=0;for i=1,10000 do n=n+i end;{update}return {read}");
            let mut watched = false;
            let mut callback = |engine: &mut Engine, control: &Control, _| {
                if !watched {
                    let mut controls = Controls {
                        engine,
                        cluster: None,
                        control,
                        now: 1150,
                    };
                    assert_eq!(
                        controls.execute(&[b"WATCH", b"watched"], &mut observer, false),
                        Reply::Simple("OK")
                    );
                    watched = true;
                }
                Ok(())
            };
            let reply = session.execute_serviced(
                &mut engine,
                &[b"EVAL", body.as_bytes(), b"0"],
                None,
                1000,
                |_| true,
                Some(BusyService {
                    busy_after: Duration::ZERO,
                    interval: Duration::ZERO,
                    callback: &mut callback,
                }),
            );
            assert!(watched);
            assert_eq!(wire(reply), case["script_wire"].as_str().unwrap(), "{case}");
            engine.execute(
                if field {
                    &[b"HGET", b"watched", b"f"]
                } else {
                    &[b"GET", b"watched"]
                },
                2000,
                |_| true,
            );
            let (mut sink, _receiver) = super::super::channel_mode(0, false);
            let sessions = Default::default();
            for args in [
                &[b"MULTI".as_slice()][..],
                &[b"SET".as_slice(), b"observer", b"value"][..],
            ] {
                super::super::transaction::handle(
                    &mut observer,
                    args,
                    &mut engine,
                    &mut sink,
                    &None,
                    false,
                    &sessions,
                )
                .unwrap();
            }
            let result = super::super::transaction::handle(
                &mut observer,
                &[b"EXEC"],
                &mut engine,
                &mut sink,
                &None,
                false,
                &sessions,
            )
            .unwrap();
            let encoded = match result {
                super::super::transaction::Outcome::Encoded(bytes) => bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
                super::super::transaction::Outcome::Reply(reply) => wire(reply),
                _ => panic!("unexpected deferral"),
            };
            assert_eq!(encoded, case["exec_wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn busy_watch_observes_the_active_script_checkpoint_like_native_redis() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("busy-watch-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        assert_eq!(fixtures["cases"].as_array().unwrap().len(), 2);
        for case in fixtures["cases"].as_array().unwrap() {
            let mut engine = Engine::new(1024 * 1024);
            let mut session = Session::default();
            let mut observer = State::new();
            let mut input = b"WATCH watched\r\n".to_vec();
            let mut output = Vec::new();
            let mut closing = false;
            let mut callback = |engine: &mut Engine, control: &Control, now: i64| {
                let mut controls = Controls {
                    engine,
                    cluster: None,
                    control,
                    now,
                };
                process(
                    &mut input,
                    &mut output,
                    &mut observer,
                    &mut closing,
                    |args, state| controls.execute(args, state, false),
                )?;
                Ok(())
            };
            let mut body =
                "redis.call('SET','watched','before');local n=0;for i=1,10000 do n=n+i end;"
                    .to_string();
            if case["write_after"].as_bool().unwrap() {
                body.push_str("redis.call('SET','watched','after');");
            }
            body.push_str("return 42");
            assert_eq!(
                session.execute_serviced(
                    &mut engine,
                    &[b"EVAL", body.as_bytes(), b"0"],
                    None,
                    1000,
                    |_| true,
                    Some(BusyService {
                        busy_after: Duration::ZERO,
                        interval: Duration::ZERO,
                        callback: &mut callback
                    })
                ),
                Reply::Integer(42)
            );
            assert!(input.is_empty());
            assert_eq!(output, b"+OK\r\n");
            let (mut sink, _receiver) = super::super::channel_mode(0, false);
            let sessions = Default::default();
            for args in [
                &[b"MULTI".as_slice()][..],
                &[b"SET".as_slice(), b"observer", b"value"][..],
            ] {
                assert!(matches!(
                    super::super::transaction::handle(
                        &mut observer,
                        args,
                        &mut engine,
                        &mut sink,
                        &None,
                        false,
                        &sessions
                    ),
                    Some(super::super::transaction::Outcome::Reply(_))
                ));
            }
            let result = super::super::transaction::handle(
                &mut observer,
                &[b"EXEC"],
                &mut engine,
                &mut sink,
                &None,
                false,
                &sessions,
            )
            .unwrap();
            let wire = match result {
                super::super::transaction::Outcome::Encoded(wire) => wire,
                super::super::transaction::Outcome::Reply(reply) => {
                    let mut wire = Vec::new();
                    reply.encode(&mut wire);
                    wire
                }
                _ => panic!("unexpected deferral"),
            };
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["exec_wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn buffered_kill_uses_control_handle_without_reentering_session() {
        for queued in [false, true] {
            let mut engine = Engine::new(1024 * 1024);
            let session = std::cell::RefCell::new(Session::default());
            let mut observer = State::new();
            let mut input = if queued {
                b"MULTI\r\nSCRIPT KILL\r\nDISCARD\r\n".to_vec()
            } else {
                b"PING\r\nSCRIPT KILL\r\n".to_vec()
            };
            let mut output = Vec::new();
            let mut closing = false;
            let mut callback = |engine: &mut Engine, control: &Control, now: i64| {
                assert!(
                    session.try_borrow_mut().is_err(),
                    "owner session must stay borrowed while Lua runs"
                );
                let mut controls = Controls {
                    engine,
                    cluster: None,
                    control,
                    now,
                };
                process(
                    &mut input,
                    &mut output,
                    &mut observer,
                    &mut closing,
                    |args, state| controls.execute(args, state, false),
                )?;
                Ok(())
            };
            let reply = session.borrow_mut().execute_serviced(
                &mut engine,
                &[
                    b"EVAL",
                    b"local n=0;for i=1,10000 do n=n+i end;return 42",
                    b"0",
                ],
                None,
                1000,
                |_| panic!("read-only script submitted writes"),
                Some(BusyService {
                    busy_after: Duration::ZERO,
                    interval: Duration::ZERO,
                    callback: &mut callback,
                }),
            );
            assert!(input.is_empty());
            if queued {
                assert_eq!(reply, Reply::Integer(42));
                assert_eq!(output, b"+OK\r\n+QUEUED\r\n+OK\r\n");
            } else {
                assert!(matches!(reply, Reply::BinaryError(message)
                    if message.starts_with(b"ERR Script killed by user with SCRIPT KILL... script: ")
                    && message.ends_with(b", on @user_script:1.")));
                assert!(output.starts_with(b"-BUSY "));
                assert!(output.ends_with(b"+OK\r\n"));
            }
        }
    }
    #[test]
    fn completion_preserves_asking_on_partial_frames_and_consumes_it_before_next_command() {
        let asking = std::cell::Cell::new(true);
        let completed = std::cell::Cell::new(0);
        let mut state = State::new();
        let mut closing = false;
        let mut output = Vec::new();
        let mut input = b"PIN".to_vec();
        for suffix in [b"".as_slice(), b"G\r\nWATCH k\r\n"] {
            input.extend_from_slice(suffix);
            process_with_completion(
                &mut input,
                &mut output,
                &mut state,
                &mut closing,
                |args, _| {
                    assert_eq!(args[0], b"WATCH");
                    assert!(!asking.get(), "rejected PING must consume ASKING");
                    Reply::Simple("OK")
                },
                |_| {
                    completed.set(completed.get() + 1);
                    asking.set(false);
                },
            )
            .unwrap();
            if suffix.is_empty() {
                assert!(asking.get());
                assert_eq!(completed.get(), 0);
            }
        }
        assert_eq!(completed.get(), 2);
        assert!(input.is_empty());
        assert!(output.starts_with(b"-BUSY "));
        assert!(output.ends_with(b"+OK\r\n"));
    }
    #[test]
    fn buffered_busy_requests_preserve_partial_frames_and_protocol_changes() {
        let mut state = State::new();
        let mut closing = false;
        let mut output = b"+earlier\r\n".to_vec();
        let mut input =
            b"HELLO 3\r\nPING\r\nRESET\r\nGET k\r\n*2\r\n$3\r\nGET\r\n$3\r\nbi".to_vec();
        let mut calls = 0;
        let mut handler = |args: &[&[u8]], state: &mut State| {
            calls += 1;
            if args[0] == b"HELLO" {
                state.hello(args, false)
            } else if args[0] == b"RESET" {
                state.reset()
            } else {
                panic!("data command reached control handler")
            }
        };
        assert!(!process(
            &mut input,
            &mut output,
            &mut state,
            &mut closing,
            &mut handler
        )
        .unwrap());
        assert!(output.starts_with(b"+earlier\r\n%"));
        assert!(output.windows(8).any(|part| part == b"+RESET\r\n"));
        assert_eq!(state.protocol, 2);
        assert_eq!(input, b"*2\r\n$3\r\nGET\r\n$3\r\nbi");
        input.extend_from_slice(b"n\r\n");
        assert!(!process(
            &mut input,
            &mut output,
            &mut state,
            &mut closing,
            &mut handler
        )
        .unwrap());
        assert!(input.is_empty());
        assert_eq!(calls, 2);
        let text = String::from_utf8(output).unwrap();
        assert_eq!(text.matches("-BUSY ").count(), 3);
    }
    #[test]
    fn busy_batches_are_bounded_and_quit_leaves_following_requests_unexecuted() {
        let mut state = State::new();
        let mut closing = false;
        let mut input = b"PING\r\n".repeat(65);
        let mut output = Vec::new();
        assert!(process(
            &mut input,
            &mut output,
            &mut state,
            &mut closing,
            |_, _| panic!("PING allowed")
        )
        .unwrap());
        assert_eq!(input, b"PING\r\n");
        input.extend_from_slice(b"QUIT\r\nSET k v\r\n");
        assert!(!process(
            &mut input,
            &mut output,
            &mut state,
            &mut closing,
            |args, _| {
                assert_eq!(args[0], b"QUIT");
                Reply::Simple("OK")
            }
        )
        .unwrap());
        assert!(closing);
        assert_eq!(input, b"SET k v\r\n");
        assert!(output.ends_with(b"+OK\r\n"));
    }
    #[test]
    fn busy_admission_and_transaction_state_match_native_sequences() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("busy-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 10);
        for case in cases {
            let mut state = State::new();
            let mut engine = Engine::new(1024 * 1024);
            for (command, expected) in case["commands"]
                .as_array()
                .unwrap()
                .iter()
                .zip(case["replies"].as_array().unwrap())
            {
                let owned: Vec<_> = command
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| {
                        value
                            .as_str()
                            .map_or_else(|| value.to_string(), str::to_owned)
                            .into_bytes()
                    })
                    .collect();
                let args: Vec<_> = owned.iter().map(Vec::as_slice).collect();
                let reply = if let Some(error) = admission(&args, &mut state) {
                    error
                } else if args[0] == b"RESET" {
                    state.reset()
                } else if let Some(outcome) = super::super::transaction::prepare(
                    &mut state,
                    &args,
                    &mut engine,
                    None,
                    false,
                    1000,
                    true,
                ) {
                    match outcome {
                        super::super::transaction::Preparation::Reply(reply) => reply,
                        _ => panic!("data execution must never pass the busy gate"),
                    }
                } else if args[0] == b"HELLO" {
                    state.hello(&args, false)
                } else {
                    panic!("unexpected allowed control {command}");
                };
                let mut wire = Vec::new();
                state.encode(&args, &reply, &mut wire);
                let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
                assert_eq!(wire, expected.as_str().unwrap(), "{case}: {command}");
            }
        }
    }
}
