//! CLIENT PAUSE timing, request dispatch and admission classification.
use crate::protocol::Reply;

pub(super) fn is_control(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
        && args.get(1).is_some_and(|name| {
            name.eq_ignore_ascii_case(b"PAUSE") || name.eq_ignore_ascii_case(b"UNPAUSE")
        })
}

pub(super) fn may_replicate(
    engine: &crate::engine::Engine,
    session: &crate::engine::scripting::Session,
    args: &[&[u8]],
) -> bool {
    engine
        .script_may_write(args)
        .or_else(|| session.function_may_write(args))
        .unwrap_or_else(|| crate::cluster::may_replicate(args))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Write,
    All,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Request {
    pub mode: Mode,
    pub until_ms: i64,
}
impl Request {
    pub(super) fn parse(options: &[&[u8]], now_ms: i64) -> Result<Self, Reply> {
        let (timeout, mode) = match options {
            [timeout] => (*timeout, Mode::All),
            [timeout, mode] => {
                let mode = mode.split(|byte| *byte == 0).next().unwrap();
                let mode = if mode.eq_ignore_ascii_case(b"WRITE") {
                    Mode::Write
                } else if mode.eq_ignore_ascii_case(b"ALL") {
                    Mode::All
                } else {
                    return Err(Reply::Error("ERR CLIENT PAUSE mode must be WRITE or ALL"));
                };
                (*timeout, mode)
            }
            _ => return Err(Reply::Error("ERR syntax error")),
        };
        let timeout = crate::collections::integer(timeout)
            .map_err(|_| Reply::Error("ERR timeout is not an integer or out of range"))?;
        if timeout < 0 {
            return Err(Reply::Error("ERR timeout is negative"));
        }
        let until_ms = if timeout == 0 {
            0
        } else {
            now_ms
                .checked_add(timeout)
                .ok_or(Reply::Error("ERR timeout is out of range"))?
        };
        Ok(Self { mode, until_ms })
    }
}

#[derive(Clone, Default)]
pub(super) struct Pause {
    current: Option<Request>,
}
impl Pause {
    pub(super) fn execute(&mut self, args: &[&[u8]], now: i64) -> Option<Reply> {
        if !is_control(args) {
            return None;
        }
        if let Err(error) = crate::cluster::validate_command(args) {
            return Some(error);
        }
        if args[1].eq_ignore_ascii_case(b"UNPAUSE") {
            self.unpause();
        } else {
            if args.len() > 4 {
                let sub = String::from_utf8_lossy(args[1]).replace(['\r', '\n'], " ");
                return Some(Reply::OwnedError(format!("ERR unknown subcommand or wrong number of arguments for '{sub}'. Try CLIENT HELP.")));
            }
            match Request::parse(&args[2..], now) {
                Ok(request) => self.apply(request, now),
                Err(error) => return Some(error),
            }
        }
        Some(Reply::Simple("OK"))
    }
    pub(super) fn blocks(&mut self, now_ms: i64, may_replicate: bool) -> bool {
        self.current(now_ms)
            .is_some_and(|pause| pause.mode == Mode::All || may_replicate)
    }
    pub(super) fn current(&mut self, now_ms: i64) -> Option<Request> {
        if self.current.is_some_and(|pause| pause.until_ms <= now_ms) {
            self.current = None;
        }
        self.current
    }
    pub(super) fn apply(&mut self, request: Request, now_ms: i64) {
        let previous = self.current(now_ms);
        let until_ms = previous.map_or(request.until_ms, |old| old.until_ms.max(request.until_ms));
        let mode = if previous.is_some_and(|old| old.mode == Mode::All) {
            Mode::All
        } else {
            request.mode
        };
        self.current = (until_ms > now_ms).then_some(Request { mode, until_ms });
    }
    pub(super) fn unpause(&mut self) {
        self.current = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_write_pause_classification_uses_dynamic_script_and_function_flags() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("client-pause-fixtures.json")).unwrap();
        let decode = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut engine = crate::engine::Engine::new(1024 * 1024);
        let mut session = crate::engine::scripting::Session::default();
        for source in fixtures["scripts"].as_array().unwrap() {
            assert!(matches!(
                engine.execute(&[b"SCRIPT", b"LOAD", &decode(source)], 0, |_| true),
                Reply::Bulk(Some(_))
            ));
        }
        let library = decode(&fixtures["library"]);
        assert!(matches!(
            session.manage_functions(&[b"FUNCTION", b"LOAD", &library]),
            Reply::Bulk(Some(_))
        ));
        for case in fixtures["classifications"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            let borrowed: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let may_write = may_replicate(&engine, &session, &borrowed);
            let expected = case["blocked"].as_bool().unwrap();
            assert_eq!(may_write, expected, "command {args:?}");
            let mut pause = Pause::default();
            assert!(!pause.blocks(1000, may_write));
            pause.apply(
                Request {
                    mode: Mode::Write,
                    until_ms: 2000,
                },
                1000,
            );
            assert_eq!(pause.blocks(1000, may_write), expected);
            pause.apply(
                Request {
                    mode: Mode::All,
                    until_ms: 2000,
                },
                1000,
            );
            assert!(pause.blocks(1000, may_write));
            assert!(!pause.blocks(2000, may_write));
        }
    }
    #[test]
    fn native_timeout_and_mode_errors() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("client-pause-fixtures.json")).unwrap();
        let decode = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        for case in fixtures["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            let borrowed: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let reply = match Request::parse(&borrowed, case["now_ms"].as_i64().unwrap()) {
                Ok(_) => Reply::Simple("OK"),
                Err(error) => error,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, decode(&case["reply"]), "options {args:?}");
        }
    }
    #[test]
    fn overlapping_pauses_keep_longest_deadline_and_strongest_mode() {
        let mut pause = Pause::default();
        pause.apply(
            Request {
                mode: Mode::Write,
                until_ms: 2000,
            },
            1000,
        );
        pause.apply(
            Request {
                mode: Mode::All,
                until_ms: 1500,
            },
            1000,
        );
        assert_eq!(
            pause.current(1999),
            Some(Request {
                mode: Mode::All,
                until_ms: 2000
            })
        );
        pause.apply(
            Request {
                mode: Mode::Write,
                until_ms: 3000,
            },
            1999,
        );
        assert_eq!(
            pause.current(2999),
            Some(Request {
                mode: Mode::All,
                until_ms: 3000
            })
        );
        assert_eq!(pause.current(3000), None);
        pause.apply(
            Request {
                mode: Mode::Write,
                until_ms: 4000,
            },
            3000,
        );
        assert_eq!(pause.current(3000).unwrap().mode, Mode::Write);
        pause.unpause();
        assert_eq!(pause.current(3000), None);
    }
    #[test]
    fn zero_timeout_is_not_infinite_and_does_not_shorten_existing_pause() {
        let mut pause = Pause::default();
        let zero = Request::parse(&[b"0"], 1000).unwrap();
        pause.apply(zero, 1000);
        assert_eq!(pause.current(1000), None);
        pause.apply(Request::parse(&[b"1000", b"WRITE"], 1000).unwrap(), 1000);
        pause.apply(zero, 1000);
        assert_eq!(
            pause.current(1000),
            Some(Request {
                mode: Mode::All,
                until_ms: 2000
            })
        );
    }
    #[test]
    fn timeout_mode_precedence_and_exact_overflow_boundary() {
        assert_eq!(
            Request::parse(&[b"bad", b"invalid"], 1000),
            Err(Reply::Error("ERR CLIENT PAUSE mode must be WRITE or ALL"))
        );
        assert_eq!(
            Request::parse(&[b"1", b"wRiTe\0tail"], i64::MAX - 1),
            Ok(Request {
                mode: Mode::Write,
                until_ms: i64::MAX
            })
        );
        assert_eq!(
            Request::parse(&[b"2"], i64::MAX - 1),
            Err(Reply::Error("ERR timeout is out of range"))
        );
    }
}
