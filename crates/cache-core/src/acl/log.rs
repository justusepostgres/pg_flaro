//! Bounded owner-thread ACL audit records; never persist passwords or command arguments.
use crate::protocol::Reply;
use std::collections::VecDeque;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Reason {
    Auth,
    Command,
    Key,
}
impl Reason {
    fn name(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Command => "command",
            Self::Key => "key",
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Context {
    Toplevel,
    Multi,
    Lua,
    Module,
}
impl Context {
    fn name(self) -> &'static str {
        match self {
            Self::Toplevel => "toplevel",
            Self::Multi => "multi",
            Self::Lua => "lua",
            Self::Module => "module",
        }
    }
}
pub(super) struct Event<'a> {
    pub reason: Reason,
    pub context: Context,
    pub object: &'a [u8],
    pub username: &'a [u8],
    pub client_info: &'a [u8],
}
struct Entry {
    count: u64,
    reason: Reason,
    context: Context,
    object: Vec<u8>,
    username: Vec<u8>,
    client_info: Vec<u8>,
    id: i64,
    created: i64,
    updated: i64,
}
pub(super) type Shared = std::rc::Rc<std::cell::RefCell<Log>>;
pub(super) struct Log {
    entries: VecDeque<Entry>,
    limit: usize,
    next_id: i64,
}
impl Default for Log {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            limit: 128,
            next_id: 0,
        }
    }
}
impl Log {
    pub fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }
    pub fn record(&mut self, event: Event<'_>, now: i64) {
        if self.limit == 0 {
            self.entries.clear();
            return;
        }
        let found = self.entries.iter().take(10).position(|entry| {
            entry.reason == event.reason
                && entry.context == event.context
                && entry.object == event.object
                && entry.username == event.username
                && entry.updated.abs_diff(now) <= 60_000
        });
        if let Some(index) = found {
            let mut entry = self.entries.remove(index).unwrap();
            entry.count = entry.count.wrapping_add(1);
            entry.updated = now;
            entry.client_info = event.client_info.to_vec();
            self.entries.push_front(entry);
        } else {
            self.entries.push_front(Entry {
                count: 1,
                reason: event.reason,
                context: event.context,
                object: event.object.to_vec(),
                username: event.username.to_vec(),
                client_info: event.client_info.to_vec(),
                id: self.next_id,
                created: now,
                updated: now,
            });
            self.next_id = self.next_id.saturating_add(1);
            self.entries.truncate(self.limit);
        }
    }
    pub fn execute(&mut self, args: &[&[u8]], now: i64) -> Reply {
        let count = match args.len() {
            2 => 10,
            3 if args[2]
                .split(|byte| *byte == 0)
                .next()
                .unwrap()
                .eq_ignore_ascii_case(b"reset") =>
            {
                self.entries.clear();
                return Reply::Simple("OK");
            }
            3 => match crate::collections::integer(args[2]) {
                Ok(count) => count.max(0) as usize,
                Err(error) => return error,
            },
            _ => return super::inspection::syntax(args),
        };
        Reply::Array(
            self.entries
                .iter()
                .take(count)
                .map(|entry| {
                    let bulk = |bytes: &[u8]| Reply::Bulk(Some(bytes.to_vec()));
                    Reply::Map(vec![
                        (bulk(b"count"), Reply::Integer(entry.count as i64)),
                        (bulk(b"reason"), bulk(entry.reason.name().as_bytes())),
                        (bulk(b"context"), bulk(entry.context.name().as_bytes())),
                        (bulk(b"object"), bulk(&entry.object)),
                        (bulk(b"username"), bulk(&entry.username)),
                        (
                            bulk(b"age-seconds"),
                            Reply::Double(
                                ((now as f64 - entry.updated as f64) / 1000.0).to_string(),
                            ),
                        ),
                        (bulk(b"client-info"), bulk(&entry.client_info)),
                        (bulk(b"entry-id"), Reply::Integer(entry.id)),
                        (bulk(b"timestamp-created"), Reply::Integer(entry.created)),
                        (
                            bulk(b"timestamp-last-updated"),
                            Reply::Integer(entry.updated),
                        ),
                    ])
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bytes(value: &serde_json::Value) -> Vec<u8> {
        value
            .as_str()
            .unwrap()
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
    fn hex(value: &[u8]) -> String {
        value.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("log-fixtures.json")).unwrap()
    }
    #[test]
    fn native_grouping_retention_context_and_reset_events() {
        let fixture = fixture();
        assert_eq!(fixture["redis_version"], "8.2.11");
        assert_eq!(fixture["events"].as_array().unwrap().len(), 28);
        let mut log = Log::default();
        for case in fixture["events"].as_array().unwrap() {
            match case["action"].as_str().unwrap() {
                "limit" => log.set_limit(case["limit"].as_u64().unwrap() as usize),
                "reset" => {
                    assert_eq!(
                        log.execute(&[b"ACL", b"LOG", b"RESET"], 0),
                        Reply::Simple("OK")
                    );
                }
                "disabled" => log.record(event(b"disabled"), 0),
                "record" => {
                    let record = &case["event"];
                    let reason = match bytes(&record["reason"]).as_slice() {
                        b"auth" => Reason::Auth,
                        b"command" => Reason::Command,
                        b"key" => Reason::Key,
                        _ => panic!("unexpected reason"),
                    };
                    let context = match bytes(&record["context"]).as_slice() {
                        b"toplevel" => Context::Toplevel,
                        b"multi" => Context::Multi,
                        b"lua" => Context::Lua,
                        _ => panic!("unexpected context"),
                    };
                    log.record(
                        Event {
                            reason,
                            context,
                            object: &bytes(&record["object"]),
                            username: &bytes(&record["username"]),
                            client_info: &bytes(&record["client-info"]),
                        },
                        record["timestamp-last-updated"].as_i64().unwrap(),
                    );
                }
                _ => panic!("unknown fixture action"),
            }
            let actual: Vec<_> = log
                .entries
                .iter()
                .map(|entry| {
                    serde_json::json!({
                        "count":entry.count, "reason":hex(entry.reason.name().as_bytes()),
                        "context":hex(entry.context.name().as_bytes()), "object":hex(&entry.object),
                        "username":hex(&entry.username), "client-info":hex(&entry.client_info),
                        "entry-id":entry.id, "timestamp-created":entry.created,
                        "timestamp-last-updated":entry.updated,
                    })
                })
                .collect();
            assert_eq!(serde_json::json!(actual), case["expected"], "{case}");
        }
    }
    #[test]
    fn native_count_and_reset_argument_replies() {
        let mut log = Log::default();
        for case in fixture()["arguments"].as_array().unwrap() {
            let owned: Vec<_> = case["args"].as_array().unwrap().iter().map(bytes).collect();
            let mut args = vec![b"ACL".as_slice(), b"LOG"];
            args.extend(owned.iter().map(Vec::as_slice));
            let reply = log.execute(&args, 0);
            let mut wire = vec![];
            reply.encode(&mut wire);
            assert_eq!(wire, bytes(&case["wire"]), "{case}");
        }
    }
    fn event(object: &[u8]) -> Event<'_> {
        Event {
            reason: Reason::Key,
            context: Context::Toplevel,
            object,
            username: b"user\x00\xff",
            client_info: b"id=1 cmd=get",
        }
    }
    #[test]
    fn grouping_time_boundary_clock_reversal_and_latest_client_information() {
        let mut log = Log::default();
        log.record(event(b"key"), 0);
        let mut next = event(b"key");
        next.client_info = b"id=2 cmd=get";
        log.record(next, 60_000);
        assert_eq!(log.entries.len(), 1);
        assert_eq!(log.entries[0].count, 2);
        assert_eq!(log.entries[0].created, 0);
        assert_eq!(log.entries[0].client_info, b"id=2 cmd=get");
        log.record(event(b"key"), 120_001);
        assert_eq!(log.entries.len(), 2);
        assert_eq!(log.entries[0].id, 1);
        log.record(event(b"key"), 60_001);
        assert_eq!(log.entries[0].count, 2);
        assert_eq!(log.entries[0].created, 120_001);
        assert_eq!(log.entries[0].updated, 60_001);
        let mut next = event(b"key");
        next.context = Context::Lua;
        log.record(next, 60_001);
        assert_eq!(log.entries.len(), 3);
        assert_eq!(log.entries[0].id, 2);
    }
    #[test]
    fn replies_preserve_binary_fields_and_protocol_specific_age_type() {
        let mut log = Log::default();
        log.record(event(b"key\x00\xff"), 1000);
        let reply = log.execute(&[b"ACL", b"LOG"], 1500);
        let mut resp2 = vec![];
        reply.encode(&mut resp2);
        assert!(resp2.starts_with(b"*1\r\n*20\r\n"));
        assert!(resp2.windows(9).any(|part| part == b"$3\r\n0.5\r\n"));
        let mut resp3 = vec![];
        crate::protocol::resp3::encode(&[b"ACL", b"LOG"], &reply, &mut resp3);
        assert!(resp3.starts_with(b"*1\r\n%10\r\n"));
        assert!(resp3.windows(6).any(|part| part == b",0.5\r\n"));
        for wire in [resp2, resp3] {
            assert!(wire.windows(5).any(|part| part == b"key\x00\xff"));
        }
    }
}
