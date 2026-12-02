//! Metadata belongs to a connection and never enters the persistence queue.
mod info;
mod memory;
use crate::protocol::Reply;
pub(super) use info::Transport;
use std::sync::atomic::{AtomicU64, Ordering};
pub(super) type BlockedClients =
    std::rc::Rc<std::cell::RefCell<std::collections::HashMap<u64, usize>>>;
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub(super) struct State {
    pub(super) acl: Option<crate::acl::Connection>,
    pub(super) close_after_reply: bool,
    pub(super) in_exec: bool,
    pub(super) exec_commands: usize,
    pub(super) command_counter: crate::client_metrics::CommandCounter,
    pub(super) exec_argument_memory: usize,
    pub(super) exec_allocated_memory: usize,
    pub(super) transport: Transport,
    pub(super) watch_invalidated: bool,
    pub(super) watches_detached: bool,
    pub(super) watches: std::collections::HashMap<Vec<u8>, crate::engine::watch::Watch>,
    pub(super) transaction: Option<super::transaction::Transaction>,
    pub(super) protocol: u8,
    pub(super) id: u64,
    pub(super) blocked_clients: BlockedClients,
    pub(super) unblocks: std::collections::HashMap<u64, bool>,
    pub(super) no_touch: bool,
    pub(super) no_evict: bool,
    reply_off: bool,
    reply_skip: bool,
    reply_skip_next: bool,
    suppress_current: bool,
    name: Vec<u8>,
    lib_name: Vec<u8>,
    lib_version: Vec<u8>,
}
impl State {
    pub(super) fn refresh_watch_status(&mut self, engine: &crate::engine::Engine) {
        self.watch_invalidated = self
            .watches
            .iter()
            .any(|(key, watch)| engine.watch_changed(key, watch));
        self.watches_detached = self
            .watches
            .iter()
            .any(|(key, watch)| engine.watch_detached(key, watch));
    }
    pub(super) fn clear_watches(&mut self) {
        self.watches.clear();
        self.watch_invalidated = false;
        self.watches_detached = false;
    }

    pub(super) fn execute_acl(&mut self, args: &[&[u8]]) -> Reply {
        if let Err(error) = crate::cluster::validate_command(args) {
            return error;
        }
        if let Some(reply) = self.acl.as_ref().and_then(|acl| acl.mutate(args)) {
            if self
                .acl
                .as_mut()
                .is_some_and(|acl| acl.detach_deleted_identity())
            {
                self.close_after_reply = true;
            }
            reply
        } else {
            self.inspect_acl(args)
        }
    }

    pub(super) fn inspect_acl(&self, args: &[&[u8]]) -> Reply {
        if let Err(error) = crate::cluster::validate_command(args) {
            return error;
        }
        if args[1].eq_ignore_ascii_case(b"HELP") {
            crate::acl::help_reply()
        } else if args[1].eq_ignore_ascii_case(b"LOAD") || args[1].eq_ignore_ascii_case(b"SAVE") {
            Reply::Error(crate::acl::NO_ACL_FILE)
        } else if args[1].eq_ignore_ascii_case(b"LOG") {
            self.acl.as_ref().map_or_else(
                || {
                    crate::acl::Connection::new(std::rc::Rc::new(std::cell::RefCell::new(
                        crate::acl::persistence::Store::memory(),
                    )))
                    .log_reply(args)
                },
                |acl| acl.log_reply(args),
            )
        } else if args[1].eq_ignore_ascii_case(b"WHOAMI") {
            let name = self
                .acl
                .as_ref()
                .map_or(Some(b"default".as_slice()), |acl| acl.username());
            name.map_or(Reply::Error("NOAUTH Authentication required."), |name| {
                Reply::Bulk(Some(name.to_vec()))
            })
        } else if args[1].eq_ignore_ascii_case(b"USERS") {
            let names = self
                .acl
                .as_ref()
                .map_or_else(|| vec![b"default".to_vec()], |acl| acl.users());
            Reply::Array(
                names
                    .into_iter()
                    .map(|name| Reply::Bulk(Some(name)))
                    .collect(),
            )
        } else if args[1].eq_ignore_ascii_case(b"DRYRUN") {
            self.acl.as_ref().map_or_else(
                || {
                    crate::acl::Connection::new(std::rc::Rc::new(std::cell::RefCell::new(
                        crate::acl::persistence::Store::memory(),
                    )))
                    .dryrun(args)
                },
                |acl| acl.dryrun(args),
            )
        } else if args[1].eq_ignore_ascii_case(b"GETUSER") {
            self.acl.as_ref().map_or_else(
                || {
                    crate::acl::Connection::new(std::rc::Rc::new(std::cell::RefCell::new(
                        crate::acl::persistence::Store::memory(),
                    )))
                    .get_user(args[2])
                },
                |acl| acl.get_user(args[2]),
            )
        } else if args[1].eq_ignore_ascii_case(b"LIST") {
            self.acl.as_ref().map_or_else(
                || {
                    crate::acl::Connection::new(std::rc::Rc::new(std::cell::RefCell::new(
                        crate::acl::persistence::Store::memory(),
                    )))
                    .list()
                },
                |acl| acl.list(),
            )
        } else if args[1].eq_ignore_ascii_case(b"GENPASS") {
            crate::acl::generate_password(args)
        } else {
            crate::acl::categories(args)
        }
    }

    pub(super) fn authorize(&self, args: &[&[u8]]) -> Option<Reply> {
        self.acl.as_ref().and_then(|acl| {
            acl.authorize_with_info(args, self.audit_context(), || self.audit_info(args))
        })
    }
    pub(super) fn policy(&self, args: &[&[u8]]) -> Option<crate::acl::Policy> {
        self.acl
            .as_ref()
            .and_then(|acl| acl.policy_with_info(&self.audit_info(args)))
            .map(|policy| {
                policy
                    .with_counter(self.command_counter.clone())
                    .with_watches(&self.watches)
            })
    }
    fn audit_context(&self) -> crate::acl::AuditContext {
        if self.in_exec || self.transaction.is_some() {
            crate::acl::AuditContext::Multi
        } else {
            crate::acl::AuditContext::Toplevel
        }
    }
    pub(super) fn auth(&mut self, args: &[&[u8]], cluster: bool) -> Reply {
        let context = self.audit_context();
        let info = self.audit_info(args);
        let Some(acl) = &mut self.acl else {
            return super::authentication::auth(args, cluster);
        };
        acl.set_client_info(info);
        match args {
            [_, password] if !acl.default_nopass() => {
                acl.authenticate_command(b"default", password, args[0], context)
            }
            [_, username, password]
                if username.split(|byte| *byte == 0).next()
                    != Some(b"internal connection".as_slice()) =>
            {
                acl.authenticate_command(username, password, args[0], context)
            }
            _ => super::authentication::auth(args, cluster),
        }
    }

    pub(super) fn reset(&mut self) -> Reply {
        if let Some(acl) = &mut self.acl {
            acl.reset();
        }
        self.clear_watches();
        self.transaction = None;
        self.protocol = 2;
        // Library identity and the connection ID survive RESET in Redis.
        self.name.clear();
        self.no_touch = false;
        self.no_evict = false;
        self.reply_off = false;
        self.reply_skip_next = false;
        Reply::Simple("RESET")
    }
    pub(super) fn new() -> Self {
        Self {
            acl: None,
            close_after_reply: false,
            in_exec: false,
            exec_commands: 0,
            command_counter: Default::default(),
            exec_argument_memory: 0,
            exec_allocated_memory: 0,
            transport: Transport::default(),
            watch_invalidated: false,
            watches_detached: false,
            watches: std::collections::HashMap::new(),
            transaction: None,
            protocol: 2,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            blocked_clients: Default::default(),
            unblocks: Default::default(),
            no_touch: false,
            no_evict: false,
            reply_off: false,
            reply_skip: false,
            reply_skip_next: false,
            suppress_current: false,
            name: Vec::new(),
            lib_name: Vec::new(),
            lib_version: Vec::new(),
        }
    }
    pub(super) fn reply_enabled(&self) -> bool {
        !self.reply_off && !self.reply_skip && !self.suppress_current
    }
    pub(super) fn finish_reply(&mut self) {
        self.reply_skip = std::mem::take(&mut self.reply_skip_next);
    }
    pub(super) fn encode(&mut self, args: &[&[u8]], reply: &Reply, out: &mut Vec<u8>) {
        self.encode_current(args, reply, out);
        self.finish_reply();
    }
    // EXEC is one client command: SKIP advances after EXEC, not between its items.
    pub(super) fn encode_current(&mut self, args: &[&[u8]], reply: &Reply, out: &mut Vec<u8>) {
        let enabled = self.reply_enabled();
        self.suppress_current = false;
        if !enabled {
            return;
        }
        // Redis 8.2 addAuthErrReply omits the generic credential error when
        // earlier output is pending, including an EXEC array header.
        if !out.is_empty()
            && args.first().is_some_and(|name| {
                name.eq_ignore_ascii_case(b"AUTH") || name.eq_ignore_ascii_case(b"HELLO")
            })
            && *reply
                == Reply::Error("WRONGPASS invalid username-password pair or user is disabled.")
        {
            return;
        }
        if self.protocol == 3 {
            crate::protocol::resp3::encode(args, reply, out);
        } else {
            reply.encode(out);
        }
    }
    pub(super) fn hello(&mut self, args: &[&[u8]], cluster: bool) -> Reply {
        let version = if let Some(raw) = args.get(1) {
            let parsed = std::str::from_utf8(raw)
                .ok()
                .and_then(|s| s.parse::<i64>().ok().filter(|n| n.to_string() == s));
            match parsed {
                Some(2 | 3) => parsed.unwrap() as u8,
                Some(_) => return Reply::Error("NOPROTO unsupported protocol version"),
                None => {
                    return Reply::Error("ERR Protocol version is not an integer or out of range")
                }
            }
        } else {
            self.protocol
        };
        let (mut name, mut user) = (None, None);
        let mut i = 2;
        while i < args.len() {
            if args[i].eq_ignore_ascii_case(b"SETNAME") && i + 1 < args.len() {
                if !valid(args[i + 1]) {
                    return Reply::Error(
                        "ERR Client names cannot contain spaces, newlines or special characters.",
                    );
                }
                name = Some(args[i + 1]);
                i += 2;
            } else if args[i].eq_ignore_ascii_case(b"AUTH") && i + 2 < args.len() {
                user = Some((args[i + 1], args[i + 2]));
                i += 3;
            } else {
                return Reply::OwnedError(format!(
                    "ERR Syntax error in HELLO option '{}'",
                    display(args[i])
                ));
            }
        }
        if let Some((user, password)) = user {
            let context = self.audit_context();
            let info = self.audit_info(args);
            if let Some(acl) = &mut self.acl {
                acl.set_client_info(info);
                let reply = acl.authenticate_command(user, password, args[0], context);
                if reply != Reply::Simple("OK") {
                    return reply;
                }
            } else if let Err(error) = super::authentication::default_user(user) {
                return error;
            }
        }
        if self.acl.as_ref().is_some_and(|acl| !acl.authenticated()) {
            return Reply::Error("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
        }
        if let Some(name) = name {
            self.name = name.to_vec();
        }
        self.protocol = version;
        let b = |v: &[u8]| Reply::Bulk(Some(v.to_vec()));
        Reply::Array(vec![
            b(b"server"),
            b(b"flaro"),
            b(b"version"),
            b(env!("CARGO_PKG_VERSION").as_bytes()),
            b(b"proto"),
            Reply::Integer(version as i64),
            b(b"id"),
            Reply::Integer(self.id as i64),
            b(b"mode"),
            b(if cluster { b"cluster" } else { b"standalone" }),
            b(b"role"),
            b(b"master"),
            b(b"modules"),
            Reply::Array(vec![]),
        ])
    }
    pub(super) fn execute(&mut self, a: &[&[u8]]) -> Reply {
        if a.len() < 2 {
            return Reply::Error("ERR wrong number of arguments for 'client' command");
        }
        let sub = a[1];
        if sub.eq_ignore_ascii_case(b"HELP") {
            return if a.len() == 2 {
                crate::cluster::client_help_reply()
            } else {
                Reply::Error("ERR wrong number of arguments for 'client|help' command")
            };
        }
        if sub.eq_ignore_ascii_case(b"REPLY") {
            if a.len() != 3 {
                return Reply::Error("ERR wrong number of arguments for 'client|reply' command");
            }
            let mode = a[2].split(|byte| *byte == 0).next().unwrap();
            if mode.eq_ignore_ascii_case(b"ON") {
                self.reply_off = false;
                self.reply_skip = false;
            } else if mode.eq_ignore_ascii_case(b"OFF") {
                self.reply_off = true;
                self.suppress_current = true;
            } else if mode.eq_ignore_ascii_case(b"SKIP") {
                if !self.reply_off {
                    self.reply_skip_next = true;
                }
                self.suppress_current = true;
            } else {
                return Reply::Error("ERR syntax error");
            }
            return Reply::Simple("OK");
        }
        if sub.eq_ignore_ascii_case(b"UNBLOCK") {
            if a.len() < 3 {
                return Reply::Error("ERR wrong number of arguments for 'client|unblock' command");
            }
            if a.len() > 4 {
                return Reply::OwnedError(format!("ERR unknown subcommand or wrong number of arguments for '{}'. Try CLIENT HELP.", display(sub)));
            }
            let error = if a.len() == 3 || a[3].eq_ignore_ascii_case(b"TIMEOUT") {
                false
            } else if a[3].eq_ignore_ascii_case(b"ERROR") {
                true
            } else {
                return Reply::Error("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR");
            };
            let id = match std::str::from_utf8(a[2])
                .ok()
                .and_then(|s| s.parse::<i64>().ok().filter(|n| n.to_string() == s))
            {
                Some(id) => id as u64,
                None => return Reply::Error("ERR value is not an integer or out of range"),
            };
            if !self.blocked_clients.borrow().contains_key(&id) || self.unblocks.contains_key(&id) {
                return Reply::Integer(0);
            }
            // EXEC clones this queue and publishes it only after admission.
            // Never mutate another connection during speculative execution.
            self.unblocks.insert(id, error);
            return Reply::Integer(1);
        }

        let expected = if sub.eq_ignore_ascii_case(b"ID") {
            Some((2, "id"))
        } else if sub.eq_ignore_ascii_case(b"INFO") {
            Some((2, "info"))
        } else if sub.eq_ignore_ascii_case(b"GETNAME") {
            Some((2, "getname"))
        } else if sub.eq_ignore_ascii_case(b"SETNAME") {
            Some((3, "setname"))
        } else if sub.eq_ignore_ascii_case(b"NO-EVICT") {
            Some((3, "no-evict"))
        } else if sub.eq_ignore_ascii_case(b"NO-TOUCH") {
            Some((3, "no-touch"))
        } else if sub.eq_ignore_ascii_case(b"SETINFO") {
            Some((4, "setinfo"))
        } else {
            None
        };
        if let Some((arity, name)) = expected {
            if a.len() != arity {
                return Reply::OwnedError(format!(
                    "ERR wrong number of arguments for 'client|{name}' command"
                ));
            }
        }
        if sub.eq_ignore_ascii_case(b"INFO") && a.len() == 2 {
            let mut text = self.audit_info(a);
            text.push(b'\n');
            return Reply::Verbatim {
                format: *b"txt",
                text,
            };
        }
        if sub.eq_ignore_ascii_case(b"ID") && a.len() == 2 {
            return Reply::Integer(self.id as i64);
        }
        if sub.eq_ignore_ascii_case(b"NO-TOUCH") || sub.eq_ignore_ascii_case(b"NO-EVICT") {
            let option = a[2].split(|byte| *byte == 0).next().unwrap_or_default();
            let enabled = if option.eq_ignore_ascii_case(b"ON") {
                true
            } else if option.eq_ignore_ascii_case(b"OFF") {
                false
            } else {
                return Reply::Error("ERR syntax error");
            };
            if sub.eq_ignore_ascii_case(b"NO-TOUCH") {
                self.no_touch = enabled;
            } else {
                self.no_evict = enabled;
            }
            return Reply::Simple("OK");
        }
        if sub.eq_ignore_ascii_case(b"GETNAME") && a.len() == 2 {
            return Reply::Bulk((!self.name.is_empty()).then(|| self.name.clone()));
        }
        if sub.eq_ignore_ascii_case(b"SETNAME") && a.len() == 3 {
            if !valid(a[2]) {
                return Reply::Error(
                    "ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            self.name = a[2].to_vec();
            return Reply::Simple("OK");
        }
        if sub.eq_ignore_ascii_case(b"SETINFO") {
            let attribute = a[2].split(|b| *b == 0).next().unwrap_or_default();
            let destination = if attribute.eq_ignore_ascii_case(b"LIB-NAME") {
                &mut self.lib_name
            } else if attribute.eq_ignore_ascii_case(b"LIB-VER") {
                &mut self.lib_version
            } else {
                return Reply::OwnedError(format!("ERR Unrecognized option '{}'", display(a[2])));
            };
            if !valid(a[3]) {
                return Reply::OwnedError(format!(
                    "ERR {} cannot contain spaces, newlines or special characters.",
                    display(a[2])
                ));
            }
            *destination = a[3].to_vec();
            return Reply::Simple("OK");
        }
        Reply::OwnedError(format!(
            "ERR unknown subcommand '{}'. Try CLIENT HELP.",
            display(sub)
        ))
    }
}

pub(super) fn time() -> Reply {
    crate::time_reply()
}

fn valid(value: &[u8]) -> bool {
    // Redis's validateClientAttr checks a C string: validation stops at NUL,
    // while the stored name and GETNAME preserve the original bulk-string bytes.
    value
        .iter()
        .take_while(|b| **b != 0)
        .all(|b| (b'!'..=b'~').contains(b))
}
fn display(value: &[u8]) -> String {
    let prefix = value.split(|b| *b == 0).next().unwrap_or_default();
    String::from_utf8_lossy(prefix).replace(['\r', '\n'], " ")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn audit_auth_context_tracks_exec_even_after_queue_is_taken() {
        let mut state = State::new();
        state.acl = Some(crate::acl::Connection::testing());
        state.auth(&[b"aUtH", b"missing", b"secret"], false);
        state.in_exec = true;
        state.hello(&[b"hElLo", b"3", b"AUTH", b"missing", b"secret"], false);
        state.in_exec = false;
        let Reply::Array(entries) = state.acl.as_ref().unwrap().log_reply(&[b"ACL", b"LOG"]) else {
            panic!("log")
        };
        assert_eq!(entries.len(), 2);
        for (entry, context, object) in [
            (&entries[0], b"multi".as_slice(), b"hElLo".as_slice()),
            (&entries[1], b"toplevel", b"aUtH"),
        ] {
            let Reply::Map(fields) = entry else {
                panic!("entry")
            };
            let get = |name: &[u8]| {
                &fields
                    .iter()
                    .find(|(key, _)| key == &Reply::Bulk(Some(name.to_vec())))
                    .unwrap()
                    .1
            };
            assert_eq!(get(b"context"), &Reply::Bulk(Some(context.to_vec())));
            assert_eq!(get(b"object"), &Reply::Bulk(Some(object.to_vec())));
        }
    }

    #[test]
    fn authenticated_connections_follow_current_permissions_and_reset() {
        let acl = crate::acl::Connection::testing();
        acl.set_user(b"default", &[b">admin"]);
        acl.set_user(b"reader", &[b"on", b">pw", b"+get", b"~a*"]);
        let mut state = State::new();
        state.acl = Some(acl.clone());
        state.reset();
        assert_eq!(
            state.authorize(&[b"GET", b"abc"]),
            Some(Reply::Error("NOAUTH Authentication required."))
        );
        assert!(matches!(
            state.hello(&[b"HELLO", b"3"], false),
            Reply::Error(_)
        ));
        assert_eq!(state.protocol, 2);
        assert_eq!(state.auth(&[b"AUTH", b"admin"], false), Reply::Simple("OK"));
        assert!(matches!(
            state.hello(&[b"HELLO", b"3", b"AUTH", b"reader", b"pw"], false),
            Reply::Array(_)
        ));
        assert_eq!(
            state.inspect_acl(&[b"ACL", b"WHOAMI"]),
            Reply::Bulk(Some(b"reader".to_vec()))
        );
        assert!(state.authorize(&[b"ACL", b"WHOAMI"]).is_some());
        acl.set_user(b"reader", &[b"+acl|whoami"]);
        assert!(state.authorize(&[b"ACL", b"WHOAMI"]).is_none());
        assert!(state.authorize(&[b"GET", b"abc"]).is_none());
        assert!(state.authorize(&[b"GET", b"other"]).is_some());
        assert!(state.authorize(&[b"SET", b"abc", b"v"]).is_some());
        assert!(matches!(
            state.auth(&[b"AUTH", b"reader", b"bad"], false),
            Reply::Error(_)
        ));
        assert!(state.authorize(&[b"GET", b"abc"]).is_none());
        acl.set_user(b"reader", &[b"off", b"-get", b"+set"]);
        assert!(state.authorize(&[b"GET", b"abc"]).is_some());
        assert!(state.authorize(&[b"SET", b"abc", b"v"]).is_none());
        assert!(matches!(
            state.auth(&[b"AUTH", b"reader", b"pw"], false),
            Reply::Error(_)
        ));
        state.reset();
        assert!(state.authorize(&[b"GET", b"abc"]).is_some());
    }

    #[test]
    fn hello_negotiation_is_atomic_and_reset_restores_resp2() {
        let mut state = State::new();
        let id = state.id;
        let args: &[&[u8]] = &[b"HELLO", b"3", b"SETNAME", b"worker"];
        let reply = state.hello(args, false);
        let mut wire = Vec::new();
        state.encode(args, &reply, &mut wire);
        assert!(wire.starts_with(b"%7\r\n"));
        for invalid in [
            vec![b"HELLO".as_slice(), b"2", b"SETNAME", b"changed", b"bad"],
            vec![b"HELLO".as_slice(), b"2", b"AUTH", b"unknown", b"pw"],
            vec![b"HELLO".as_slice(), b"4"],
            vec![b"HELLO".as_slice(), b"03"],
        ] {
            assert!(matches!(
                state.hello(&invalid, false),
                Reply::Error(_) | Reply::OwnedError(_)
            ));
            assert_eq!(state.protocol, 3);
            assert_eq!(state.name, b"worker");
        }
        state.hello(&[b"HELLO", b"2", b"AUTH", b"default", b"anything"], false);
        assert_eq!(state.protocol, 2);
        state.hello(&[b"HELLO", b"3"], false);
        state.reset();
        assert_eq!(state.protocol, 2);
        assert!(state.name.is_empty());
        assert_eq!(state.id, id);
    }
    #[test]
    fn no_evict_flags_are_independent_and_reset_with_the_connection() {
        let mut state = State::new();
        for (option, enabled) in [
            (b"ON".as_slice(), true),
            (b"off", false),
            (b"on\0ignored", true),
        ] {
            assert_eq!(
                state.execute(&[b"CLIENT", b"NO-EVICT", option]),
                Reply::Simple("OK")
            );
            assert_eq!(state.no_evict, enabled);
            assert!(!state.no_touch);
        }
        assert_eq!(
            state.execute(&[b"CLIENT", b"NO-EVICT", b"bad"]),
            Reply::Error("ERR syntax error")
        );
        assert!(state.no_evict);
        assert!(matches!(
            state.execute(&[b"CLIENT", b"NO-EVICT"]),
            Reply::OwnedError(_)
        ));
        state.execute(&[b"CLIENT", b"NO-TOUCH", b"ON"]);
        assert!(state
            .audit_info(&[b"CLIENT", b"INFO"])
            .windows(8)
            .any(|part| part == b"flags=eT"));
        state.reset();
        assert!(!state.no_touch && !state.no_evict);
    }

    #[test]
    fn no_touch_validation_flags_and_reset() {
        let mut state = State::new();
        assert_eq!(
            state.execute(&[b"CLIENT", b"NO-TOUCH", b"on\0ignored"]),
            Reply::Simple("OK")
        );
        assert!(state.no_touch);
        assert!(state
            .audit_info(&[b"CLIENT", b"INFO"])
            .windows(7)
            .any(|part| part == b"flags=T"));
        assert_eq!(
            state.execute(&[b"CLIENT", b"NO-TOUCH", b"invalid"]),
            Reply::Error("ERR syntax error")
        );
        assert!(state.no_touch);
        assert!(matches!(
            state.execute(&[b"CLIENT", b"NO-TOUCH"]),
            Reply::OwnedError(_)
        ));
        assert_eq!(
            state.execute(&[b"CLIENT", b"NO-TOUCH", b"off"]),
            Reply::Simple("OK")
        );
        assert!(!state.no_touch);
        state.execute(&[b"CLIENT", b"NO-TOUCH", b"ON"]);
        state.reset();
        assert!(!state.no_touch);
    }

    #[test]
    fn client_metadata_is_isolated_and_failed_validation_preserves_it() {
        let mut a = State::new();
        let mut b = State::new();
        assert_ne!(a.id, b.id);
        assert_eq!(
            a.execute(&[b"CLIENT", b"SETNAME", b"worker"]),
            Reply::Simple("OK")
        );
        assert_eq!(b.execute(&[b"CLIENT", b"GETNAME"]), Reply::Bulk(None));
        assert!(matches!(
            a.execute(&[b"CLIENT", b"SETNAME", b"bad name"]),
            Reply::Error(_)
        ));
        assert_eq!(
            a.execute(&[b"CLIENT", b"GETNAME"]),
            Reply::Bulk(Some(b"worker".to_vec()))
        );
        assert_eq!(
            a.execute(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"redis-py"]),
            Reply::Simple("OK")
        );
        assert!(matches!(
            a.execute(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"bad\nname"]),
            Reply::OwnedError(_)
        ));
        assert_eq!(a.lib_name, b"redis-py");
        assert_eq!(
            a.execute(&[b"CLIENT", b"SETNAME", b""]),
            Reply::Simple("OK")
        );
        assert_eq!(a.execute(&[b"CLIENT", b"GETNAME"]), Reply::Bulk(None));
        assert_eq!(
            a.execute(&[b"CLIENT", b"SETNAME", b"\0\xff name"]),
            Reply::Simple("OK")
        );
        assert_eq!(
            a.execute(&[b"CLIENT", b"GETNAME"]),
            Reply::Bulk(Some(b"\0\xff name".to_vec()))
        );
    }
    #[test]
    fn reset_keeps_connection_and_library_identity() {
        let mut state = State::new();
        let id = state.id;
        state.execute(&[b"CLIENT", b"SETNAME", b"worker"]);
        state.execute(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"library"]);
        state.execute(&[b"CLIENT", b"SETINFO", b"LIB-VER", b"1.2"]);
        assert_eq!(state.reset(), Reply::Simple("RESET"));
        assert!(state.name.is_empty());
        assert_eq!(state.id, id);
        assert_eq!(state.lib_name, b"library");
        assert_eq!(state.lib_version, b"1.2");
    }
}
