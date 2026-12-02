//! Immutable invocation policy. Identity and current-user resolution belong to
//! the registry; snapshots must be refreshed before each command invocation.
use super::user::User;
use crate::protocol::Reply;
#[derive(Clone)]
pub(crate) struct Policy {
    counter: Option<crate::client_metrics::CommandCounter>,
    watches: Vec<(Vec<u8>, crate::engine::watch::Watch)>,
    watch_invalidated: std::cell::Cell<bool>,
    watches_detached: std::cell::Cell<bool>,
    name: Vec<u8>,
    user: User,
    audit: Option<(super::log::Shared, Vec<u8>)>,
}
impl Policy {
    pub(super) fn new(name: &[u8], user: &User) -> Self {
        Self {
            counter: None,
            watches: Vec::new(),
            watch_invalidated: std::cell::Cell::new(false),
            watches_detached: std::cell::Cell::new(false),
            name: name.to_vec(),
            user: user.clone(),
            audit: None,
        }
    }
    pub(crate) fn with_watches(
        mut self,
        watches: &std::collections::HashMap<Vec<u8>, crate::engine::watch::Watch>,
    ) -> Self {
        self.watches = watches
            .iter()
            .map(|(key, watch)| (key.clone(), watch.clone()))
            .collect();
        self
    }
    pub(crate) fn refresh_watch_status(&self, engine: &crate::engine::Engine) {
        self.watches_detached.set(
            self.watches
                .iter()
                .any(|(key, watch)| engine.watch_detached(key, watch)),
        );
        self.watch_invalidated.set(
            self.watches
                .iter()
                .any(|(key, watch)| engine.watch_changed(key, watch)),
        );
    }
    pub(crate) fn with_counter(mut self, counter: crate::client_metrics::CommandCounter) -> Self {
        self.counter = Some(counter);
        self
    }
    pub(crate) fn command_completed(&self) {
        if let Some(counter) = &self.counter {
            counter.completed();
        }
    }
    pub(super) fn with_audit(mut self, log: super::log::Shared, info: &[u8]) -> Self {
        self.audit = Some((log, info.to_vec()));
        self
    }
    pub(super) fn record_denial(&self, args: &[&[u8]], context: super::log::Context) {
        let Some((log, client_info)) = &self.audit else {
            return;
        };
        if self.allows(args) {
            return;
        }
        let (reason, object) = match self.user.denied_key(args) {
            Some(index) => (super::log::Reason::Key, args[index].to_vec()),
            None => (
                super::log::Reason::Command,
                super::commands::full_name(args),
            ),
        };
        // Lua may have completed nested commands since this policy was captured.
        let mut info = client_info.clone();
        if self.watches_detached.get() {
            if let Some(start) = info.windows(7).position(|part| part == b" watch=") {
                let start = start + 7;
                let end = info[start..]
                    .iter()
                    .position(|byte| *byte == b' ')
                    .map_or(info.len(), |len| start + len);
                info.splice(start..end, [b'0']);
            }
        }
        if self.watch_invalidated.get() {
            if let Some(start) = info.windows(7).position(|part| part == b" flags=") {
                let start = start + 7;
                let end = info[start..]
                    .iter()
                    .position(|byte| *byte == b' ')
                    .map_or(info.len(), |len| start + len);
                let mut flags: Vec<_> = info[start..end]
                    .iter()
                    .copied()
                    .filter(|flag| !matches!(flag, b'N' | b'd'))
                    .collect();
                let position = flags
                    .iter()
                    .position(|flag| *flag == b'c')
                    .unwrap_or(flags.len());
                flags.insert(position, b'd');
                info.splice(start..end, flags);
            }
        }
        if let Some(counter) = &self.counter {
            if let Some(offset) = info.windows(10).rposition(|part| part == b" tot-cmds=") {
                info.truncate(offset);
            }
            info.extend_from_slice(format!(" tot-cmds={}", counter.get()).as_bytes());
        }
        log.borrow_mut().record(
            super::log::Event {
                reason,
                context,
                object: &object,
                username: &self.name,
                client_info: &info,
            },
            crate::now_ms(),
        );
    }
    #[cfg(test)]
    pub(crate) fn from_rules(name: &[u8], rules: &[&[u8]]) -> Self {
        let mut user = User::default();
        user.update(rules).unwrap();
        Self::new(name, &user)
    }
    pub(crate) fn allows(&self, args: &[&[u8]]) -> bool {
        self.user.allows(args)
    }
    /// Command-specific checks are execution errors, not ACL command/key grants.
    /// In particular, ACL DRYRUN / redis.acl_check_cmd must not apply these.
    pub(crate) fn command_error(&self, args: &[&[u8]]) -> Option<Reply> {
        if args.first().is_some_and(|name| {
            name.eq_ignore_ascii_case(b"SORT") || name.eq_ignore_ascii_case(b"SORT_RO")
        }) && !self.user.unrestricted_read(args)
        {
            return crate::engine::sort::options_with_access(args, false).err();
        }
        None
    }
    pub(crate) fn command_allowed(&self, args: &[&[u8]]) -> bool {
        self.user.command_allowed(args)
    }
    pub(crate) fn error(&self, args: &[&[u8]]) -> Option<Reply> {
        self.denial(args)
            .map(|message| Reply::BinaryError([b"NOPERM ".as_slice(), &message].concat()))
    }
    fn denial(&self, args: &[&[u8]]) -> Option<Vec<u8>> {
        if self.allows(args) {
            return None;
        }
        let message = if self.user.command_allowed(args) {
            b"No permissions to access a key".to_vec()
        } else {
            [
                b"User ".as_slice(),
                &self.name,
                b" has no permissions to run the '",
                &super::commands::full_name(args),
                b"' command",
            ]
            .concat()
        };
        Some(message)
    }
    pub(crate) fn script_error(&self, args: &[&[u8]]) -> Option<Reply> {
        self.denial(args).map(|message| {
            self.record_denial(args, super::log::Context::Lua);
            Reply::BinaryError([b"ERR ACL failure in script: ".as_slice(), &message].concat())
        })
    }
}
