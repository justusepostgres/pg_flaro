//! Authenticated identity belongs to the connection; permissions belong to the
//! current registry. Cloning a transaction shadow never shares its login state.
use super::{persistence::Store, registry::Principal, Policy};
use crate::protocol::Reply;
use std::{cell::RefCell, rc::Rc};
pub(crate) type Shared = Rc<RefCell<Store>>;
#[derive(Clone)]
pub(crate) struct Connection {
    pub(super) store: Shared,
    pub(super) principal: Option<Principal>,
    pub(super) deauthenticated: bool,
    pub(super) client_info: Vec<u8>,
}
impl Connection {
    pub(crate) fn owned_memory(&self) -> usize {
        self.client_info.capacity()
    }
    pub(crate) fn persistent(&self) -> bool {
        self.store.borrow().writer.is_some()
    }
    pub(crate) fn uncertain(&self) -> bool {
        self.store.borrow().is_uncertain()
    }
    /// Internal dispatch; public command validation still controls advertisement.
    pub(crate) fn mutate(&self, args: &[&[u8]]) -> Option<Reply> {
        if args
            .get(1)
            .is_some_and(|sub| sub.eq_ignore_ascii_case(b"SETUSER"))
            && args.len() >= 3
        {
            Some(self.store.borrow_mut().set_user_reply(args[2], &args[3..]))
        } else if args
            .get(1)
            .is_some_and(|sub| sub.eq_ignore_ascii_case(b"DELUSER"))
            && args.len() >= 3
        {
            Some(self.store.borrow_mut().delete_users_reply(&args[2..]))
        } else {
            None
        }
    }
    pub(crate) fn begin_transaction(&self) -> Result<super::transaction::Transaction, Reply> {
        super::transaction::Transaction::begin(self)
    }

    pub(crate) fn list(&self) -> Reply {
        self.store.borrow().registry.list()
    }
    pub(crate) fn get_user(&self, name: &[u8]) -> Reply {
        self.store
            .borrow()
            .registry
            .user(name)
            .map_or(Reply::Bulk(None), |user| user.description())
    }

    pub(crate) fn dryrun(&self, args: &[&[u8]]) -> Reply {
        super::dryrun::check(&self.store.borrow().registry, args)
    }

    pub(crate) fn username(&self) -> Option<&[u8]> {
        self.principal.as_ref().map(Principal::name)
    }
    pub(crate) fn users(&self) -> Vec<Vec<u8>> {
        self.store.borrow().registry.usernames()
    }

    #[cfg(test)]
    pub(crate) fn testing() -> Self {
        Self::new(Rc::new(RefCell::new(Store::memory())))
    }
    #[cfg(test)]
    pub(crate) fn set_user(&self, name: &[u8], rules: &[&[u8]]) {
        self.store
            .borrow_mut()
            .registry
            .set_user(name, rules, |_| Ok(()))
            .unwrap();
    }

    pub(crate) fn new(store: Shared) -> Self {
        let principal = store.borrow().registry.default_principal();
        Self {
            store,
            principal,
            deauthenticated: false,
            client_info: Vec::new(),
        }
    }
    pub(crate) fn reset(&mut self) {
        self.deauthenticated = false;
        self.principal = self.store.borrow().registry.default_principal();
    }
    pub(crate) fn authenticated(&self) -> bool {
        !self.deauthenticated
            && self.principal.as_ref().is_some_and(|principal| {
                self.store
                    .borrow()
                    .registry
                    .current_user(principal)
                    .is_some()
            })
    }
    pub(crate) fn revoked(&self) -> bool {
        self.revoked_in(self)
    }
    pub(crate) fn user_exists(&self, name: &[u8]) -> bool {
        self.store.borrow().registry.user(name).is_some()
    }
    pub(crate) fn matches_user_in(&self, observer: &Self, name: &[u8]) -> bool {
        // Native peers whose identity was deleted are reset to default while
        // awaiting asynchronous close. Unauthenticated peers also use default.
        if self.revoked_in(observer) || self.principal.is_none() {
            name == b"default"
        } else {
            self.username() == Some(name)
        }
    }
    /// Evaluate identity against a transaction's staged catalog without
    /// publishing that catalog or changing the peer's live authentication.
    pub(crate) fn revoked_in(&self, observer: &Self) -> bool {
        self.principal.as_ref().is_some_and(|principal| {
            observer
                .store
                .borrow()
                .registry
                .current_user(principal)
                .is_none()
        })
    }
    pub(crate) fn set_client_info(&mut self, info: Vec<u8>) {
        self.client_info = info;
    }
    pub(crate) fn log_reply(&self, args: &[&[u8]]) -> Reply {
        self.store
            .borrow()
            .log
            .borrow_mut()
            .execute(args, crate::now_ms())
    }
    pub(crate) fn authenticate(&mut self, username: &[u8], password: &[u8]) -> Reply {
        self.authenticate_command(username, password, b"AUTH", super::log::Context::Toplevel)
    }
    pub(crate) fn authenticate_command(
        &mut self,
        username: &[u8],
        password: &[u8],
        command: &[u8],
        context: super::log::Context,
    ) -> Reply {
        let principal = self
            .store
            .borrow()
            .registry
            .authenticate(username, password);
        match principal {
            Some(principal) => {
                self.deauthenticated = false;
                self.principal = Some(principal);
                Reply::Simple("OK")
            }
            None => {
                self.store.borrow().log.borrow_mut().record(
                    super::log::Event {
                        reason: super::log::Reason::Auth,
                        context,
                        object: command,
                        username,
                        client_info: &self.client_info,
                    },
                    crate::now_ms(),
                );
                Reply::Error("WRONGPASS invalid username-password pair or user is disabled.")
            }
        }
    }
    pub(crate) fn default_nopass(&self) -> bool {
        self.store
            .borrow()
            .registry
            .user(b"default")
            .is_some_and(|user| user.nopass())
    }
    pub(crate) fn policy(&self) -> Option<Policy> {
        self.policy_with_info(&self.client_info)
    }
    pub(crate) fn policy_with_info(&self, info: &[u8]) -> Option<Policy> {
        self.principal.as_ref().and_then(|principal| {
            let store = self.store.borrow();
            store
                .registry
                .policy(principal)
                .map(|policy| policy.with_audit(store.log.clone(), info))
        })
    }
    pub(crate) fn authorize(&self, args: &[&[u8]]) -> Option<Reply> {
        self.authorize_context(args, super::log::Context::Toplevel)
    }
    pub(crate) fn authorize_context(
        &self,
        args: &[&[u8]],
        context: super::log::Context,
    ) -> Option<Reply> {
        self.authorize_with_info(args, context, || self.client_info.clone())
    }
    pub(crate) fn authorize_with_info(
        &self,
        args: &[&[u8]],
        context: super::log::Context,
        info: impl FnOnce() -> Vec<u8>,
    ) -> Option<Reply> {
        let error = self.check_authorize(args)?;
        if self.authenticated() {
            if let Some(policy) = self.policy_with_info(&info()) {
                policy.record_denial(args, context);
            }
        }
        Some(error)
    }
    pub(crate) fn check_authorize(&self, args: &[&[u8]]) -> Option<Reply> {
        if [b"AUTH".as_slice(), b"HELLO", b"RESET", b"QUIT"]
            .iter()
            .any(|name| args[0].eq_ignore_ascii_case(name))
        {
            return None;
        }
        if self.deauthenticated {
            return Some(Reply::Error("NOAUTH Authentication required."));
        }
        let store = self.store.borrow();
        // Preserve the bootstrap default profile for extension commands. Other
        // profiles must explicitly grant them; native +@all does not imply them.
        if args[0]
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"PGFLARO."))
            && self.authenticated()
            && store.require_unrestricted().is_ok()
        {
            return None;
        }
        let Some(principal) = &self.principal else {
            return Some(Reply::Error("NOAUTH Authentication required."));
        };
        let extension = args[0]
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"PGFLARO."));
        if (!extension && store.registry.unrestricted(principal))
            || store.registry.allows(principal, args)
        {
            return None;
        }
        match store.registry.policy(principal) {
            Some(policy) => policy.error(args),
            None => Some(Reply::Error("NOAUTH Authentication required.")),
        }
    }
    pub(crate) fn command_error(&self, args: &[&[u8]]) -> Option<Reply> {
        if args.first().is_some_and(|name| {
            name.eq_ignore_ascii_case(b"SORT") || name.eq_ignore_ascii_case(b"SORT_RO")
        }) {
            self.policy().and_then(|policy| policy.command_error(args))
        } else {
            None
        }
    }
    /// Redis continues EXEC after self-deletion using default-user permissions,
    /// but clears authentication and closes after the already-generated reply.
    pub(crate) fn detach_deleted_identity(&mut self) -> bool {
        if !self.revoked() {
            return false;
        }
        self.principal = Some(self.store.borrow().registry.default_policy_principal());
        self.deauthenticated = true;
        true
    }
    pub(crate) fn transaction_error(&self, args: &[&[u8]]) -> Option<Reply> {
        self.transaction_error_with_info(args, || self.client_info.clone())
    }
    pub(crate) fn transaction_error_with_info(
        &self,
        args: &[&[u8]],
        info: impl FnOnce() -> Vec<u8>,
    ) -> Option<Reply> {
        if self.deauthenticated {
            self.policy().and_then(|policy| policy.error(args))?;
        } else {
            self.check_authorize(args)?;
        }
        if let Some(policy) = self.policy_with_info(&info()) {
            policy.record_denial(args, super::log::Context::Multi);
        }
        let reason = if self
            .policy()
            .is_some_and(|policy| policy.command_allowed(args))
        {
            "no permission to touch the specified keys"
        } else {
            "no permission to execute the command or subcommand"
        };
        Some(Reply::OwnedError(format!("NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: {reason}")))
    }
}
