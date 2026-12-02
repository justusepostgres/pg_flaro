//! Speculative ACL state for EXEC. Dropping the scope never publishes changes.
use super::{connection::Connection, persistence::Store};
use crate::{acl_store::Writer, protocol::Reply};
use std::{cell::RefCell, rc::Rc, sync::Arc};

pub(crate) struct Transaction {
    origin: super::Shared,
    revision: Arc<()>,
    pub(crate) connection: Connection,
}
impl Transaction {
    pub(super) fn begin(connection: &Connection) -> Result<Self, Reply> {
        let origin = connection.store.borrow();
        if origin.is_uncertain() {
            return Err(Reply::Error(
                "MISCONF ACL catalog commit uncertain; restart required",
            ));
        }
        Ok(Self {
            origin: connection.store.clone(),
            revision: origin.registry.revision.clone(),
            connection: Connection {
                store: Rc::new(RefCell::new(Store {
                    registry: origin.registry.clone(),
                    log: origin.log.clone(),
                    writer: None,
                })),
                principal: connection.principal.clone(),
                deauthenticated: connection.deauthenticated,
                client_info: connection.client_info.clone(),
            },
        })
    }

    /// Admission must commit all transaction data/catalogs before returning Ok.
    /// It is also invoked when ACLs are unchanged, so other EXEC writes can commit.
    /// The returned connection retains speculative AUTH but reads live policy.
    pub(crate) fn commit(
        self,
        admit: impl FnOnce(Option<Vec<u8>>, Option<&mut Writer>) -> Result<(), Reply>,
    ) -> Result<Connection, Reply> {
        let mut origin = self.origin.borrow_mut();
        if origin.is_uncertain() || !Arc::ptr_eq(&origin.registry.revision, &self.revision) {
            return Err(Reply::Error(
                "MISCONF ACL catalog changed during transaction",
            ));
        }
        let staged = self.connection.store.borrow();
        let changed = !Arc::ptr_eq(&staged.registry.revision, &self.revision);
        let payload = if changed {
            Some(
                staged
                    .registry
                    .snapshot()
                    .map_err(|_| Reply::Error("ERR cannot serialize ACL catalog"))?,
            )
        } else {
            None
        };
        admit(payload, origin.writer.as_mut())?;
        if changed {
            origin.registry = staged.registry.clone();
        }
        drop(origin);
        Ok(Connection {
            store: self.origin,
            principal: self.connection.principal,
            deauthenticated: self.connection.deauthenticated,
            client_info: self.connection.client_info,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn setup() -> Connection {
        let connection = Connection::testing();
        connection.set_user(b"alice", &[b"on", b">secret", b"+get", b"~*"]);
        connection
    }
    fn update(transaction: &Transaction, name: &[u8], rules: &[&[u8]]) {
        assert_eq!(
            transaction
                .connection
                .store
                .borrow_mut()
                .set_user_reply(name, rules),
            Reply::Simple("OK")
        );
    }
    #[test]
    fn staged_auth_and_permissions_publish_only_after_admission() {
        let mut live = setup();
        live.authenticate(b"alice", b"secret");
        let mut scope = live.begin_transaction().unwrap();
        update(&scope, b"alice", &[b"+set"]);
        update(&scope, b"bob", &[b"on", b"nopass", b"+ping"]);
        assert!(scope
            .connection
            .authorize(&[b"SET", b"key", b"value"])
            .is_none());
        assert!(live.authorize(&[b"SET", b"key", b"value"]).is_some());
        scope.connection.authenticate(b"bob", b"");
        let result = scope
            .commit(|payload, writer| {
                assert!(payload.is_some());
                assert!(writer.is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(result.username(), Some(b"bob".as_slice()));
        assert_eq!(live.username(), Some(b"alice".as_slice()));
        assert!(live.authorize(&[b"SET", b"key", b"value"]).is_none());
        assert!(result.authenticated());
    }
    #[test]
    fn discarded_and_failed_scopes_preserve_live_identity_and_policy() {
        let mut live = setup();
        live.authenticate(b"alice", b"secret");
        let before = live.store.borrow().registry.snapshot().unwrap();
        for failure in [false, true] {
            let scope = live.begin_transaction().unwrap();
            scope
                .connection
                .store
                .borrow_mut()
                .delete_users_reply(&[b"alice"]);
            assert!(scope.connection.revoked());
            assert!(!live.revoked());
            if failure {
                assert!(scope
                    .commit(|_, _| Err(Reply::Error("MISCONF rejected")))
                    .is_err());
            } else {
                drop(scope);
            }
            assert_eq!(live.store.borrow().registry.snapshot().unwrap(), before);
            assert!(!live.revoked());
        }
    }
    #[test]
    fn recreation_with_identical_bytes_still_revokes_old_connections() {
        let mut live = setup();
        live.authenticate(b"alice", b"secret");
        let before = live.store.borrow().registry.snapshot().unwrap();
        let scope = live.begin_transaction().unwrap();
        scope
            .connection
            .store
            .borrow_mut()
            .delete_users_reply(&[b"alice"]);
        update(&scope, b"alice", &[b"on", b">secret", b"+get", b"~*"]);
        let result = scope
            .commit(|payload, _| {
                assert_eq!(payload.unwrap(), before);
                Ok(())
            })
            .unwrap();
        assert!(live.revoked());
        assert!(result.revoked());
    }
    #[test]
    fn stale_scope_cannot_overwrite_a_newer_catalog() {
        let live = setup();
        let scope = live.begin_transaction().unwrap();
        update(&scope, b"alice", &[b"+set"]);
        live.set_user(b"bob", &[b"on", b"nopass"]);
        assert!(scope
            .commit(|_, _| panic!("stale scope reached admission"))
            .is_err());
        assert!(live.store.borrow().registry.user(b"bob").is_some());
        let mut alice = live.clone();
        alice.authenticate(b"alice", b"secret");
        assert!(alice.authorize(&[b"SET", b"k", b"v"]).is_some());
    }
    #[test]
    fn durable_scope_sends_one_snapshot_and_waits_for_acknowledgement() {
        let (catalog, receiver) = crate::acl_store::channel(None);
        let live = Connection::new(Rc::new(RefCell::new(Store::restore(catalog).unwrap())));
        let scope = live.begin_transaction().unwrap();
        update(&scope, b"alice", &[b"on", b">secret", b"+get", b"~*"]);
        update(&scope, b"bob", &[b"on", b"nopass"]);
        assert!(receiver.try_recv().is_err());
        std::thread::scope(|threads| {
            threads.spawn(move || {
                let request = receiver.recv().unwrap();
                let mut registry = super::super::registry::Registry::default();
                registry.recover(&request.payload).unwrap();
                assert!(registry.authenticate(b"alice", b"secret").is_some());
                assert!(registry.user(b"bob").is_some());
                assert!(request.data.is_none());
                request.done.send(()).unwrap();
                assert!(receiver.try_recv().is_err());
            });
            scope
                .commit(|payload, writer| {
                    writer
                        .unwrap()
                        .save(payload.unwrap())
                        .map_err(|_| Reply::Error("MISCONF test persistence failure"))
                })
                .unwrap();
        });
        assert!(live.store.borrow().registry.user(b"bob").is_some());
        let unchanged = live.begin_transaction().unwrap();
        unchanged
            .connection
            .store
            .borrow_mut()
            .delete_users_reply(&[b"absent"]);
        unchanged
            .commit(|payload, _| {
                assert!(payload.is_none());
                Ok(())
            })
            .unwrap();
    }
    #[test]
    fn uncertain_durable_commit_keeps_live_policy_and_rejects_new_scopes() {
        let (catalog, receiver) = crate::acl_store::channel(None);
        let live = Connection::new(Rc::new(RefCell::new(Store::restore(catalog).unwrap())));
        let scope = live.begin_transaction().unwrap();
        update(&scope, b"alice", &[b"on", b"nopass"]);
        std::thread::scope(|threads| {
            threads.spawn(move || drop(receiver.recv().unwrap()));
            assert!(scope
                .commit(|payload, writer| writer
                    .unwrap()
                    .save(payload.unwrap())
                    .map_err(|_| Reply::Error("MISCONF uncertain")))
                .is_err());
        });
        assert!(live.store.borrow().is_uncertain());
        assert!(live.store.borrow().registry.user(b"alice").is_none());
        assert!(live.begin_transaction().is_err());
    }
}
