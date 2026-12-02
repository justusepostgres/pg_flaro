//! Publish an ACL update only after its catalog transaction is acknowledged.
use super::registry::{Error, Registry};
use crate::{acl_store::Catalog, protocol::Reply};
use std::io;

pub(crate) struct Store {
    pub(super) registry: Registry,
    pub(super) log: super::log::Shared,
    pub(super) writer: Option<crate::acl_store::Writer>,
}
impl Store {
    pub(crate) fn revision(&self) -> std::sync::Arc<()> {
        self.registry.revision.clone()
    }

    pub(super) fn set_user_reply(&mut self, name: &[u8], rules: &[&[u8]]) -> Reply {
        self.set_user(name, rules)
            .map_or_else(super::mutation_reply::error, |_| Reply::Simple("OK"))
    }
    pub(super) fn delete_users_reply(&mut self, names: &[&[u8]]) -> Reply {
        self.delete_users(names)
            .map_or_else(super::mutation_reply::error, |count| {
                Reply::Integer(count as i64)
            })
    }

    pub fn memory() -> Self {
        Self {
            registry: Registry::default(),
            log: Default::default(),
            writer: None,
        }
    }

    pub fn restore(catalog: Catalog) -> io::Result<Self> {
        let mut registry = Registry::default();
        if let Some(payload) = catalog.initial {
            registry.recover(&payload).map_err(|reason| {
                io::Error::other(format!("invalid stored ACL catalog: {reason}"))
            })?;
        }
        Ok(Self {
            registry,
            log: Default::default(),
            writer: Some(catalog.writer),
        })
    }
    pub(super) fn set_user(&mut self, name: &[u8], rules: &[&[u8]]) -> Result<(), Error> {
        let writer = &mut self.writer;
        self.registry
            .set_user(name, rules, |next| persist(writer, next))
    }
    pub(super) fn delete_users(&mut self, names: &[&[u8]]) -> Result<usize, Error> {
        let writer = &mut self.writer;
        self.registry
            .delete_users(names, |next| persist(writer, next))
    }
    pub fn is_uncertain(&self) -> bool {
        self.writer
            .as_ref()
            .is_some_and(crate::acl_store::Writer::is_uncertain)
    }
    /// Exact bootstrap policy check for extension commands lacking ACL metadata.
    pub fn require_unrestricted(&self) -> io::Result<()> {
        if !self.registry.default_profile() {
            return Err(io::Error::other(
                "stored ACL policy requires listener enforcement",
            ));
        }
        Ok(())
    }
}
fn persist(writer: &mut Option<crate::acl_store::Writer>, next: &Registry) -> Result<(), Reply> {
    let payload = next
        .snapshot()
        .map_err(|_| Reply::Error("ERR cannot serialize ACL catalog"))?;
    let Some(writer) = writer else {
        return Ok(());
    };
    writer
        .save(payload)
        .map_err(|_| Reply::Error("MISCONF cannot persist ACL catalog"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acknowledged_catalog_restores_credentials_and_permissions() {
        let (catalog, receiver) = crate::acl_store::channel(None);
        let mut store = Store::restore(catalog).unwrap();
        store.require_unrestricted().unwrap();
        let payload = std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let request = receiver.recv().unwrap();
                assert!(request.data.is_none());
                let payload = request.payload;
                request.done.send(()).unwrap();
                payload
            });
            store
                .set_user(b"alice", &[b"on", b">secret", b"+get", b"~a*"])
                .unwrap();
            worker.join().unwrap()
        });
        assert!(store.require_unrestricted().is_err());
        let old = store.registry.authenticate(b"alice", b"secret").unwrap();
        let (catalog, receiver) = crate::acl_store::channel(Some(payload));
        let mut restored = Store::restore(catalog).unwrap();
        assert!(restored.registry.current_user(&old).is_none());
        let principal = restored.registry.authenticate(b"alice", b"secret").unwrap();
        assert!(restored.registry.allows(&principal, &[b"GET", b"abc"]));
        assert!(!restored
            .registry
            .allows(&principal, &[b"SET", b"abc", b"v"]));
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let request = receiver.recv().unwrap();
                let mut recovered = Registry::default();
                recovered.recover(&request.payload).unwrap();
                assert!(recovered.user(b"alice").is_none());
                request.done.send(()).unwrap();
            });
            assert_eq!(restored.delete_users(&[b"alice"]).unwrap(), 1);
            worker.join().unwrap();
        });
        assert!(restored.registry.current_user(&principal).is_none());
        restored.require_unrestricted().unwrap();
    }
    #[test]
    fn failed_writes_do_not_publish_and_uncertain_commit_requires_restart() {
        let (catalog, receiver) = crate::acl_store::channel(None);
        let mut store = Store::restore(catalog).unwrap();
        drop(receiver);
        assert!(store.set_user(b"alice", &[b"on", b"nopass"]).is_err());
        assert!(store.registry.user(b"alice").is_none());
        assert!(!store.is_uncertain());
        let (catalog, receiver) = crate::acl_store::channel(None);
        let mut store = Store::restore(catalog).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                drop(receiver.recv().unwrap());
            });
            assert!(store.set_user(b"alice", &[b"on", b"nopass"]).is_err());
        });
        assert!(store.is_uncertain());
        assert!(store.registry.user(b"alice").is_none());
        assert!(store.set_user(b"bob", &[b"on", b"nopass"]).is_err());
    }
}
