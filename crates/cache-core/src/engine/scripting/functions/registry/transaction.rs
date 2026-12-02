//! Owner-thread catalog rollback without recompiling surviving Lua callbacks.
use super::{Library, Registry};
use crate::{
    engine::{
        scripting::{execution, limits},
        Engine, Mutations,
    },
    protocol::Reply,
};
use std::collections::BTreeMap;

pub(in crate::engine::scripting) struct Snapshot {
    function_count: usize,
    libraries: BTreeMap<Vec<u8>, Library>,
    owners: BTreeMap<Vec<u8>, (Vec<u8>, Vec<u8>)>,
}

pub(in crate::engine::scripting) struct CatalogTransaction<'a> {
    registry: &'a mut Registry,
    before: Option<Snapshot>,
    changed: bool,
}

impl Registry {
    pub fn checkpoint(&self) -> Snapshot {
        Snapshot {
            function_count: self.function_count,
            libraries: self.libraries.clone(),
            owners: self.owners.clone(),
        }
    }
    pub fn rollback(&mut self, before: Snapshot) {
        self.function_count = before.function_count;
        self.libraries = before.libraries;
        self.owners = before.owners;
    }
    pub fn begin_catalog_transaction(&mut self) -> CatalogTransaction<'_> {
        let before = self.checkpoint();
        CatalogTransaction {
            registry: self,
            before: Some(before),
            changed: false,
        }
    }
}

impl CatalogTransaction<'_> {
    pub fn manage(&mut self, args: &[&[u8]]) -> mlua::Result<Reply> {
        self.registry.manage(args, |_| {
            self.changed = true;
            Ok(())
        })
    }

    pub fn execute(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&crate::cluster::Cluster, bool)>,
        now: i64,
        run: execution::Run<'_>,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Result<Reply, limits::Error> {
        self.registry
            .execute_serviced(engine, args, cluster, now, run, submit)
    }

    /// The eventual EXEC coordinator must admit this payload and its data batch
    /// atomically. This guard only owns catalog rollback, never engine rollback.
    /// None means no catalog mutation occurred, not an empty catalog.
    pub fn commit(
        mut self,
        admit: impl FnOnce(Option<Vec<u8>>) -> Result<(), Reply>,
    ) -> Result<(), Reply> {
        admit(self.changed.then(|| self.registry.dump()))?;
        self.before = None;
        Ok(())
    }
}

impl Drop for CatalogTransaction<'_> {
    fn drop(&mut self) {
        if let Some(before) = self.before.take() {
            self.registry.rollback(before);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const ORIGINAL: &[u8] = b"#!lua name=lib\nlocal n=0; redis.register_function('counter',function() n=n+1; return n end)";
    const REPLACEMENT: &[u8] =
        b"#!lua name=lib\nredis.register_function('new',function() return 99 end)";
    fn setup() -> Registry {
        let mut registry = Registry::new().unwrap();
        registry
            .load(&[b"FUNCTION", b"LOAD", ORIGINAL], |_, _| Ok(()))
            .unwrap();
        registry
    }
    fn call(tx: &mut CatalogTransaction<'_>, name: &[u8]) -> Reply {
        let cancel = std::sync::atomic::AtomicBool::new(false);
        tx.execute(
            &mut Engine::new(1024 * 1024),
            &[b"FCALL", name, b"0"],
            None,
            1000,
            execution::Run {
                limits: limits::Limits {
                    instructions: Some(100_000),
                    deadline: None,
                    cancel: &cancel,
                    policy: None,
                    control: None,
                    service: None,
                },
                service: None,
            },
            |_| panic!("pure function"),
        )
        .unwrap()
    }
    #[test]
    fn rejected_catalog_batch_restores_callbacks_without_rolling_back_upvalues() {
        let mut registry = setup();
        let before = registry.dump();
        let mut tx = registry.begin_catalog_transaction();
        assert_eq!(call(&mut tx, b"counter"), Reply::Integer(1));
        tx.manage(&[b"FUNCTION", b"LOAD", b"REPLACE", REPLACEMENT])
            .unwrap();
        assert_eq!(call(&mut tx, b"new"), Reply::Integer(99));
        tx.manage(&[b"FUNCTION", b"FLUSH"]).unwrap();
        assert_eq!(
            call(&mut tx, b"new"),
            Reply::Error("ERR Function not found")
        );
        tx.manage(&[b"FUNCTION", b"RESTORE", &before]).unwrap();
        assert_eq!(call(&mut tx, b"counter"), Reply::Integer(1));
        assert_eq!(
            tx.commit(|payload| {
                assert_eq!(payload, Some(before.clone()));
                Err(Reply::Error("MISCONF rejected"))
            }),
            Err(Reply::Error("MISCONF rejected"))
        );
        assert_eq!(registry.dump(), before);
        let mut tx = registry.begin_catalog_transaction();
        assert_eq!(call(&mut tx, b"counter"), Reply::Integer(2));
        assert_eq!(
            call(&mut tx, b"new"),
            Reply::Error("ERR Function not found")
        );
        tx.commit(|payload| {
            assert!(payload.is_none());
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn committed_catalog_has_one_final_snapshot_and_panic_restores_it() {
        let mut registry = setup();
        let mut tx = registry.begin_catalog_transaction();
        tx.manage(&[b"FUNCTION", b"DELETE", b"lib"]).unwrap();
        tx.manage(&[b"FUNCTION", b"LOAD", REPLACEMENT]).unwrap();
        let mut persisted = None;
        tx.commit(|payload| {
            persisted = payload;
            Ok(())
        })
        .unwrap();
        assert_eq!(persisted, Some(registry.dump()));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut tx = registry.begin_catalog_transaction();
            tx.manage(&[b"FUNCTION", b"FLUSH"]).unwrap();
            tx.commit(|_| panic!("injected admission panic")).unwrap();
        }));
        assert!(result.is_err());
        assert_eq!(persisted, Some(registry.dump()));
        let mut tx = registry.begin_catalog_transaction();
        assert_eq!(call(&mut tx, b"new"), Reply::Integer(99));
        tx.manage(&[b"FUNCTION", b"DELETE", b"missing"]).unwrap();
        tx.commit(|payload| {
            assert!(payload.is_none());
            Ok(())
        })
        .unwrap();
    }
}
