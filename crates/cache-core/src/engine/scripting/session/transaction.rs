//! Session-wide catalog staging: ordinary execution still uses the same runtimes.
use super::super::functions::registry::{Registry, Snapshot};
use super::*;
use std::ops::{Deref, DerefMut};

pub(crate) struct Transaction<'a> {
    session: &'a mut Session,
    before: Option<Snapshot>,
}
impl Session {
    pub(crate) fn begin_catalog_transaction(&mut self) -> Result<Transaction<'_>, Reply> {
        if self.catalog_staging {
            return Err(Reply::Error("ERR nested Function catalog transaction"));
        }
        if self
            .function_writer
            .as_ref()
            .is_some_and(|writer| writer.is_uncertain())
        {
            return Err(Reply::Error(
                "MISCONF Function catalog commit uncertain; restart required",
            ));
        }
        if self.functions.is_none() {
            self.functions =
                Some(Registry::new().map_err(|error| failure(limits::Error::Lua(error)))?);
        }
        let before = self.functions.as_ref().unwrap().checkpoint();
        self.catalog_staging = true;
        self.catalog_changed = false;
        Ok(Transaction {
            session: self,
            before: Some(before),
        })
    }
}
impl Transaction<'_> {
    /// The coordinator supplies the combined data/catalog admission operation.
    /// Only successful admission publishes the catalog permanently.
    pub(crate) fn commit(
        mut self,
        admit: impl FnOnce(
            Option<Vec<u8>>,
            Option<&mut crate::function_store::Writer>,
        ) -> Result<(), Reply>,
    ) -> Result<(), Reply> {
        let payload = self
            .session
            .catalog_changed
            .then(|| self.session.functions.as_ref().unwrap().dump());
        admit(payload, self.session.function_writer.as_mut())?;
        self.before = None;
        Ok(())
    }
}
impl Deref for Transaction<'_> {
    type Target = Session;
    fn deref(&self) -> &Session {
        self.session
    }
}
impl DerefMut for Transaction<'_> {
    fn deref_mut(&mut self) -> &mut Session {
        self.session
    }
}
impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if let Some(before) = self.before.take() {
            self.session.functions.as_mut().unwrap().rollback(before);
        }
        self.session.catalog_staging = false;
        self.session.catalog_changed = false;
        if self
            .session
            .function_writer
            .as_ref()
            .is_some_and(|writer| writer.is_uncertain())
        {
            self.session
                .stop
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const ORIGINAL: &[u8] =
        b"#!lua name=lib\nlocal n=0; redis.register_function('f',function() n=n+1; return n end)";
    const REPLACEMENT: &[u8] =
        b"#!lua name=lib\nredis.register_function('g',function() return 99 end)";
    #[test]
    fn one_final_admission_controls_catalog_data_and_script_cache() {
        for write_data in [false, true] {
            for accept in [false, true] {
                let mut session = Session::default();
                let mut engine = Engine::new(1024 * 1024);
                let transaction =
                    std::cell::RefCell::new(Some(session.begin_catalog_transaction().unwrap()));
                let mut admissions = 0;
                let mut sha = Vec::new();
                let result = engine.transact_with_final_admission(
                    |staged, admit| {
                        let reply = transaction
                            .borrow_mut()
                            .as_mut()
                            .unwrap()
                            .manage_functions(&[b"FUNCTION", b"LOAD", ORIGINAL]);
                        assert_eq!(reply, Reply::Bulk(Some(b"lib".to_vec())));
                        let Reply::Bulk(Some(digest)) =
                            staged.execute(&[b"SCRIPT", b"LOAD", b"return 42"], 1000, &mut *admit)
                        else {
                            panic!("script load")
                        };
                        sha = digest;
                        if write_data {
                            assert_eq!(
                                staged.execute(&[b"SET", b"key", b"first"], 1000, &mut *admit),
                                Reply::Simple("OK")
                            );
                            assert_eq!(
                                staged.execute(&[b"SET", b"key", b"final"], 1000, &mut *admit),
                                Reply::Simple("OK")
                            );
                        }
                        vec![reply]
                    },
                    |mutations| {
                        admissions += 1;
                        assert_eq!(mutations.len(), usize::from(write_data));
                        if write_data {
                            assert_eq!(mutations[0].key.as_ref(), b"key");
                            assert_eq!(
                                mutations[0].entry.as_ref().unwrap().value.as_ref(),
                                b"final"
                            );
                        }
                        transaction
                            .borrow_mut()
                            .take()
                            .unwrap()
                            .commit(|payload, writer| {
                                assert!(payload.is_some());
                                assert!(writer.is_none());
                                if accept {
                                    Ok(())
                                } else {
                                    Err(Reply::Error("MISCONF rejected"))
                                }
                            })
                            .is_ok()
                    },
                );
                drop(transaction);
                assert_eq!(admissions, 1);
                assert_eq!(result.is_ok(), accept);
                assert_eq!(
                    engine.execute(&[b"GET", b"key"], 1000, |_| true),
                    Reply::Bulk((accept && write_data).then(|| b"final".to_vec()))
                );
                assert_eq!(
                    engine.execute(&[b"SCRIPT", b"EXISTS", &sha], 1000, |_| true),
                    Reply::Array(vec![Reply::Integer(i64::from(accept))])
                );
                assert_eq!(
                    session.execute(&mut engine, &[b"FCALL", b"f", b"0"], None, 1000, |_| true),
                    if accept {
                        Reply::Integer(1)
                    } else {
                        Reply::Error("ERR Function not found")
                    }
                );
            }
        }
    }
    #[test]
    fn panic_discards_staged_catalog_and_allows_a_new_transaction() {
        let mut session = Session::default();
        session.manage_functions(&[b"FUNCTION", b"LOAD", ORIGINAL]);
        let before = session.manage_functions(&[b"FUNCTION", b"DUMP"]);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut transaction = session.begin_catalog_transaction().unwrap();
            transaction.manage_functions(&[b"FUNCTION", b"FLUSH"]);
            transaction
                .commit(|_, _| panic!("injected commit failure"))
                .unwrap();
        }));
        assert!(result.is_err());
        assert_eq!(session.manage_functions(&[b"FUNCTION", b"DUMP"]), before);
        session
            .begin_catalog_transaction()
            .unwrap()
            .commit(|payload, _| {
                assert!(payload.is_none());
                Ok(())
            })
            .unwrap();
    }
    #[test]
    fn staging_defers_storage_and_rollback_preserves_original_callback_state() {
        let (catalog, receiver) = crate::function_store::channel(None);
        let mut session = Session::default();
        session.restore_functions(catalog).unwrap();
        let mut engine = Engine::new(1024 * 1024);
        let mut transaction = session.begin_catalog_transaction().unwrap();
        assert!(transaction.begin_catalog_transaction().is_err());
        let (catalog, _receiver) = crate::function_store::channel(None);
        assert!(transaction.restore_functions(catalog).is_err());
        transaction.manage_functions(&[b"FUNCTION", b"LOAD", ORIGINAL]);
        assert!(receiver.try_recv().is_err());
        let mut initial = None;
        transaction
            .commit(|payload, _| {
                initial = payload;
                Ok(())
            })
            .unwrap();
        let mut transaction = session.begin_catalog_transaction().unwrap();
        assert_eq!(
            transaction.execute(&mut engine, &[b"FCALL", b"f", b"0"], None, 1000, |_| true),
            Reply::Integer(1)
        );
        transaction.manage_functions(&[b"FUNCTION", b"LOAD", b"REPLACE", REPLACEMENT]);
        assert_eq!(
            transaction.execute(&mut engine, &[b"FCALL", b"g", b"0"], None, 1000, |_| true),
            Reply::Integer(99)
        );
        assert_eq!(
            transaction.execute(
                &mut engine,
                &[b"EVAL", b"return 42", b"0"],
                None,
                1000,
                |_| true
            ),
            Reply::Integer(42)
        );
        assert!(transaction
            .commit(|payload, _| {
                assert_ne!(payload, initial);
                Err(Reply::Error("MISCONF rejected"))
            })
            .is_err());
        assert_eq!(
            session.execute(&mut engine, &[b"FCALL", b"f", b"0"], None, 1000, |_| true),
            Reply::Integer(2)
        );
        assert_eq!(
            session.manage_functions(&[b"FUNCTION", b"DUMP"]),
            Reply::Bulk(initial)
        );
        assert!(!session.catalog_staging);
        assert!(receiver.try_recv().is_err());
    }
    #[test]
    fn lost_commit_acknowledgement_rolls_back_catalog_and_stops_session() {
        let (catalog, receiver) = crate::function_store::channel(None);
        let mut session = Session::default();
        session.restore_functions(catalog).unwrap();
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let request = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
                drop(request.done);
            });
            let mut transaction = session.begin_catalog_transaction().unwrap();
            transaction.manage_functions(&[b"FUNCTION", b"LOAD", ORIGINAL]);
            assert!(transaction
                .commit(|payload, writer| writer
                    .unwrap()
                    .save(payload.unwrap())
                    .map_err(|_| Reply::Error("MISCONF uncertain")))
                .is_err());
            worker.join().unwrap();
        });
        assert!(session.stop.load(std::sync::atomic::Ordering::Acquire));
        assert!(session.begin_catalog_transaction().is_err());
        assert!(!session.catalog_staging);
    }
}
