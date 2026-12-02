//! WAL-logged ACL metadata; permission changes require durable acknowledgement.
use pgrx::{bgworkers::BackgroundWorker, prelude::*};

pub fn load() -> Option<Vec<u8>> {
    BackgroundWorker::transaction(|| {
        Spi::run("SET LOCAL synchronous_commit=on").unwrap();
        Spi::run("CREATE TABLE IF NOT EXISTS cache_store.acl_catalog (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), payload bytea NOT NULL)").expect("ACL catalog table");
        Spi::run("REVOKE ALL ON cache_store.acl_catalog FROM PUBLIC").unwrap();
        Spi::get_one::<Vec<u8>>(
            "SELECT (SELECT payload FROM cache_store.acl_catalog WHERE singleton)",
        )
        .expect("read ACL catalog")
    })
}
pub fn save(
    request: pg_cache_core::acl_store::Save,
    store: &mut crate::storage::Store,
    metrics: &pg_cache_core::metrics::PersistenceMetrics,
    committed: &std::sync::atomic::AtomicU64,
) {
    use std::sync::atomic::Ordering;
    assert!(request.acl.is_none(), "nested ACL catalog update");
    let mut writes = pg_cache_core::server::PendingWrites::default();
    if let Some(batch) = request.data {
        assert_eq!(
            batch.sequence.checked_sub(1),
            Some(committed.load(Ordering::Acquire)),
            "ACL commit overtook earlier writes"
        );
        writes.push(batch);
    }
    store.persist_with_catalog(
        &writes,
        metrics,
        crate::storage::CatalogUpdates {
            functions: None,
            acl: Some(&request.payload),
        },
    );
    if let Some(sequence) = writes.sequence() {
        committed.store(sequence, Ordering::Release);
    }
    drop(writes);
    let _ = request.done.send(());
}

/// The caller owns the transaction and acknowledges only after commit.
pub(crate) fn save_in_transaction(payload: &[u8]) {
    Spi::run("SET LOCAL synchronous_commit=on").unwrap();
    Spi::run_with_args("INSERT INTO cache_store.acl_catalog (singleton,payload) VALUES(true,$1) ON CONFLICT(singleton) DO UPDATE SET payload=EXCLUDED.payload", &[payload.into()]).expect("persist ACL catalog");
}
