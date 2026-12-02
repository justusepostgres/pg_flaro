//! Function source catalog is WAL-logged independently of cache entry layout.
use pgrx::{bgworkers::BackgroundWorker, prelude::*};

pub fn load() -> Option<Vec<u8>> {
    BackgroundWorker::transaction(|| {
        Spi::run("SET LOCAL synchronous_commit=on").unwrap();
        Spi::run("CREATE TABLE IF NOT EXISTS cache_store.function_libraries (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), payload bytea NOT NULL)").expect("Function catalog table");
        Spi::run("REVOKE ALL ON cache_store.function_libraries FROM PUBLIC").unwrap();
        Spi::get_one::<Vec<u8>>(
            "SELECT (SELECT payload FROM cache_store.function_libraries WHERE singleton)",
        )
        .expect("read Function catalog")
    })
}
pub fn save(
    request: pg_cache_core::function_store::Save,
    store: &mut crate::storage::Store,
    metrics: &pg_cache_core::metrics::PersistenceMetrics,
    committed: &std::sync::atomic::AtomicU64,
) {
    use std::sync::atomic::Ordering;
    let mut writes = pg_cache_core::server::PendingWrites::default();
    if let Some(batch) = request.data {
        assert_eq!(
            batch.sequence.checked_sub(1),
            Some(committed.load(Ordering::Acquire)),
            "Function commit overtook earlier writes"
        );
        writes.push(batch);
    }
    store.persist_with_catalog(
        &writes,
        metrics,
        crate::storage::CatalogUpdates {
            functions: Some(&request.payload),
            acl: request.acl.as_deref(),
        },
    );
    if let Some(sequence) = writes.sequence() {
        committed.store(sequence, Ordering::Release);
    }
    drop(writes);
    let _ = request.done.send(());
}

/// Caller owns the PostgreSQL transaction, including commit acknowledgement.
/// Keeping this free of a nested transaction lets EXEC persist its data and
/// catalog together, including the journal's successful append attempt.
pub(crate) fn save_in_transaction(payload: &[u8]) {
    Spi::run("SET LOCAL synchronous_commit=on").unwrap();
    Spi::run_with_args("INSERT INTO cache_store.function_libraries (singleton,payload) VALUES (true,$1) ON CONFLICT (singleton) DO UPDATE SET payload=EXCLUDED.payload",&[payload.into()]).expect("persist Function catalog");
}
