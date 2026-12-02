//! Separate synchronous handoff after earlier write-behind data has committed.
use super::*;

impl Sink {
    /// The coordinator must call barrier on the pre-transaction engine first.
    /// This batch bypasses coalescing and remains reserved until the worker drops
    /// it after commit. On uncertain acknowledgement the caller must stop serving.
    pub(crate) fn commit_catalog(
        &mut self,
        mutations: Mutations,
        payload: Vec<u8>,
        writer: &mut crate::function_store::Writer,
    ) -> io::Result<()> {
        self.commit_catalogs(mutations, payload, None, writer)
    }

    pub(crate) fn commit_catalogs(
        &mut self,
        mutations: Mutations,
        payload: Vec<u8>,
        acl: Option<Vec<u8>>,
        writer: &mut crate::function_store::Writer,
    ) -> io::Result<()> {
        if !self.staged.is_empty() || self.committed.load(Ordering::Acquire) < self.accepted {
            return Err(io::Error::other(
                "Function commit requires a completed persistence barrier",
            ));
        }
        let ready: Vec<_> = mutations
            .iter()
            .filter(|mutation| {
                self.track_ready
                    && mutation
                        .entry
                        .as_ref()
                        .is_some_and(|entry| matches!(entry.value.kind(), 2 | 4))
            })
            .map(|mutation| mutation.key.clone())
            .collect();
        if mutations.is_empty() {
            return writer.save_catalogs(payload, acl, None);
        }
        let sequence = self
            .accepted
            .checked_add(1)
            .filter(|sequence| *sequence <= i64::MAX as u64)
            .ok_or_else(|| io::Error::other("persistence sequence exhausted"))?;
        let bytes = mutations
            .iter()
            .try_fold(0usize, |bytes, mutation| {
                bytes.checked_add(mutation.bytes())
            })
            .ok_or_else(|| io::Error::other("persistence batch size overflow"))?;
        self.pending
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |pending| {
                pending
                    .checked_add(bytes)
                    .filter(|pending| *pending <= self.pending_limit)
            })
            .map_err(|_| io::Error::other("persistence backlog full or unavailable"))?;
        let batch = Batch {
            sequence,
            mutations: mutations.into_vec(),
            bytes,
            pending: self.pending.clone(),
        };
        writer.save_catalogs(payload, acl, Some(batch))?;
        self.accepted = sequence;
        self.ready_collections.extend(ready);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn mutation(value: &[u8]) -> Mutations {
        smallvec::smallvec![Mutation {
            key: b"key".as_slice().into(),
            entry: Some(crate::engine::Entry {
                value: value.to_vec().into(),
                expires_at_ms: None,
            })
        }]
    }
    #[test]
    fn barrier_and_catalog_handoff_preserve_order_and_reservations() {
        for coalescing in [false, true] {
            let (mut sink, receiver) = channel_mode(0, coalescing);
            let (mut catalog, saves) = crate::function_store::channel(None);
            assert!(sink.submit(mutation(b"earlier")));
            assert!(sink
                .commit_catalog(mutation(b"atomic"), vec![1], &mut catalog.writer)
                .is_err());
            assert!(saves.try_recv().is_err());
            let committed = sink.committed.clone();
            let pending = sink.pending.clone();
            std::thread::scope(|scope| {
                let worker = scope.spawn(move || {
                    let batch = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert_eq!(batch.sequence, 1);
                    assert_eq!(batch.mutations.len(), 1);
                    assert_eq!(batch.mutations[0].key.as_ref(), b"key");
                    assert_eq!(batch.mutations[0].entry, mutation(b"earlier")[0].entry);
                    drop(batch);
                    committed.store(1, Ordering::Release);
                    let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert_eq!(request.payload, vec![1]);
                    let batch = request.data.unwrap();
                    assert_eq!(batch.sequence, 2);
                    assert_eq!(batch.mutations.len(), 1);
                    assert_eq!(batch.mutations[0].key.as_ref(), b"key");
                    assert_eq!(batch.mutations[0].entry, mutation(b"atomic")[0].entry);
                    assert_eq!(pending.load(Ordering::Relaxed), batch.accounted_bytes());
                    drop(batch);
                    committed.store(2, Ordering::Release);
                    request.done.send(()).unwrap();
                });
                sink.barrier(&Engine::new(1024)).unwrap();
                sink.commit_catalog(mutation(b"atomic"), vec![1], &mut catalog.writer)
                    .unwrap();
                worker.join().unwrap();
            });
            assert_eq!(sink.accepted, 2);
            assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        }
    }
    #[test]
    fn combined_catalogs_share_one_acknowledgement_with_or_without_data() {
        for with_data in [false, true] {
            let (mut sink, _receiver) = channel(7);
            let (mut catalog, saves) = crate::function_store::channel(None);
            let committed = sink.committed.clone();
            std::thread::scope(|scope| {
                let worker = scope.spawn(move || {
                    let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                    assert_eq!(request.payload, vec![0, 255, 1]);
                    assert_eq!(request.acl, Some(vec![255, 0, 2]));
                    assert_eq!(request.data.is_some(), with_data);
                    if let Some(batch) = request.data {
                        assert_eq!(batch.sequence, 8);
                        assert_eq!(batch.mutations[0].entry, mutation(b"atomic")[0].entry);
                        drop(batch);
                        committed.store(8, Ordering::Release);
                    }
                    request.done.send(()).unwrap();
                    assert!(saves.try_recv().is_err());
                });
                sink.commit_catalogs(
                    if with_data {
                        mutation(b"atomic")
                    } else {
                        Mutations::new()
                    },
                    vec![0, 255, 1],
                    Some(vec![255, 0, 2]),
                    &mut catalog.writer,
                )
                .unwrap();
                worker.join().unwrap();
            });
            assert_eq!(sink.accepted, if with_data { 8 } else { 7 });
            assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn unacknowledged_combined_commit_poisoning_prevents_replay() {
        let (mut sink, _receiver) = channel(7);
        let (mut catalog, saves) = crate::function_store::channel(None);
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(request.acl.is_some());
                drop(request);
                assert!(saves.recv_timeout(Duration::from_millis(20)).is_err());
            });
            assert!(sink
                .commit_catalogs(
                    mutation(b"atomic"),
                    vec![1],
                    Some(vec![2]),
                    &mut catalog.writer
                )
                .is_err());
            assert!(catalog.writer.is_uncertain());
            assert_eq!(sink.accepted, 7);
            assert!(sink
                .commit_catalogs(
                    mutation(b"retry"),
                    vec![1],
                    Some(vec![2]),
                    &mut catalog.writer
                )
                .is_err());
            assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        });
    }

    #[test]
    fn disconnected_catalog_writer_releases_batch_without_advancing_sequence() {
        let (mut sink, _receiver) = channel(7);
        let (mut catalog, saves) = crate::function_store::channel(None);
        drop(saves);
        assert!(sink
            .commit_catalog(mutation(b"value"), vec![], &mut catalog.writer)
            .is_err());
        assert_eq!(sink.accepted, 7);
        assert_eq!(sink.pending.load(Ordering::Relaxed), 0);
        assert!(!catalog.writer.is_uncertain());
    }
    #[test]
    fn limits_reject_before_handoff_and_catalog_only_commit_keeps_data_sequence() {
        let (mut small, _receiver) = channel_with_limit(0, false, 1);
        let (mut catalog, saves) = crate::function_store::channel(None);
        assert!(small
            .commit_catalog(mutation(b"value"), vec![1], &mut catalog.writer)
            .is_err());
        assert_eq!(small.pending.load(Ordering::Relaxed), 0);
        assert!(saves.try_recv().is_err());
        let (mut exhausted, _receiver) = channel(i64::MAX as u64);
        assert!(exhausted
            .commit_catalog(mutation(b"value"), vec![1], &mut catalog.writer)
            .is_err());
        assert!(saves.try_recv().is_err());
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let request = saves.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(request.data.is_none());
                assert_eq!(request.payload, vec![1]);
                request.done.send(()).unwrap();
            });
            exhausted
                .commit_catalog(Mutations::new(), vec![1], &mut catalog.writer)
                .unwrap();
            worker.join().unwrap();
        });
        assert_eq!(exhausted.accepted, i64::MAX as u64);
    }
}
