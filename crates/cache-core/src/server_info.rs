//! Server-scoped connection lifetime counters and Redis INFO sections.
mod cpu;
mod identity;
use crate::protocol::Reply;
use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc, Mutex,
};

#[derive(Clone, Copy, Default)]
pub(crate) struct Snapshot([u64; 6]);

#[derive(Default)]
pub(crate) struct Counters {
    identity: identity::Identity,
    // Keep lifetime counters monotonic so EXEC rollback can undo its own
    // increments without underflowing a concurrently reset public statistic.
    // Only INFO/reset touch this baseline; hot-path increments remain atomic.
    baseline: Mutex<Snapshot>,
    connected: AtomicU64,
    received: AtomicU64,
    rejected: AtomicU64,
    evicted: AtomicU64,
    commands: AtomicU64,
    net_input: AtomicU64,
    net_output: AtomicU64,
}
impl Counters {
    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot([
            self.commands.load(Relaxed),
            self.received.load(Relaxed),
            self.rejected.load(Relaxed),
            self.evicted.load(Relaxed),
            self.net_input.load(Relaxed),
            self.net_output.load(Relaxed),
        ])
    }
    pub(crate) fn reset_to(&self, snapshot: Snapshot) {
        *self.baseline.lock().unwrap() = snapshot;
    }
    fn since_reset(&self, staged: Option<Snapshot>) -> [u64; 6] {
        let baseline = staged.unwrap_or_else(|| *self.baseline.lock().unwrap());
        let current = self.snapshot();
        std::array::from_fn(|index| current.0[index].wrapping_sub(baseline.0[index]))
    }

    pub(crate) fn command_completed(&self) {
        self.commands.fetch_add(1, Relaxed);
    }
    pub(crate) fn undo_commands(&self, count: u64) {
        self.commands.fetch_sub(count, Relaxed);
    }
    pub(crate) fn admit(self: &Arc<Self>) -> Connection {
        self.connected.fetch_add(1, Relaxed);
        self.received.fetch_add(1, Relaxed);
        Connection {
            counters: self.clone(),
            evicted: false,
        }
    }
    pub(crate) fn reject(&self) {
        self.rejected.fetch_add(1, Relaxed);
    }
}
pub(crate) struct Connection {
    counters: Arc<Counters>,
    evicted: bool,
}
impl Connection {
    pub(crate) fn received(&self, bytes: usize) {
        self.counters.net_input.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn sent(&self, bytes: usize) {
        self.counters.net_output.fetch_add(bytes as u64, Relaxed);
    }
    pub(crate) fn evicted(&mut self) {
        self.evicted = true;
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.counters.connected.fetch_sub(1, Relaxed);
        if self.evicted {
            self.counters.evicted.fetch_add(1, Relaxed);
        }
    }
}

#[derive(Clone)]
pub(crate) struct Context {
    pub port: u16,
    pub reset: Option<Snapshot>,
    pub counters: Arc<Counters>,
    pub maxclients: usize,
    pub blocked: usize,
    pub cluster_enabled: bool,
}
impl Default for Context {
    fn default() -> Self {
        Self {
            port: 0,
            reset: None,
            counters: Arc::default(),
            maxclients: 128,
            blocked: 0,
            cluster_enabled: false,
        }
    }
}
impl Context {
    pub(crate) fn reply(
        &self,
        args: &[&[u8]],
        dataset_bytes: usize,
        maxmemory: usize,
        keyspace: impl FnOnce() -> String,
    ) -> Reply {
        let mut selected = [args.len() == 1; 7];
        for section in &args[1..] {
            let section = section.split(|byte| *byte == 0).next().unwrap_or_default();
            if [b"default".as_slice(), b"all", b"everything"]
                .iter()
                .any(|name| section.eq_ignore_ascii_case(name))
            {
                selected.fill(true);
            } else {
                for (index, name) in [
                    b"server".as_slice(),
                    b"clients",
                    b"memory",
                    b"stats",
                    b"cpu",
                    b"cluster",
                    b"keyspace",
                ]
                .iter()
                .enumerate()
                {
                    selected[index] |= section.eq_ignore_ascii_case(name);
                }
            }
        }
        let mut sections = Vec::new();
        if selected[0] {
            sections.push(
                self.counters
                    .identity
                    .report(self.cluster_enabled, self.port),
            );
        }
        if selected[1] {
            sections.push(format!(
                "# Clients\r\nconnected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\n",
                self.counters.connected.load(Relaxed),
                self.maxclients,
                self.blocked
            ));
        }
        if selected[2] {
            sections.push(format!("# Memory\r\nused_memory_dataset:{dataset_bytes}\r\nmaxmemory:{maxmemory}\r\nmaxmemory_policy:noeviction\r\n"));
        }
        if selected[3] {
            let stats = self.counters.since_reset(self.reset);
            sections.push(format!("# Stats\r\ntotal_commands_processed:{}\r\ntotal_connections_received:{}\r\nrejected_connections:{}\r\nevicted_clients:{}\r\ntotal_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n",
                stats[0], stats[1], stats[2], stats[3], stats[4], stats[5]));
        }
        if selected[4] {
            sections.push(cpu::report());
        }
        if selected[5] {
            sections.push(format!(
                "# Cluster\r\ncluster_enabled:{}\r\n",
                u8::from(self.cluster_enabled)
            ));
        }
        if selected[6] {
            sections.push(keyspace());
        }
        Reply::Verbatim {
            format: *b"txt",
            text: sections.join("\r\n").into_bytes(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn command_rollback_preserves_other_clients_and_survives_disconnect() {
        let counters = Arc::new(Counters::default());
        let first = crate::client_metrics::CommandCounter::for_server(counters.clone());
        let peer = crate::client_metrics::CommandCounter::for_server(counters.clone());
        first.completed();
        let checkpoint = first.get();
        let shadow = first.clone();
        shadow.completed();
        peer.completed();
        shadow.completed();
        first.restore(checkpoint);
        assert_eq!(first.get(), 1);
        assert_eq!(shadow.get(), 1);
        assert_eq!(counters.commands.load(Relaxed), 2);
        drop(first);
        drop(shadow);
        drop(peer);
        assert_eq!(counters.commands.load(Relaxed), 2);
    }
    #[test]
    fn connection_lifetimes_distinguish_rejection_close_and_eviction() {
        let counters = Arc::new(Counters::default());
        let first = counters.admit();
        let mut second = counters.admit();
        first.received(7);
        first.received(8192);
        first.sent(13);
        second.received(5);
        second.sent(0);
        second.sent(21);
        counters.reject();
        assert_eq!(counters.connected.load(Relaxed), 2);
        drop(first);
        assert_eq!(counters.evicted.load(Relaxed), 0);
        second.evicted();
        second.evicted();
        drop(second);
        assert_eq!(counters.connected.load(Relaxed), 0);
        assert_eq!(counters.received.load(Relaxed), 2);
        assert_eq!(counters.rejected.load(Relaxed), 1);
        assert_eq!(counters.evicted.load(Relaxed), 1);
        assert_eq!(counters.net_input.load(Relaxed), 8204);
        assert_eq!(counters.net_output.load(Relaxed), 34);
    }
}
