//! Volatile listener identity; reset statistics and EXEC clones retain it.
use sha1::{Digest, Sha1};
use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub(super) struct Identity {
    started: Instant,
    run_id: String,
}
impl Default for Identity {
    fn default() -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let mut entropy = [0u8; 20];
        // Identity is not an authentication token. Even if OS entropy is
        // unavailable, process/time/sequence distinguish listener lifetimes.
        let _ = getrandom::fill(&mut entropy);
        let mut hash = Sha1::new();
        hash.update(entropy);
        hash.update(std::process::id().to_le_bytes());
        hash.update(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .to_le_bytes(),
        );
        hash.update(SEQUENCE.fetch_add(1, Relaxed).to_le_bytes());
        Self {
            started: Instant::now(),
            run_id: format!("{:x}", hash.finalize()),
        }
    }
}
impl Identity {
    pub(super) fn report(&self, cluster: bool, port: u16) -> String {
        let uptime = self.started.elapsed().as_secs();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        let mode = if cluster { "cluster" } else { "standalone" };
        format!("# Server\r\nredis_mode:{mode}\r\narch_bits:{}\r\nprocess_id:{}\r\nrun_id:{}\r\ntcp_port:{port}\r\nserver_time_usec:{now}\r\nuptime_in_seconds:{uptime}\r\nuptime_in_days:{}\r\n",
            usize::BITS, std::process::id(), self.run_id, uptime / 86400)
    }
}
