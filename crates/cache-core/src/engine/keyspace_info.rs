//! Non-touching statistics over the resident database.
use super::Engine;
impl Engine {
    pub(super) fn keyspace_info(&self, now: i64) -> String {
        let mut report = String::from("# Keyspace\r\n");
        if self.entries.is_empty() {
            return report;
        }
        let mut expires = 0_u64;
        let mut ttl_sum = 0_u128;
        for entry in self.entries.values() {
            if let Some(deadline) = entry.expires_at_ms {
                expires += 1;
                ttl_sum += u128::from(deadline.saturating_sub(now).max(0) as u64);
            }
        }
        let average = ttl_sum.checked_div(u128::from(expires)).unwrap_or(0);
        report.push_str(&format!(
            "db0:keys={},expires={expires},avg_ttl={average},subexpiry={}\r\n",
            self.entries.len(),
            self.hash_expirations.len()
        ));
        report
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resident_counts_include_expiration_metadata_without_touching_keys() {
        let mut engine = Engine::new(1024 * 1024);
        assert_eq!(engine.keyspace_info(1000), "# Keyspace\r\n");
        for args in [
            vec![b"SET".as_slice(), b"plain", b"value"],
            vec![b"SET", b"timed", b"value", b"PX", b"4000"],
            vec![b"HSET", b"hash", b"one", b"1", b"two", b"2"],
            vec![
                b"HPEXPIRE",
                b"hash",
                b"8000",
                b"FIELDS",
                b"2",
                b"one",
                b"two",
            ],
        ] {
            let reply = engine.execute(&args, 1000, |_| true);
            assert!(!matches!(reply, crate::protocol::Reply::Error(_)));
        }
        let before = engine.access_checkpoint(b"timed");
        assert_eq!(
            engine.keyspace_info(2000),
            "# Keyspace\r\ndb0:keys=3,expires=1,avg_ttl=3000,subexpiry=1\r\n"
        );
        assert_eq!(engine.access_checkpoint(b"timed"), before);
        // Expired residents remain counted until expiration actually removes them.
        assert!(engine
            .keyspace_info(6000)
            .contains("keys=3,expires=1,avg_ttl=0"));
        engine.execute(&[b"PERSIST", b"timed"], 2000, |_| true);
        engine.execute(
            &[b"HPERSIST", b"hash", b"FIELDS", b"2", b"one", b"two"],
            2000,
            |_| true,
        );
        assert_eq!(
            engine.keyspace_info(2000),
            "# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0,subexpiry=0\r\n"
        );
    }
}
