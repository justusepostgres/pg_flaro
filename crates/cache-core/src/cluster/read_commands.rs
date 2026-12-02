//! Shared read-only cluster commands for clients, transactions and Lua.
use super::{bulk, keyslot, Cluster, SLOTS};
use crate::{engine::Engine, protocol::Reply};

impl Cluster {
    pub(crate) fn execute_read(&self, args: &[&[u8]], engine: &Engine, now: i64) -> Option<Reply> {
        if !args.first()?.eq_ignore_ascii_case(b"CLUSTER") {
            return None;
        }
        Some(match args {
            [_, sub] if sub.eq_ignore_ascii_case(b"SHARDS") => self.topology.shards(),
            [_, sub] if sub.eq_ignore_ascii_case(b"SLOTS") => self.topology.slots(),
            [_, sub] if sub.eq_ignore_ascii_case(b"NODES") => self.topology.nodes(),
            [_, sub] if sub.eq_ignore_ascii_case(b"MYID") => bulk(&self.topology.config.local_id),
            [_, sub] if sub.eq_ignore_ascii_case(b"INFO") => text(format!("cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{}\r\ncluster_size:{}\r\ncluster_current_epoch:{}\r\ncluster_my_epoch:{}\r\n", self.topology.config.nodes.len(), self.topology.config.nodes.iter().enumerate().filter(|(i,_)| self.topology.owners.contains(&(*i as u16))).count(), self.topology.epoch, self.topology.epoch)),
            [_, sub, key] if sub.eq_ignore_ascii_case(b"KEYSLOT") => Reply::Integer(keyslot(key) as i64),
            [_, sub, slot] if sub.eq_ignore_ascii_case(b"COUNTKEYSINSLOT") => count_keys(engine, slot, now),
            [_, sub, slot, count] if sub.eq_ignore_ascii_case(b"GETKEYSINSLOT") => get_keys(engine, slot, count, now),
            _ => return None,
        })
    }
}
fn count_keys(engine: &Engine, slot: &[u8], now: i64) -> Reply {
    match crate::collections::integer(slot) {
        Err(error) => error,
        Ok(slot) if (0..SLOTS as i64).contains(&slot) => {
            Reply::Integer(engine.slot_count(slot as u16, now) as i64)
        }
        Ok(_) => Reply::Error("ERR Invalid slot"),
    }
}
fn get_keys(engine: &Engine, slot: &[u8], count: &[u8], now: i64) -> Reply {
    let slot = match crate::collections::integer(slot) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let count = match crate::collections::integer(count) {
        Ok(value) => value,
        Err(error) => return error,
    };
    if !(0..SLOTS as i64).contains(&slot) || count < 0 {
        return Reply::Error("ERR Invalid slot or number of keys");
    }
    match engine.slot_keys(slot as u16, now, count as usize) {
        Ok(keys) => Reply::Array(keys.into_iter().map(bulk).collect()),
        Err(()) => Reply::Error("ERR reply too large; reduce count"),
    }
}

fn text(value: String) -> Reply {
    Reply::Verbatim {
        format: *b"txt",
        text: value.into_bytes(),
    }
}
