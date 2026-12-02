//! Bounded, synchronous key transfers. Like Redis MIGRATE, it pauses the
//! source event loop. Never delete the source on an ambiguous destination reply.
use super::{keyslot, number, Cluster};
use crate::{
    engine::{Engine, Entry},
    now_ms,
    protocol::{self, Reply},
    server::Sink,
};
mod options;
mod transport;
use options::Options;
use std::{io, time::Duration};
use transport::{transfer, Outcome};

impl Cluster {
    pub(super) fn migration_route(&self, args: &[&[u8]]) -> Option<Reply> {
        let keys = super::commands::command_keys(args);
        let slot = keyslot(keys.first()?);
        if keys.iter().any(|key| keyslot(key) != slot) {
            return Some(Reply::Error(
                "CROSSSLOT Keys in request don't hash to the same slot",
            ));
        }
        // Native MIGRATE bypasses ASK/presence routing for open slots. Recovery
        // of our durable intent is checked by the transfer handler itself.
        if self.topology.migrating.contains_key(&slot)
            || self.topology.importing.contains_key(&slot)
        {
            return None;
        }
        let owner = self.topology.owners[slot as usize];
        (owner != self.topology.local).then(|| self.topology.redirect("MOVED", slot, owner))
    }
    pub(super) fn migrate(
        &mut self,
        args: &[&[u8]],
        engine: &mut Engine,
        sink: &mut Sink,
    ) -> io::Result<Reply> {
        let options = match Options::parse(args) {
            Ok(options) => options,
            Err(error) => return Ok(error),
        };
        let pending_key = self
            .topology
            .pending
            .as_ref()
            .map(|pending| pending.key.clone());
        if pending_key
            .as_ref()
            .is_some_and(|key| !options.keys.contains(&key.as_slice()))
        {
            return Ok(Reply::Error("TRYAGAIN Resume the pending transfer first"));
        }
        if self
            .topology
            .pending
            .as_ref()
            .is_some_and(|pending| pending.copy != options.copy)
        {
            return Ok(Reply::Error(
                "TRYAGAIN Resume the pending transfer with the same COPY mode",
            ));
        }
        // Redis snapshots every present key before transferring any of them.
        // Preserve duplicates: a later duplicate can produce BUSYKEY after an
        // earlier occurrence succeeded, even though its source was deleted.
        let now = now_ms();
        let mut entries: Vec<_> = options
            .keys
            .iter()
            .filter_map(|&key| {
                let entry = engine.lookup_key(key, now).cloned();
                (entry.is_some() || pending_key.as_deref() == Some(key)).then_some((key, entry))
            })
            .collect();
        if let Some(pending_key) = pending_key {
            // Complete the uncertain key before starting new transfer tokens.
            // Rotating keeps the relative order of every other requested key.
            let index = entries
                .iter()
                .position(|(key, _)| *key == pending_key.as_slice())
                .expect("pending key included");
            entries[..=index].rotate_right(1);
        }
        let mut first_error = None;
        let mut moved = false;
        for (key, entry) in entries {
            let reply = self.migrate_one(&options, key, entry, engine, sink)?;
            match reply {
                Reply::Simple("OK") => moved = true,
                Reply::Simple("NOKEY") => {}
                error => {
                    first_error.get_or_insert(error);
                    // A definitive rejection permits later keys to proceed;
                    // uncertain delivery must retain the single durable fence.
                    if self.topology.pending.is_some() {
                        break;
                    }
                }
            }
        }
        Ok(first_error.unwrap_or(Reply::Simple(if moved { "OK" } else { "NOKEY" })))
    }
    fn migrate_one(
        &mut self,
        options: &Options<'_>,
        key: &[u8],
        entry: Option<Entry>,
        engine: &mut Engine,
        sink: &mut Sink,
    ) -> io::Result<Reply> {
        let timeout = options.timeout;
        let entry = entry.filter(|entry| {
            entry
                .expires_at_ms
                .is_none_or(|deadline| deadline > now_ms())
        });
        if entry.is_none() && self.topology.pending.is_none() {
            return Ok(Reply::Simple("NOKEY"));
        }
        if options.database != 0 {
            return Ok(Reply::Error("ERR only database 0 is supported"));
        }
        let slot = keyslot(key);
        let Some(&peer) = self.topology.migrating.get(&slot) else {
            return Ok(Reply::Error(
                "ERR slot must be MIGRATING before key transfer",
            ));
        };
        if self.topology.pending.as_ref().is_some_and(|p| p.key != key) {
            return Ok(Reply::Error("TRYAGAIN Resume the pending transfer first"));
        }
        if self
            .topology
            .pending
            .as_ref()
            .is_some_and(|pending| pending.copy != options.copy)
        {
            return Ok(Reply::Error(
                "TRYAGAIN Resume the pending transfer with the same COPY mode",
            ));
        }
        let target = self.topology.config.nodes[peer as usize].clone();
        if options.host != target.host.as_bytes() || number(options.port) != Some(target.port) {
            return Ok(Reply::Error(
                "ERR destination must match the configured migration target",
            ));
        }
        let Some(entry) = entry else {
            if let Some(pending) = &self.topology.pending {
                // Expiry can remove the source before an uncertain import is
                // processed. Fence that token at the destination before allowing
                // new ASK writes; a delayed expired copy must not erase them.
                let token = pending.token.to_string();
                let slot = slot.to_string();
                let frame = request(&[
                    b"PGCACHE.FINISH",
                    self.topology.config.local_id.as_bytes(),
                    token.as_bytes(),
                    slot.as_bytes(),
                ]);
                if !matches!(
                    transfer(
                        &target.host,
                        target.port,
                        &frame,
                        Duration::from_millis(timeout),
                        options.authentication.as_deref(),
                    ),
                    Ok(Outcome::Accepted)
                ) {
                    return Ok(Reply::Error(
                        "IOERR destination completion uncertain; resume MIGRATE",
                    ));
                }
                let mut next = self.topology.clone();
                next.pending = None;
                self.persist(next)?;
            }
            return Ok(Reply::Simple("NOKEY"));
        };
        // Commit prior source writes first: a failed transfer must not weaken their
        // durability. The network loop is paused until the source deletion commits.
        sink.barrier(engine)?;
        let token = if let Some(p) = &self.topology.pending {
            p.token
        } else {
            self.topology
                .epoch
                .checked_add(1)
                .ok_or_else(|| io::Error::other("transfer sequence exhausted"))?
        };
        let expiry = entry.expires_at_ms.unwrap_or(-1).to_string();
        let replace: &[u8] = if options.replace { b"1" } else { b"0" };
        let token_text = token.to_string();
        let kind_text = entry.value.kind().to_string();
        let frame = request(&[
            b"PGCACHE.IMPORT",
            key,
            &entry.value,
            expiry.as_bytes(),
            self.topology.config.local_id.as_bytes(),
            replace,
            token_text.as_bytes(),
            kind_text.as_bytes(),
        ]);
        if frame.len() > protocol::MAX_TRANSFER_FRAME {
            return Ok(Reply::Error("ERR transfer frame exceeds maximum size"));
        }
        let resuming = self.topology.pending.is_some();
        if !resuming {
            let mut next = self.topology.clone();
            next.epoch = token;
            next.pending = Some(super::topology::Transfer {
                copy: options.copy,
                token,
                slot,
                target: peer,
                key: key.to_vec(),
            });
            self.persist(next)?;
        }
        match transfer(&target.host, target.port, &frame, Duration::from_millis(timeout), options.authentication.as_deref()) {
            Ok(Outcome::Accepted) => {},
            Ok(Outcome::Rejected(error)) => {
                if !resuming {
                    // This request received a complete rejection before any
                    // destination mutation. An earlier uncertain attempt, however,
                    // may still be in flight: retain its fence until recovery.
                    let mut next = self.topology.clone();
                    next.pending = None;
                    self.persist(next)?;
                }
                let mut message = b"ERR Target instance replied with error: ".to_vec();
                message.extend_from_slice(&error);
                return Ok(Reply::BinaryError(message));
            }
            Err(_) => return Ok(Reply::Error("IOERR destination transfer failed or response uncertain; source retained, retry with REPLACE")),
        }
        if !options.copy {
            let result = engine.execute(&[b"DEL", key], now_ms(), |m| sink.submit(m));
            if matches!(result, Reply::Error(_) | Reply::OwnedError(_)) {
                return Ok(result);
            }
            // A timeout here is fatal. Serving the in-memory deletion before it is
            // durable could resurrect an old value after the target accepts updates.
            sink.barrier(engine)?;
        }
        let mut next = self.topology.clone();
        next.pending = None;
        self.persist(next)?;
        Ok(Reply::Simple("OK"))
    }
    pub(super) fn finish(
        &mut self,
        args: &[&[u8]],
        engine: &Engine,
        sink: &mut Sink,
    ) -> io::Result<Reply> {
        if args.len() != 4 {
            return Ok(Reply::Error("ERR wrong number of arguments"));
        }
        let Some(source) = self.topology.node_index(args[1]) else {
            return Ok(Reply::Error("ERR unknown import source"));
        };
        let Some(token) = std::str::from_utf8(args[2])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|n| *n > 0)
        else {
            return Ok(Reply::Error("ERR invalid transfer sequence"));
        };
        let Some(slot) = number(args[3]).filter(|s| (*s as usize) < super::SLOTS) else {
            return Ok(Reply::Error("ERR invalid slot"));
        };
        if self
            .topology
            .imported
            .get(&source)
            .is_some_and(|seen| token <= *seen)
        {
            return Ok(Reply::Simple("OK"));
        }
        if self.topology.importing.get(&slot) != Some(&source) {
            return Ok(Reply::Error("ERR slot is not importing from this source"));
        }
        sink.barrier(engine)?;
        let mut next = self.topology.clone();
        next.imported.insert(source, token);
        self.persist(next)?;
        Ok(Reply::Simple("OK"))
    }
    pub(super) fn import(
        &mut self,
        args: &[&[u8]],
        engine: &mut Engine,
        sink: &mut Sink,
    ) -> io::Result<Reply> {
        if !matches!(args.len(), 7 | 8) {
            return Ok(Reply::Error("ERR wrong number of arguments"));
        }
        let slot = keyslot(args[1]);
        let Some(source) = self.topology.node_index(args[4]) else {
            return Ok(Reply::Error("ERR unknown import source"));
        };
        let Some(token) = std::str::from_utf8(args[6])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|n| *n > 0)
        else {
            return Ok(Reply::Error("ERR invalid transfer sequence"));
        };
        // A previous +OK covers both the value and this watermark. Delayed or
        // retried imports must never overwrite subsequent destination writes,
        // even after the slot has been finalized or moved again.
        if self
            .topology
            .imported
            .get(&source)
            .is_some_and(|seen| token <= *seen)
        {
            return Ok(Reply::Simple("OK"));
        }
        if self.topology.importing.get(&slot) != Some(&source) {
            return Ok(Reply::Error("ERR slot is not importing from this source"));
        }
        let Some(expiry) = std::str::from_utf8(args[3])
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|t| *t >= -1)
        else {
            return Ok(Reply::Error("ERR invalid absolute expiry"));
        };
        if args[5] != b"0" && args[5] != b"1" {
            return Ok(Reply::Error("ERR invalid replace flag"));
        }
        if args[5] == b"0" && engine.get(args[1], now_ms()).is_some() {
            return Ok(Reply::Error("BUSYKEY Target key name already exists."));
        }
        let kind = if args.len() == 8 {
            match number(args[7]).and_then(|n| u8::try_from(n).ok()) {
                Some(kind) => kind,
                None => return Ok(Reply::Error("ERR invalid value type")),
            }
        } else {
            0
        };
        let value = match crate::value::Value::from_stored(kind, args[2]) {
            Ok(value) => value,
            Err(_) => return Ok(Reply::Error("ERR invalid typed value")),
        };
        engine.set_access_time(now_ms());
        let result = engine.apply_typed(
            vec![(
                args[1].to_vec(),
                Some(crate::engine::Entry {
                    value,
                    expires_at_ms: (expiry >= 0).then_some(expiry),
                }),
            )],
            Reply::Simple("OK"),
            &mut |m| sink.submit(m),
        );
        if result == Reply::Simple("OK") {
            sink.barrier(engine)?;
            let mut next = self.topology.clone();
            next.imported.insert(source, token);
            self.persist(next)?;
        }
        Ok(result)
    }
}
fn request(args: &[&[u8]]) -> Vec<u8> {
    let mut result = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        protocol::bulk(Some(arg), &mut result);
    }
    result
}
