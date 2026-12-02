//! Client-local memory estimate. Shared engine/catalog/Lua allocations and OS
//! socket buffers are excluded. Allocator rounding and hash-table control bytes
//! are not observable through the safe container APIs and are not fabricated.
use super::State;
use std::mem::size_of;
impl State {
    pub(in crate::server) fn audit_memory(&self, args: &[&[u8]]) -> usize {
        let queued = if self.in_exec {
            self.exec_allocated_memory + std::mem::size_of_val(args)
        } else {
            self.transaction
                .as_ref()
                .map_or(0, |tx| tx.allocated_memory())
        };
        size_of::<super::super::Client>()
            + self.transport.input_len
            + self.transport.input_free
            + self.transport.output_capacity
            + self.transport.command_heap
            + self.transport.blocked_heap
            + queued
            + self.name.capacity()
            + self.lib_name.capacity()
            + self.lib_version.capacity()
            + self.watches.capacity() * size_of::<(Vec<u8>, crate::engine::watch::Watch)>()
            + self.watches.keys().map(Vec::capacity).sum::<usize>()
            + self.unblocks.capacity() * size_of::<(u64, bool)>()
            + self.acl.as_ref().map_or(0, |acl| acl.owned_memory())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn borrowed_resp_payload_is_not_counted_twice_but_inline_copies_are() {
        let payload = "x".repeat(8192);
        let frame =
            format!("*2\r\n$4\r\nECHO\r\n${}\r\n{}\r\n", payload.len(), payload).into_bytes();
        let mut storage = Vec::new();
        let (args, _) = crate::protocol::parse_command(&frame, &mut storage)
            .unwrap()
            .unwrap();
        let mut state = State::new();
        let base = state.audit_memory(&[]);
        state
            .transport
            .buffers(frame.len(), frame.capacity(), 0, 512, 0);
        state.transport.arguments(&args, false);
        assert_eq!(state.transport.command_heap, 0);
        assert_eq!(state.audit_memory(&args), base + frame.capacity() + 512);

        let frame = format!("ECHO \"{payload}\"\r\n").into_bytes();
        let mut storage = Vec::new();
        let (args, _) = crate::protocol::parse_command(&frame, &mut storage)
            .unwrap()
            .unwrap();
        state
            .transport
            .buffers(frame.len(), frame.capacity(), 0, 512, 0);
        state.transport.arguments(&args, true);
        assert!(state.transport.command_heap >= payload.len());
        assert!(state.audit_memory(&args) >= base + frame.capacity() + 512 + payload.len());
    }
    #[test]
    fn discarded_or_rejected_queues_do_not_keep_charging_argument_storage() {
        use crate::protocol::Reply;
        use crate::server::transaction::{prepare, Preparation};
        let mut state = State::new();
        let mut engine = crate::engine::Engine::new(1024 * 1024);
        let base = state.audit_memory(&[]);
        prepare(&mut state, &[b"MULTI"], &mut engine, None, false, 0, false);
        let payload = vec![b'x'; 8192];
        assert!(matches!(
            prepare(
                &mut state,
                &[b"ECHO", &payload],
                &mut engine,
                None,
                false,
                0,
                false
            ),
            Some(Preparation::Reply(Reply::Simple("QUEUED")))
        ));
        assert!(state.audit_memory(&[]) >= base + payload.len());
        prepare(
            &mut state,
            &[b"DISCARD"],
            &mut engine,
            None,
            false,
            0,
            false,
        );
        assert_eq!(state.audit_memory(&[]), base);
        prepare(&mut state, &[b"MULTI"], &mut engine, None, false, 0, false);
        prepare(&mut state, &[b"GET"], &mut engine, None, false, 0, false);
        prepare(
            &mut state,
            &[b"ECHO", &payload],
            &mut engine,
            None,
            false,
            0,
            false,
        );
        assert_eq!(state.audit_memory(&[]), base);
    }
}
