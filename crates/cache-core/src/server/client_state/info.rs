//! Known connection metadata for ACL audit snapshots. Resource counters are added
//! separately; never fabricate Redis allocator or networking measurements.
use super::State;
use std::net::SocketAddr;
#[derive(Clone)]
pub(in crate::server) struct Transport {
    pub peer: Option<SocketAddr>,
    pub local: Option<SocketAddr>,
    pub fd: i32,
    pub created_ms: i64,
    pub last_interaction_ms: i64,
    pub readable: bool,
    pub writable: bool,
    pub blocked: bool,
    pub closing: bool,
    pub net_in: u64,
    pub net_out: u64,
    pub input_len: usize,
    pub input_free: usize,
    pub output_len: usize,
    pub output_capacity: usize,
    pub output_written: usize,
    pub output_peak: usize,
    pub command_heap: usize,
    pub argument_bytes: usize,
    pub blocked_heap: usize,
    pub last_command: Option<&'static str>,
}
impl Default for Transport {
    fn default() -> Self {
        let now = crate::now_ms();
        Self {
            peer: None,
            local: None,
            fd: -1,
            created_ms: now,
            last_interaction_ms: now,
            readable: true,
            writable: false,
            blocked: false,
            closing: false,
            net_in: 0,
            net_out: 0,
            input_len: 0,
            input_free: 0,
            output_len: 0,
            output_capacity: 0,
            output_written: 0,
            output_peak: 0,
            command_heap: 0,
            argument_bytes: 0,
            blocked_heap: 0,
            last_command: None,
        }
    }
}
impl Transport {
    pub fn arguments(&mut self, args: &crate::protocol::Command<'_>, inline: bool) {
        self.argument_bytes = args.iter().map(|arg| arg.len()).sum();
        // Command lookup precedes arity and ACL admission in Redis. Empty
        // protocol frames do not run lookup or erase the previous command.
        if !args.is_empty() {
            self.last_command = crate::cluster::probe_identity(args).map(|(name, _)| name);
        }
        self.command_heap = if args.spilled() {
            args.capacity() * std::mem::size_of::<&[u8]>()
        } else {
            0
        };
        if inline {
            // Inline decoding owns a second copy; capacity is hidden by the
            // parser borrow, so count payload lengths and initialized headers.
            self.command_heap += args.len() * std::mem::size_of::<Vec<u8>>()
                + args.iter().map(|arg| arg.len()).sum::<usize>();
        }
    }

    pub fn finish_command(&mut self) {
        self.argument_bytes = 0;
        self.command_heap = 0;
    }

    pub fn received(&mut self, bytes: usize) {
        self.net_in = self.net_in.saturating_add(bytes as u64);
        self.last_interaction_ms = crate::now_ms();
    }
    pub fn sent(&mut self, bytes: usize) {
        self.net_out = self.net_out.saturating_add(bytes as u64);
        if bytes != 0 {
            self.last_interaction_ms = crate::now_ms();
        }
    }
    pub fn buffers(
        &mut self,
        input_len: usize,
        input_capacity: usize,
        output_len: usize,
        output_capacity: usize,
        written: usize,
    ) {
        self.input_len = input_len;
        self.input_free = input_capacity.saturating_sub(input_len);
        self.output_len = output_len.saturating_sub(written);
        self.output_capacity = output_capacity;
        self.output_written = written;
        self.output_peak = self.output_peak.max(self.output_len);
    }
}
impl State {
    pub(in crate::server) fn audit_info(&self, args: &[&[u8]]) -> Vec<u8> {
        self.connection_info(args, false)
    }
    pub(in crate::server) fn connection_info(&self, args: &[&[u8]], closing_asap: bool) -> Vec<u8> {
        let now = crate::now_ms();
        let mut out = Vec::new();
        let mut field = |name: &str, value: &[u8]| {
            if !out.is_empty() {
                out.push(b' ');
            }
            out.extend_from_slice(name.as_bytes());
            out.push(b'=');
            out.extend_from_slice(value);
        };
        field("id", self.id.to_string().as_bytes());
        field(
            "addr",
            self.transport
                .peer
                .map(|addr| addr.to_string())
                .unwrap_or_default()
                .as_bytes(),
        );
        field(
            "laddr",
            self.transport
                .local
                .map(|addr| addr.to_string())
                .unwrap_or_default()
                .as_bytes(),
        );
        field("fd", self.transport.fd.to_string().as_bytes());
        field("name", self.name.split(|b| *b == 0).next().unwrap());
        field(
            "age",
            (now / 1000 - self.transport.created_ms / 1000)
                .to_string()
                .as_bytes(),
        );
        field(
            "idle",
            (now / 1000 - self.transport.last_interaction_ms / 1000)
                .to_string()
                .as_bytes(),
        );
        let mut flags = Vec::new();
        if self.transaction.is_some() || self.in_exec {
            flags.push(b'x');
        }
        if self.transport.blocked {
            flags.push(b'b');
        }
        if self.watch_invalidated {
            flags.push(b'd');
        }
        if self.close_after_reply || self.transport.closing {
            flags.push(b'c');
        }
        if closing_asap {
            flags.push(b'A');
        }
        if self.no_evict {
            flags.push(b'e');
        }
        if self.no_touch {
            flags.push(b'T');
        }
        if flags.is_empty() {
            flags.push(b'N');
        }
        field("flags", &flags);
        field("db", b"0");
        field("sub", b"0");
        field("psub", b"0");
        field("ssub", b"0");
        let multi = if self.in_exec {
            self.exec_commands as i64
        } else {
            self.transaction
                .as_ref()
                .map(|tx| tx.command_count() as i64)
                .unwrap_or(-1)
        };
        field("multi", multi.to_string().as_bytes());
        let watch_count = if self.watches_detached {
            0
        } else {
            self.watches.len()
        };
        field("watch", watch_count.to_string().as_bytes());
        field("qbuf", self.transport.input_len.to_string().as_bytes());
        field(
            "qbuf-free",
            self.transport.input_free.to_string().as_bytes(),
        );
        // Redis retains the outer EXEC argv_len_sum while executing queued commands.
        let argv_memory = if self.in_exec {
            4
        } else if args.is_empty() {
            self.transport.argument_bytes
        } else {
            args.iter().map(|arg| arg.len()).sum::<usize>()
        };
        let multi_memory = if self.in_exec {
            self.exec_argument_memory
        } else {
            self.transaction
                .as_ref()
                .map_or(0, |tx| tx.argument_memory())
        };
        field("argv-mem", argv_memory.to_string().as_bytes());
        field("multi-mem", multi_memory.to_string().as_bytes());
        field("rbs", self.transport.output_capacity.to_string().as_bytes());
        field("rbp", self.transport.output_peak.to_string().as_bytes());
        field("obl", self.transport.output_len.to_string().as_bytes());
        // This implementation uses one contiguous output Vec, not a reply list.
        field("oll", b"0");
        field("omem", b"0");
        field("tot-mem", self.audit_memory(args).to_string().as_bytes());
        let mut events = Vec::new();
        if self.transport.readable {
            events.push(b'r');
        }
        if self.transport.writable {
            events.push(b'w');
        }
        field("events", &events);
        let command = if self.in_exec {
            "exec"
        } else if args.is_empty() {
            self.transport.last_command.unwrap_or("NULL")
        } else {
            crate::cluster::probe_identity(args).map_or("NULL", |(name, _)| name)
        };
        field("cmd", command.as_bytes());
        field(
            "user",
            if closing_asap {
                b"default"
            } else {
                self.acl
                    .as_ref()
                    .and_then(|acl| acl.username())
                    .unwrap_or(b"default")
            },
        );
        field("redir", b"-1");
        field("resp", self.protocol.to_string().as_bytes());
        field("lib-name", self.lib_name.split(|b| *b == 0).next().unwrap());
        field(
            "lib-ver",
            self.lib_version.split(|b| *b == 0).next().unwrap(),
        );
        field("io-thread", b"0");
        field("tot-net-in", self.transport.net_in.to_string().as_bytes());
        field("tot-net-out", self.transport.net_out.to_string().as_bytes());
        field(
            "tot-cmds",
            self.command_counter.get().to_string().as_bytes(),
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Reply;
    fn fields(info: &[u8]) -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
        info.split(|byte| *byte == b' ')
            .map(|field| {
                let index = field.iter().position(|byte| *byte == b'=').unwrap();
                (field[..index].to_vec(), field[index + 1..].to_vec())
            })
            .collect()
    }
    #[test]
    fn identity_addresses_names_protocol_and_command_are_captured_without_arguments() {
        let mut state = State::new();
        state.id = 42;
        state.protocol = 3;
        state.transport.peer = Some("[::1]:54321".parse().unwrap());
        state.transport.local = Some("[::1]:6379".parse().unwrap());
        state.transport.fd = 9;
        state.transport.writable = true;
        state.name = b"worker\0hidden name".to_vec();
        state.lib_name = b"library\0hidden".to_vec();
        state.lib_version = b"1.2".to_vec();
        state.acl = Some(crate::acl::Connection::testing());
        state
            .acl
            .as_ref()
            .unwrap()
            .set_user(b"user\xff", &[b"on", b"nopass"]);
        state.acl.as_mut().unwrap().authenticate(b"user\xff", b"");
        let info = state.audit_info(&[b"CLIENT", b"SETNAME", b"not-the-current-name"]);
        let fields = fields(&info);
        for (key, value) in [
            (b"id".as_slice(), b"42".as_slice()),
            (b"addr", b"[::1]:54321"),
            (b"laddr", b"[::1]:6379"),
            (b"fd", b"9"),
            (b"name", b"worker"),
            (b"cmd", b"client|setname"),
            (b"user", b"user\xff"),
            (b"resp", b"3"),
            (b"events", b"rw"),
            (b"lib-name", b"library"),
            (b"lib-ver", b"1.2"),
            (b"flags", b"N"),
            (b"multi", b"-1"),
        ] {
            assert_eq!(fields.get(key).map(Vec::as_slice), Some(value));
        }
        assert!(!info.windows(6).any(|part| part == b"hidden"));
        assert!(!info.windows(20).any(|part| part == b"not-the-current-name"));
    }
    #[test]
    fn exec_auth_failure_uses_parent_command_and_preserved_queue_count() {
        let mut state = State::new();
        state.acl = Some(crate::acl::Connection::testing());
        state.in_exec = true;
        state.exec_commands = 3;
        state.auth(&[b"AUTH", b"missing", b"never-record-secret"], false);
        let Reply::Array(entries) = state.acl.as_ref().unwrap().log_reply(&[b"ACL", b"LOG"]) else {
            panic!("array")
        };
        let Reply::Map(entry) = &entries[0] else {
            panic!("map")
        };
        let (_, Reply::Bulk(Some(info))) = entry
            .iter()
            .find(|(key, _)| key == &Reply::Bulk(Some(b"client-info".to_vec())))
            .unwrap()
        else {
            panic!("info")
        };
        let fields = fields(info);
        assert_eq!(fields[b"cmd".as_slice()], b"exec");
        assert_eq!(fields[b"flags".as_slice()], b"x");
        assert_eq!(fields[b"multi".as_slice()], b"3");
        assert!(!info.windows(19).any(|part| part == b"never-record-secret"));
    }
}
