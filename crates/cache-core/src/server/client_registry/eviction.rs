//! Client memory accounting and eviction under runtime configuration.
//! The default registry keeps the index disabled and allocates nothing.
use super::*;
use crate::server::client_state::BlockedClients;
use std::collections::HashSet;

impl Registry {
    /// Stop at the active owner rather than evicting smaller peers in its place.
    /// The dispatcher aborts the command; its normal removal path closes the
    /// owned socket and clears the accounting after returning to the event loop.
    pub(crate) fn evict_before_command(
        &mut self,
        maxmemory: usize,
        owner: u64,
        blocked: &BlockedClients,
        deferred: &mut HashSet<usize>,
    ) -> bool {
        self.evict(
            self.config.client_memory.bytes(maxmemory),
            Some(owner),
            blocked,
            deferred,
        )
        .1
    }
    pub(crate) fn enforce_memory_limit(
        &mut self,
        maxmemory: usize,
        blocked: &BlockedClients,
        deferred: &mut HashSet<usize>,
    ) -> usize {
        self.evict_over_limit(
            self.config.client_memory.bytes(maxmemory),
            blocked,
            deferred,
        )
    }
    pub(crate) fn apply_config(
        &mut self,
        config: super::super::runtime_config::Config,
        owner: Option<&mut Client>,
    ) {
        if config.client_memory == super::super::client_eviction::Limit::Disabled {
            self.disable_eviction();
        } else {
            self.enable_eviction(owner);
        }
        self.config = config;
    }

    pub(crate) fn enable_eviction(&mut self, mut owner: Option<&mut Client>) {
        if let Some(index) = &mut self.eviction {
            if let Some(owner) = owner {
                account(index, owner);
            }
            return;
        }
        let mut index = Index::default();
        // CONFIG runs with its connection detached. Include that connection's
        // allocation and creation-order position. Between commands the owner
        // can be selected; during an executing script only attached peers can.
        if let Some(owner) = owner.as_ref() {
            assert!(!self.by_id.contains_key(&owner.state.id));
        }
        for (id, token) in &self.by_id {
            if owner.as_ref().is_some_and(|owner| owner.state.id < *id) {
                account(&mut index, owner.take().unwrap());
            }
            let client = self.by_token.get_mut(token).unwrap();
            account(&mut index, client);
        }
        if let Some(owner) = owner {
            account(&mut index, owner);
        }
        self.eviction = Some(index);
    }

    pub(crate) fn disable_eviction(&mut self) {
        self.eviction = None;
    }

    pub(crate) fn refresh_eviction(&mut self, token: usize) {
        if let (Some(index), Some(client)) = (&mut self.eviction, self.by_token.get_mut(&token)) {
            client.snapshot_transport();
            index.update(
                client.state.id,
                client.state.audit_memory(&[]),
                !client.state.no_evict,
            );
        }
    }

    pub(crate) fn evict_over_limit(
        &mut self,
        limit: Option<usize>,
        blocked: &BlockedClients,
        deferred: &mut HashSet<usize>,
    ) -> usize {
        self.evict(limit, None, blocked, deferred).0
    }

    fn evict(
        &mut self,
        limit: Option<usize>,
        owner: Option<u64>,
        blocked: &BlockedClients,
        deferred: &mut HashSet<usize>,
    ) -> (usize, bool) {
        let mut removed = 0;
        loop {
            let Some(id) = self.eviction.as_ref().and_then(|index| {
                index.candidate_where(limit, |id| {
                    Some(id) == owner || self.by_id.contains_key(&id)
                })
            }) else {
                break;
            };
            if Some(id) == owner {
                return (removed, true);
            }
            let token = self.by_id[&id];
            // Recheck a candidate's current allocation and exemption before
            // closing it. The caller has already refreshed the active owner.
            self.refresh_eviction(token);
            let candidate = self
                .eviction
                .as_ref()
                .unwrap()
                .candidate_where(limit, |id| {
                    Some(id) == owner || self.by_id.contains_key(&id)
                });
            if candidate != Some(id) {
                continue;
            }
            let mut client = self.remove(&token).unwrap();
            if let Some(metrics) = &mut client.connection_metrics {
                metrics.evicted();
            }
            blocked.borrow_mut().remove(&client.state.id);
            deferred.remove(&token);
            drop(client); // Unregister and close without flushing queued replies.
            removed += 1;
        }
        (removed, false)
    }
}

fn account(index: &mut Index, client: &mut Client) {
    client.snapshot_transport();
    index.update(
        client.state.id,
        client.state.audit_memory(&[]),
        !client.state.no_evict,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::*;
    use std::{cell::RefCell, rc::Rc};

    struct Connections {
        listener: TcpListener,
        poll: Arc<Poller>,
        scripts: Rc<RefCell<crate::engine::scripting::Session>>,
        acl: crate::acl::Shared,
        blocked: BlockedClients,
        peers: Vec<TcpStream>,
    }
    impl Connections {
        fn new() -> Self {
            Self {
                listener: TcpListener::bind("127.0.0.1:0").unwrap(),
                poll: Arc::new(Poller::new().unwrap()),
                scripts: Rc::new(RefCell::default()),
                acl: Rc::new(RefCell::new(crate::acl::persistence::Store::memory())),
                blocked: Default::default(),
                peers: Vec::new(),
            }
        }
        fn client(&mut self, token: usize, capacity: usize) -> Client {
            let peer = TcpStream::connect(self.listener.local_addr().unwrap()).unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            let (socket, _) = self.listener.accept().unwrap();
            self.peers.push(peer);
            let mut client = Client::new(
                socket,
                token,
                self.poll.clone(),
                self.scripts.clone(),
                self.blocked.clone(),
                self.acl.clone(),
            )
            .unwrap();
            client.input = Vec::with_capacity(capacity);
            client
        }
    }

    #[test]
    fn idle_timeout_uses_native_second_boundary_and_blocked_exemptions() {
        let mut connections = Connections::new();
        let mut registry = Registry::default();
        let mut deferred = HashSet::from([1, 2, 3, 4]);
        for token in 1..=4 {
            let mut client = connections.client(token, 1000);
            client.state.transport.last_interaction_ms = 1000;
            client.state.no_evict = token == 2;
            if token == 3 {
                client.waiting = Some(Waiting {
                    cancelled: None,
                    kind: 2,
                    keys: vec![b"list".as_slice().into()],
                    order: 1,
                    deadline: 0,
                });
                connections
                    .blocked
                    .borrow_mut()
                    .insert(client.state.id, token);
            }
            client.paused = token == 4;
            registry.insert(token, client);
        }
        registry.enable_eviction(None);
        assert_eq!(
            registry.expire_idle(2999, &connections.blocked, &mut deferred),
            0
        );
        registry.config.timeout_seconds = 1;
        // Redis compares whole-second timestamps using strictly greater-than.
        assert_eq!(
            registry.expire_idle(2999, &connections.blocked, &mut deferred),
            0
        );
        assert_eq!(
            registry.expire_idle(3100, &connections.blocked, &mut deferred),
            2
        );
        assert_eq!(deferred, HashSet::from([3, 4]));
        assert_eq!(connections.blocked.borrow().len(), 1);
        for peer in &mut connections.peers[..2] {
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        }
        let client = registry.get_mut(&3).unwrap();
        connections.blocked.borrow_mut().remove(&client.state.id);
        client.waiting = None;
        // A successful socket write refreshes interaction even without a read.
        client.state.transport.sent(1);
        let refreshed = client.state.transport.last_interaction_ms;
        assert!(refreshed > 1000);
        registry.get_mut(&4).unwrap().paused = false;
        assert_eq!(
            registry.expire_idle(refreshed, &connections.blocked, &mut deferred),
            1
        );
        assert!(registry.contains_key(&3));
        registry.config.timeout_seconds = 0;
        assert_eq!(
            registry.expire_idle(refreshed + 10000, &connections.blocked, &mut deferred),
            0
        );
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn active_owner_can_be_evicted_before_writing_without_sacrificing_smaller_peers() {
        for exempt in [false, true] {
            let mut connections = Connections::new();
            let mut owner = connections.client(1, 400_000);
            owner.state.no_evict = exempt;
            owner
                .input
                .extend_from_slice(b"*3\r\n$3\r\nSET\r\n$6\r\nmarker\r\n$1\r\nv\r\n");
            let mut registry = Registry::default();
            registry.insert(2, connections.client(2, 100_000));
            registry.config.client_memory = crate::server::client_eviction::Limit::Bytes(131072);
            connections.listener.set_nonblocking(true).unwrap();
            let listener =
                RegisteredSocket::new(connections.listener, 0, connections.poll.clone()).unwrap();
            let mut next = 3;
            let mut deferred = HashSet::new();
            let mut pause = client_pause::Pause::default();
            let mut network = busy_network::Network {
                pause: &mut pause,
                listener: &listener,
                poll: &connections.poll,
                clients: &mut registry,
                next: &mut next,
                scripts: &connections.scripts,
                acl: &connections.acl,
                blocked: &connections.blocked,
                deferred: &mut deferred,
                active: 1,
                cursor: 0,
                failure: None,
            };
            let mut engine = Engine::new(1024 * 1024);
            let (mut sink, _receiver) = channel(0);
            let result = owner.commands(
                &mut engine,
                &mut sink,
                &mut None,
                &HashMap::new(),
                &mut network,
            );
            if exempt {
                assert!(!result.unwrap());
                assert_eq!(owner.output, b"+OK\r\n");
                assert!(engine.snapshot(b"marker").is_some());
                assert_eq!(network.clients.len(), 0);
            } else {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::ConnectionAborted);
                assert!(engine.snapshot(b"marker").is_none());
                assert!(owner.output.is_empty());
                assert!(network.clients.contains_key(&2));
                // The event loop regains ownership and removes the selected
                // connection before its pending reply can be written.
                network.clients.insert(1, owner);
                assert_eq!(
                    network.clients.enforce_memory_limit(
                        engine.memory_limit(),
                        network.blocked,
                        network.deferred
                    ),
                    1
                );
                assert!(network.clients.contains_key(&2));
                assert!(!network.clients.contains_key(&1));
                assert_eq!(connections.peers[0].read(&mut [0]).unwrap(), 0);
            }
        }
    }

    #[test]
    fn pipelined_config_and_exec_enforce_pressure_before_the_next_command() {
        fn frame(args: &[&[u8]]) -> Vec<u8> {
            let mut wire = format!("*{}\r\n", args.len()).into_bytes();
            for arg in args {
                wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                wire.extend_from_slice(arg);
                wire.extend_from_slice(b"\r\n");
            }
            wire
        }
        for transaction in [false, true] {
            let mut connections = Connections::new();
            let mut owner = connections.client(1, 0);
            owner.state.no_evict = true;
            let mut victim = connections.client(2, 400_000);
            let victim_id = victim.state.id;
            victim.waiting = Some(Waiting {
                cancelled: None,
                kind: 2,
                keys: vec![b"list".as_slice().into()],
                order: 1,
                deadline: 0,
            });
            connections.blocked.borrow_mut().insert(victim_id, 2);
            let mut registry = Registry::default();
            registry.insert(2, victim);
            connections.listener.set_nonblocking(true).unwrap();
            let listener =
                RegisteredSocket::new(connections.listener, 0, connections.poll.clone()).unwrap();
            let mut next = 3;
            let mut deferred = HashSet::from([2]);
            let mut pause = client_pause::Pause::default();
            let mut network = busy_network::Network {
                pause: &mut pause,
                listener: &listener,
                poll: &connections.poll,
                clients: &mut registry,
                next: &mut next,
                scripts: &connections.scripts,
                acl: &connections.acl,
                blocked: &connections.blocked,
                deferred: &mut deferred,
                active: 1,
                cursor: 0,
                failure: None,
            };
            if transaction {
                owner.input.extend(frame(&[b"MULTI"]));
            }
            owner
                .input
                .extend(frame(&[b"CONFIG", b"SET", b"maxmemory-clients", b"131072"]));
            if transaction {
                owner.input.extend(frame(&[b"EXEC"]));
            }
            owner.input.extend(frame(&[
                b"CLIENT",
                b"LIST",
                b"ID",
                victim_id.to_string().as_bytes(),
            ]));
            let mut engine = Engine::new(1024 * 1024);
            let (mut sink, _receiver) = channel(0);
            assert!(!owner
                .commands(
                    &mut engine,
                    &mut sink,
                    &mut None,
                    &HashMap::new(),
                    &mut network
                )
                .unwrap());
            assert_eq!(
                owner.output,
                if transaction {
                    b"+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n$0\r\n\r\n".as_slice()
                } else {
                    b"+OK\r\n$0\r\n\r\n"
                }
            );
            assert!(network.blocked.borrow().is_empty());
            assert!(network.deferred.is_empty());
            assert_eq!(network.clients.len(), 0);
            assert_eq!(connections.peers[1].read(&mut [0]).unwrap(), 0);
        }
    }

    #[test]
    fn staged_configuration_only_changes_registry_when_published() {
        use crate::server::{client_eviction::Limit, runtime_config::Config};
        let mut connections = Connections::new();
        let mut registry = Registry::default();
        registry.insert(1, connections.client(1, 100_000));
        registry.insert(2, connections.client(2, 100_000));
        let mut owner = registry.detach(&1).unwrap();
        let mut staged = registry.config.clone();
        staged.execute(&[b"CONFIG", b"SET", b"maxmemory-clients", b"64kb"]);
        assert!(registry.eviction.is_none());
        assert_eq!(registry.config, Config::default());
        registry.apply_config(staged, Some(&mut owner));
        let first = registry.eviction.as_ref().unwrap().candidate(Some(1));
        assert_eq!(first, Some(owner.state.id));
        assert_eq!(registry.config.client_memory, Limit::Bytes(65536));
        // Changing an existing budget does not rebuild buckets or move the
        // active owner to the back of its size class.
        let mut staged = registry.config.clone();
        staged.execute(&[b"CONFIG", b"SET", b"maxmemory-clients", b"25%"]);
        registry.apply_config(staged, Some(&mut owner));
        assert_eq!(
            registry.eviction.as_ref().unwrap().candidate(Some(1)),
            first
        );
        assert_eq!(registry.config.client_memory, Limit::Percent(25));
        let mut staged = registry.config.clone();
        staged.execute(&[b"CONFIG", b"SET", b"maxmemory-clients", b"0"]);
        assert!(registry.eviction.is_some());
        registry.apply_config(staged, Some(&mut owner));
        assert!(registry.eviction.is_none());
        registry.insert(1, owner);
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.config, Config::default());
    }

    #[test]
    fn enabling_with_detached_owner_preserves_creation_order_and_memory_charge() {
        for owner_token in 1..=3 {
            for exempt in [false, true] {
                let mut connections = Connections::new();
                let mut registry = Registry::default();
                let mut ids = Vec::new();
                for token in 1..=3 {
                    let mut client = connections.client(token, 100_000);
                    client.state.no_evict = token == owner_token && exempt;
                    ids.push(client.state.id);
                    registry.insert(token, client);
                }
                let mut owner = registry.detach(&owner_token).unwrap();
                registry.enable_eviction(Some(&mut owner));
                let expected = owner.state.audit_memory(&[])
                    + registry
                        .values()
                        .map(|c| c.state.audit_memory(&[]))
                        .sum::<usize>();
                let index = registry.eviction.as_ref().unwrap();
                assert_eq!(index.candidate(Some(expected + 1)), None);
                assert_eq!(
                    index.candidate_where(Some(expected), |id| registry.by_id.contains_key(&id)),
                    ids.iter().copied().find(|id| *id != owner.state.id),
                );
                // Reinsertion must keep the original FIFO position. Exempt
                // owners contribute to pressure without becoming candidates.
                registry.insert(owner_token, owner);
                let mut actual = Vec::new();
                while let Some(id) = registry.eviction.as_ref().unwrap().candidate(Some(1)) {
                    actual.push(id);
                    let token = registry.by_id[&id];
                    registry.remove(&token);
                }
                assert_eq!(
                    actual,
                    ids.iter()
                        .copied()
                        .enumerate()
                        .filter_map(|(position, id)| (!(exempt && position + 1 == owner_token))
                            .then_some(id))
                        .collect::<Vec<_>>()
                );
                assert_eq!(registry.len(), usize::from(exempt));
            }
        }
    }

    #[test]
    fn detachment_reinsertion_replacement_and_retention_preserve_accounting() {
        let mut connections = Connections::new();
        let mut registry = Registry::default();
        let mut ids = Vec::new();
        for token in 1..=3 {
            let client = connections.client(token, 100_000);
            ids.push(client.state.id);
            registry.insert(token, client);
        }
        assert!(registry.eviction.is_none());
        registry.enable_eviction(None);
        assert_eq!(
            registry.eviction.as_ref().unwrap().candidate(Some(1)),
            Some(ids[0])
        );
        let owner = registry.detach(&1).unwrap();
        assert_eq!(
            registry
                .eviction
                .as_ref()
                .unwrap()
                .candidate_where(Some(1), |id| registry.by_id.contains_key(&id)),
            Some(ids[1])
        );
        registry.insert(1, owner);
        assert_eq!(
            registry.eviction.as_ref().unwrap().candidate(Some(1)),
            Some(ids[0])
        );
        let replacement = connections.client(1, 100_000);
        let replacement_id = replacement.state.id;
        drop(registry.insert(1, replacement));
        assert_eq!(
            registry.eviction.as_ref().unwrap().candidate(Some(1)),
            Some(ids[1])
        );
        registry.retain(|token, _| *token == 1);
        assert_eq!(
            registry.eviction.as_ref().unwrap().candidate(Some(1)),
            Some(replacement_id)
        );
        let expected = registry.get(&1).unwrap().state.audit_memory(&[]);
        assert_eq!(
            registry
                .eviction
                .as_ref()
                .unwrap()
                .candidate(Some(expected + 1)),
            None
        );
        assert_eq!(
            registry
                .eviction
                .as_ref()
                .unwrap()
                .candidate(Some(expected)),
            Some(replacement_id)
        );
        registry.remove(&1);
        assert_eq!(registry.eviction.as_ref().unwrap().candidate(Some(1)), None);
        registry.disable_eviction();
        assert!(registry.eviction.is_none());
    }

    #[test]
    fn pressure_closes_waiters_without_flushing_and_preserves_exempt_clients() {
        let mut connections = Connections::new();
        let mut registry = Registry::default();
        let mut deferred = HashSet::new();
        for token in 1..=3 {
            let mut client =
                connections.client(token, if token == 3 { 1_000_000 } else { 100_000 });
            client.output.extend_from_slice(b"+must-not-send\r\n");
            if token == 1 {
                client.waiting = Some(Waiting {
                    cancelled: None,
                    kind: 2,
                    keys: vec![b"list".as_slice().into()],
                    order: 1,
                    deadline: 0,
                });
                connections
                    .blocked
                    .borrow_mut()
                    .insert(client.state.id, token);
            }
            client.state.no_evict = token == 3;
            deferred.insert(token);
            registry.insert(token, client);
        }
        assert_eq!(
            registry.evict_over_limit(Some(128 * 1024), &connections.blocked, &mut deferred),
            0
        );
        registry.enable_eviction(None);
        assert_eq!(
            registry.evict_over_limit(Some(128 * 1024), &connections.blocked, &mut deferred),
            2
        );
        assert!(connections.blocked.borrow().is_empty());
        assert_eq!(deferred, HashSet::from([3]));
        assert_eq!(registry.len(), 1);
        assert!(registry.get(&3).unwrap().state.no_evict);
        for peer in &mut connections.peers[..2] {
            let mut byte = [0];
            assert_eq!(peer.read(&mut byte).unwrap(), 0);
        }
        let mut client = registry.detach(&3).unwrap();
        client.state.no_evict = false;
        registry.insert(3, client);
        assert_eq!(
            registry.evict_over_limit(Some(128 * 1024), &connections.blocked, &mut deferred),
            1
        );
        assert_eq!(registry.len(), 0);
        assert!(deferred.is_empty());
    }

    #[test]
    fn candidate_refresh_avoids_evicting_a_client_that_shrank_or_became_exempt() {
        let mut connections = Connections::new();
        let mut registry = Registry::default();
        let mut deferred = HashSet::new();
        registry.insert(1, connections.client(1, 400_000));
        registry.insert(2, connections.client(2, 100_000));
        registry.enable_eviction(None);
        registry.get_mut(&1).unwrap().input = Vec::new();
        assert_eq!(
            registry.evict_over_limit(Some(300_000), &connections.blocked, &mut deferred),
            0
        );
        assert_eq!(registry.len(), 2);
        registry.get_mut(&1).unwrap().input = Vec::with_capacity(400_000);
        registry.refresh_eviction(1);
        registry.get_mut(&1).unwrap().state.no_evict = true;
        assert_eq!(
            registry.evict_over_limit(Some(300_000), &connections.blocked, &mut deferred),
            1
        );
        assert!(registry.contains_key(&1));
        assert!(!registry.contains_key(&2));
    }
}
