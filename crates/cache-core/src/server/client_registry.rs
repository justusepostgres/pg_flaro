//! Socket-token ownership plus an ordered Redis client-ID index. All removal
//! paths update both maps, including revocation and temporarily detached owners.
mod eviction;
mod timeout;
use super::{client_eviction::Index, Client};
use std::collections::{BTreeMap, HashMap};

#[derive(Default)]
pub(super) struct Registry {
    pub(super) counters: std::sync::Arc<crate::server_info::Counters>,
    by_token: HashMap<usize, Client>,
    by_id: BTreeMap<u64, usize>,
    eviction: Option<Index>,
    pub(super) config: super::runtime_config::Config,
    next_idle_check_ms: i64,
}
impl Registry {
    pub(super) fn len(&self) -> usize {
        self.by_token.len()
    }
    pub(super) fn keys(&self) -> impl Iterator<Item = &usize> {
        self.by_token.keys()
    }
    pub(super) fn values(&self) -> impl Iterator<Item = &Client> {
        self.by_token.values()
    }
    pub(super) fn get_mut(&mut self, token: &usize) -> Option<&mut Client> {
        self.by_token.get_mut(token)
    }
    pub(super) fn get(&self, token: &usize) -> Option<&Client> {
        self.by_token.get(token)
    }
    #[cfg(test)]
    pub(super) fn contains_key(&self, token: &usize) -> bool {
        self.by_token.contains_key(token)
    }
    pub(super) fn insert(&mut self, token: usize, mut client: Client) -> Option<Client> {
        let id = client.state.id;
        if let Some(existing) = self.by_id.get(&id) {
            assert_eq!(*existing, token, "duplicate Redis client ID");
        }
        if let Some(index) = &mut self.eviction {
            if let Some(old) = self.by_token.get(&token).filter(|old| old.state.id != id) {
                index.remove(old.state.id);
            }
            client.snapshot_transport();
            index.update(id, client.state.audit_memory(&[]), !client.state.no_evict);
        }
        let previous = self.by_token.insert(token, client);
        if let Some(old) = &previous {
            self.by_id.remove(&old.state.id);
        }
        self.by_id.insert(id, token);
        previous
    }
    pub(super) fn remove(&mut self, token: &usize) -> Option<Client> {
        let client = self.detach(token)?;
        if let Some(index) = &mut self.eviction {
            index.remove(client.state.id);
        }
        Some(client)
    }
    /// A command temporarily owns its client outside the map. Preserve the
    /// memory charge and bucket position until reinsertion or explicit cleanup.
    pub(super) fn detach(&mut self, token: &usize) -> Option<Client> {
        let client = self.by_token.remove(token)?;
        let indexed_token = self.by_id.remove(&client.state.id);
        debug_assert_eq!(indexed_token, Some(*token));
        Some(client)
    }
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&usize, &mut Client) -> bool) {
        let by_id = &mut self.by_id;
        let eviction = &mut self.eviction;
        self.by_token.retain(|token, client| {
            let id = client.state.id;
            let retained = keep(token, client);
            assert_eq!(id, client.state.id, "registered client identity changed");
            if !retained {
                by_id.remove(&id);
                if let Some(index) = eviction {
                    index.remove(id);
                }
            }
            retained
        });
    }
    #[cfg(test)]
    pub(super) fn get_by_id(&self, id: u64) -> Option<&Client> {
        self.by_id
            .get(&id)
            .and_then(|token| self.by_token.get(token))
    }
    pub(super) fn get_mut_by_id(&mut self, id: u64) -> Option<&mut Client> {
        let token = *self.by_id.get(&id)?;
        self.by_token.get_mut(&token)
    }
    /// Walk creation order once. Socket-token lookups are expected O(1), so
    /// listing all clients does not perform a tree search for every row.
    pub(super) fn visit_ordered_mut(&mut self, mut emit: impl FnMut(&mut Client)) {
        for token in self.by_id.values() {
            emit(self.by_token.get_mut(token).expect("indexed client exists"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::*;
    use std::{cell::RefCell, rc::Rc};
    #[test]
    fn replacement_detachment_reinsertion_and_retention_keep_indices_consistent() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = Arc::new(Poller::new().unwrap());
        let scripts = Rc::new(RefCell::new(crate::engine::scripting::Session::default()));
        let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
        let mut peers = Vec::new();
        let mut make_client = |token| {
            peers.push(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            let (socket, _) = listener.accept().unwrap();
            Client::new(
                socket,
                token,
                poll.clone(),
                scripts.clone(),
                Default::default(),
                acl.clone(),
            )
            .unwrap()
        };
        let mut registry = Registry::default();
        let mut ids = Vec::new();
        for token in [30, 10, 20] {
            let client = make_client(token);
            ids.push(client.state.id);
            registry.insert(token, client);
        }
        let ordered = |registry: &mut Registry, active: Option<u64>| {
            let mut ids = Vec::new();
            registry.visit_ordered_mut(|client| ids.push(client.state.id));
            if let Some(id) = active {
                if let Err(index) = ids.binary_search(&id) {
                    ids.insert(index, id);
                }
            }
            ids
        };
        assert_eq!(ordered(&mut registry, None), ids);
        assert_eq!(ordered(&mut registry, Some(ids[1])), ids);
        let owner = registry.detach(&10).unwrap();
        assert!(registry.get_by_id(ids[1]).is_none());
        assert_eq!(ordered(&mut registry, None), [ids[0], ids[2]]);
        assert_eq!(ordered(&mut registry, Some(owner.state.id)), ids);
        registry.insert(10, owner);
        assert_eq!(ordered(&mut registry, None), ids);
        let replacement = make_client(40);
        let replacement_id = replacement.state.id;
        // Registry token is independent of the socket's polling token here;
        // production replacement still drops the old registered socket safely.
        drop(registry.insert(30, replacement));
        assert!(registry.get_by_id(ids[0]).is_none());
        assert_eq!(
            ordered(&mut registry, None),
            [ids[1], ids[2], replacement_id]
        );
        registry.retain(|token, _| *token == 20);
        assert_eq!(ordered(&mut registry, None), [ids[2]]);
        assert!(registry.get_by_id(ids[1]).is_none());
        assert!(registry.get_by_id(replacement_id).is_none());
        registry.remove(&20);
        assert_eq!(registry.len(), 0);
        assert!(ordered(&mut registry, None).is_empty());
    }
}
