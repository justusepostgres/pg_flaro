//! Deleted identities lose their sockets, even without a readable socket event.
use super::*;

pub(super) fn sweep(
    acl: &crate::acl::Shared,
    revision: &mut Arc<()>,
    clients: &mut client_registry::Registry,
    blocked: &client_state::BlockedClients,
    deferred: &mut HashSet<usize>,
) {
    let current = acl.borrow().revision();
    if Arc::ptr_eq(revision, &current) {
        return;
    }
    clients.retain(|token, client| {
        if client.state.acl.as_ref().is_some_and(|acl| acl.revoked()) {
            blocked.borrow_mut().remove(&client.state.id);
            deferred.remove(token);
            // Dropping RegisteredSocket also removes its polling registration.
            // Discard pending input/output; neither may run under a new identity.
            false
        } else {
            true
        }
    });
    *revision = current;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, rc::Rc};

    #[test]
    fn deleted_idle_and_blocked_clients_close_without_flushing_pending_output() {
        let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
        let admin = crate::acl::Connection::new(acl.clone());
        assert_eq!(
            admin.mutate(&[b"ACL", b"SETUSER", b"alice", b"on", b"nopass", b"+@all", b"~*"]),
            Some(Reply::Simple("OK"))
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = Arc::new(Poller::new().unwrap());
        let scripts = Rc::new(RefCell::new(crate::engine::scripting::Session::default()));
        let blocked: client_state::BlockedClients = Default::default();
        let mut clients = client_registry::Registry::default();
        let mut peers = Vec::new();
        let mut ids = Vec::new();
        let mut deferred = HashSet::new();
        for token in 1..=3 {
            let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            let (socket, _) = listener.accept().unwrap();
            let mut client = Client::new(
                socket,
                token,
                poll.clone(),
                scripts.clone(),
                blocked.clone(),
                acl.clone(),
            )
            .unwrap();
            if token != 3 {
                client
                    .state
                    .acl
                    .as_mut()
                    .unwrap()
                    .authenticate(b"alice", b"");
                client.output = b"+must-not-send\r\n".to_vec();
                client.input = b"*1\r\n$4\r\nPING\r\n".to_vec();
            }
            if token == 2 {
                client.waiting = Some(Waiting {
                    cancelled: None,
                    kind: 2,
                    keys: vec![b"list".as_slice().into()],
                    order: 1,
                    deadline: 0,
                });
                blocked.borrow_mut().insert(client.state.id, token);
                deferred.insert(token);
            }
            ids.push(client.state.id);
            clients.insert(token, client);
            peers.push(peer);
        }
        let mut revision = acl.borrow().revision();
        // Disabling login does not revoke already authenticated Redis clients.
        admin.mutate(&[b"ACL", b"SETUSER", b"alice", b"off"]);
        sweep(&acl, &mut revision, &mut clients, &blocked, &mut deferred);
        assert_eq!(clients.len(), 3);
        admin.mutate(&[b"ACL", b"DELUSER", b"alice"]);
        admin.mutate(&[
            b"ACL", b"SETUSER", b"alice", b"on", b"nopass", b"+@all", b"~*",
        ]);
        sweep(&acl, &mut revision, &mut clients, &blocked, &mut deferred);
        assert_eq!(clients.len(), 1);
        assert!(clients.contains_key(&3));
        assert!(clients.get_by_id(ids[0]).is_none());
        assert!(clients.get_by_id(ids[1]).is_none());
        assert_eq!(clients.get_by_id(ids[2]).unwrap().state.id, ids[2]);
        let mut remaining_ids = Vec::new();
        clients.visit_ordered_mut(|client| remaining_ids.push(client.state.id));
        assert_eq!(remaining_ids, [ids[2]]);
        assert!(blocked.borrow().is_empty());
        assert!(deferred.is_empty());
        for peer in &mut peers[..2] {
            let mut byte = [0];
            match peer.read(&mut byte) {
                Ok(0) => {}
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
                result => panic!("revoked socket remained open or emitted data: {result:?}"),
            }
        }
        // No catalog change means no repeat scan or disruption of survivors.
        sweep(&acl, &mut revision, &mut clients, &blocked, &mut deferred);
        assert_eq!(clients.len(), 1);
    }
}
