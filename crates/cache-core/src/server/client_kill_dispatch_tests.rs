use super::*;
use crate::server::*;
use std::{cell::RefCell, rc::Rc};

#[test]
fn matching_peers_drop_output_and_blocked_state_but_owner_waits_for_reply() {
    let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
    let admin = crate::acl::Connection::new(acl.clone());
    admin.set_user(b"alice", &[b"on", b"nopass", b"+@all"]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let poll = Arc::new(Poller::new().unwrap());
    let listener = RegisteredSocket::new(listener, 0, poll.clone()).unwrap();
    let scripts = Rc::new(RefCell::new(crate::engine::scripting::Session::default()));
    let blocked: client_state::BlockedClients = Default::default();
    let make_client = |token| {
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let (socket, _) = listener.accept().unwrap();
        (
            Client::new(
                socket,
                token,
                poll.clone(),
                scripts.clone(),
                blocked.clone(),
                acl.clone(),
            )
            .unwrap(),
            peer,
        )
    };
    let (owner, _owner_peer) = make_client(1);
    let mut clients = client_registry::Registry::default();
    let mut peers = Vec::new();
    let mut deferred = HashSet::new();
    let mut ids = Vec::new();
    for token in 2..=4 {
        let (mut client, peer) = make_client(token);
        if token != 4 {
            client
                .state
                .acl
                .as_mut()
                .unwrap()
                .authenticate(b"alice", b"");
            client.output = b"+must-not-flush\r\n".to_vec();
        }
        if token == 3 {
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
    let mut next = 5;
    let mut network = busy_network::Network {
        pause: &mut Default::default(),
        listener: &listener,
        poll: &poll,
        clients: &mut clients,
        next: &mut next,
        scripts: &scripts,
        acl: &acl,
        blocked: &blocked,
        deferred: &mut deferred,
        active: 1,
        cursor: 0,
        failure: None,
    };
    assert_eq!(
        execute(
            &owner.state,
            &[b"CLIENT", b"KILL", b"USER", b"alice", b"ID", b"bad"],
            Some(&mut network),
            now_ms()
        ),
        (
            Reply::Error("ERR client-id should be greater than 0"),
            false
        )
    );
    assert_eq!(network.clients.len(), 3);
    assert_eq!(network.blocked.borrow().len(), 1);
    assert_eq!(network.deferred.len(), 1);
    assert_eq!(
        execute(
            &owner.state,
            &[b"CLIENT", b"KILL", b"USER", b"alice"],
            Some(&mut network),
            now_ms()
        ),
        (Reply::Integer(2), false)
    );
    assert!(network.clients.get_by_id(ids[0]).is_none());
    assert!(network.clients.get_by_id(ids[1]).is_none());
    assert!(network.clients.get_by_id(ids[2]).is_some());
    assert!(network.blocked.borrow().is_empty());
    assert!(network.deferred.is_empty());
    for peer in &mut peers[..2] {
        let mut byte = [0];
        match peer.read(&mut byte) {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            result => panic!("killed peer remained open or flushed output: {result:?}"),
        }
    }
    let id = owner.state.id.to_string();
    assert_eq!(
        execute(
            &owner.state,
            &[b"CLIENT", b"KILL", b"ID", id.as_bytes()],
            Some(&mut network),
            now_ms()
        ),
        (Reply::Integer(0), false)
    );
    assert_eq!(
        execute(
            &owner.state,
            &[b"CLIENT", b"KILL", b"ID", id.as_bytes(), b"SKIPME", b"no"],
            Some(&mut network),
            now_ms()
        ),
        (Reply::Integer(1), true)
    );
    // Selection never closes the owner before its caller has encoded the reply.
    assert!(!owner.state.close_after_reply);
    assert_eq!(network.clients.len(), 1);
}

#[test]
fn staged_user_recreation_matches_default_until_peer_cleanup() {
    let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
    let admin = crate::acl::Connection::new(acl.clone());
    admin.set_user(b"alice", &[b"on", b"nopass", b"+@all"]);
    let mut peer = crate::acl::Connection::new(acl);
    peer.authenticate(b"alice", b"");
    let staged = admin.begin_transaction().unwrap();
    staged.connection.mutate(&[b"ACL", b"DELUSER", b"alice"]);
    staged
        .connection
        .mutate(&[b"ACL", b"SETUSER", b"alice", b"on", b"nopass"]);
    assert!(staged.connection.user_exists(b"alice"));
    assert!(!peer.matches_user_in(&staged.connection, b"alice"));
    assert!(peer.matches_user_in(&staged.connection, b"default"));
    assert!(peer.matches_user_in(&admin, b"alice"));
    drop(staged);
    assert!(!peer.revoked());
}
