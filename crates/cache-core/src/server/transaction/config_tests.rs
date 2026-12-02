use super::*;
use crate::server::{busy_network, client_eviction::Limit, client_registry::Registry, *};
use std::{cell::RefCell, rc::Rc};

#[test]
fn config_exec_reads_staged_values_and_publishes_only_after_write_admission() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    let poll = Arc::new(Poller::new().unwrap());
    let listener = RegisteredSocket::new(socket, 0, poll.clone()).unwrap();
    let session = Rc::new(RefCell::default());
    let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
    let blocked = Default::default();
    let mut clients = Registry::default();
    clients.config.client_memory = Limit::Bytes(32768);
    let counters = clients.counters.clone();
    let _connection = counters.admit();
    let stats = || {
        let context = crate::server_info::Context {
            counters: counters.clone(),
            ..Default::default()
        };
        let Reply::Verbatim { text, .. } = context.reply(&[b"INFO", b"stats"], 0, 0, String::new)
        else {
            panic!("INFO reply");
        };
        String::from_utf8(text).unwrap()
    };
    let mut next = 1;
    let mut deferred = HashSet::new();
    let mut pause = client_pause::Pause::default();
    let mut network = busy_network::Network {
        pause: &mut pause,
        listener: &listener,
        poll: &poll,
        clients: &mut clients,
        next: &mut next,
        scripts: &session,
        acl: &acl,
        blocked: &blocked,
        deferred: &mut deferred,
        active: 1,
        cursor: 0,
        failure: None,
    };
    let mut state = State::new();
    let mut engine = Engine::new(1024 * 1024);
    let (mut sink, receiver) = channel_with_limit(0, false, 800);
    engine.execute(&[b"SET", b"occupying", &vec![b'x'; 600]], 0, |m| {
        sink.submit(m)
    });
    // Exercise persistence rejection directly; socket integration also checks
    // public queueing, EXEC replies and configuration discovery.
    let commands: &[&[&[u8]]] = &[
        &[b"CONFIG", b"GET", b"maxmemory-clients"],
        &[
            b"CONFIG",
            b"SET",
            b"maxmemory-clients",
            b"64kb",
            b"maxclients",
            b"64",
        ],
        &[b"CONFIG", b"GET", b"maxmemory-clients"],
        &[b"CONFIG", b"SET", b"maxmemory-clients", b"bad"],
        &[b"CONFIG", b"GET", b"maxmemory-clients"],
        &[b"CONFIG", b"RESETSTAT"],
        &[b"SET", b"new", b"value"],
    ];
    state.transaction = Some(Transaction {
        commands: commands
            .iter()
            .map(|args| args.iter().map(|a| a.to_vec()).collect())
            .collect(),
        ..Transaction::default()
    });
    let run = |state: &mut State,
               engine: &mut Engine,
               sink: &mut Sink,
               network: &mut busy_network::Network<'_>| {
        exec(
            state,
            engine,
            sink,
            &None,
            false,
            busy_network::Scripts {
                policy: None,
                session: &session,
                network: Some(network),
            },
        )
    };
    assert!(matches!(
        run(&mut state, &mut engine, &mut sink, &mut network),
        Outcome::Deferred
    ));
    assert!(state.transaction.is_some());
    assert!(stats().contains("total_connections_received:1\r\n"));
    assert_eq!(network.clients.config.max_clients, 128);
    assert_eq!(network.clients.config.client_memory, Limit::Bytes(32768));
    assert!(engine.snapshot(b"new").is_none());
    sink.flush().unwrap();
    drop(receiver.recv().unwrap());
    let Outcome::Encoded(actual) = run(&mut state, &mut engine, &mut sink, &mut network) else {
        panic!("retry did not commit");
    };
    let get = |value: &[u8]| {
        Reply::Map(vec![(
            Reply::Bulk(Some(b"maxmemory-clients".to_vec())),
            Reply::Bulk(Some(value.to_vec())),
        )])
    };
    let expected = Reply::Array(vec![
        get(b"32768"), Reply::Simple("OK"), get(b"65536"),
        Reply::Error("ERR CONFIG SET failed (possibly related to argument 'maxmemory-clients') - argument must be a memory or percent value"),
        get(b"65536"), Reply::Simple("OK"), Reply::Simple("OK"),
    ]);
    let mut wire = Vec::new();
    expected.encode(&mut wire);
    assert_eq!(actual, wire);
    assert_eq!(network.clients.config.client_memory, Limit::Bytes(65536));
    assert!(state.transaction.is_none());
    assert!(stats().contains("total_connections_received:0\r\n"));
    assert_eq!(network.clients.config.max_clients, 64);
    assert!(engine.snapshot(b"new").is_some());
    state.transaction = Some(Transaction {
        commands: vec![vec![
            b"CONFIG".to_vec(),
            b"SET".to_vec(),
            b"maxmemory-clients".to_vec(),
            b"0".to_vec(),
        ]],
        dirty: true,
        ..Transaction::default()
    });
    assert!(matches!(
        run(&mut state, &mut engine, &mut sink, &mut network),
        Outcome::Reply(Reply::Error(_))
    ));
    assert_eq!(network.clients.config.client_memory, Limit::Bytes(65536));
}
