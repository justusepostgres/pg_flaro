use super::*;
use std::{cell::RefCell, rc::Rc};

fn frame(args: &[&[u8]]) -> Vec<u8> {
    let mut wire = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        wire.extend_from_slice(arg);
        wire.extend_from_slice(b"\r\n");
    }
    wire
}

#[test]
fn pause_retains_pipeline_and_resumes_once_without_unblock_registration() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    listener.set_nonblocking(true).unwrap();
    let poll = Arc::new(Poller::new().unwrap());
    let listener = RegisteredSocket::new(listener, 0, poll.clone()).unwrap();
    let scripts = Rc::new(RefCell::default());
    let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
    let blocked = client_state::BlockedClients::default();
    let mut client = Client::new(
        socket,
        1,
        poll.clone(),
        scripts.clone(),
        blocked.clone(),
        acl.clone(),
    )
    .unwrap();
    let mut clients = client_registry::Registry::default();
    let mut next = 2;
    let mut deferred = HashSet::new();
    let mut pause = client_pause::Pause::default();
    let mut network = busy_network::Network {
        pause: &mut pause,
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
    let mut engine = Engine::new(1024 * 1024);
    let (mut sink, _receiver) = channel(0);
    let mut cluster = None;
    let ready = HashMap::new();
    network.pause.apply(
        client_pause::Request {
            mode: client_pause::Mode::Write,
            until_ms: now_ms() + 60_000,
        },
        now_ms(),
    );
    client.input.extend(frame(&[b"PING"]));
    let mut pending = frame(&[b"INCR", b"counter"]);
    pending.extend(frame(&[b"GET", b"counter"]));
    client.input.extend_from_slice(&pending);
    for _ in 0..3 {
        assert!(client
            .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
            .unwrap());
        assert_eq!(client.input, pending);
        assert_eq!(client.output, b"+PONG\r\n");
        assert_eq!(client.state.command_counter.get(), 1);
        assert!(client.paused);
        assert!(client.waiting.is_none());
        assert!(blocked.borrow().is_empty());
        assert!(engine.snapshot(b"counter").is_none());
        client.snapshot_transport();
        assert!(client.state.transport.blocked);
        assert_eq!(client.state.transport.argument_bytes, 11);
    }
    network.pause.unpause();
    assert!(!client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert!(client.input.is_empty());
    assert_eq!(client.output, b"+PONG\r\n:1\r\n$1\r\n1\r\n");
    assert_eq!(client.state.command_counter.get(), 3);
    assert!(!client.paused);
    assert!(!engine.expiration_paused);
    // EXEC uses the queue's stored classification. The entire transaction
    // remains queued until the pause ends, and executes exactly once.
    client.input.extend(frame(&[b"MULTI"]));
    client.input.extend(frame(&[b"INCR", b"counter"]));
    assert!(!client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    let before_exec = client.state.command_counter.get();
    network.pause.apply(
        client_pause::Request {
            mode: client_pause::Mode::Write,
            until_ms: now_ms() + 60_000,
        },
        now_ms(),
    );
    client.input.extend(frame(&[b"EXEC"]));
    assert!(client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert_eq!(client.state.command_counter.get(), before_exec);
    assert_eq!(
        client.state.transaction.as_ref().unwrap().command_count(),
        1
    );
    assert_eq!(
        engine.execute(&[b"GET", b"counter"], now_ms(), |_| true),
        Reply::Bulk(Some(b"1".to_vec()))
    );
    network.pause.unpause();
    assert!(!client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert!(client.state.transaction.is_none());
    assert!(client.output.ends_with(b"*1\r\n:2\r\n"));
    // Backpressure rolls back a staged pause along with the write. Publishing
    // it early would prevent the retained EXEC from ever reaching admission.
    for args in [
        vec![b"MULTI".as_slice()],
        vec![b"CLIENT".as_slice(), b"PAUSE", b"10000", b"WRITE"],
        vec![b"INCR".as_slice(), b"counter"],
        vec![b"EXEC".as_slice()],
    ] {
        client.input.extend(frame(&args));
    }
    sink.pending.store(sink.pending_limit(), Ordering::Relaxed);
    assert!(client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert!(client.state.transaction.is_some());
    assert!(network.pause.current(now_ms()).is_none());
    assert!(!engine.expiration_paused);
    sink.pending.store(0, Ordering::Relaxed);
    assert!(!client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert!(client.state.transaction.is_none());
    assert!(network.pause.current(now_ms()).is_some());
    assert!(engine.expiration_paused);
    assert!(client.output.ends_with(b"*2\r\n+OK\r\n:3\r\n"));
    network.pause.unpause();
    let completed = client.state.command_counter.get();
    network.pause.apply(
        client_pause::Request {
            mode: client_pause::Mode::All,
            until_ms: now_ms() + 60_000,
        },
        now_ms(),
    );
    client.input.extend(frame(&[b"GET", b"counter"]));
    assert!(client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap());
    assert_eq!(client.state.command_counter.get(), completed);
    peer.shutdown(std::net::Shutdown::Both).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match client.commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network) {
            Err(error) => {
                assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
                break;
            }
            Ok(blocked) => assert!(blocked),
        }
        assert!(
            Instant::now() < deadline,
            "paused disconnect was not detected"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
