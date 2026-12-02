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
fn no_touch_is_scoped_to_each_client_and_pipeline_command() {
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

    for key in [
        b"quiet".as_slice(),
        b"explicit",
        b"normal",
        b"script",
        b"reset",
    ] {
        engine.execute(&[b"SET", key, b"value"], 0, |_| true);
    }
    let original = engine.access_checkpoint(b"quiet");
    for args in [
        vec![b"CLIENT".as_slice(), b"NO-TOUCH", b"ON"],
        vec![b"GET", b"quiet"],
        vec![b"TOUCH", b"explicit"],
        vec![
            b"EVAL",
            b"return redis.call('GET',KEYS[1])",
            b"1",
            b"script",
        ],
    ] {
        client.input.extend(frame(&args));
    }
    client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap();
    assert_eq!(
        client.output,
        b"+OK\r\n$5\r\nvalue\r\n:1\r\n$5\r\nvalue\r\n"
    );
    assert_eq!(engine.access_checkpoint(b"quiet"), original);
    assert_eq!(engine.access_checkpoint(b"script"), original);
    assert_ne!(engine.access_checkpoint(b"explicit"), original);
    assert!(client.state.no_touch);
    assert!(!engine.access_no_touch);
    // A separate connection must use its own default even after the first read.
    let peer2 = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let (socket2, _) = loop {
        match listener.accept() {
            Ok(connection) => break connection,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "second client accept timeout"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("second client accept: {error}"),
        }
    };
    let mut other = Client::new(
        socket2,
        2,
        poll.clone(),
        scripts.clone(),
        blocked.clone(),
        acl.clone(),
    )
    .unwrap();
    other.input.extend(frame(&[b"GET", b"normal"]));
    other
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap();
    assert_eq!(other.output, b"$5\r\nvalue\r\n");
    assert_ne!(engine.access_checkpoint(b"normal"), original);
    client.output.clear();
    client.input.extend(frame(&[b"RESET"]));
    client.input.extend(frame(&[b"GET", b"reset"]));
    client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap();
    assert_eq!(client.output, b"+RESET\r\n$5\r\nvalue\r\n");
    assert!(!client.state.no_touch);
    assert_ne!(engine.access_checkpoint(b"reset"), original);
    // OBJECT must also reach the engine through normal RESP3 and Lua dispatch.
    client.state.protocol = 3;
    client.output.clear();
    for args in [
        vec![b"OBJECT".as_slice(), b"REFCOUNT", b"quiet"],
        vec![b"OBJECT".as_slice(), b"FREQ", b"missing"],
        vec![b"OBJECT", b"IDLETIME", b"missing"],
        vec![
            b"EVAL_RO",
            b"return redis.call('OBJECT','IDLETIME',KEYS[1])",
            b"1",
            b"missing",
        ],
    ] {
        client.input.extend(frame(&args));
    }
    client
        .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
        .unwrap();
    assert_eq!(client.output, b":1\r\n_\r\n_\r\n_\r\n");
    drop((peer, peer2));
}
