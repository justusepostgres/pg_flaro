//! Native Redis counter fixtures through the production connection dispatcher.
use super::*;
use std::{cell::RefCell, rc::Rc};

#[test]
fn native_client_execution_counts_include_nested_lua_but_not_admission_rejections() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("client_state/command-counter-fixtures.json")).unwrap();
    let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
    let admin = crate::acl::Connection::new(acl.clone());
    admin.set_user(b"reader", &[b"on", b"nopass", b"+@all", b"-set", b"~*"]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    listener.set_nonblocking(true).unwrap();
    let poll = Arc::new(Poller::new().unwrap());
    let listener = RegisteredSocket::new(listener, 0, poll.clone()).unwrap();
    let scripts = Rc::new(RefCell::new(crate::engine::scripting::Session::default()));
    let blocked: client_state::BlockedClients = Default::default();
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
    let mut engine = Engine::new(1024 * 1024);
    let (mut sink, _rx) = channel(0);
    let mut cluster = None;
    let ready = HashMap::new();
    let mut run = |client: &mut Client, args: &[&str]| {
        client.output.clear();
        client
            .input
            .extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            client
                .input
                .extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            client.input.extend_from_slice(arg.as_bytes());
            client.input.extend_from_slice(b"\r\n");
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut blocked_command = None;
        let mut blocked_argument_bytes = None;
        while !client.input.is_empty() {
            client
                .commands(&mut engine, &mut sink, &mut cluster, &ready, &mut network)
                .unwrap();
            if client.waiting.is_some() {
                blocked_command = client.state.transport.last_command;
                blocked_argument_bytes = Some(client.state.transport.argument_bytes as u64);
                assert_eq!(client.state.transport.command_heap, 0);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "command stalled: {args:?}"
            );
            if !client.input.is_empty() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        (blocked_command, blocked_argument_bytes)
    };
    run(&mut client, &["CLIENT", "ID"]);
    run(&mut client, &["AUTH", "reader", ""]);
    assert_eq!(
        client.state.command_counter.get(),
        fixture["initial"].as_u64().unwrap()
    );
    for step in fixture["steps"].as_array().unwrap() {
        let args: Vec<_> = step["command"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arg| arg.as_str().unwrap())
            .collect();
        admin.log_reply(&[b"ACL", b"LOG", b"RESET"]);
        let (blocked_command, blocked_argument_bytes) = run(&mut client, &args);
        assert_eq!(
            blocked_command,
            step["blocked_command"].as_str(),
            "blocked command for {args:?}"
        );
        assert_eq!(
            blocked_argument_bytes,
            step["blocked_argument_bytes"].as_u64(),
            "blocked argument bytes for {args:?}"
        );
        assert_eq!(client.state.transport.command_heap, 0);
        let idle_info = client.state.audit_info(&[]);
        let argument_bytes = idle_info
            .split(|byte| *byte == b' ')
            .find_map(|field| field.strip_prefix(b"argv-mem="))
            .unwrap();
        assert_eq!(
            argument_bytes,
            step["argument_bytes"]
                .as_u64()
                .unwrap()
                .to_string()
                .as_bytes(),
            "idle argument bytes for {args:?}"
        );
        let last_command = idle_info
            .split(|byte| *byte == b' ')
            .find_map(|field| field.strip_prefix(b"cmd="))
            .unwrap();
        assert_eq!(
            last_command,
            step["last_command"].as_str().unwrap().as_bytes(),
            "idle last command for {args:?}"
        );
        assert_eq!(
            client.output == b"+QUEUED\r\n",
            step["queued"].as_bool().unwrap(),
            "queued reply for {args:?}"
        );
        let multi = client
            .state
            .transaction
            .as_ref()
            .map_or(-1, |tx| tx.command_count() as i64);
        let memory = client
            .state
            .transaction
            .as_ref()
            .map_or(0, |tx| tx.argument_memory());
        assert_eq!(
            multi,
            step["multi"].as_i64().unwrap(),
            "queue length for {args:?}"
        );
        assert_eq!(
            memory as u64,
            step["multi_memory"].as_u64().unwrap(),
            "queue memory for {args:?}"
        );
        let Reply::Array(records) = admin.log_reply(&[b"ACL", b"LOG"]) else {
            panic!("log")
        };
        super::client_audit_tests::assert_records(&records, &step["audit_records"], &args);
        let mut actual_flags = Vec::new();
        let mut actual_watches = Vec::new();
        let mut actual_fields = Vec::new();
        let actual: Vec<_> = records
            .iter()
            .map(|record| {
                let Reply::Map(fields) = record else {
                    panic!("record")
                };
                let (_, Reply::Bulk(Some(info))) = fields
                    .iter()
                    .find(|(key, _)| key == &Reply::Bulk(Some(b"client-info".to_vec())))
                    .unwrap()
                else {
                    panic!("info")
                };
                let names: Vec<_> = info
                    .split(|byte| *byte == b' ')
                    .map(|field| {
                        String::from_utf8(
                            field[..field.iter().position(|byte| *byte == b'=').unwrap()].to_vec(),
                        )
                        .unwrap()
                    })
                    .collect();
                actual_fields.push(names);
                let number = |name: &[u8]| -> usize {
                    let value = info
                        .split(|byte| *byte == b' ')
                        .find_map(|field| field.strip_prefix(name))
                        .unwrap();
                    std::str::from_utf8(value).unwrap().parse().unwrap()
                };
                assert!(
                    number(b"tot-mem=")
                        > number(b"qbuf=") + number(b"qbuf-free=") + number(b"rbs=")
                );
                let flags = info
                    .split(|byte| *byte == b' ')
                    .find_map(|field| field.strip_prefix(b"flags="))
                    .unwrap();
                actual_flags.push(String::from_utf8(flags.to_vec()).unwrap());
                let watches = info
                    .split(|byte| *byte == b' ')
                    .find_map(|field| field.strip_prefix(b"watch="))
                    .unwrap();
                actual_watches.push(
                    std::str::from_utf8(watches)
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                );
                let count = info
                    .split(|byte| *byte == b' ')
                    .find_map(|field| field.strip_prefix(b"tot-cmds="))
                    .unwrap();
                std::str::from_utf8(count).unwrap().parse::<u64>().unwrap()
            })
            .collect();
        let expected: Vec<_> = step["audit_counts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .collect();
        assert_eq!(actual, expected, "audit counts for {args:?}");
        let expected_flags: Vec<_> = step["audit_flags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|flag| flag.as_str().unwrap())
            .collect();
        assert_eq!(actual_flags, expected_flags, "audit flags for {args:?}");
        let expected_fields: Vec<Vec<_>> = step["audit_fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|fields| {
                fields
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|field| field.as_str().unwrap())
                    .collect()
            })
            .collect();
        assert_eq!(
            actual_fields, expected_fields,
            "audit field names for {args:?}"
        );
        let expected_watches: Vec<_> = step["audit_watches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .collect();
        assert_eq!(
            actual_watches, expected_watches,
            "audit watches for {args:?}"
        );
        assert_eq!(
            client.state.command_counter.get(),
            step["count"].as_u64().unwrap(),
            "{args:?}"
        );
    }
}
