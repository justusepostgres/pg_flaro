//! Socket servicing while the owner connection is detached and executing Lua.
use super::*;
use crate::engine::scripting::{session::BusyService, Control, Session};
use std::{cell::RefCell, rc::Rc};

pub(super) struct Network<'a> {
    pub pause: &'a mut client_pause::Pause,
    pub listener: &'a RegisteredSocket<TcpListener>,
    pub poll: &'a Arc<Poller>,
    pub clients: &'a mut client_registry::Registry,
    pub next: &'a mut usize,
    pub scripts: &'a Rc<RefCell<Session>>,
    pub acl: &'a crate::acl::Shared,
    pub blocked: &'a client_state::BlockedClients,
    pub deferred: &'a mut HashSet<usize>,
    pub active: usize,
    pub cursor: usize,
    pub failure: Option<io::Error>,
}
impl Network<'_> {
    pub(super) fn info_context(&self, owner_blocked: bool) -> crate::server_info::Context {
        crate::server_info::Context {
            port: self
                .listener
                .local_addr()
                .map_or(0, |address| address.port()),
            reset: None,
            counters: self.clients.counters.clone(),
            cluster_enabled: false,
            maxclients: self.clients.config.max_clients,
            blocked: self
                .clients
                .values()
                .filter(|client| client.waiting.is_some() || client.paused)
                .count()
                + usize::from(owner_blocked),
        }
    }
    pub fn accept(&mut self, cluster_enabled: bool) -> io::Result<()> {
        for _ in 0..32 {
            match self.listener.accept() {
                Ok((mut socket, _)) => {
                    if self.clients.len() + self.active >= self.clients.config.max_clients {
                        self.clients.counters.reject();
                        let error = if cluster_enabled {
                            b"-ERR max number of clients + cluster connections reached\r\n"
                                .as_slice()
                        } else {
                            b"-ERR max number of clients reached\r\n"
                        };
                        // Match Redis's best-effort write before closing. A
                        // rejected connection must never block the event loop
                        // or consume a registered client ID/polling token.
                        if socket.set_nonblocking(true).is_ok() {
                            let _ = socket.write(error);
                        }
                        continue;
                    }
                    let token = *self.next;
                    if self.clients.config.tcp_keepalive_seconds != 0 {
                        // Like Redis, socket tuning is best-effort and applies
                        // only at accept time. CONFIG does not retune old peers.
                        let _ = socket_options::keepalive(
                            &socket,
                            self.clients.config.tcp_keepalive_seconds,
                        );
                    }
                    *self.next = token
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("token overflow"))?;
                    let mut client = Client::new(
                        socket,
                        token,
                        self.poll.clone(),
                        self.scripts.clone(),
                        self.blocked.clone(),
                        self.acl.clone(),
                    )?;
                    client.connection_metrics = Some(self.clients.counters.admit());
                    client.state.command_counter =
                        crate::client_metrics::CommandCounter::for_server(
                            self.clients.counters.clone(),
                        );
                    self.clients.insert(token, client);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
    fn service(
        &mut self,
        engine: &mut Engine,
        control: &Control,
        now: i64,
        cluster: Option<&crate::cluster::Cluster>,
    ) -> io::Result<()> {
        let result = self.service_inner(engine, control, now, cluster);
        if let Err(error) = result {
            let returned = io::Error::new(error.kind(), error.to_string());
            self.failure = Some(error);
            return Err(returned);
        }
        Ok(())
    }
    fn service_inner(
        &mut self,
        engine: &mut Engine,
        control: &Control,
        _now: i64,
        cluster: Option<&crate::cluster::Cluster>,
    ) -> io::Result<()> {
        self.accept(cluster.is_some())?;
        self.clients
            .expire_idle(now_ms(), self.blocked, self.deferred);
        self.clients
            .enforce_memory_limit(engine.memory_limit(), self.blocked, self.deferred);
        let mut tokens: Vec<_> = self.clients.keys().copied().collect();
        tokens.sort_unstable();
        let start = tokens.partition_point(|token| *token <= self.cursor);
        for &token in tokens.iter().cycle().skip(start).take(tokens.len().min(32)) {
            self.cursor = token;
            let Some(client) = self.clients.get_mut(&token) else {
                continue;
            };
            let result = (|| -> io::Result<()> {
                if client.state.acl.as_ref().is_some_and(|acl| acl.revoked()) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                let mut more = false;
                if client.waiting.is_none() && !client.paused {
                    let mut controls = busy::Controls {
                        engine,
                        cluster,
                        control,
                        now: now_ms(),
                    };
                    more = client.busy_read(&mut controls)?;
                } else {
                    // Preserve blocked commands and their queued input. Detect
                    // disconnects without consuming a byte or running a pop.
                    let mut byte = [0];
                    match client.socket.peek(&mut byte) {
                        Ok(0) => return Err(io::ErrorKind::ConnectionAborted.into()),
                        Err(error)
                            if !matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            return Err(error)
                        }
                        _ => {}
                    }
                }
                client.write()?;
                if client.closing && client.output.is_empty() {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                if more || client.waiting.is_some() || client.paused {
                    self.deferred.insert(token);
                } else {
                    self.deferred.remove(&token);
                }
                let writable = !client.output.is_empty();
                let readable = !more && client.waiting.is_none() && !client.paused;
                if writable != client.writable || readable != client.readable {
                    let mut interest = Event::none(token);
                    interest.readable = readable;
                    interest.writable = writable;
                    self.poll
                        .modify_with_mode(&client.socket.socket, interest, PollMode::Level)?;
                    client.writable = writable;
                    client.readable = readable;
                }
                Ok(())
            })();
            if result.is_err() {
                self.deferred.remove(&token);
                if let Some(client) = self.clients.remove(&token) {
                    self.blocked.borrow_mut().remove(&client.state.id);
                }
            } else {
                self.clients.refresh_eviction(token);
            }
            self.clients
                .enforce_memory_limit(engine.memory_limit(), self.blocked, self.deferred);
        }
        engine.info.blocked = self.info_context(false).blocked;
        Ok(())
    }
}

pub(super) struct Scripts<'a, 'b> {
    pub policy: Option<crate::acl::Policy>,
    pub session: &'a RefCell<Session>,
    pub network: Option<&'a mut Network<'b>>,
}
impl Scripts<'_, '_> {
    pub fn execute(
        &mut self,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&crate::cluster::Cluster, bool)>,
        now: i64,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Reply {
        let session = self.session;
        self.execute_on(
            &mut session.borrow_mut(),
            engine,
            args,
            cluster,
            now,
            submit,
        )
    }
    pub fn execute_on(
        &mut self,
        session: &mut Session,
        engine: &mut Engine,
        args: &[&[u8]],
        cluster: Option<(&crate::cluster::Cluster, bool)>,
        now: i64,
        submit: impl FnMut(Mutations) -> bool,
    ) -> Reply {
        match self.network.as_deref_mut() {
            None => session.execute_authorized(
                engine,
                args,
                cluster,
                now,
                submit,
                crate::engine::scripting::session::Invocation {
                    policy: self.policy.as_ref(),
                    service: None,
                },
            ),
            Some(network) => {
                let mut callback = |engine: &mut Engine, control: &Control, now| {
                    network.service(engine, control, now, cluster.map(|(cluster, _)| cluster))
                };
                session.execute_authorized(
                    engine,
                    args,
                    cluster,
                    now,
                    submit,
                    crate::engine::scripting::session::Invocation {
                        policy: self.policy.as_ref(),
                        service: Some(BusyService {
                            busy_after: Duration::from_secs(5),
                            interval: Duration::from_millis(1),
                            callback: &mut callback,
                        }),
                    },
                )
            }
        }
    }
}

impl Client {
    fn busy_read(&mut self, controls: &mut busy::Controls<'_>) -> io::Result<bool> {
        self.snapshot_transport();
        if self.state.acl.as_ref().is_some_and(|acl| acl.revoked()) {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }

        let mut process = |client: &mut Client| {
            client.state.refresh_watch_status(controls.engine);
            let asking = std::cell::Cell::new(client.asking);
            let result = busy::process_with_busy_message(
                &mut client.input,
                &mut client.output,
                &mut client.state,
                &mut client.closing,
                controls.control.busy_message(),
                |args, state| controls.execute(args, state, asking.get()),
                |state| {
                    if state.transaction.is_none() {
                        asking.set(false);
                    }
                },
            );
            client.asking = asking.get();
            result
        };
        if process(self)? {
            return Ok(true);
        }
        if self.closing {
            return Ok(false);
        }
        let mut bytes = [0u8; 8192];
        match self.socket.read(&mut bytes) {
            Ok(0) => self.closing = true,
            Ok(count) => {
                self.received(count);
                self.input.extend_from_slice(&bytes[..count]);
                if self.input.len() > protocol::MAX_TRANSFER_FRAME {
                    return Err(io::Error::other("input limit"));
                }
                return process(self);
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error),
        }
        Ok(false)
    }
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn keepalive_settings_apply_to_new_sockets_without_retuning_existing_clients() {
        fn option(client: &Client, level: libc::c_int, name: libc::c_int) -> libc::c_int {
            let mut value: libc::c_int = 0;
            let mut length = std::mem::size_of_val(&value) as libc::socklen_t;
            // SAFETY: fd is live, both output pointers reference valid writable
            // storage, and length describes the integer option value.
            assert_eq!(
                unsafe {
                    libc::getsockopt(
                        client.socket.as_raw_fd(),
                        level,
                        name,
                        (&mut value as *mut libc::c_int).cast(),
                        &mut length,
                    )
                },
                0
            );
            assert_eq!(length as usize, std::mem::size_of_val(&value));
            value
        }
        #[cfg(target_os = "linux")]
        let idle = libc::TCP_KEEPIDLE;
        #[cfg(target_os = "macos")]
        let idle = libc::TCP_KEEPALIVE;
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        socket.set_nonblocking(true).unwrap();
        let poll = Arc::new(Poller::new().unwrap());
        let listener = RegisteredSocket::new(socket, 0, poll.clone()).unwrap();
        let scripts = Rc::new(RefCell::new(Session::default()));
        let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
        let blocked = Default::default();
        let mut clients = client_registry::Registry::default();
        let mut next = 1;
        let mut deferred = HashSet::new();
        let mut pause = client_pause::Pause::default();
        let mut network = Network {
            pause: &mut pause,
            listener: &listener,
            poll: &poll,
            clients: &mut clients,
            next: &mut next,
            scripts: &scripts,
            acl: &acl,
            blocked: &blocked,
            deferred: &mut deferred,
            active: 0,
            cursor: 0,
            failure: None,
        };
        assert_eq!(network.clients.config.tcp_keepalive_seconds, 300);
        let mut peers = Vec::new();
        for (token, seconds) in [(1, 300), (2, 0), (3, 6), (4, 1)] {
            network.clients.config.tcp_keepalive_seconds = seconds;
            peers.push(TcpStream::connect(address).unwrap());
            let deadline = Instant::now() + Duration::from_secs(2);
            while network.clients.get(&token).is_none() {
                network.accept(false).unwrap();
                assert!(
                    Instant::now() < deadline,
                    "accept timeout for token {token}"
                );
                if network.clients.get(&token).is_none() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            let client = network.clients.get(&token).unwrap();
            // Darwin may return the SO_KEEPALIVE option bit (8), whereas Linux
            // returns 1. The socket API defines enabled as any nonzero value.
            assert_eq!(
                option(client, libc::SOL_SOCKET, libc::SO_KEEPALIVE) != 0,
                seconds != 0
            );
            if seconds != 0 {
                assert_eq!(option(client, libc::IPPROTO_TCP, idle), seconds as i32);
                assert_eq!(
                    option(client, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL),
                    (seconds / 3).max(1) as i32
                );
                assert_eq!(option(client, libc::IPPROTO_TCP, libc::TCP_KEEPCNT), 3);
            }
            assert_eq!(
                option(network.clients.get(&1).unwrap(), libc::IPPROTO_TCP, idle),
                300
            );
        }
        assert_eq!(
            option(
                network.clients.get(&2).unwrap(),
                libc::SOL_SOCKET,
                libc::SO_KEEPALIVE
            ),
            0
        );
    }

    #[test]
    fn excess_connections_receive_native_error_and_released_slots_are_reusable() {
        for cluster in [false, true] {
            for active in [0, 1] {
                let socket = TcpListener::bind("127.0.0.1:0").unwrap();
                let address = socket.local_addr().unwrap();
                socket.set_nonblocking(true).unwrap();
                let poll = Arc::new(Poller::new().unwrap());
                let listener = RegisteredSocket::new(socket, 0, poll.clone()).unwrap();
                let scripts = Rc::new(RefCell::new(Session::default()));
                let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
                let blocked = Default::default();
                let mut clients = client_registry::Registry::default();
                let mut next = 1;
                let mut deferred = HashSet::new();
                let mut pause = client_pause::Pause::default();
                let mut network = Network {
                    pause: &mut pause,
                    listener: &listener,
                    poll: &poll,
                    clients: &mut clients,
                    next: &mut next,
                    scripts: &scripts,
                    acl: &acl,
                    blocked: &blocked,
                    deferred: &mut deferred,
                    active,
                    cursor: 0,
                    failure: None,
                };
                let mut peers = Vec::new();
                for _ in 0..MAX_CLIENTS - active {
                    peers.push(TcpStream::connect(address).unwrap());
                    network.accept(cluster).unwrap();
                }
                assert_eq!(network.clients.len() + active, MAX_CLIENTS);
                let next_before = *network.next;
                let mut rejected = TcpStream::connect(address).unwrap();
                rejected
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                network.accept(cluster).unwrap();
                let mut error = Vec::new();
                rejected.read_to_end(&mut error).unwrap();
                assert_eq!(
                    error,
                    if cluster {
                        b"-ERR max number of clients + cluster connections reached\r\n".as_slice()
                    } else {
                        b"-ERR max number of clients reached\r\n"
                    }
                );
                assert_eq!(*network.next, next_before);
                assert_eq!(network.clients.len() + active, MAX_CLIENTS);
                network.clients.remove(&1);
                peers.push(TcpStream::connect(address).unwrap());
                let deadline = Instant::now() + Duration::from_secs(2);
                while *network.next == next_before {
                    network.accept(cluster).unwrap();
                    assert!(Instant::now() < deadline, "replacement accept timeout");
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(*network.next, next_before + 1);
                assert_eq!(network.clients.len() + active, MAX_CLIENTS);
                assert!(network.clients.get(&next_before).is_some());
            }
        }
    }

    #[test]
    fn fragmented_busy_auth_counts_socket_bytes_and_unflushed_reply_once() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_nodelay(true).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let (socket, _) = listener.accept().unwrap();
        let acl = Rc::new(RefCell::new(crate::acl::persistence::Store::memory()));
        let mut client = Client::new(
            socket,
            1,
            Arc::new(Poller::new().unwrap()),
            Rc::new(RefCell::new(Session::default())),
            Default::default(),
            acl,
        )
        .unwrap();
        let control = Control::default();
        let mut engine = Engine::new(1024 * 1024);
        let mut controls = busy::Controls {
            engine: &mut engine,
            cluster: None,
            control: &control,
            now: now_ms(),
        };
        let request = b"*3\r\n$4\r\nAUTH\r\n$7\r\nmissing\r\n$6\r\nsecret\r\n";
        let poll_read = |client: &mut Client, controls: &mut busy::Controls<'_>, expected: u64| {
            let deadline = Instant::now() + Duration::from_secs(2);
            while client.state.transport.net_in < expected {
                client.busy_read(controls).unwrap();
                assert!(Instant::now() < deadline, "socket read timeout");
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        peer.write_all(&request[..10]).unwrap();
        poll_read(&mut client, &mut controls, 10);
        assert!(client.output.is_empty());
        assert_eq!(client.state.transport.net_out, 0);
        peer.write_all(&request[10..]).unwrap();
        poll_read(&mut client, &mut controls, request.len() as u64);
        let output = client.output.clone();
        assert!(output.starts_with(b"-WRONGPASS"));
        assert_eq!(client.state.command_counter.get(), 1);
        assert_eq!(client.state.transport.net_out, 0);
        let Reply::Array(rows) = client
            .state
            .acl
            .as_ref()
            .unwrap()
            .log_reply(&[b"ACL", b"LOG"])
        else {
            panic!("log")
        };
        let Reply::Map(entry) = &rows[0] else {
            panic!("entry")
        };
        let (_, Reply::Bulk(Some(info))) = entry
            .iter()
            .find(|(key, _)| key == &Reply::Bulk(Some(b"client-info".to_vec())))
            .unwrap()
        else {
            panic!("info")
        };
        let text = String::from_utf8(info.clone()).unwrap();
        assert!(text
            .split(' ')
            .any(|field| field == format!("tot-net-in={}", request.len())));
        assert!(text.split(' ').any(|field| field == "tot-net-out=0"));
        assert!(text
            .split(' ')
            .any(|field| field == format!("qbuf={}", request.len())));
        assert!(!text.contains("secret"));
        client.write().unwrap();
        let mut received = vec![0; output.len()];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received, output);
        assert_eq!(client.state.transport.net_out, received.len() as u64);
        assert_eq!(client.state.transport.output_len, 0);
        assert!(client.state.transport.output_peak >= received.len());
        assert!(client.state.transport.output_capacity >= received.len());
        assert_eq!(client.state.transport.input_len, 0);
        client.write().unwrap();
        client.busy_read(&mut controls).unwrap();
        assert_eq!(client.state.transport.net_out, received.len() as u64);
        assert_eq!(client.state.transport.net_in, request.len() as u64);
    }
}
