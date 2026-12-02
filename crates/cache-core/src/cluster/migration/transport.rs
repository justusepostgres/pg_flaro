//! Bounded transfer transport; only a complete negative reply proves rejection.
use std::{
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::{Duration, Instant},
};
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Accepted,
    Rejected(Vec<u8>),
}
// Track elapsed time instead of constructing a future Instant: Redis accepts
// signed 64-bit millisecond timeouts that exceed platform Instant ranges.
struct Deadline {
    started: Instant,
    budget: Duration,
}
impl Deadline {
    fn new(budget: Duration) -> Self {
        Self {
            started: Instant::now(),
            budget,
        }
    }
    fn remaining(&self) -> Duration {
        self.budget.saturating_sub(self.started.elapsed())
    }
}
pub(super) fn transfer(
    host: &str,
    port: u16,
    frame: &[u8],
    timeout: Duration,
    authentication: Option<&[u8]>,
) -> io::Result<Outcome> {
    let deadline = Deadline::new(timeout);
    let mut socket = None;
    for address in (host, port).to_socket_addrs()?.take(8) {
        let remaining = deadline.remaining();
        if remaining.is_zero() {
            break;
        }
        if let Ok(stream) = TcpStream::connect_timeout(&address, remaining) {
            socket = Some(stream);
            break;
        }
    }
    let mut socket = socket.ok_or_else(|| io::Error::other("migration connect failed"))?;
    let remaining = deadline.remaining();
    if remaining.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    if let Some(authentication) = authentication {
        socket.set_write_timeout(Some(remaining))?;
        socket.write_all(authentication)?;
        match read_reply(&mut socket, &deadline)? {
            Outcome::Accepted => {}
            rejected => return Ok(rejected),
        }
    }
    let remaining = deadline.remaining();
    if remaining.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    socket.set_write_timeout(Some(remaining))?;
    socket.write_all(frame)?;
    read_reply(&mut socket, &deadline)
}
fn read_reply(socket: &mut TcpStream, deadline: &Deadline) -> io::Result<Outcome> {
    let mut reply = Vec::new();
    loop {
        let remaining = deadline.remaining();
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        socket.set_read_timeout(Some(remaining))?;
        let mut byte = [0];
        socket.read_exact(&mut byte)?;
        reply.push(byte[0]);
        if reply.ends_with(b"\r\n") {
            break;
        }
        if reply.len() >= 1024 {
            return Err(io::Error::other("oversized destination reply"));
        }
    }
    if reply == b"+OK\r\n" {
        return Ok(Outcome::Accepted);
    }
    if reply.first() == Some(&b'-') {
        return Ok(Outcome::Rejected(reply[1..reply.len() - 2].to_vec()));
    }
    Err(io::Error::other("invalid destination reply"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejected_authentication_never_sends_the_import_frame() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut peer, _) = listener.accept().unwrap();
            let mut auth = [0; 4];
            peer.read_exact(&mut auth).unwrap();
            assert_eq!(&auth, b"AUTH");
            peer.write_all(b"-WRONGPASS rejected\r\n").unwrap();
            let mut rest = Vec::new();
            peer.read_to_end(&mut rest).unwrap();
            assert!(rest.is_empty());
        });
        assert_eq!(
            transfer(
                "127.0.0.1",
                address.port(),
                b"IMPORT-MUST-NOT-BE-SENT",
                Duration::from_secs(2),
                Some(b"AUTH")
            )
            .unwrap(),
            Outcome::Rejected(b"WRONGPASS rejected".to_vec())
        );
        server.join().unwrap();
    }
    #[test]
    fn only_complete_replies_resolve_transfer_outcomes() {
        for (wire, expected) in [
            (b"+OK\r\n".to_vec(), Some(Outcome::Accepted)),
            (
                b"-BUSYKEY Target key name already exists.\r\n".to_vec(),
                Some(Outcome::Rejected(
                    b"BUSYKEY Target key name already exists.".to_vec(),
                )),
            ),
            (
                b"-ERR binary\xff\r\n".to_vec(),
                Some(Outcome::Rejected(b"ERR binary\xff".to_vec())),
            ),
            (b"-BUSYKEY truncated".to_vec(), None),
            (b"+unexpected\r\n".to_vec(), None),
            (vec![b'-'; 1025], None),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let writer = std::thread::spawn(move || {
                let (mut server, _) = listener.accept().unwrap();
                // Fragments exercise the parser independently of TCP coalescing.
                for part in wire.chunks(3) {
                    if server.write_all(part).is_err() {
                        break;
                    }
                }
            });
            let actual = read_reply(&mut client, &Deadline::new(Duration::from_secs(2)));
            writer.join().unwrap();
            match expected {
                Some(outcome) => assert_eq!(actual.unwrap(), outcome),
                None => assert!(actual.is_err()),
            }
        }
    }
}
