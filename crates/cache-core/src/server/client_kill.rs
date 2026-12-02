//! CLIENT KILL selection and connection termination.
use super::client_list::{Kind, Selection};
use crate::protocol::Reply;

pub(super) fn is_kill(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
        && args
            .get(1)
            .is_some_and(|name| name.eq_ignore_ascii_case(b"KILL"))
}

/// Peer sockets are terminated immediately. The caller must enqueue its reply
/// before applying the returned self-close flag (especially inside EXEC).
pub(super) fn execute(
    owner: &super::client_state::State,
    args: &[&[u8]],
    network: Option<&mut super::busy_network::Network<'_>>,
    now_ms: i64,
) -> (Reply, bool) {
    let filter = match Filter::parse(&args[2..], |name| {
        owner
            .acl
            .as_ref()
            .map_or(name == b"default", |acl| acl.user_exists(name))
    }) {
        Ok(filter) => filter,
        Err(error) => return (error, false),
    };
    let matches = |state: &super::client_state::State| {
        let address = state
            .transport
            .peer
            .map(|address| address.to_string())
            .unwrap_or_default();
        let local_address = state
            .transport
            .local
            .map(|address| address.to_string())
            .unwrap_or_default();
        let client = Candidate {
            id: state.id,
            kind: Kind::Normal,
            address: address.as_bytes(),
            local_address: local_address.as_bytes(),
            created_ms: state.transport.created_ms,
        };
        filter.matches(&client, owner.id, now_ms, |name| {
            match (&state.acl, &owner.acl) {
                (Some(peer), Some(observer)) => peer.matches_user_in(observer, name),
                _ => name == b"default",
            }
        })
    };
    let close_owner = matches(owner);
    let mut killed = i64::from(close_owner);
    if let Some(network) = network {
        network.clients.retain(|token, client| {
            if matches(&client.state) {
                network.blocked.borrow_mut().remove(&client.state.id);
                network.deferred.remove(token);
                killed += 1;
                false // Drops the socket and pending output, and unpolls it.
            } else {
                true
            }
        });
    }
    let reply = if filter.legacy {
        if killed == 0 {
            Reply::Error("ERR No such client")
        } else {
            Reply::Simple("OK")
        }
    } else {
        Reply::Integer(killed)
    };
    (reply, close_owner)
}

#[cfg(test)]
#[path = "client_kill_dispatch_tests.rs"]
mod dispatch_tests;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Filter<'a> {
    pub legacy: bool,
    pub skip_self: bool,
    pub id: Option<u64>,
    pub max_age: Option<i64>,
    pub kind: Option<Kind>,
    pub address: Option<&'a [u8]>,
    pub local_address: Option<&'a [u8]>,
    pub user: Option<&'a [u8]>,
}
fn c_string(value: &[u8]) -> &[u8] {
    value.split(|byte| *byte == 0).next().unwrap()
}
pub(super) struct Candidate<'a> {
    pub id: u64,
    pub kind: Kind,
    pub address: &'a [u8],
    pub local_address: &'a [u8],
    pub created_ms: i64,
}
impl<'a> Filter<'a> {
    /// User matching is supplied by the ACL catalog because Redis compares user
    /// identities, not just equal names after a user has been deleted/recreated.
    pub(super) fn matches(
        &self,
        client: &Candidate<'_>,
        owner_id: u64,
        now_ms: i64,
        mut user_matches: impl FnMut(&[u8]) -> bool,
    ) -> bool {
        if self
            .address
            .is_some_and(|address| address != client.address)
            || self
                .local_address
                .is_some_and(|address| address != client.local_address)
            || self.kind.is_some_and(|kind| kind != client.kind)
            || self.id.is_some_and(|id| id != client.id)
            || self.user.is_some_and(|user| !user_matches(user))
            || (self.skip_self && client.id == owner_id)
        {
            return false;
        }
        // Redis stores creation time in seconds; rounding the duration instead
        // would disagree across a second boundary.
        self.max_age
            .is_none_or(|age| now_ms / 1000 - client.created_ms / 1000 >= age)
    }
    /// Options exclude CLIENT KILL. User existence must be checked in order,
    /// against the caller's current (possibly transaction-staged) ACL catalog.
    pub(super) fn parse(
        options: &[&'a [u8]],
        mut user_exists: impl FnMut(&[u8]) -> bool,
    ) -> Result<Self, Reply> {
        let mut filter = Self {
            legacy: options.len() == 1,
            skip_self: options.len() != 1,
            id: None,
            max_age: None,
            kind: None,
            address: None,
            local_address: None,
            user: None,
        };
        if let [address] = options {
            filter.address = Some(c_string(address));
            return Ok(filter);
        }
        if options.is_empty() {
            return Err(Reply::Error("ERR syntax error"));
        }
        for pair in options.chunks(2) {
            let [name, value] = pair else {
                return Err(Reply::Error("ERR syntax error"));
            };
            let name = c_string(name);
            if name.eq_ignore_ascii_case(b"ID") {
                let id = crate::collections::integer(value)
                    .ok()
                    .filter(|id| *id > 0)
                    .ok_or(Reply::Error("ERR client-id should be greater than 0"))?;
                filter.id = Some(id as u64);
            } else if name.eq_ignore_ascii_case(b"MAXAGE") {
                let age = crate::collections::integer(value)
                    .map_err(|_| Reply::Error("ERR maxage is not an integer or out of range"))?;
                if age <= 0 {
                    return Err(Reply::Error("ERR maxage should be greater than 0"));
                }
                filter.max_age = Some(age);
            } else if name.eq_ignore_ascii_case(b"TYPE") {
                let Selection::Kind(kind) = Selection::parse(&[b"TYPE", value])? else {
                    unreachable!()
                };
                filter.kind = Some(kind);
            } else if name.eq_ignore_ascii_case(b"ADDR") {
                filter.address = Some(c_string(value));
            } else if name.eq_ignore_ascii_case(b"LADDR") {
                filter.local_address = Some(c_string(value));
            } else if name.eq_ignore_ascii_case(b"USER") {
                if !user_exists(value) {
                    let mut error =
                        [b"ERR No such user '".as_slice(), c_string(value), b"'"].concat();
                    for byte in &mut error {
                        if matches!(*byte, b'\r' | b'\n') {
                            *byte = b' ';
                        }
                    }
                    return Err(Reply::BinaryError(error));
                }
                filter.user = Some(value);
            } else if name.eq_ignore_ascii_case(b"SKIPME") {
                filter.skip_self = if c_string(value).eq_ignore_ascii_case(b"YES") {
                    true
                } else if c_string(value).eq_ignore_ascii_case(b"NO") {
                    false
                } else {
                    return Err(Reply::Error("ERR syntax error"));
                };
            } else {
                return Err(Reply::Error("ERR syntax error"));
            }
        }
        Ok(filter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn decode(value: &serde_json::Value) -> Vec<u8> {
        value
            .as_str()
            .unwrap()
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
    #[test]
    fn native_connection_selections_match_intersections_and_self_rules() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("client-kill-fixtures.json")).unwrap();
        for case in fixtures["selections"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            let borrowed: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let filter = Filter::parse(&borrowed, |name| {
                [b"default".as_slice(), b"alice", b"bob"].contains(&name)
            })
            .unwrap();
            let mut killed = Vec::new();
            for row in case["clients"].as_array().unwrap() {
                let id = String::from_utf8(decode(&row["id"]))
                    .unwrap()
                    .parse()
                    .unwrap();
                let age: i64 = String::from_utf8(decode(&row["age"]))
                    .unwrap()
                    .parse()
                    .unwrap();
                let address = decode(&row["addr"]);
                let local_address = decode(&row["laddr"]);
                let user = decode(&row["user"]);
                let client = Candidate {
                    id,
                    kind: Kind::Normal,
                    address: &address,
                    local_address: &local_address,
                    created_ms: 0,
                };
                if filter.matches(
                    &client,
                    case["owner"].as_u64().unwrap(),
                    age * 1000,
                    |name| name == user,
                ) {
                    killed.push(id);
                }
            }
            let expected: Vec<_> = case["killed"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_u64().unwrap())
                .collect();
            assert_eq!(killed, expected, "options {args:?}");
            let reply = if filter.legacy {
                Reply::Simple("OK")
            } else {
                Reply::Integer(killed.len() as i64)
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, decode(&case["reply"]), "options {args:?}");
        }
    }

    #[test]
    fn matching_intersects_filters_and_uses_redis_second_boundaries() {
        let client = Candidate {
            id: 42,
            kind: Kind::Normal,
            address: b"[::1]:123",
            local_address: b"[::1]:6379",
            created_ms: 1999,
        };
        let filter = Filter::parse(
            &[
                b"ID",
                b"42",
                b"TYPE",
                b"normal",
                b"ADDR",
                b"[::1]:123",
                b"LADDR",
                b"[::1]:6379",
                b"USER",
                b"alice",
                b"MAXAGE",
                b"1",
            ],
            |_| true,
        )
        .unwrap();
        assert!(filter.matches(&client, 1, 2000, |name| name == b"alice"));
        assert!(!filter.matches(&client, 1, 1999, |_| true));
        assert!(!filter.matches(&client, 42, 2000, |_| true));
        // A recreated user with the same name is a different identity.
        assert!(!filter.matches(&client, 1, 2000, |_| false));
        for options in [
            vec![b"ID".as_slice(), b"43"],
            vec![b"TYPE", b"replica"],
            vec![b"ADDR", b"127.0.0.1:123"],
            vec![b"LADDR", b"[::1]:6380"],
        ] {
            assert!(!Filter::parse(&options, |_| true)
                .unwrap()
                .matches(&client, 1, 2000, |_| true));
        }
        let legacy = Filter::parse(&[b"[::1]:123"], |_| false).unwrap();
        assert!(legacy.matches(&client, 42, 2000, |_| panic!("no user filter")));
        let explicit_self = Filter::parse(&[b"ID", b"42", b"SKIPME", b"no"], |_| false).unwrap();
        assert!(explicit_self.matches(&client, 42, 2000, |_| panic!("no user filter")));
    }
    #[test]
    fn native_filter_errors_and_legacy_no_match_replies() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("client-kill-fixtures.json")).unwrap();

        for case in fixtures["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            let borrowed: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let reply = match Filter::parse(&borrowed, |name| name == b"default") {
                Ok(filter) if filter.legacy => Reply::Error("ERR No such client"),
                Ok(_) => Reply::Integer(0),
                Err(error) => error,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, decode(&case["reply"]), "options {args:?}");
        }
    }
    #[test]
    fn repeated_filters_use_last_value_but_validate_every_occurrence() {
        let filter = Filter::parse(
            &[
                b"ID",
                b"1",
                b"id\0x",
                b"2",
                b"TYPE",
                b"normal",
                b"TYPE",
                b"slave",
                b"MAXAGE",
                b"1",
                b"MAXAGE",
                b"2",
                b"SKIPME",
                b"no\0tail",
                b"ADDR",
                b"first",
                b"ADDR",
                b"last\0tail",
                b"LADDR",
                b"local",
            ],
            |_| false,
        )
        .unwrap();
        assert_eq!(filter.id, Some(2));
        assert_eq!(filter.max_age, Some(2));
        assert_eq!(filter.kind, Some(Kind::Replica));
        assert_eq!(filter.address, Some(b"last".as_slice()));
        assert_eq!(filter.local_address, Some(b"local".as_slice()));
        assert!(!filter.skip_self && !filter.legacy);
        assert!(Filter::parse(&[b"ID", b"bad", b"ID", b"1"], |_| false).is_err());
        let mut looked_up = Vec::new();
        let error = Filter::parse(&[b"USER", b"missing\0suffix", b"ID", b"bad"], |name| {
            looked_up.push(name.to_vec());
            false
        })
        .unwrap_err();
        assert_eq!(looked_up, [b"missing\0suffix".to_vec()]);
        assert_eq!(
            error,
            Reply::BinaryError(b"ERR No such user 'missing'".to_vec())
        );
        let legacy = Filter::parse(&[b"ID"], |_| false).unwrap();
        assert!(legacy.legacy && !legacy.skip_self);
        assert_eq!(legacy.address, Some(b"ID".as_slice()));
    }
}
