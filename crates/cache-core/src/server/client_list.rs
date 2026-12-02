//! Native CLIENT LIST selection and snapshots, including the detached owner.
use crate::protocol::Reply;

pub(super) fn is_list(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
        && args
            .get(1)
            .is_some_and(|name| name.eq_ignore_ascii_case(b"LIST"))
}

pub(super) fn reply(
    owner: &mut super::client_state::State,
    args: &[&[u8]],
    engine: &crate::engine::Engine,
    mut registry: Option<&mut super::client_registry::Registry>,
) -> Reply {
    let selection = match Selection::parse(&args[2..]) {
        Ok(selection) => selection,
        Err(error) => return error,
    };
    let mut text = Vec::new();
    let emit_owner = |owner: &mut super::client_state::State, text: &mut Vec<u8>| {
        owner.refresh_watch_status(engine);
        text.extend(owner.audit_info(args));
        text.push(b'\n');
    };
    let emit_peer =
        |client: &mut super::Client, owner: &super::client_state::State, text: &mut Vec<u8>| {
            // Revoked peers remain visible until asynchronous socket cleanup.
            let revoked = client.state.acl.as_ref().is_some_and(|acl| {
                owner
                    .acl
                    .as_ref()
                    .map_or_else(|| acl.revoked(), |observer| acl.revoked_in(observer))
            });
            client.snapshot_transport();
            client.state.refresh_watch_status(engine);
            text.extend(client.state.connection_info(&[], revoked));
            text.push(b'\n');
        };
    match selection {
        Selection::Ids(ids) => {
            for id in ids {
                if id == owner.id {
                    emit_owner(owner, &mut text);
                } else if let Some(client) = registry.as_mut().and_then(|r| r.get_mut_by_id(id)) {
                    emit_peer(client, owner, &mut text);
                }
            }
        }
        Selection::All | Selection::Kind(Kind::Normal) => {
            let mut emitted_owner = false;
            if let Some(registry) = registry {
                registry.visit_ordered_mut(|client| {
                    if !emitted_owner && owner.id <= client.state.id {
                        emit_owner(owner, &mut text);
                        emitted_owner = true;
                    }
                    if client.state.id != owner.id {
                        emit_peer(client, owner, &mut text);
                    }
                });
            }
            if !emitted_owner {
                emit_owner(owner, &mut text);
            }
        }
        // This server has no replica, master-link, or Pub/Sub connections.
        Selection::Kind(_) => {}
    }
    Reply::Verbatim {
        format: *b"txt",
        text,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Normal,
    Master,
    Replica,
    Pubsub,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Selection {
    All,
    Kind(Kind),
    Ids(Vec<u64>),
}
fn c_string(bytes: &[u8]) -> &[u8] {
    bytes.split(|byte| *byte == 0).next().unwrap()
}
impl Selection {
    pub(super) fn parse(options: &[&[u8]]) -> Result<Self, Reply> {
        match options {
            [] => Ok(Self::All),
            [name, value] if c_string(name).eq_ignore_ascii_case(b"TYPE") => {
                let value = c_string(value);
                let kind = if value.eq_ignore_ascii_case(b"normal") {
                    Kind::Normal
                } else if value.eq_ignore_ascii_case(b"master") {
                    Kind::Master
                } else if value.eq_ignore_ascii_case(b"slave")
                    || value.eq_ignore_ascii_case(b"replica")
                {
                    Kind::Replica
                } else if value.eq_ignore_ascii_case(b"pubsub") {
                    Kind::Pubsub
                } else {
                    let mut error = [b"ERR Unknown client type '".as_slice(), value, b"'"].concat();
                    for byte in &mut error {
                        if matches!(*byte, b'\r' | b'\n') {
                            *byte = b' ';
                        }
                    }
                    return Err(Reply::BinaryError(error));
                };
                Ok(Self::Kind(kind))
            }
            [name, ids @ ..] if !ids.is_empty() && c_string(name).eq_ignore_ascii_case(b"ID") => {
                let ids = ids
                    .iter()
                    .map(|id| {
                        crate::collections::integer(id)
                            .map(|id| id as u64)
                            .map_err(|_| Reply::Error("ERR Invalid client ID"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Self::Ids(ids))
            }
            _ => Err(Reply::Error("ERR syntax error")),
        }
    }
    /// All/type queries use connection creation order. ID queries call the
    /// registry lookup in argument order, preserving duplicates and skipping
    /// missing IDs; they need not traverse the complete registry.
    #[cfg(test)]
    pub(super) fn visit<T>(
        &self,
        all: impl IntoIterator<Item = (Kind, T)>,
        mut lookup: impl FnMut(u64) -> Option<T>,
        mut emit: impl FnMut(T),
    ) {
        match self {
            Self::All => {
                for (_, client) in all {
                    emit(client);
                }
            }
            Self::Kind(kind) => {
                for (actual, client) in all {
                    if actual == *kind {
                        emit(client);
                    }
                }
            }
            Self::Ids(ids) => {
                for id in ids {
                    if let Some(client) = lookup(*id) {
                        emit(client);
                    }
                }
            }
        }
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
    fn native_filters_error_bytes_and_duplicate_id_order() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("client-list-fixtures.json")).unwrap();
        let clients: Vec<_> = fixture["ids"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(index, id)| (id.as_u64().unwrap(), format!("peer{index}")))
            .collect();
        for case in fixture["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            match Selection::parse(&args.iter().map(Vec::as_slice).collect::<Vec<_>>()) {
                Err(error) => {
                    let mut wire = Vec::new();
                    error.encode(&mut wire);
                    assert_eq!(wire, decode(&case["error"]), "{args:?}");
                }
                Ok(selection) => {
                    let mut names = Vec::new();
                    selection.visit(
                        clients
                            .iter()
                            .map(|(_, name)| (Kind::Normal, name.as_str())),
                        |id| {
                            clients
                                .iter()
                                .find(|(candidate, _)| *candidate == id)
                                .map(|(_, name)| name.as_str())
                        },
                        |name| names.push(name),
                    );
                    let expected: Vec<_> = case["names"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|name| name.as_str().unwrap())
                        .collect();
                    assert_eq!(names, expected, "{args:?}");
                }
            }
        }
    }
    #[test]
    fn id_lookup_does_not_scan_clients_and_type_queries_do_not_lookup_ids() {
        let mut looked_up = Vec::new();
        let mut emitted = Vec::new();
        Selection::Ids(vec![8, 3, 8, 99]).visit(
            std::iter::from_fn(|| panic!("ID queries must use indexed lookup")),
            |id| {
                looked_up.push(id);
                (id != 99).then_some(id)
            },
            |id| emitted.push(id),
        );
        assert_eq!(looked_up, [8, 3, 8, 99]);
        assert_eq!(emitted, [8, 3, 8]);
        emitted.clear();
        Selection::Kind(Kind::Replica).visit(
            [
                (Kind::Normal, 1),
                (Kind::Replica, 2),
                (Kind::Master, 3),
                (Kind::Pubsub, 4),
            ],
            |_| panic!("type queries must walk creation order"),
            |id| emitted.push(id),
        );
        assert_eq!(emitted, [2]);
    }
}
