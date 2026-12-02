//! Redis mutation errors retain the failed merged modifier but never publish
//! partial changes. Admission errors are returned without rewriting their type.
use super::{commands, keys, registry, selector, user};
use crate::protocol::Reply;
pub(super) fn error(error: registry::Error) -> Reply {
    match error {
        registry::Error::Admission(reply) => reply,
        registry::Error::InvalidUsername => {
            Reply::Error("ERR Usernames can't contain spaces or null characters")
        }
        registry::Error::DefaultUser => Reply::Error("ERR The 'default' user cannot be removed"),
        registry::Error::User(failure) => modifier(failure),
    }
}
fn modifier(failure: user::Failure) -> Reply {
    let failed = failure.modifier.split(|byte| *byte == 0).next().unwrap();
    let mut message = if failure.kind == user::Error::UnmatchedSelector {
        [
            b"ERR Unmatched parenthesis in acl selector starting at '".as_slice(),
            failed,
            b"'.",
        ]
        .concat()
    } else {
        let reason = match failure.kind {
            user::Error::InvalidHash => "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters",
            user::Error::MissingPassword => "The password you are trying to remove from the user does not exist",
            user::Error::Selector(selector::Error::Commands(commands::Error::Unknown)) => "Unknown command or category name in ACL",
            user::Error::Selector(selector::Error::Commands(commands::Error::FirstArgOfSubcommand)) => "Allowing first-arg of a subcommand is not supported",
            user::Error::Selector(selector::Error::Keys(keys::Error::AlreadyAll)) => "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns",
            _ => "Syntax error",
        };
        [
            b"ERR Error in ACL SETUSER modifier '".as_slice(),
            failed,
            b"': ",
            reason.as_bytes(),
        ]
        .concat()
    };
    for byte in &mut message {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Reply::BinaryError(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acl::persistence::Store;
    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
    #[test]
    fn mutation_replies_match_native_and_validation_never_publishes_partial_state() {
        let fixtures: [(&str, &[&[u8]], usize); 3] = [
            (
                include_str!("user-fixtures.json"),
                &[b"on", b">seed", b"+get", b"~seed*"],
                64,
            ),
            (
                include_str!("key-fixtures.json"),
                &[b"on", b"nopass", b"+@all", b"%R~seed*"],
                75,
            ),
            (
                include_str!("command-fixtures.json"),
                &[b"on", b"nopass", b"~*", b"+ping"],
                78,
            ),
        ];
        for (fixture, baseline, count) in fixtures {
            let fixture: serde_json::Value = serde_json::from_str(fixture).unwrap();
            assert_eq!(fixture["redis_version"], "8.2.11");
            let cases = fixture["cases"].as_array().unwrap();
            assert_eq!(cases.len(), count);
            for case in cases {
                let mut store = Store::memory();
                assert_eq!(
                    store.set_user_reply(b"probe", baseline),
                    Reply::Simple("OK")
                );
                let before = store.registry.snapshot().unwrap();
                let rules: Vec<_> = case["rules"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| bytes(value.as_str().unwrap()))
                    .collect();
                let rules: Vec<_> = rules.iter().map(Vec::as_slice).collect();
                let reply = store.set_user_reply(b"probe", &rules);
                let mut wire = Vec::new();
                reply.encode(&mut wire);
                assert_eq!(
                    wire,
                    bytes(case["setuser_wire"].as_str().unwrap()),
                    "{case}"
                );
                if reply != Reply::Simple("OK") {
                    assert_eq!(store.registry.snapshot().unwrap(), before);
                }
            }
        }
    }
    #[test]
    fn registry_mutation_replies_preserve_protected_batches_and_count_duplicates_once() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("registry-fixtures.json")).unwrap();
        let mut store = Store::memory();
        for case in fixture["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| bytes(value.as_str().unwrap()))
                .collect();
            let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let reply = match case["action"].as_str().unwrap() {
                "set" => store.set_user_reply(args[0], &args[1..]),
                "delete" => store.delete_users_reply(&args),
                _ => continue,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
            let names: Vec<_> = case["users"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| bytes(value.as_str().unwrap()))
                .collect();
            assert_eq!(store.registry.usernames(), names);
        }
    }
    #[test]
    fn unavailable_writer_returns_misconf_without_publishing_a_user() {
        let (catalog, receiver) = crate::acl_store::channel(None);
        drop(receiver);
        let mut store = Store::restore(catalog).unwrap();
        assert_eq!(
            store.set_user_reply(b"probe", &[b"on", b"nopass"]),
            Reply::Error("MISCONF cannot persist ACL catalog")
        );
        assert!(store.registry.user(b"probe").is_none());
    }
}
