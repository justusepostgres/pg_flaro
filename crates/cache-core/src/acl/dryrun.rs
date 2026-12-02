//! Permission checks only: never dispatches a command or applies runtime options.
use super::registry::Registry;
use crate::protocol::Reply;
fn error(prefix: &[u8], value: &[u8], suffix: &[u8]) -> Reply {
    let value = value.split(|byte| *byte == 0).next().unwrap();
    let mut message = [prefix, value, suffix].concat();
    for byte in &mut message {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Reply::BinaryError(message)
}
pub(super) fn check(registry: &Registry, args: &[&[u8]]) -> Reply {
    let name = args[2];
    let Some(user) = registry.user(name) else {
        return error(b"ERR User '", name, b"' not found");
    };
    let command = &args[3..];
    let Some((fullname, arity)) = crate::cluster::probe_identity(command) else {
        return error(b"ERR Command '", command[0], b"' not found");
    };
    if (arity > 0 && command.len() != arity as usize)
        || (arity < 0 && command.len() < arity.unsigned_abs() as usize)
    {
        return Reply::OwnedError(format!(
            "ERR wrong number of arguments for '{fullname}' command"
        ));
    }
    // Match the bootstrap default-profile exception. Other profiles need an
    // explicit extension-command grant and the applicable key permissions.
    if fullname.starts_with("pgcache.") && name == b"default" && registry.default_profile() {
        return Reply::Simple("OK");
    }
    if user.allows(command) {
        return Reply::Simple("OK");
    }
    let message = if let Some(index) = user.denied_key(command) {
        [
            b"User ".as_slice(),
            name,
            b" has no permissions to access the '",
            command[index],
            b"' key",
        ]
        .concat()
    } else {
        [
            b"User ".as_slice(),
            name,
            b" has no permissions to run the '",
            fullname.as_bytes(),
            b"' command",
        ]
        .concat()
    };
    Reply::Bulk(Some(message))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn extension_probe_matches_default_profile_and_validates_arity() {
        let registry = Registry::default();
        assert_eq!(
            check(
                &registry,
                &[b"ACL", b"DRYRUN", b"default", b"PGCACHE.STATS"]
            ),
            Reply::Simple("OK")
        );
        assert!(matches!(
            check(
                &registry,
                &[b"ACL", b"DRYRUN", b"default", b"PGCACHE.STATS", b"extra"]
            ),
            Reply::OwnedError(_)
        ));
    }
    #[test]
    fn verbose_dryrun_decisions_match_native_without_execution_or_catalog_changes() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("dryrun-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 280);
        for case in cases {
            let rules: Vec<_> = case["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| bytes(v.as_str().unwrap()))
                .collect();
            let rules: Vec<_> = rules.iter().map(Vec::as_slice).collect();
            let mut registry = Registry::default();
            registry.set_user(b"probe", &rules, |_| Ok(())).unwrap();
            let before = registry.snapshot().unwrap();
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| bytes(v.as_str().unwrap()))
                .collect();
            let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let mut wire = Vec::new();
            check(&registry, &args).encode(&mut wire);
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
            assert_eq!(registry.snapshot().unwrap(), before);
        }
    }
}
