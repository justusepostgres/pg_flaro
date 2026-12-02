//! Owner-thread ACL publication. Admission precedes replacement; stable opaque
//! identities prevent deleted users' connections inheriting a recreated user.
use super::user::User;
use crate::protocol::Reply;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone)]
struct Record {
    identity: Arc<()>,
    user: User,
}
#[derive(Clone)]
pub(super) struct Principal {
    name: Arc<[u8]>,
    identity: Arc<()>,
}
impl Principal {
    pub fn name(&self) -> &[u8] {
        &self.name
    }
}
#[derive(Clone)]
pub(super) struct Registry {
    pub(super) revision: Arc<()>,
    users: BTreeMap<Vec<u8>, Record>,
}
#[derive(Debug, PartialEq)]
pub(super) enum Error {
    InvalidUsername,
    DefaultUser,
    User(super::user::Failure),
    Admission(Reply),
}
impl Default for Registry {
    fn default() -> Self {
        let mut user = User::default();
        user.update(&[b"on", b"nopass", b"+@all", b"~*"])
            .expect("default ACL rules");
        user.allow_all_channels();
        Self {
            revision: Arc::new(()),
            users: BTreeMap::from([(
                b"default".to_vec(),
                Record {
                    user,
                    identity: Arc::new(()),
                },
            )]),
        }
    }
}
impl Registry {
    pub fn list(&self) -> Reply {
        Reply::Array(
            self.users
                .iter()
                .map(|(name, record)| Reply::Bulk(Some(record.user.configuration(name))))
                .collect(),
        )
    }

    pub fn default_profile(&self) -> bool {
        match (self.snapshot(), Self::default().snapshot()) {
            (Ok(current), Ok(default)) => current == default,
            _ => false,
        }
    }

    pub fn snapshot(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&super::snapshot::Catalog {
            version: 2,
            command_catalog: "redis-8.2.11".into(),
            users: self
                .users
                .iter()
                .map(|(name, record)| super::snapshot::Record {
                    name: name.clone(),
                    user: record.user.snapshot(),
                })
                .collect(),
        })
    }
    /// Startup recovery. Successful replacement invalidates all old principals;
    /// this is deliberately not the identity-preserving Redis ACL LOAD operation.
    pub fn recover(&mut self, payload: &[u8]) -> Result<(), &'static str> {
        let snapshot: super::snapshot::Catalog =
            serde_json::from_slice(payload).map_err(|_| "invalid ACL snapshot")?;
        if snapshot.version != 2 || snapshot.command_catalog != "redis-8.2.11" {
            return Err("unsupported ACL snapshot version");
        }
        let mut users = BTreeMap::new();
        for record in snapshot.users {
            if record
                .name
                .iter()
                .any(|byte| *byte == 0 || matches!(byte, b' ' | 9..=13))
                || users.contains_key(&record.name)
            {
                return Err("invalid or duplicate ACL username");
            }
            users.insert(
                record.name,
                Record {
                    identity: Arc::new(()),
                    user: User::recover(record.user)?,
                },
            );
        }
        if !users.contains_key(b"default".as_slice()) {
            return Err("missing default ACL user");
        }
        self.users = users;
        self.revision = Arc::new(());
        Ok(())
    }

    pub fn set_user(
        &mut self,
        name: &[u8],
        rules: &[&[u8]],
        admit: impl FnOnce(&Self) -> Result<(), Reply>,
    ) -> Result<(), Error> {
        if name
            .iter()
            .any(|byte| *byte == 0 || matches!(byte, b' ' | 9..=13))
        {
            return Err(Error::InvalidUsername);
        }
        let mut next = self.clone();
        let record = next.users.entry(name.to_vec()).or_insert_with(|| Record {
            user: User::default(),
            identity: Arc::new(()),
        });
        record.user.update_detailed(rules).map_err(Error::User)?;
        next.revision = Arc::new(());
        admit(&next).map_err(Error::Admission)?;
        *self = next;
        Ok(())
    }
    pub fn delete_users(
        &mut self,
        names: &[&[u8]],
        admit: impl FnOnce(&Self) -> Result<(), Reply>,
    ) -> Result<usize, Error> {
        // Redis validates the whole list before deleting, including its
        // C-string default-name check, even when that binary name is absent.
        if names
            .iter()
            .any(|name| name.split(|byte| *byte == 0).next() == Some(b"default".as_slice()))
        {
            return Err(Error::DefaultUser);
        }
        let mut next = self.clone();
        let mut count = 0;
        for name in names {
            count += usize::from(next.users.remove(*name).is_some());
        }
        if count != 0 {
            next.revision = Arc::new(());
            admit(&next).map_err(Error::Admission)?;
            *self = next;
        }
        Ok(count)
    }
    pub fn usernames(&self) -> Vec<Vec<u8>> {
        self.users.keys().cloned().collect()
    }
    pub fn user(&self, name: &[u8]) -> Option<&User> {
        self.users.get(name).map(|record| &record.user)
    }
    pub fn authenticate(&self, name: &[u8], password: &[u8]) -> Option<Principal> {
        let record = self.users.get(name)?;
        record.user.authenticate(password).then(|| Principal {
            name: name.into(),
            identity: record.identity.clone(),
        })
    }
    pub(super) fn default_policy_principal(&self) -> Principal {
        let record = self
            .users
            .get(b"default".as_slice())
            .expect("default ACL user");
        Principal {
            name: b"default".as_slice().into(),
            identity: record.identity.clone(),
        }
    }
    pub fn default_principal(&self) -> Option<Principal> {
        let record = self.users.get(b"default".as_slice())?;
        record.user.automatic_authentication().then(|| Principal {
            name: b"default".as_slice().into(),
            identity: record.identity.clone(),
        })
    }
    pub fn current_user(&self, principal: &Principal) -> Option<&User> {
        let record = self.users.get(principal.name())?;
        Arc::ptr_eq(&record.identity, &principal.identity).then_some(&record.user)
    }
    pub fn unrestricted(&self, principal: &Principal) -> bool {
        self.current_user(principal).is_some_and(User::unrestricted)
    }
    pub fn policy(&self, principal: &Principal) -> Option<super::Policy> {
        self.current_user(principal)
            .map(|user| super::Policy::new(principal.name(), user))
    }
    pub fn allows(&self, principal: &Principal, args: &[&[u8]]) -> bool {
        self.current_user(principal)
            .is_some_and(|user| user.allows(args))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn create(registry: &mut Registry) {
        registry
            .set_user(b"alice", &[b"on", b">one", b"+get", b"~a*"], |_| Ok(()))
            .unwrap();
    }
    #[test]
    fn list_sorts_binary_names_and_preserves_configuration_after_recovery() {
        let mut registry = Registry::default();
        for name in [b"z".as_slice(), b"", b"\xff", b"A"] {
            registry
                .set_user(
                    name,
                    &[b"on", b">private-password", b"+get", b"~a*", b"(+set ~b*)"],
                    |_| Ok(()),
                )
                .unwrap();
        }
        let Reply::Array(rows) = registry.list() else {
            panic!("expected ACL listing");
        };
        let names = [b"".as_slice(), b"A", b"default", b"z", b"\xff"];
        for (row, name) in rows.iter().zip(names) {
            let Reply::Bulk(Some(row)) = row else {
                panic!("expected configuration line");
            };
            assert!(row.starts_with(&[b"user ".as_slice(), name, b" "].concat()));
            assert!(!row
                .windows(b"private-password".len())
                .any(|bytes| bytes == b"private-password"));
        }
        assert_eq!(rows.len(), names.len());
        let payload = registry.snapshot().unwrap();
        registry.recover(&payload).unwrap();
        assert_eq!(registry.list(), Reply::Array(rows));
    }
    #[test]
    fn snapshots_preserve_policy_and_replace_identities_only_on_success() {
        let mut registry = Registry::default();
        create(&mut registry);
        registry
            .set_user(b"alice", &[b"(+set %RW~*)", b"+get|abc"], |_| Ok(()))
            .unwrap();
        let principal = registry.authenticate(b"alice", b"one").unwrap();
        let bytes = registry.snapshot().unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("one"));
        registry.recover(&bytes).unwrap();
        assert!(registry.current_user(&principal).is_none());
        let principal = registry.authenticate(b"alice", b"one").unwrap();
        assert!(registry.allows(&principal, &[b"GET", b"abc"]));
        assert!(registry.allows(&principal, &[b"SET", b"other", b"value"]));
        assert!(!registry.allows(&principal, &[b"DEL", b"abc"]));
        assert_eq!(registry.snapshot().unwrap(), bytes);
        let original: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        for change in 0..12 {
            let mut corrupt = original.clone();
            match change {
                0 => corrupt["version"] = 3.into(),
                1 => corrupt["command_catalog"] = "future".into(),
                2 => {
                    corrupt["users"].as_array_mut().unwrap().pop();
                }
                3 => {
                    let duplicate = corrupt["users"][0].clone();
                    corrupt["users"].as_array_mut().unwrap().push(duplicate);
                }
                4 => corrupt["users"][0]["name"] = serde_json::json!([0]),
                5 => {
                    corrupt["users"][0]["user"]["password_hashes"] = serde_json::json!(["invalid"])
                }
                6 => corrupt["users"][0]["user"]["nopass"] = true.into(),
                7 => {
                    corrupt["users"][0]["user"]["root"]["commands"]["allowed"] =
                        serde_json::json!(["missing"])
                }
                8 => {
                    corrupt["users"][0]["user"]["root"]["commands"]["first_args"] =
                        serde_json::json!([["client", [[97]]]])
                }
                9 => {
                    corrupt["users"][0]["user"]["root"]["key_rules"] =
                        serde_json::json!([[37, 82, 82, 126]])
                }
                10 => corrupt["extra"] = true.into(),
                11 => corrupt["users"][0]["user"]["extra"] = true.into(),
                _ => unreachable!(),
            }
            assert!(
                registry
                    .recover(&serde_json::to_vec(&corrupt).unwrap())
                    .is_err(),
                "case {change}"
            );
            assert_eq!(registry.snapshot().unwrap(), bytes);
            assert!(registry.current_user(&principal).is_some());
        }
        assert!(registry.recover(&bytes[..bytes.len() - 1]).is_err());
        assert!(registry.current_user(&principal).is_some());
    }
    #[test]
    fn identities_follow_updates_but_never_survive_delete_and_recreate() {
        let mut registry = Registry::default();
        create(&mut registry);
        let original = registry.authenticate(b"alice", b"one").unwrap();
        assert!(registry.allows(&original, &[b"GET", b"abc"]));
        assert!(!registry.allows(&original, &[b"SET", b"abc", b"v"]));
        registry
            .set_user(b"alice", &[b"off", b"-get", b"+set"], |_| Ok(()))
            .unwrap();
        assert!(registry.authenticate(b"alice", b"one").is_none());
        assert!(!registry.allows(&original, &[b"GET", b"abc"]));
        assert!(registry.allows(&original, &[b"SET", b"abc", b"v"]));
        assert_eq!(
            registry.delete_users(&[b"alice", b"alice"], |_| Ok(())),
            Ok(1)
        );
        assert!(registry.current_user(&original).is_none());
        create(&mut registry);
        assert!(registry.current_user(&original).is_none());
        assert!(!registry.allows(&original, &[b"GET", b"abc"]));
        let recreated = registry.authenticate(b"alice", b"one").unwrap();
        assert!(registry.allows(&recreated, &[b"GET", b"abc"]));
    }
    #[test]
    fn admission_rejection_and_unwinding_never_publish_or_revoke() {
        let mut registry = Registry::default();
        create(&mut registry);
        let principal = registry.authenticate(b"alice", b"one").unwrap();
        let reject = Reply::Error("MISCONF ACL writer unavailable");
        assert!(registry
            .set_user(b"alice", &[b"-get", b">two"], |next| {
                assert!(!next.allows(&principal, &[b"GET", b"abc"]));
                assert!(next.authenticate(b"alice", b"two").is_some());
                Err(Reply::Error("MISCONF ACL writer unavailable"))
            })
            .is_err());
        assert!(registry.allows(&principal, &[b"GET", b"abc"]));
        assert!(registry.authenticate(b"alice", b"two").is_none());
        assert!(registry.delete_users(&[b"alice"], |_| Err(reject)).is_err());
        assert!(registry.current_user(&principal).is_some());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            registry.set_user(b"bob", &[b"on", b"nopass"], |_| {
                panic!("test admission panic")
            })
        }));
        assert!(panic.is_err());
        assert!(registry.user(b"bob").is_none());
        assert_eq!(
            registry.delete_users(&[b"alice", b"default"], |_| panic!("protected user")),
            Err(Error::DefaultUser)
        );
        assert!(registry.current_user(&principal).is_some());
    }
    #[test]
    fn default_auto_authentication_and_invalid_new_user_are_atomic() {
        let mut registry = Registry::default();
        let original = registry.default_principal().unwrap();
        registry
            .set_user(b"default", &[b">password"], |_| Ok(()))
            .unwrap();
        assert!(registry.default_principal().is_none());
        assert!(registry.current_user(&original).is_some());
        assert!(registry.authenticate(b"default", b"password").is_some());
        assert!(registry
            .set_user(b"bad", &[b"on", b"+missing"], |_| panic!("invalid policy"))
            .is_err());
        assert!(registry.user(b"bad").is_none());
        assert_eq!(
            registry.delete_users(&[b"default\0suffix"], |_| panic!("protected user")),
            Err(Error::DefaultUser)
        );
    }
}

#[cfg(test)]
mod native_tests {
    use super::*;
    #[test]
    fn registry_and_existing_principals_match_native_connection_lifecycle() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("registry-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 29);
        let mut registry = Registry::default();
        let mut principals = BTreeMap::new();
        for case in cases {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| bytes(arg.as_str().unwrap()))
                .collect();
            let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let expected: Vec<_> = case["users"]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| bytes(name.as_str().unwrap()))
                .collect();
            match case["action"].as_str().unwrap() {
                "set" => {
                    let mut admitted = false;
                    let result = registry.set_user(args[0], &args[1..], |next| {
                        assert_eq!(next.usernames(), expected);
                        admitted = true;
                        Ok(())
                    });
                    let error = result.err().map(|error| match error {
                        Error::InvalidUsername => "InvalidUsername",
                        Error::User(_) => "User",
                        _ => panic!("unexpected error"),
                    });
                    assert_eq!(error, case["error"].as_str(), "{case}");
                    assert_eq!(admitted, error.is_none());
                }
                "delete" => {
                    let result = registry.delete_users(&args, |next| {
                        assert_eq!(next.usernames(), expected);
                        Ok(())
                    });
                    if case["error"].is_null() {
                        assert_eq!(result.unwrap(), case["deleted"].as_u64().unwrap() as usize);
                    } else {
                        assert_eq!(result, Err(Error::DefaultUser));
                    }
                }
                "login" => {
                    let principal = registry.authenticate(args[1], args[2]);
                    assert_eq!(
                        principal.is_some(),
                        case["authenticated"].as_bool().unwrap(),
                        "{case}"
                    );
                    if let Some(principal) = principal {
                        principals.insert(args[0].to_vec(), principal);
                    }
                }
                "allow" => {
                    let principal = &principals[args[0]];
                    assert_eq!(
                        registry.current_user(principal).is_some(),
                        case["alive"].as_bool().unwrap(),
                        "{case}"
                    );
                    assert_eq!(
                        registry.allows(principal, &args[1..]),
                        case["allowed"].as_bool().unwrap(),
                        "{case}"
                    );
                }
                _ => panic!("unknown event"),
            }
            assert_eq!(registry.usernames(), expected, "{case}");
        }
    }
}
