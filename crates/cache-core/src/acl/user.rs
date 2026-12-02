//! Staged ACL user state. Passwords are stored only as Redis-compatible SHA-256
//! digests; live authentication/enforcement is connected by the registry layer.
use super::selector::Selector;
use ctutils::CtEq;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(super) struct User {
    enabled: bool,
    nopass: bool,
    sanitize_payload: bool,
    passwords: Vec<[u8; 32]>,
    root: Selector,
    selectors: Vec<Selector>,
}
impl Default for User {
    fn default() -> Self {
        Self {
            enabled: false,
            nopass: false,
            sanitize_payload: true,
            passwords: Vec::new(),
            root: Selector::default(),
            selectors: Vec::new(),
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    InvalidHash,
    MissingPassword,
    UnmatchedSelector,
    Selector(super::selector::Error),
}
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Failure {
    pub kind: Error,
    pub modifier: Vec<u8>,
}
fn hash(password: &[u8]) -> [u8; 32] {
    Sha256::digest(password).into()
}
fn parse_hash(hex: &[u8]) -> Result<[u8; 32], Error> {
    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }
    if hex.len() != 64 {
        return Err(Error::InvalidHash);
    }
    let mut result = [0; 32];
    for (target, pair) in result.iter_mut().zip(hex.chunks_exact(2)) {
        *target = digit(pair[0]).ok_or(Error::InvalidHash)? * 16
            + digit(pair[1]).ok_or(Error::InvalidHash)?;
    }
    Ok(result)
}
fn c_string(bytes: &[u8]) -> &[u8] {
    bytes.split(|byte| *byte == 0).next().unwrap()
}
fn merge(rules: &[&[u8]]) -> Result<Vec<Vec<u8>>, Failure> {
    let mut opening = Vec::new();
    let mut merged = Vec::new();
    let mut open: Option<Vec<u8>> = None;
    for rule in rules {
        if let Some(group) = &mut open {
            group.push(b' ');
            group.extend_from_slice(c_string(rule));
            if rule.last() == Some(&b')') {
                merged.push(open.take().unwrap());
            }
        } else if rule.first() == Some(&b'(') && rule.last() != Some(&b')') {
            opening = rule.to_vec();
            open = Some(rule.to_vec());
        } else {
            merged.push(rule.to_vec());
        }
    }
    if open.is_some() {
        return Err(Failure {
            kind: Error::UnmatchedSelector,
            modifier: opening,
        });
    }
    Ok(merged)
}
impl User {
    pub fn configuration(&self, name: &[u8]) -> Vec<u8> {
        let mut text = b"user ".to_vec();
        text.extend_from_slice(name);
        text.push(b' ');
        for flag in self.flags() {
            text.extend_from_slice(flag.as_bytes());
            text.push(b' ');
        }
        for hash in self.password_hashes() {
            text.push(b'#');
            text.extend_from_slice(hash.as_bytes());
            text.push(b' ');
        }
        text.extend(self.root.configuration());
        for selector in &self.selectors {
            text.extend_from_slice(b" (");
            text.extend(selector.configuration());
            text.push(b')');
        }
        text
    }

    pub fn allow_all_channels(&mut self) {
        self.root.allow_all_channels();
    }
    pub fn description(&self) -> crate::protocol::Reply {
        use crate::protocol::Reply;
        let bulk = |value: &[u8]| Reply::Bulk(Some(value.to_vec()));
        let mut fields = vec![
            (
                bulk(b"flags"),
                Reply::Set(
                    self.flags()
                        .iter()
                        .map(|flag| bulk(flag.as_bytes()))
                        .collect(),
                ),
            ),
            (
                bulk(b"passwords"),
                Reply::Array(
                    self.password_hashes()
                        .iter()
                        .map(|hash| bulk(hash.as_bytes()))
                        .collect(),
                ),
            ),
        ];
        fields.extend(self.root.description());
        fields.push((
            bulk(b"selectors"),
            Reply::Array(
                self.selectors
                    .iter()
                    .map(|selector| Reply::Map(selector.description()))
                    .collect(),
            ),
        ));
        Reply::Map(fields)
    }

    pub fn denied_key(&self, args: &[&[u8]]) -> Option<usize> {
        std::iter::once(&self.root)
            .chain(&self.selectors)
            .filter_map(|selector| selector.denied_key(args))
            .max()
    }

    pub fn unrestricted_read(&self, args: &[&[u8]]) -> bool {
        self.root.unrestricted_read(args)
            || self
                .selectors
                .iter()
                .any(|selector| selector.unrestricted_read(args))
    }

    pub fn unrestricted(&self) -> bool {
        self.root.unrestricted() || self.selectors.iter().any(Selector::unrestricted)
    }
    pub fn snapshot(&self) -> super::snapshot::User {
        super::snapshot::User {
            enabled: self.enabled,
            nopass: self.nopass,
            sanitize_payload: self.sanitize_payload,
            password_hashes: self.password_hashes(),
            root: self.root.snapshot(),
            selectors: self.selectors.iter().map(Selector::snapshot).collect(),
        }
    }
    pub fn recover(snapshot: super::snapshot::User) -> Result<Self, &'static str> {
        if snapshot.nopass && !snapshot.password_hashes.is_empty() {
            return Err("nopass ACL user contains passwords");
        }
        let mut passwords = Vec::new();
        for encoded in snapshot.password_hashes {
            let hash = parse_hash(encoded.as_bytes()).map_err(|_| "invalid ACL password hash")?;
            if passwords.contains(&hash) {
                return Err("duplicate ACL password hash");
            }
            passwords.push(hash);
        }
        Ok(Self {
            enabled: snapshot.enabled,
            nopass: snapshot.nopass,
            sanitize_payload: snapshot.sanitize_payload,
            passwords,
            root: Selector::recover(snapshot.root)?,
            selectors: snapshot
                .selectors
                .into_iter()
                .map(Selector::recover)
                .collect::<Result<_, _>>()?,
        })
    }

    pub fn update(&mut self, rules: &[&[u8]]) -> Result<(), Error> {
        self.update_detailed(rules).map_err(|failure| failure.kind)
    }
    pub fn update_detailed(&mut self, rules: &[&[u8]]) -> Result<(), Failure> {
        let merged = merge(rules)?;
        let mut next = self.clone();
        for rule in merged {
            next.apply(&rule).map_err(|kind| Failure {
                kind,
                modifier: rule,
            })?;
        }
        *self = next;
        Ok(())
    }
    fn apply(&mut self, rule: &[u8]) -> Result<(), Error> {
        if rule.is_empty() {
            return Ok(());
        }
        let keyword = c_string(rule);
        if keyword.eq_ignore_ascii_case(b"on") {
            self.enabled = true;
        } else if keyword.eq_ignore_ascii_case(b"off") {
            self.enabled = false;
        } else if keyword.eq_ignore_ascii_case(b"sanitize-payload") {
            self.sanitize_payload = true;
        } else if keyword.eq_ignore_ascii_case(b"skip-sanitize-payload") {
            self.sanitize_payload = false;
        } else if keyword.eq_ignore_ascii_case(b"nopass") {
            self.nopass = true;
            self.passwords.clear();
        } else if keyword.eq_ignore_ascii_case(b"resetpass") {
            self.nopass = false;
            self.passwords.clear();
        } else if matches!(rule[0], b'>' | b'#' | b'<' | b'!') {
            let digest = if matches!(rule[0], b'>' | b'<') {
                hash(&rule[1..])
            } else {
                parse_hash(&rule[1..])?
            };
            let existing = self
                .passwords
                .iter()
                .position(|saved| bool::from(saved.ct_eq(&digest)));
            if matches!(rule[0], b'>' | b'#') {
                if existing.is_none() {
                    self.passwords.push(digest);
                }
                self.nopass = false;
            } else {
                self.passwords
                    .remove(existing.ok_or(Error::MissingPassword)?);
            }
        } else if rule.first() == Some(&b'(') && rule.last() == Some(&b')') {
            let inner = c_string(&rule[1..rule.len() - 1]);
            // Native sdssplitargs returns zero arguments on malformed quoting;
            // aclCreateSelectorFromOpSet then retains an empty selector.
            let args = crate::protocol::inline::split_line(inner).unwrap_or_default();
            let args: Vec<_> = args.iter().map(Vec::as_slice).collect();
            let mut selector = Selector::default();
            selector.update(&args).map_err(Error::Selector)?;
            self.selectors.push(selector);
        } else if keyword.eq_ignore_ascii_case(b"clearselectors") {
            self.selectors.clear();
        } else if keyword.eq_ignore_ascii_case(b"reset") {
            *self = Self::default();
        } else {
            self.root.update(&[rule]).map_err(Error::Selector)?;
        }
        Ok(())
    }
    pub fn nopass(&self) -> bool {
        self.nopass
    }
    pub fn automatic_authentication(&self) -> bool {
        self.enabled && self.nopass
    }
    pub fn authenticate(&self, password: &[u8]) -> bool {
        if !self.enabled {
            return false;
        }
        if self.nopass {
            return true;
        }
        let digest = hash(password);
        self.passwords
            .iter()
            .any(|saved| bool::from(saved.ct_eq(&digest)))
    }
    /// Permission checks are independent of the on/off flag: disabling a user
    /// prevents new authentication but does not revoke existing connections.
    pub fn command_allowed(&self, args: &[&[u8]]) -> bool {
        self.root.command_allowed(args)
            || self
                .selectors
                .iter()
                .any(|selector| selector.command_allowed(args))
    }
    pub fn allows(&self, args: &[&[u8]]) -> bool {
        self.root.allows(args) || self.selectors.iter().any(|selector| selector.allows(args))
    }
    pub fn flags(&self) -> Vec<&'static str> {
        let mut flags = vec![if self.enabled { "on" } else { "off" }];
        if self.nopass {
            flags.push("nopass");
        }
        flags.push(if self.sanitize_payload {
            "sanitize-payload"
        } else {
            "skip-sanitize-payload"
        });
        flags
    }
    pub fn password_hashes(&self) -> Vec<String> {
        self.passwords
            .iter()
            .map(|digest| digest.iter().map(|byte| format!("{byte:02x}")).collect())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn user_updates_passwords_and_selectors_match_native_redis() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("user-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let baseline: Vec<_> = fixture["baseline"]
            .as_array()
            .unwrap()
            .iter()
            .map(|rule| bytes(rule.as_str().unwrap()))
            .collect();
        let baseline: Vec<_> = baseline.iter().map(Vec::as_slice).collect();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 64);
        let mut authentications = 0;
        let mut permissions = 0;
        for case in cases {
            let mut user = User::default();
            user.update(&baseline).unwrap();
            let rules: Vec<_> = case["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(|rule| bytes(rule.as_str().unwrap()))
                .collect();
            let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
            let error = user.update(&refs).err().map(|error| match error {
                Error::InvalidHash => "InvalidHash",
                Error::MissingPassword => "MissingPassword",
                Error::UnmatchedSelector => "UnmatchedSelector",
                Error::Selector(_) => "Selector",
            });
            assert_eq!(error, case["error"].as_str(), "rules: {rules:?}");
            let encoded = serde_json::to_vec(&user.snapshot()).unwrap();
            let user = User::recover(serde_json::from_slice(&encoded).unwrap()).unwrap();
            assert_eq!(
                user.configuration(b"probe"),
                bytes(case["list_line"].as_str().unwrap()),
                "{case}"
            );
            let mut wire = Vec::new();
            user.description().encode(&mut wire);
            assert_eq!(
                wire,
                bytes(case["getuser_wire"].as_str().unwrap()),
                "{case}"
            );
            let flags: Vec<_> = case["flags"]
                .as_array()
                .unwrap()
                .iter()
                .map(|flag| flag.as_str().unwrap())
                .collect();
            assert_eq!(user.flags(), flags, "rules: {rules:?}");
            let passwords: Vec<_> = case["passwords"]
                .as_array()
                .unwrap()
                .iter()
                .map(|hash| hash.as_str().unwrap())
                .collect();
            assert_eq!(user.password_hashes(), passwords, "rules: {rules:?}");
            assert_eq!(
                user.selectors.len(),
                case["selectors"].as_u64().unwrap() as usize,
                "rules: {rules:?}"
            );
            for check in case["authentications"].as_array().unwrap() {
                let password = bytes(check["password"].as_str().unwrap());
                assert_eq!(
                    user.authenticate(&password),
                    check["allowed"].as_bool().unwrap(),
                    "rules: {rules:?}, password: {password:?}"
                );
                authentications += 1;
            }
            for check in case["checks"].as_array().unwrap() {
                let args: Vec<_> = check["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| bytes(arg.as_str().unwrap()))
                    .collect();
                let refs: Vec<_> = args.iter().map(Vec::as_slice).collect();
                assert_eq!(
                    user.allows(&refs),
                    check["allowed"].as_bool().unwrap(),
                    "rules: {rules:?}, args: {args:?}"
                );
                permissions += 1;
            }
        }
        assert_eq!(authentications, 448);
        assert_eq!(permissions, 512);
    }
}
