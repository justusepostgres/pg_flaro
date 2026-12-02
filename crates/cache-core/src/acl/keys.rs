//! One selector's key permissions; permissions from separate patterns do not
//! combine, except when the exact same pattern is registered more than once.
use crate::engine::scan::glob::Pattern;

const READ: u8 = 1;
const WRITE: u8 = 2;
#[derive(Clone)]
struct Rule {
    bytes: Vec<u8>,
    pattern: Pattern,
    permissions: u8,
}
#[derive(Clone, Default)]
pub(super) struct Keys {
    all: bool,
    patterns: Vec<Rule>,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    Syntax,
    AlreadyAll,
    NotKeyRule,
}
impl Keys {
    pub fn first_denied_key(&self, args: &[&[u8]]) -> Option<usize> {
        crate::cluster::key_access(args)
            .into_iter()
            .find_map(|(key, flags)| {
                if self.allows(key, flags) {
                    None
                } else {
                    args.iter().position(|arg| std::ptr::eq(*arg, key))
                }
            })
    }

    pub fn unrestricted_read(&self) -> bool {
        self.all
            || self
                .patterns
                .iter()
                .any(|rule| rule.bytes == b"*" && rule.permissions & READ != 0)
    }

    pub fn all_keys(&self) -> bool {
        self.all
    }
    pub fn snapshot(&self) -> Vec<Vec<u8>> {
        if self.all {
            return vec![b"allkeys".to_vec()];
        }
        self.patterns
            .iter()
            .map(|rule| {
                let prefix: &[u8] = match rule.permissions {
                    READ => b"%R~",
                    WRITE => b"%W~",
                    _ => b"%RW~",
                };
                [prefix, rule.bytes.as_slice()].concat()
            })
            .collect()
    }
    pub fn recover(rules: Vec<Vec<u8>>) -> Result<Self, &'static str> {
        let mut result = Self::default();
        let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
        result.update(&refs).map_err(|_| "invalid ACL key rules")?;
        // Reject noncanonical input, including duplicate patterns and resets.
        if result.snapshot() != rules {
            return Err("noncanonical ACL key rules");
        }
        Ok(result)
    }

    pub fn update(&mut self, rules: &[&[u8]]) -> Result<(), Error> {
        let mut next = self.clone();
        for rule in rules {
            next.apply(rule)?;
        }
        *self = next;
        Ok(())
    }
    fn apply(&mut self, rule: &[u8]) -> Result<(), Error> {
        let c_string = rule.split(|byte| *byte == 0).next().unwrap();
        if c_string.eq_ignore_ascii_case(b"allkeys") || c_string == b"~*" {
            self.all = true;
            self.patterns.clear();
            return Ok(());
        }
        if c_string.eq_ignore_ascii_case(b"resetkeys") {
            self.all = false;
            self.patterns.clear();
            return Ok(());
        }
        if !matches!(rule.first(), Some(b'~' | b'%')) {
            return Err(Error::NotKeyRule);
        }
        if self.all {
            return Err(Error::AlreadyAll);
        }
        let (offset, permissions) = if rule[0] == b'~' {
            (1, READ | WRITE)
        } else {
            let mut permissions = 0;
            let mut offset = 1;
            while let Some(byte) = rule.get(offset) {
                offset += 1;
                match byte.to_ascii_uppercase() {
                    b'R' if permissions & READ == 0 => permissions |= READ,
                    b'W' if permissions & WRITE == 0 => permissions |= WRITE,
                    b'~' => break,
                    _ => return Err(Error::Syntax),
                }
            }
            if permissions == 0 {
                return Err(Error::Syntax);
            }
            (offset, permissions)
        };
        let bytes = &rule[offset..];
        if bytes
            .iter()
            .any(|byte| *byte == 0 || matches!(byte, b' ' | b'\t' | b'\r' | b'\n' | 11 | 12))
        {
            return Err(Error::Syntax);
        }
        if let Some(existing) = self
            .patterns
            .iter_mut()
            .find(|pattern| pattern.bytes == bytes)
        {
            existing.permissions |= permissions;
        } else {
            self.patterns.push(Rule {
                bytes: bytes.to_vec(),
                pattern: Pattern::new(bytes),
                permissions,
            });
        }
        Ok(())
    }
    pub fn allows(&self, key: &[u8], flags: &[&str]) -> bool {
        if self.all {
            return true;
        }
        let mut needed = 0;
        for flag in flags {
            match *flag {
                "access" => needed |= READ,
                "insert" | "update" | "delete" => needed |= WRITE,
                _ => (),
            }
        }
        self.patterns
            .iter()
            .any(|rule| rule.permissions & needed == needed && rule.pattern.matches(key))
    }
    pub fn allows_keys(&self, args: &[&[u8]]) -> bool {
        crate::cluster::key_access(args)
            .iter()
            .all(|(key, flags)| self.allows(key, flags))
    }
    pub fn description(&self) -> Vec<u8> {
        if self.all {
            return b"~*".to_vec();
        }
        let mut result = Vec::new();
        for rule in &self.patterns {
            if !result.is_empty() {
                result.push(b' ');
            }
            result.extend_from_slice(match rule.permissions {
                READ => b"%R~",
                WRITE => b"%W~",
                _ => b"~",
            });
            result.extend_from_slice(&rule.bytes);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn key_rule_updates_and_command_access_match_native_redis() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("key-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 75);
        let mut decisions = 0;
        for case in cases {
            let mut policy = Keys::default();
            policy.update(&[b"%R~seed*"]).unwrap();
            let rules: Vec<_> = case["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(|rule| bytes(rule.as_str().unwrap()))
                .collect();
            let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
            let result = policy.update(&refs);
            let error = case["error"].as_str().map(|name| match name {
                "AlreadyAll" => Error::AlreadyAll,
                "Syntax" => Error::Syntax,
                _ => panic!("unknown error"),
            });
            assert_eq!(result.err(), error, "rules: {rules:?}");
            assert_eq!(
                policy.description(),
                bytes(case["keys"].as_str().unwrap()),
                "rules: {rules:?}"
            );
            for check in case["checks"].as_array().unwrap() {
                let args: Vec<_> = check["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| bytes(arg.as_str().unwrap()))
                    .collect();
                let refs: Vec<_> = args.iter().map(Vec::as_slice).collect();
                assert_eq!(
                    policy.allows_keys(&refs),
                    check["allowed"].as_bool().unwrap(),
                    "rules: {rules:?}, args: {args:?}"
                );
                decisions += 1;
            }
        }
        assert_eq!(decisions, 4650);
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[test]
    fn wildcard_pattern_does_not_turn_into_allkeys_on_recovery() {
        let mut keys = Keys::default();
        keys.update(&[b"%RW~*"]).unwrap();
        let mut recovered = Keys::recover(keys.snapshot()).unwrap();
        recovered.update(&[b"%R~other"]).unwrap();
        assert_eq!(recovered.snapshot().len(), 2);
        keys.update(&[b"allkeys"]).unwrap();
        let mut recovered = Keys::recover(keys.snapshot()).unwrap();
        assert_eq!(recovered.update(&[b"%R~other"]), Err(Error::AlreadyAll));
    }
}
