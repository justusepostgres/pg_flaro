//! Command permission rules, separate from argument validation and key access.
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
};

#[derive(Deserialize)]
struct Command {
    categories: Vec<String>,
    no_auth: bool,
}
#[derive(Deserialize)]
struct Catalog {
    categories: Vec<String>,
    commands: BTreeMap<String, Command>,
}
fn catalog() -> &'static Catalog {
    static CATALOG: OnceLock<Catalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(include_str!("command-catalog.json"))
            .expect("generated native ACL catalog")
    })
}
pub(super) fn categories() -> &'static [String] {
    &catalog().categories
}
fn extension(command: &str) -> bool {
    command.starts_with("pgflaro.")
        && crate::cluster::probe_identity(&[command.as_bytes()]).is_some()
}
fn known(command: &str) -> bool {
    catalog().commands.contains_key(command) || extension(command)
}
fn has_children(command: &str) -> bool {
    static CONTAINERS: OnceLock<BTreeSet<String>> = OnceLock::new();
    CONTAINERS
        .get_or_init(|| {
            catalog()
                .commands
                .keys()
                .filter_map(|name| name.split_once('|').map(|(parent, _)| parent.to_owned()))
                .collect()
        })
        .contains(command)
}
#[derive(Clone, Default)]
pub(super) struct Commands {
    future: bool,
    rules: Vec<Vec<u8>>,
    allowed: BTreeSet<String>,
    extensions: BTreeSet<String>,
    first_args: BTreeMap<String, BTreeSet<Vec<u8>>>,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    Unknown,
    Syntax,
    FirstArgOfSubcommand,
    NotCommandRule,
}
fn c_string(bytes: &[u8]) -> &[u8] {
    bytes.split(|byte| *byte == 0).next().unwrap()
}
fn name(bytes: &[u8]) -> Option<String> {
    std::str::from_utf8(bytes).ok().map(str::to_ascii_lowercase)
}
impl Commands {
    pub fn all_commands(&self) -> bool {
        self.allowed.len() == catalog().commands.len()
    }
    pub fn snapshot(&self) -> super::snapshot::Commands {
        super::snapshot::Commands {
            future: self.future,
            rules: self.rules.clone(),
            allowed: self
                .allowed
                .iter()
                .chain(self.extensions.iter())
                .cloned()
                .collect(),
            first_args: self
                .first_args
                .iter()
                .map(|(key, values)| (key.clone(), values.iter().cloned().collect()))
                .collect(),
        }
    }
    pub fn recover(snapshot: super::snapshot::Commands) -> Result<Self, &'static str> {
        let mut result = Self::default();
        for command in snapshot.allowed {
            let grants = if extension(&command) {
                &mut result.extensions
            } else {
                &mut result.allowed
            };
            if !known(&command) || !grants.insert(command) {
                return Err("invalid ACL command grant");
            }
        }
        for (command, arguments) in snapshot.first_args {
            if !known(&command)
                || command.contains('|')
                || has_children(&command)
                || arguments.is_empty()
                || result.first_args.contains_key(&command)
            {
                return Err("invalid ACL first-argument command");
            }
            let mut values = BTreeSet::new();
            for argument in arguments {
                if argument.is_empty()
                    || argument.contains(&0)
                    || argument != argument.to_ascii_lowercase()
                    || !values.insert(argument)
                {
                    return Err("invalid ACL first-argument grant");
                }
            }
            result.first_args.insert(command, values);
        }
        let mut replay = Self::default();
        if snapshot.future {
            replay.apply(b"+@all").map_err(|_| "invalid ACL baseline")?;
        }
        for rule in &snapshot.rules {
            replay
                .apply(rule)
                .map_err(|_| "invalid ACL command history")?;
        }
        if replay.allowed != result.allowed
            || replay.extensions != result.extensions
            || replay.first_args != result.first_args
            || replay.future != snapshot.future
            || replay.rules != snapshot.rules
        {
            return Err("ACL command history disagrees with permissions");
        }
        Ok(replay)
    }

    pub fn update(&mut self, rules: &[&[u8]]) -> Result<(), Error> {
        let mut next = self.clone();
        for rule in rules {
            next.apply(rule)?;
        }
        *self = next;
        Ok(())
    }
    fn change(&mut self, command: &str, allow: bool) {
        self.first_args.remove(command);
        if extension(command) {
            if allow {
                self.extensions.insert(command.to_owned());
            } else {
                self.extensions.remove(command);
            }
            return;
        }
        let prefix = format!("{command}|");
        for candidate in catalog()
            .commands
            .keys()
            .filter(|candidate| *candidate == command || candidate.starts_with(&prefix))
        {
            if allow {
                self.allowed.insert(candidate.clone());
            } else {
                self.allowed.remove(candidate);
            }
        }
    }
    pub fn description(&self) -> Vec<u8> {
        let mut text = if self.future {
            b"+@all".to_vec()
        } else {
            b"-@all".to_vec()
        };
        for rule in &self.rules {
            text.push(b' ');
            text.extend_from_slice(rule);
        }
        text
    }
    fn remember(&mut self, target: &[u8], allow: bool) {
        let target = target.to_ascii_lowercase();
        self.rules.retain(|rule| {
            let old = &rule[1..];
            old != target && !(old.starts_with(&target) && old.get(target.len()) == Some(&b'|'))
        });
        let mut rule = vec![if allow { b'+' } else { b'-' }];
        rule.extend(target);
        self.rules.push(rule);
    }
    fn apply(&mut self, rule: &[u8]) -> Result<(), Error> {
        let rule = c_string(rule);
        if rule.eq_ignore_ascii_case(b"allcommands") || rule.eq_ignore_ascii_case(b"+@all") {
            self.future = true;
            self.rules.clear();
            self.extensions.clear();
            self.allowed = catalog().commands.keys().cloned().collect();
            self.first_args.clear();
            return Ok(());
        }
        if rule.eq_ignore_ascii_case(b"nocommands") || rule.eq_ignore_ascii_case(b"-@all") {
            self.future = false;
            self.rules.clear();
            self.allowed.clear();
            self.extensions.clear();
            self.first_args.clear();
            return Ok(());
        }
        let allow = match rule.first() {
            Some(b'+') => true,
            Some(b'-') => false,
            _ => return Err(Error::NotCommandRule),
        };
        let target = &rule[1..];
        if let Some(category) = target.strip_prefix(b"@") {
            let category = name(category).ok_or(Error::Unknown)?;
            if !catalog().categories.contains(&category) {
                return Err(Error::Unknown);
            }
            self.remember(target, allow);
            for (command, metadata) in &catalog().commands {
                if metadata.categories.contains(&category) {
                    self.change(command, allow);
                }
            }
            return Ok(());
        }
        if allow {
            if let Some(split) = target.iter().rposition(|byte| *byte == b'|') {
                let command = name(&target[..split]).ok_or(Error::Unknown)?;
                if !known(&command) {
                    return Err(Error::Unknown);
                }
                if command.contains('|') {
                    return Err(Error::FirstArgOfSubcommand);
                }
                let argument = &target[split + 1..];
                if argument.is_empty() {
                    return Err(Error::Syntax);
                }
                if has_children(&command) {
                    let full = name(target).ok_or(Error::Unknown)?;
                    if !catalog().commands.contains_key(&full) {
                        return Err(Error::Unknown);
                    }
                    self.change(&full, true);
                } else {
                    self.first_args
                        .entry(command)
                        .or_default()
                        .insert(argument.to_ascii_lowercase());
                }
                self.remember(target, true);
                return Ok(());
            }
        }
        let command = name(target).ok_or(Error::Unknown)?;
        if !known(&command) {
            return Err(Error::Unknown);
        }
        self.change(&command, allow);
        self.remember(command.as_bytes(), allow);
        Ok(())
    }
    /// The caller validates command existence/arity before applying ACL policy.
    pub fn allows(&self, args: &[&[u8]]) -> bool {
        let Some(mut command) = args.first().and_then(|arg| name(arg)) else {
            return false;
        };
        if has_children(&command) {
            let Some(subcommand) = args.get(1).and_then(|arg| name(arg)) else {
                return false;
            };
            command = format!("{command}|{subcommand}");
        }
        let metadata = catalog().commands.get(&command);
        if metadata.is_none() && !extension(&command) {
            return false;
        }
        metadata.is_some_and(|metadata| metadata.no_auth)
            || self.allowed.contains(&command)
            || self.extensions.contains(&command)
            || args.get(1).is_some_and(|arg| {
                self.first_args
                    .get(&command)
                    .is_some_and(|allowed| allowed.contains(&c_string(arg).to_ascii_lowercase()))
            })
    }
}

pub(super) fn full_name(args: &[&[u8]]) -> Vec<u8> {
    let mut command = args[0].to_ascii_lowercase();
    if std::str::from_utf8(&command).is_ok_and(has_children) {
        if let Some(sub) = args.get(1) {
            command.push(b'|');
            command.extend(sub.to_ascii_lowercase());
        }
    }
    command
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn extension_grants_are_explicit_revocable_and_durable() {
        let mut commands = Commands::default();
        commands.update(&[b"+@all"]).unwrap();
        let import: &[&[u8]] = &[
            b"PGFLARO.IMPORT",
            b"key",
            b"value",
            b"-1",
            b"source",
            b"0",
            b"1",
        ];
        assert!(!commands.allows(import));
        commands
            .update(&[b"+pgflaro.import", b"+pgflaro.finish"])
            .unwrap();
        assert!(commands.allows(import));
        assert!(commands.all_commands());
        let mut restored = Commands::recover(commands.snapshot()).unwrap();
        assert!(restored.allows(import));
        assert_eq!(restored.description(), commands.description());
        restored.update(&[b"-pgflaro.import"]).unwrap();
        assert!(!restored.allows(import));
        assert!(restored.allows(&[b"PGFLARO.FINISH", b"source", b"1", b"0"]));
        restored.update(&[b"+@all"]).unwrap();
        assert!(!restored.allows(&[b"PGFLARO.FINISH", b"source", b"1", b"0"]));
        assert!(restored.update(&[b"+pgflaro.unknown"]).is_err());
    }
    #[test]
    fn recovery_rejects_history_that_disagrees_with_grants_or_normalization() {
        let mut commands = Commands::default();
        commands.update(&[b"+@all", b"-get", b"+get"]).unwrap();
        assert_eq!(commands.description(), b"+@all +get");
        let mut snapshot = commands.snapshot();
        snapshot.future = false;
        assert!(Commands::recover(snapshot).is_err());
        let mut snapshot = commands.snapshot();
        snapshot.rules.push(b"-get".to_vec());
        assert!(Commands::recover(snapshot).is_err());
        let mut snapshot = commands.snapshot();
        snapshot.rules.push(b"+get".to_vec());
        assert!(Commands::recover(snapshot).is_err());
        commands.update(&[b"nocommands", b"+get", b"-get"]).unwrap();
        assert_eq!(commands.description(), b"-@all -get");
        assert_eq!(
            Commands::recover(commands.snapshot())
                .unwrap()
                .description(),
            commands.description()
        );
    }

    #[test]
    fn ordered_command_rules_match_native_redis() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("command-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 78);
        let mut decisions = 0;
        for case in cases {
            let mut policy = Commands::default();
            policy.update(&[b"+ping"]).unwrap();
            let rules: Vec<_> = case["rules"]
                .as_array()
                .unwrap()
                .iter()
                .map(|rule| bytes(rule.as_str().unwrap()))
                .collect();
            let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
            let error = case["error"].as_str().map(|name| match name {
                "Unknown" => Error::Unknown,
                "Syntax" => Error::Syntax,
                "FirstArgOfSubcommand" => Error::FirstArgOfSubcommand,
                _ => panic!("unknown error"),
            });
            assert_eq!(policy.update(&refs).err(), error, "rules: {rules:?}");
            let description = policy.description();
            let policy = Commands::recover(policy.snapshot()).unwrap();
            assert_eq!(policy.description(), description);
            assert_eq!(
                description,
                bytes(case["description"].as_str().unwrap()),
                "{case}"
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
                    policy.allows(&refs),
                    check["allowed"].as_bool().unwrap(),
                    "rules: {rules:?}, args: {args:?}"
                );
                decisions += 1;
            }
        }
        assert_eq!(decisions, 2496);
    }
}
