//! A complete command must be granted by one selector: permissions cannot be
//! assembled from separate selectors' command or key grants.
use super::{commands, keys};

#[derive(Clone, Default)]
pub(super) struct Selector {
    all_channels: bool,
    commands: commands::Commands,
    keys: keys::Keys,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Error {
    Commands(commands::Error),
    Keys(keys::Error),
}
impl Selector {
    pub fn configuration(&self) -> Vec<u8> {
        let mut text = self.keys.description();
        if !text.is_empty() {
            text.push(b' ');
        }
        text.extend_from_slice(if self.all_channels {
            b"&* "
        } else {
            b"resetchannels "
        });
        text.extend(self.commands.description());
        text
    }

    pub fn allow_all_channels(&mut self) {
        self.all_channels = true;
    }
    pub fn description(&self) -> Vec<(crate::protocol::Reply, crate::protocol::Reply)> {
        use crate::protocol::Reply;
        let bulk = |value: &[u8]| Reply::Bulk(Some(value.to_vec()));
        vec![
            (bulk(b"commands"), bulk(&self.commands.description())),
            (bulk(b"keys"), bulk(&self.keys.description())),
            (
                bulk(b"channels"),
                bulk(if self.all_channels { b"&*" } else { b"" }),
            ),
        ]
    }

    pub fn denied_key(&self, args: &[&[u8]]) -> Option<usize> {
        self.commands
            .allows(args)
            .then(|| self.keys.first_denied_key(args))
            .flatten()
    }

    pub fn unrestricted_read(&self, args: &[&[u8]]) -> bool {
        self.allows(args) && self.keys.unrestricted_read()
    }

    pub fn unrestricted(&self) -> bool {
        self.commands.all_commands() && self.keys.all_keys()
    }
    pub fn snapshot(&self) -> super::snapshot::Selector {
        super::snapshot::Selector {
            all_channels: self.all_channels,
            commands: self.commands.snapshot(),
            key_rules: self.keys.snapshot(),
        }
    }
    pub fn recover(snapshot: super::snapshot::Selector) -> Result<Self, &'static str> {
        Ok(Self {
            all_channels: snapshot.all_channels,
            commands: commands::Commands::recover(snapshot.commands)?,
            keys: keys::Keys::recover(snapshot.key_rules)?,
        })
    }

    pub fn update(&mut self, rules: &[&[u8]]) -> Result<(), Error> {
        let mut next = self.clone();
        for rule in rules {
            match next.commands.update(&[rule]) {
                Ok(()) => (),
                Err(commands::Error::NotCommandRule) => {
                    next.keys.update(&[rule]).map_err(Error::Keys)?
                }
                Err(error) => return Err(Error::Commands(error)),
            }
        }
        *self = next;
        Ok(())
    }
    pub fn command_allowed(&self, args: &[&[u8]]) -> bool {
        self.commands.allows(args)
    }
    pub fn allows(&self, args: &[&[u8]]) -> bool {
        self.commands.allows(args) && self.keys.allows_keys(args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selector_permissions_cannot_be_combined_across_selectors() {
        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("selector-fixtures.json")).unwrap();
        assert_eq!(fixture["redis_version"], "8.2.11");
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 8);
        for case in cases {
            let selectors: Vec<_> = case["groups"]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| {
                    let rules: Vec<_> = group
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|rule| bytes(rule.as_str().unwrap()))
                        .collect();
                    let refs: Vec<_> = rules.iter().map(Vec::as_slice).collect();
                    let mut selector = Selector::default();
                    selector.update(&refs).unwrap();
                    selector
                })
                .collect();
            for check in case["checks"].as_array().unwrap() {
                let args: Vec<_> = check["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| bytes(arg.as_str().unwrap()))
                    .collect();
                let refs: Vec<_> = args.iter().map(Vec::as_slice).collect();
                assert_eq!(
                    selectors.iter().any(|selector| selector.allows(&refs)),
                    check["allowed"].as_bool().unwrap(),
                    "{case}, {args:?}"
                );
            }
        }
    }
    #[test]
    fn rejected_mixed_update_keeps_both_command_and_key_grants() {
        let mut selector = Selector::default();
        selector.update(&[b"+get", b"~before"]).unwrap();
        assert!(selector
            .update(&[b"+set", b"resetkeys", b"~after", b"%RR~bad"])
            .is_err());
        assert!(selector.allows(&[b"GET", b"before"]));
        assert!(!selector.allows(&[b"GET", b"after"]));
        assert!(!selector.allows(&[b"SET", b"before", b"value"]));
    }
}
