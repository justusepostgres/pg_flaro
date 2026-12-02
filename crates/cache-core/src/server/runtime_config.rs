//! Cloneable configuration staged during EXEC before persistence admission.
//! Dispatch and registry application are deliberately separate: failed or
//! deferred transactions must not publish configuration or allocate buckets.
mod connections;
use super::client_eviction::Limit;
use crate::{engine::scan::glob::Pattern, protocol::Reply};

const CLIENT_MEMORY: &[u8] = b"maxmemory-clients";
const NAMES: [&[u8]; 4] = [CLIENT_MEMORY, b"maxclients", b"timeout", b"tcp-keepalive"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Config {
    pub client_memory: Limit,
    pub max_clients: usize,
    pub timeout_seconds: u32,
    pub tcp_keepalive_seconds: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            client_memory: Limit::Disabled,
            max_clients: super::MAX_CLIENTS,
            timeout_seconds: 0,
            tcp_keepalive_seconds: 300,
        }
    }
}

impl Config {
    pub(super) fn execute(&mut self, args: &[&[u8]]) -> Reply {
        if let Err(error) = crate::cluster::validate_command(args) {
            return error;
        }
        match args.get(1) {
            Some(sub) if sub.eq_ignore_ascii_case(b"HELP") => crate::cluster::config_help_reply(),
            Some(sub) if sub.eq_ignore_ascii_case(b"RESETSTAT") => Reply::Simple("OK"),
            Some(sub) if sub.eq_ignore_ascii_case(b"SET") => self.set(&args[2..]),
            Some(sub) if sub.eq_ignore_ascii_case(b"GET") => self.get(&args[2..]),
            _ => Reply::Error("ERR unsupported CONFIG subcommand"),
        }
    }

    fn set(&mut self, options: &[&[u8]]) -> Reply {
        if options.len() < 2 {
            return Reply::Error("ERR wrong number of arguments for 'config|set' command");
        }
        if !options.len().is_multiple_of(2) {
            return Reply::Error("ERR syntax error");
        }
        // Native Redis validates every parameter name before parsing values.
        // In particular, a later duplicate/unknown name wins over a bad value.
        let mut seen = [false; NAMES.len()];
        let mut parameters = Vec::new();
        for pair in options.chunks_exact(2) {
            let Some(index) = NAMES
                .iter()
                .position(|name| pair[0].eq_ignore_ascii_case(name))
            else {
                return named_error(
                    b"ERR Unknown option or number of arguments for CONFIG SET - '",
                    pair[0],
                    b"'",
                );
            };
            if seen[index] {
                return named_error(
                    b"ERR CONFIG SET failed (possibly related to argument '",
                    pair[0],
                    b"') - duplicate parameter",
                );
            }
            seen[index] = true;
            parameters.push((index, pair[1]));
        }
        let mut staged = self.clone();
        for (index, value) in parameters {
            let result = match index {
                0 => Limit::from_bytes(value).map(|limit| staged.client_memory = limit),
                1 => connections::parse(value).map(|limit| staged.max_clients = limit),
                2 => connections::parse_seconds(value)
                    .map(|timeout| staged.timeout_seconds = timeout),
                3 => connections::parse_seconds(value)
                    .map(|seconds| staged.tcp_keepalive_seconds = seconds),
                _ => unreachable!(),
            };
            if let Err(error) = result {
                return setting_error(NAMES[index], error);
            }
        }
        if staged.max_clients != self.max_clients {
            if let Err(error) = connections::validate_capacity(staged.max_clients) {
                return setting_error(b"maxclients", &error);
            }
        }
        *self = staged;
        Reply::Simple("OK")
    }

    fn get(&self, patterns: &[&[u8]]) -> Reply {
        if patterns.is_empty() {
            return Reply::Error("ERR wrong number of arguments for 'config|get' command");
        }
        let mut matched = [false; NAMES.len()];
        let mut pairs = Vec::new();
        for pattern in patterns {
            let prefix = c_string(pattern);
            let glob = prefix
                .iter()
                .any(|byte| b"[*?".contains(byte))
                .then(|| Pattern::nocase(prefix));
            for (index, canonical) in NAMES.iter().enumerate() {
                if matched[index] {
                    continue;
                }
                let name = if let Some(glob) = &glob {
                    glob.matches(canonical).then_some(*canonical)
                } else {
                    pattern.eq_ignore_ascii_case(canonical).then_some(*pattern)
                };
                if let Some(name) = name {
                    matched[index] = true;
                    let value = match index {
                        0 => self.client_memory.configuration_value(),
                        1 => self.max_clients.to_string(),
                        2 => self.timeout_seconds.to_string(),
                        3 => self.tcp_keepalive_seconds.to_string(),
                        _ => unreachable!(),
                    };
                    pairs.push((
                        Reply::Bulk(Some(name.to_vec())),
                        Reply::Bulk(Some(value.into_bytes())),
                    ));
                }
            }
        }
        Reply::Map(pairs)
    }
}

fn setting_error(name: &[u8], error: &str) -> Reply {
    named_error(
        b"ERR CONFIG SET failed (possibly related to argument '",
        name,
        format!("') - {error}").as_bytes(),
    )
}

fn c_string(value: &[u8]) -> &[u8] {
    value.split(|byte| *byte == 0).next().unwrap_or_default()
}

fn named_error(prefix: &[u8], name: &[u8], suffix: &[u8]) -> Reply {
    let mut message = prefix.to_vec();
    message.extend_from_slice(c_string(name));
    message.extend_from_slice(suffix);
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

    fn unhex(text: &str) -> Vec<u8> {
        text.as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn nul_suffixed_configuration_names_are_rejected_consistently() {
        let mut config = Config::default();
        for name in [
            b"maxmemory-clients\0ignored".as_slice(),
            b"maxclients\0",
            b"timeout\0suffix",
        ] {
            let result = config.execute(&[b"CONFIG", b"SET", name, b"1"]);
            assert!(matches!(result, Reply::BinaryError(_)));
            assert_eq!(config, Config::default());
            assert_eq!(
                config.execute(&[b"CONFIG", b"GET", name]),
                Reply::Map(Vec::new())
            );
        }
    }

    #[test]
    fn config_names_queries_error_precedence_and_atomicity_match_native() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("client-limit-config-fixtures.json")).unwrap();
        for case in fixture["commands"].as_array().unwrap() {
            // Redis's case-insensitive config dictionary hashes the entire SDS
            // but compares C strings. A NUL-suffixed name may spuriously match
            // depending on the randomized bucket. Test our stable rule below.
            if case["unstable_name"].as_bool() == Some(true) {
                continue;
            }
            let owned: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| unhex(arg.as_str().unwrap()))
                .collect();
            let args: Vec<_> = owned.iter().map(Vec::as_slice).collect();
            let mut config = Config {
                client_memory: Limit::Bytes(4096),
                ..Config::default()
            };
            let mut actual = Vec::new();
            config.execute(&args).encode(&mut actual);
            assert_eq!(
                config.tcp_keepalive_seconds.to_string(),
                case["tcp_keepalive"].as_str().unwrap(),
                "{args:?}"
            );
            assert_eq!(
                config.timeout_seconds.to_string(),
                case["timeout"].as_str().unwrap(),
                "{args:?}"
            );
            assert_eq!(actual, unhex(case["reply"].as_str().unwrap()), "{args:?}");
            assert_eq!(
                config.max_clients.to_string(),
                case["maxclients"].as_str().unwrap(),
                "{args:?}"
            );
            assert_eq!(
                config.client_memory.configuration_value(),
                case["after"].as_str().unwrap(),
                "{args:?}"
            );
        }
    }
}
