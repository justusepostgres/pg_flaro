//! Reference key specifications and tips for the supported command catalog.
use crate::protocol::Reply;
use serde::Deserialize;
use std::{collections::HashMap, sync::OnceLock};

#[derive(Deserialize)]
struct Info {
    documentation: serde_json::Value,
    arity: i64,
    legacy: [i64; 3],
    flags: Vec<String>,
    may_replicate: bool,
    tips: Vec<String>,
    key_specs: Vec<KeySpec>,
}
#[derive(Deserialize)]
struct KeySpec {
    notes: Option<String>,
    flags: Vec<String>,
    begin_search: HashMap<String, serde_json::Value>,
    find_keys: HashMap<String, serde_json::Value>,
}
fn catalog() -> &'static HashMap<String, Info> {
    static CATALOG: OnceLock<HashMap<String, Info>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(include_str!("command_info.json")).expect("generated command metadata")
    })
}
#[allow(dead_code)] // Wired with CLIENT PAUSE admission.
pub(crate) fn may_replicate(args: &[&[u8]]) -> bool {
    super::commands::probe_identity(args)
        .and_then(|(name, _)| catalog().get(name))
        .is_some_and(|info| info.may_replicate)
}
/// Busy admission validates command identity and arity before testing allow_busy.
/// Option parsing belongs to the eventual handler, after the busy gate.
pub(crate) fn busy_allowed(args: &[&[u8]]) -> Result<bool, Reply> {
    super::commands::validate_command(args)?;
    let name = String::from_utf8_lossy(args[0]).to_ascii_lowercase();
    let prefix = format!("{name}|");
    let full = if catalog().keys().any(|key| key.starts_with(&prefix)) && args.len() > 1 {
        let sub = String::from_utf8_lossy(args[1]).to_ascii_lowercase();
        format!("{prefix}{sub}")
    } else {
        name.clone()
    };
    let info = catalog().get(&full).ok_or_else(|| {
        Reply::OwnedError(format!(
            "ERR unknown subcommand '{}'. Try {} HELP.",
            String::from_utf8_lossy(args.get(1).copied().unwrap_or_default())
                .replace(['\r', '\n'], " "),
            name.to_ascii_uppercase()
        ))
    })?;
    if (info.arity > 0 && args.len() != info.arity as usize)
        || (info.arity < 0 && args.len() < (-info.arity) as usize)
    {
        return Err(Reply::OwnedError(format!(
            "ERR wrong number of arguments for '{full}' command"
        )));
    }
    Ok(info.flags.iter().any(|flag| flag == "allow_busy"))
}
fn bulk(text: impl AsRef<[u8]>) -> Reply {
    Reply::Bulk(Some(text.as_ref().to_vec()))
}
fn field(name: &str, value: Reply) -> (Reply, Reply) {
    (bulk(name), value)
}
pub(super) fn tips(name: &str) -> Reply {
    Reply::Set(
        catalog()
            .get(name)
            .map(|i| i.tips.iter().map(bulk).collect())
            .unwrap_or_default(),
    )
}
pub(super) fn key_specs(name: &str) -> Reply {
    Reply::Set(
        catalog()
            .get(name)
            .map(|i| {
                i.key_specs
                    .iter()
                    .map(|s| {
                        let mut fields = Vec::new();
                        if let Some(notes) = &s.notes {
                            fields.push(field("notes", bulk(notes)));
                        }
                        let order = [
                            "RO",
                            "RW",
                            "OW",
                            "RM",
                            "ACCESS",
                            "UPDATE",
                            "INSERT",
                            "DELETE",
                            "NOT_KEY",
                            "INCOMPLETE",
                            "VARIABLE_FLAGS",
                        ];
                        let flags = order
                            .iter()
                            .filter(|flag| s.flags.iter().any(|f| f == *flag))
                            .map(|flag| {
                                Reply::OwnedSimple(if flag.len() == 2 {
                                    flag.to_string()
                                } else {
                                    flag.to_ascii_lowercase()
                                })
                            })
                            .collect();
                        fields.push(field("flags", Reply::Set(flags)));
                        fields.push(field("begin_search", search(&s.begin_search)));
                        fields.push(field("find_keys", search(&s.find_keys)));
                        Reply::Map(fields)
                    })
                    .collect()
            })
            .unwrap_or_default(),
    )
}
fn search(data: &HashMap<String, serde_json::Value>) -> Reply {
    let (kind, values) = data.iter().next().expect("one generated search variant");
    let fields: &[(&str, &str)] = match kind.as_str() {
        "index" => &[("pos", "index")],
        "keyword" => &[("keyword", "keyword"), ("startfrom", "startfrom")],
        "range" => &[
            ("lastkey", "lastkey"),
            ("step", "keystep"),
            ("limit", "limit"),
        ],
        "keynum" => &[
            ("keynumidx", "keynumidx"),
            ("firstkey", "firstkey"),
            ("step", "keystep"),
        ],
        "unknown" => &[],
        _ => unreachable!("generated search variant"),
    };
    let spec = fields
        .iter()
        .map(|(source, target)| {
            let value = &values[source];
            field(
                target,
                if let Some(n) = value.as_i64() {
                    Reply::Integer(n)
                } else {
                    bulk(value.as_str().expect("generated search parameter"))
                },
            )
        })
        .collect();
    Reply::Map(vec![
        field("type", bulk(kind)),
        field("spec", Reply::Map(spec)),
    ])
}

pub(super) fn header(name: &str) -> Option<(i64, [i64; 3], Reply)> {
    catalog().get(name).map(|info| {
        (
            info.arity,
            info.legacy,
            Reply::Set(info.flags.iter().cloned().map(Reply::OwnedSimple).collect()),
        )
    })
}

pub(super) fn documentation(name: &str) -> Option<&'static serde_json::Value> {
    catalog().get(name).map(|info| &info.documentation)
}

/// Resolve container subcommands before applying script flags. A container's
/// flags do not describe whether its individual subcommands permit scripting.
/// On success, return the native write flag for script kill eligibility.
pub(super) fn validate_script(args: &[&[u8]], read_only: bool) -> Result<bool, Reply> {
    let unknown = || Reply::Error("ERR Unknown Redis command called from script");
    let mut name = std::str::from_utf8(args.first().copied().unwrap_or_default())
        .map_err(|_| unknown())?
        .to_ascii_lowercase();
    let catalog = catalog();
    if !catalog.contains_key(&name) {
        return Err(unknown());
    }
    static CONTAINERS: OnceLock<std::collections::HashSet<&'static str>> = OnceLock::new();
    let containers = CONTAINERS.get_or_init(|| {
        catalog
            .keys()
            .filter_map(|key| key.split_once('|').map(|(parent, _)| parent))
            .collect()
    });
    if args.len() > 1 && containers.contains(name.as_str()) {
        let sub = std::str::from_utf8(args[1]).map_err(|_| unknown())?;
        name.push('|');
        name.push_str(&sub.to_ascii_lowercase());
    }
    let info = catalog.get(&name).ok_or_else(unknown)?;
    if (info.arity > 0 && args.len() != info.arity as usize)
        || (info.arity < 0 && args.len() < (-info.arity) as usize)
    {
        return Err(Reply::Error(
            "ERR Wrong number of args calling Redis command from script",
        ));
    }
    if info.flags.iter().any(|flag| flag == "noscript") {
        return Err(Reply::Error(
            "ERR This Redis command is not allowed from script",
        ));
    }
    if read_only
        && info
            .flags
            .iter()
            .any(|flag| flag == "write" || flag == "may_replicate")
    {
        return Err(Reply::Error(
            "ERR Write commands are not allowed from read-only scripts.",
        ));
    }
    Ok(info.flags.iter().any(|flag| flag == "write"))
}

#[cfg(test)]
mod script_tests {
    use super::*;
    #[test]
    fn command_restrictions_match_native_redis_in_normal_and_read_only_scripts() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../engine/scripting/policy-fixtures.json")).unwrap();
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 116);
        let policy_errors = [
            "-ERR Unknown Redis command called from script\r\n",
            "-ERR Wrong number of args calling Redis command from script\r\n",
            "-ERR This Redis command is not allowed from script\r\n",
            "-ERR Write commands are not allowed from read-only scripts.\r\n",
        ];
        for case in cases {
            let args: Vec<&[u8]> = case["command"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| arg.as_str().unwrap().as_bytes())
                .collect();
            let expected_hex = case["wire"].as_str().unwrap();
            let expected: Vec<u8> = expected_hex
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect();
            match validate_script(&args, case["read_only"].as_bool().unwrap()) {
                Err(error) => {
                    let mut wire = Vec::new();
                    error.encode(&mut wire);
                    assert_eq!(wire, expected, "{case}");
                }
                Ok(_) => assert!(
                    !policy_errors
                        .iter()
                        .any(|error| error.as_bytes() == expected),
                    "missed rejection: {case}"
                ),
            }
        }
    }
}
