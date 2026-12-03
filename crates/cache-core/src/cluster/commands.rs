use super::{bulk, number, Cluster, SLOTS};
use crate::{engine::Engine, now_ms, protocol::Reply, server::Sink};
use smallvec::SmallVec;
use std::io;

// One source of key positions for routing and Redis client COMMAND discovery.
#[derive(Clone, Copy)]
struct Spec {
    name: &'static str,
    arity: i64,
    first: usize,
    last: i64,
    step: usize,
    write: bool,
}
macro_rules! spec {
    ($name:literal, $arity:expr, $first:expr, $last:expr, $step:expr, $write:expr) => {
        Spec {
            name: $name,
            arity: $arity,
            first: $first,
            last: $last,
            step: $step,
            write: $write,
        }
    };
}
static SPECS: &[Spec] = &[
    spec!("info", -1, 0, 0, 0, false),
    spec!("migrate", -6, 3, 3, 1, true),
    spec!("config", -2, 0, 0, 0, false),
    spec!("object", -2, 0, 0, 0, false),
    spec!("acl", -2, 0, 0, 0, false),
    spec!("auth", -2, 0, 0, 0, false),
    spec!("flushdb", -1, 0, 0, 0, true),
    spec!("flushall", -1, 0, 0, 0, true),
    spec!("fcall", -3, 0, 0, 0, true),
    spec!("fcall_ro", -3, 0, 0, 0, false),
    spec!("function", -2, 0, 0, 0, false),
    spec!("eval", -3, 0, 0, 0, true),
    spec!("evalsha", -3, 0, 0, 0, true),
    spec!("eval_ro", -3, 0, 0, 0, false),
    spec!("evalsha_ro", -3, 0, 0, 0, false),
    spec!("script", -2, 0, 0, 0, false),
    spec!("restore", -4, 1, 1, 1, true),
    spec!("dump", 2, 1, 1, 1, false),
    spec!("unlink", -2, 1, -1, 1, true),
    spec!("randomkey", 1, 0, 0, 0, false),
    spec!("hgetex", -5, 1, 1, 1, true),
    spec!("hsetex", -6, 1, 1, 1, true),
    spec!("hexpire", -6, 1, 1, 1, true),
    spec!("hpexpire", -6, 1, 1, 1, true),
    spec!("hexpireat", -6, 1, 1, 1, true),
    spec!("hpexpireat", -6, 1, 1, 1, true),
    spec!("httl", -5, 1, 1, 1, false),
    spec!("hpttl", -5, 1, 1, 1, false),
    spec!("hexpiretime", -5, 1, 1, 1, false),
    spec!("hpexpiretime", -5, 1, 1, 1, false),
    spec!("hpersist", -5, 1, 1, 1, true),
    spec!("georadius", -6, 1, 1, 1, true),
    spec!("georadius_ro", -6, 1, 1, 1, false),
    spec!("georadiusbymember", -5, 1, 1, 1, true),
    spec!("georadiusbymember_ro", -5, 1, 1, 1, false),
    spec!("geosearch", -7, 1, 1, 1, false),
    spec!("geosearchstore", -8, 1, 2, 1, true),
    spec!("geoadd", -5, 1, 1, 1, true),
    spec!("geopos", -2, 1, 1, 1, false),
    spec!("geohash", -2, 1, 1, 1, false),
    spec!("geodist", -4, 1, 1, 1, false),
    spec!("blmove", 6, 1, 2, 1, true),
    spec!("brpoplpush", 4, 1, 2, 1, true),
    spec!("blmpop", -5, 0, 0, 0, true),
    spec!("bzmpop", -5, 0, 0, 0, true),
    spec!("bzpopmin", -3, 1, -2, 1, true),
    spec!("bzpopmax", -3, 1, -2, 1, true),
    spec!("pfadd", -2, 1, 1, 1, true),
    spec!("pfcount", -2, 1, -1, 1, false),
    spec!("pfselftest", 1, 0, 0, 0, false),
    spec!("pfdebug", 3, 2, 2, 1, true),
    spec!("pfmerge", -2, 1, -1, 1, true),
    spec!("blpop", -3, 1, -2, 1, true),
    spec!("brpop", -3, 1, -2, 1, true),
    spec!("asking", 1, 0, 0, 0, false),
    spec!("watch", -2, 1, -1, 1, false),
    spec!("unwatch", 1, 0, 0, 0, false),
    spec!("multi", 1, 0, 0, 0, false),
    spec!("exec", 1, 0, 0, 0, false),
    spec!("discard", 1, 0, 0, 0, false),
    spec!("sort", -2, 1, 1, 1, true),
    spec!("sort_ro", -2, 1, 1, 1, false),
    spec!("hello", -1, 0, 0, 0, false),
    spec!("reset", 1, 0, 0, 0, false),
    spec!("time", 1, 0, 0, 0, false),
    spec!("client", -2, 0, 0, 0, false),
    spec!("incrbyfloat", 3, 1, 1, 1, true),
    spec!("keys", 2, 0, 0, 0, false),
    spec!("dbsize", 1, 0, 0, 0, false),
    spec!("touch", -2, 1, -1, 1, false),
    spec!("scan", -2, 0, 0, 0, false),
    spec!("hscan", -3, 1, 1, 1, false),
    spec!("sscan", -3, 1, 1, 1, false),
    spec!("zscan", -3, 1, 1, 1, false),
    spec!("lcs", -3, 1, 2, 1, false),
    spec!("getbit", 3, 1, 1, 1, false),
    spec!("setbit", 4, 1, 1, 1, true),
    spec!("bitfield", -2, 1, 1, 1, true),
    spec!("bitfield_ro", -2, 1, 1, 1, false),
    spec!("bitop", -4, 2, -1, 1, true),
    spec!("bitpos", -3, 1, 1, 1, false),
    spec!("bitcount", -2, 1, 1, 1, false),
    spec!("copy", -3, 1, 2, 1, true),
    spec!("rename", 3, 1, 2, 1, true),
    spec!("renamenx", 3, 1, 2, 1, true),
    spec!("type", 2, 1, 1, 1, false),
    spec!("getex", -2, 1, 1, 1, true),
    spec!("getdel", 2, 1, 1, 1, true),
    spec!("getset", 3, 1, 1, 1, true),
    spec!("setnx", 3, 1, 1, 1, true),
    spec!("msetnx", -3, 1, -1, 2, true),
    spec!("getrange", 4, 1, 1, 1, false),
    spec!("substr", 4, 1, 1, 1, false),
    spec!("setrange", 4, 1, 1, 1, true),
    spec!("get", 2, 1, 1, 1, false),
    spec!("set", -3, 1, 1, 1, true),
    spec!("mget", -2, 1, -1, 1, false),
    spec!("mset", -3, 1, -1, 2, true),
    spec!("del", -2, 1, -1, 1, true),
    spec!("exists", -2, 1, -1, 1, false),
    spec!("append", 3, 1, 1, 1, true),
    spec!("strlen", 2, 1, 1, 1, false),
    spec!("decr", 2, 1, 1, 1, true),
    spec!("decrby", 3, 1, 1, 1, true),
    spec!("incr", 2, 1, 1, 1, true),
    spec!("incrby", 3, 1, 1, 1, true),
    spec!("setex", 4, 1, 1, 1, true),
    spec!("psetex", 4, 1, 1, 1, true),
    spec!("expire", -3, 1, 1, 1, true),
    spec!("pexpire", -3, 1, 1, 1, true),
    spec!("expireat", -3, 1, 1, 1, true),
    spec!("pexpireat", -3, 1, 1, 1, true),
    spec!("expiretime", 2, 1, 1, 1, false),
    spec!("pexpiretime", 2, 1, 1, 1, false),
    spec!("ttl", 2, 1, 1, 1, false),
    spec!("pttl", 2, 1, 1, 1, false),
    spec!("persist", 2, 1, 1, 1, true),
    spec!("ping", -1, 0, 0, 0, false),
    spec!("echo", 2, 0, 0, 0, false),
    spec!("quit", -1, 0, 0, 0, false),
    spec!("asking", 1, 0, 0, 0, false),
    spec!("cluster", -2, 0, 0, 0, false),
    spec!("command", -1, 0, 0, 0, false),
    spec!("pgflaro.stats", 1, 0, 0, 0, false),
    spec!("pgflaro.migration", 1, 0, 0, 0, false),
    spec!("pgflaro.import", -7, 1, 1, 1, true),
    spec!("pgflaro.finish", 4, 0, 0, 0, true),
];
const SUBCOMMANDS: &[Spec] = &[
    spec!("config|resetstat", 2, 0, 0, 0, false),
    spec!("config|help", 2, 0, 0, 0, false),
    spec!("config|get", -3, 0, 0, 0, false),
    spec!("config|set", -4, 0, 0, 0, false),
    spec!("object|help", 2, 0, 0, 0, false),
    spec!("object|idletime", 3, 2, 2, 1, false),
    spec!("object|freq", 3, 2, 2, 1, false),
    spec!("object|refcount", 3, 2, 2, 1, false),
    spec!("acl|help", 2, 0, 0, 0, false),
    spec!("acl|load", 2, 0, 0, 0, false),
    spec!("acl|save", 2, 0, 0, 0, false),
    spec!("acl|setuser", -3, 0, 0, 0, false),
    spec!("acl|deluser", -3, 0, 0, 0, false),
    spec!("acl|list", 2, 0, 0, 0, false),
    spec!("acl|log", -2, 0, 0, 0, false),
    spec!("acl|getuser", 3, 0, 0, 0, false),
    spec!("acl|dryrun", -4, 0, 0, 0, false),
    spec!("acl|genpass", -2, 0, 0, 0, false),
    spec!("acl|whoami", 2, 0, 0, 0, false),
    spec!("acl|users", 2, 0, 0, 0, false),
    spec!("acl|cat", -2, 0, 0, 0, false),
    spec!("function|help", 2, 0, 0, 0, false),
    spec!("function|stats", 2, 0, 0, 0, false),
    spec!("function|load", -3, 0, 0, 0, true),
    spec!("function|delete", 3, 0, 0, 0, true),
    spec!("function|flush", -2, 0, 0, 0, true),
    spec!("function|restore", -3, 0, 0, 0, true),
    spec!("function|dump", 2, 0, 0, 0, false),
    spec!("function|list", -2, 0, 0, 0, false),
    spec!("function|kill", 2, 0, 0, 0, false),
    spec!("script|load", 3, 0, 0, 0, false),
    spec!("script|exists", -3, 0, 0, 0, false),
    spec!("script|flush", -2, 0, 0, 0, false),
    spec!("script|kill", 2, 0, 0, 0, false),
    spec!("client|reply", 3, 0, 0, 0, false),
    spec!("client|help", 2, 0, 0, 0, false),
    spec!("client|id", 2, 0, 0, 0, false),
    spec!("client|info", 2, 0, 0, 0, false),
    spec!("client|list", -2, 0, 0, 0, false),
    spec!("client|kill", -3, 0, 0, 0, false),
    spec!("client|pause", -3, 0, 0, 0, false),
    spec!("client|unpause", 2, 0, 0, 0, false),
    spec!("client|no-evict", 3, 0, 0, 0, false),
    spec!("client|no-touch", 3, 0, 0, 0, false),
    spec!("client|getname", 2, 0, 0, 0, false),
    spec!("client|setname", 3, 0, 0, 0, false),
    spec!("client|setinfo", 4, 0, 0, 0, false),
    spec!("client|unblock", -3, 0, 0, 0, false),
    spec!("command|docs", -2, 0, 0, 0, false),
    spec!("command|help", 2, 0, 0, 0, false),
    spec!("command|count", 2, 0, 0, 0, false),
    spec!("command|info", -2, 0, 0, 0, false),
    spec!("command|list", -2, 0, 0, 0, false),
    spec!("command|getkeysandflags", -3, 0, 0, 0, false),
    spec!("command|getkeys", -3, 0, 0, 0, false),
    spec!("cluster|shards", 2, 0, 0, 0, false),
    spec!("cluster|slots", 2, 0, 0, 0, false),
    spec!("cluster|nodes", 2, 0, 0, 0, false),
    spec!("cluster|myid", 2, 0, 0, 0, false),
    spec!("cluster|info", 2, 0, 0, 0, false),
    spec!("cluster|keyslot", 3, 0, 0, 0, false),
    spec!("cluster|countkeysinslot", 3, 0, 0, 0, false),
    spec!("cluster|getkeysinslot", 4, 0, 0, 0, false),
    spec!("cluster|setslot", -4, 0, 0, 0, false),
];
fn listed_specs() -> impl Iterator<Item = Spec> {
    specs().chain(SUBCOMMANDS.iter().copied())
}
fn collection_specs() -> impl Iterator<Item = Spec> {
    crate::collections::COMMANDS
        .iter()
        .map(|&(name, arity, _, write, last)| Spec {
            name,
            arity,
            first: if matches!(
                name,
                "sintercard"
                    | "lmpop"
                    | "zmpop"
                    | "zdiff"
                    | "zdiffstore"
                    | "zunion"
                    | "zunionstore"
                    | "zinter"
                    | "zinterstore"
                    | "zintercard"
            ) {
                0
            } else {
                1
            },
            last,
            step: if matches!(
                name,
                "sintercard"
                    | "lmpop"
                    | "zmpop"
                    | "zdiff"
                    | "zdiffstore"
                    | "zunion"
                    | "zunionstore"
                    | "zinter"
                    | "zinterstore"
                    | "zintercard"
            ) {
                0
            } else {
                1
            },
            write,
        })
}
fn specs() -> impl Iterator<Item = Spec> {
    SPECS.iter().copied().chain(collection_specs())
}
fn spec(name: &[u8]) -> Option<Spec> {
    specs().find(|s| name.eq_ignore_ascii_case(s.name.as_bytes()))
}
// OBJECT is the first implemented container whose children have key arguments.
fn key_spec(args: &[&[u8]]) -> Option<Spec> {
    let parent = spec(args.first()?)?;
    if parent.name != "object" {
        return Some(parent);
    }
    let sub = args.get(1)?;
    SUBCOMMANDS.iter().copied().find(|s| {
        s.name
            .strip_prefix("object|")
            .is_some_and(|name| sub.eq_ignore_ascii_case(name.as_bytes()))
    })
}
pub(crate) fn probe_identity(args: &[&[u8]]) -> Option<(&'static str, i64)> {
    let mut selected = spec(args.first()?)?;
    let prefix = format!("{}|", selected.name);
    if args.len() > 1 && SUBCOMMANDS.iter().any(|s| s.name.starts_with(&prefix)) {
        selected = *SUBCOMMANDS.iter().find(|s| {
            s.name
                .strip_prefix(&prefix)
                .is_some_and(|name| args[1].eq_ignore_ascii_case(name.as_bytes()))
        })?;
    }
    Some((selected.name, selected.arity))
}
pub(crate) fn validate_command(args: &[&[u8]]) -> Result<(), Reply> {
    let name = args.first().copied().unwrap_or_default();
    let Some(s) = spec(name) else {
        let name = String::from_utf8_lossy(name).replace(['\r', '\n'], " ");
        return Err(Reply::OwnedError(format!("ERR unknown command '{name}'")));
    };
    if (s.arity > 0 && args.len() != s.arity as usize)
        || (s.arity < 0 && args.len() < (-s.arity) as usize)
    {
        return Err(Reply::OwnedError(format!(
            "ERR wrong number of arguments for '{}' command",
            s.name
        )));
    }
    if matches!(s.name, "function" | "acl" | "object" | "config") {
        let sub = SUBCOMMANDS.iter().find(|spec| {
            spec.name
                .strip_prefix(&format!("{}|", s.name))
                .is_some_and(|name| args[1].eq_ignore_ascii_case(name.as_bytes()))
        });
        let Some(sub) = sub else {
            let name = args[1].split(|byte| *byte == 0).next().unwrap();
            let mut error = b"ERR unknown subcommand '".to_vec();
            error.extend_from_slice(&name[..name.len().min(128)]);
            error.extend_from_slice(
                format!("'. Try {} HELP.", s.name.to_ascii_uppercase()).as_bytes(),
            );
            for byte in &mut error {
                if matches!(byte, b'\r' | b'\n') {
                    *byte = b' ';
                }
            }
            return Err(Reply::BinaryError(error));
        };
        if (sub.arity > 0 && args.len() != sub.arity as usize)
            || (sub.arity < 0 && args.len() < (-sub.arity) as usize)
        {
            return Err(Reply::OwnedError(format!(
                "ERR wrong number of arguments for '{}' command",
                sub.name
            )));
        }
    }
    if (s.name == "client" || s.name == "command") && args.len() > 1 {
        let subcommands: &[(&str, i64)] = if s.name == "client" {
            &[
                ("reply", 3),
                ("help", 2),
                ("id", 2),
                ("info", 2),
                ("list", -2),
                ("kill", -3),
                ("pause", -3),
                ("unpause", 2),
                ("no-evict", 3),
                ("no-touch", 3),
                ("getname", 2),
                ("setname", 3),
                ("setinfo", 4),
                ("unblock", -3),
            ]
        } else {
            &[
                ("docs", -2),
                ("help", 2),
                ("count", 2),
                ("info", -2),
                ("list", -2),
                ("getkeys", -3),
                ("getkeysandflags", -3),
            ]
        };
        let Some((sub, arity)) = subcommands
            .iter()
            .find(|(sub, _)| args[1].eq_ignore_ascii_case(sub.as_bytes()))
        else {
            let sub = String::from_utf8_lossy(args[1]).replace(['\r', '\n'], " ");
            return Err(Reply::OwnedError(format!(
                "ERR unknown subcommand '{sub}'. Try {} HELP.",
                s.name.to_ascii_uppercase()
            )));
        };
        if (*arity > 0 && args.len() != *arity as usize)
            || (*arity < 0 && args.len() < (-*arity) as usize)
        {
            return Err(Reply::OwnedError(format!(
                "ERR wrong number of arguments for '{}|{sub}' command",
                s.name
            )));
        }
    }
    Ok(())
}

/// Resolve command/subcommand metadata and enforce script restrictions before
/// invoking the host. Command-specific option parsing still belongs to handlers.
pub(crate) fn validate_script_command(args: &[&[u8]], read_only: bool) -> Result<bool, Reply> {
    super::command_info::validate_script(args, read_only)
}
pub(crate) fn key_access<'a>(args: &[&'a [u8]]) -> Vec<(&'a [u8], &'static [&'static str])> {
    let Some(spec) = key_spec(args) else {
        return Vec::new();
    };
    keys(args)
        .unwrap_or_default()
        .into_iter()
        .enumerate()
        .map(|(ordinal, key)| (key, super::key_flags::flags(spec.name, args, ordinal)))
        .collect()
}

pub(crate) fn command_keys<'a>(args: &[&'a [u8]]) -> SmallVec<[&'a [u8]; 4]> {
    keys(args).unwrap_or_default()
}
pub(super) fn keys<'a>(args: &[&'a [u8]]) -> Option<SmallVec<[&'a [u8]; 4]>> {
    let s = key_spec(args)?;
    if s.name == "migrate" {
        return super::migration_keys::keys(args);
    }
    if matches!(
        s.name,
        "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
    ) {
        let raw = *args.get(2)?;
        let count = crate::collections::integer(raw).unwrap_or_else(|_| {
            // Redis falls back from strict key specifications to evalGetKeys,
            // whose count uses libc atoi. This only discovers keys; execution
            // still validates numkeys strictly.
            let value = std::ffi::CString::new(raw.split(|b| *b == 0).next().unwrap()).unwrap();
            // SAFETY: value is a live NUL-terminated byte string.
            unsafe { libc::atoi(value.as_ptr()) as i64 }
        });
        let count = usize::try_from(count).ok()?;
        if count > args.len().saturating_sub(3) {
            return None;
        }
        return Some(args[3..3 + count].iter().copied().collect());
    }
    if matches!(s.name, "georadius" | "georadiusbymember") {
        let mut keys = SmallVec::new();
        keys.push(*args.get(1)?);
        let mut destination = None;
        let mut i = 5;
        while i + 1 < args.len() {
            let arg = args[i].split(|b| *b == 0).next().unwrap();
            if arg.eq_ignore_ascii_case(b"STORE") || arg.eq_ignore_ascii_case(b"STOREDIST") {
                destination = Some(args[i + 1]);
                i += 1;
            }
            i += 1;
        }
        if let Some(destination) = destination {
            keys.push(destination);
        }
        return Some(keys);
    }
    if matches!(s.name, "blmpop" | "bzmpop") {
        let count = crate::collections::zset_algebra::key_count(args, 2)?;
        return Some(args[3..3 + count].iter().copied().collect());
    }
    if s.name == "sort" || s.name == "sort_ro" {
        let o = crate::engine::sort::options(args).ok()?;
        let mut keys = SmallVec::new();
        keys.push(args[1]);
        if let Some(destination) = o.store {
            keys.push(destination);
        }
        return Some(keys);
    }
    if matches!(
        s.name,
        "zdiff" | "zdiffstore" | "zunion" | "zunionstore" | "zinter" | "zinterstore" | "zintercard"
    ) {
        let index = if s.name.ends_with("store") { 2 } else { 1 };
        let count = crate::collections::zset_algebra::key_count(args, index)?;
        let mut keys = SmallVec::new();
        if index == 2 {
            keys.push(args[1]);
        }
        keys.extend_from_slice(&args[index + 1..index + 1 + count]);
        return Some(keys);
    }
    if matches!(
        s.name,
        "sintercard"
            | "lmpop"
            | "zmpop"
            | "zdiff"
            | "zdiffstore"
            | "zunion"
            | "zunionstore"
            | "zinter"
            | "zinterstore"
            | "zintercard"
    ) {
        let count = crate::collections::set_card::key_count(args)?;
        return Some(args[2..2 + count].iter().copied().collect());
    }
    if s.first == 0
        || (s.arity > 0 && args.len() != s.arity as usize)
        || (s.arity < 0 && args.len() < (-s.arity) as usize)
        || (matches!(s.name, "mset" | "msetnx") && args.len().is_multiple_of(2))
    {
        return None;
    }
    let last = if s.last < 0 {
        (args.len() as i64 + s.last) as usize
    } else {
        s.last as usize
    };
    Some((s.first..=last).step_by(s.step).map(|i| args[i]).collect())
}
fn description(s: &Spec) -> Reply {
    let (arity, legacy, flags) = super::command_info::header(s.name).unwrap_or_else(|| {
        (
            s.arity,
            [s.first as i64, s.last, s.step as i64],
            Reply::Set(vec![bulk(if s.write { "write" } else { "readonly" })]),
        )
    });
    Reply::Array(vec![
        bulk(s.name),
        Reply::Integer(arity),
        flags,
        Reply::Integer(legacy[0]),
        Reply::Integer(legacy[1]),
        Reply::Integer(legacy[2]),
        // Categories describe commands; they do not imply ACL enforcement.
        Reply::Set(
            super::command_categories::categories(s.name)
                .iter()
                .map(|c| Reply::OwnedSimple(format!("@{c}")))
                .collect(),
        ),
        super::command_info::tips(s.name),
        super::command_info::key_specs(s.name),
        {
            let prefix = format!("{}|", s.name);
            let subcommands: Vec<_> = SUBCOMMANDS
                .iter()
                .filter(|sub| sub.name.starts_with(&prefix))
                .map(description)
                .collect();
            if subcommands.is_empty() {
                Reply::Set(vec![])
            } else {
                Reply::Array(subcommands)
            }
        },
    ])
}
fn documentation(s: &Spec) -> Reply {
    let mut fields = super::command_docs::fields(s.name);
    let prefix = format!("{}|", s.name);
    let children: Vec<_> = SUBCOMMANDS
        .iter()
        .filter(|sub| sub.name.starts_with(&prefix))
        .map(|sub| (bulk(sub.name), documentation(sub)))
        .collect();
    if !children.is_empty() {
        fields.push((bulk("subcommands"), Reply::Map(children)));
    }
    Reply::Map(fields)
}
pub(crate) fn command(args: &[&[u8]]) -> Reply {
    if let Err(error) = validate_command(args) {
        return error;
    }
    match args {
        [_, sub] if sub.eq_ignore_ascii_case(b"HELP") => Reply::Array(
            super::command_help::HELP
                .iter()
                .map(|text| Reply::Simple(text))
                .collect(),
        ),
        [_, sub, names @ ..] if sub.eq_ignore_ascii_case(b"DOCS") => {
            if names.is_empty() {
                Reply::Map(specs().map(|s| (bulk(s.name), documentation(&s))).collect())
            } else {
                Reply::Map(
                    names
                        .iter()
                        .filter_map(|name| {
                            listed_specs().find(|s| name.eq_ignore_ascii_case(s.name.as_bytes()))
                        })
                        .map(|s| (bulk(s.name), documentation(&s)))
                        .collect(),
                )
            }
        }
        [_] => Reply::Array(specs().map(|s| description(&s)).collect()),
        [_, sub] if sub.eq_ignore_ascii_case(b"INFO") => {
            Reply::Array(specs().map(|s| description(&s)).collect())
        }
        [_, sub, options @ ..] if sub.eq_ignore_ascii_case(b"LIST") => list(options),
        [_, sub] if sub.eq_ignore_ascii_case(b"COUNT") => Reply::Integer(specs().count() as i64),
        [_, sub, names @ ..] if sub.eq_ignore_ascii_case(b"INFO") => Reply::Array(
            names
                .iter()
                .map(|name| {
                    listed_specs()
                        .find(|s| name.eq_ignore_ascii_case(s.name.as_bytes()))
                        .map_or(Reply::Bulk(None), |s| description(&s))
                })
                .collect(),
        ),
        [_, sub, cmd @ ..]
            if sub.eq_ignore_ascii_case(b"GETKEYS")
                || sub.eq_ignore_ascii_case(b"GETKEYSANDFLAGS") =>
        {
            if cmd.is_empty() {
                return Reply::OwnedError(format!(
                    "ERR wrong number of arguments for 'command|{}' command",
                    String::from_utf8_lossy(sub).to_ascii_lowercase()
                ));
            }
            let Some(s) = key_spec(cmd) else {
                return Reply::Error("ERR Invalid command specified");
            };
            if matches!(s.name, "client" | "command" | "cluster" | "function") && cmd.len() > 1 {
                let full = format!(
                    "{}|{}",
                    s.name,
                    String::from_utf8_lossy(cmd[1]).to_ascii_lowercase()
                );
                if !SUBCOMMANDS.iter().any(|sub| sub.name == full) {
                    return Reply::Error("ERR Invalid command specified");
                }
            }
            if s.first == 0
                && !matches!(
                    s.name,
                    "sort"
                        | "eval"
                        | "evalsha"
                        | "eval_ro"
                        | "evalsha_ro"
                        | "fcall"
                        | "fcall_ro"
                        | "sort_ro"
                        | "sintercard"
                        | "lmpop"
                        | "zmpop"
                        | "blmpop"
                        | "bzmpop"
                        | "zdiff"
                        | "zdiffstore"
                        | "zunion"
                        | "zunionstore"
                        | "zinter"
                        | "zinterstore"
                        | "zintercard"
                )
            {
                return Reply::Error("ERR The command has no key arguments");
            }
            if (s.arity > 0 && cmd.len() != s.arity as usize)
                || (s.arity < 0 && cmd.len() < (-s.arity) as usize)
            {
                return Reply::Error("ERR Invalid number of arguments specified for command");
            }
            // Redis executes destination-only PFMERGE, but its key-spec discovery
            // rejects that form because the second spec requires a source key.
            if s.name == "pfmerge" && cmd.len() == 2 {
                return Reply::Error("ERR Invalid arguments specified for command");
            }
            keys(cmd).map_or(
                if matches!(
                    s.name,
                    "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro"
                ) {
                    // These commands declare no mandatory keys: malformed or
                    // zero numkeys produces empty discovery, not a command error.
                    Reply::Array(Vec::new())
                } else {
                    Reply::Error("ERR Invalid arguments specified for command")
                },
                |keys| {
                    Reply::Array(
                        keys.into_iter()
                            .enumerate()
                            .map(|(ordinal, key)| {
                                if sub.eq_ignore_ascii_case(b"GETKEYSANDFLAGS") {
                                    Reply::Array(vec![
                                        bulk(key),
                                        Reply::Array(
                                            super::key_flags::flags(s.name, cmd, ordinal)
                                                .iter()
                                                .map(|flag| Reply::Simple(flag))
                                                .collect(),
                                        ),
                                    ])
                                } else {
                                    bulk(key)
                                }
                            })
                            .collect(),
                    )
                },
            )
        }
        _ => Reply::Error("ERR unsupported COMMAND subcommand"),
    }
}
fn list(options: &[&[u8]]) -> Reply {
    if options.is_empty() {
        return Reply::Array(listed_specs().map(|s| bulk(s.name)).collect());
    }
    let [filterby, kind, arg] = options else {
        return Reply::Error("ERR syntax error");
    };
    if !filterby.eq_ignore_ascii_case(b"FILTERBY") {
        return Reply::Error("ERR syntax error");
    }
    if kind.eq_ignore_ascii_case(b"MODULE") {
        return Reply::Array(vec![]);
    }
    if kind.eq_ignore_ascii_case(b"ACLCAT") {
        return Reply::Array(
            listed_specs()
                .filter(|s| {
                    super::command_categories::categories(s.name)
                        .iter()
                        .any(|c| arg.eq_ignore_ascii_case(c.as_bytes()))
                })
                .map(|s| bulk(s.name))
                .collect(),
        );
    }
    if kind.eq_ignore_ascii_case(b"PATTERN") {
        let pattern = crate::engine::scan::glob::Pattern::nocase(arg);
        return Reply::Array(
            listed_specs()
                .filter(|s| pattern.matches(s.name.as_bytes()))
                .map(|s| bulk(s.name))
                .collect(),
        );
    }
    Reply::Error("ERR syntax error")
}
impl Cluster {
    pub(crate) fn execute(
        &mut self,
        args: &[&[u8]],
        engine: &mut Engine,
        sink: &mut Sink,
    ) -> io::Result<Option<Reply>> {
        if args[0].eq_ignore_ascii_case(b"PGFLARO.MIGRATION") && args.len() == 1 {
            return Ok(Some(self.topology.pending.as_ref().map_or(
                Reply::Bulk(None),
                |p| {
                    Reply::Array(vec![
                        Reply::Integer(p.slot as i64),
                        bulk(&p.key),
                        bulk(&self.topology.config.nodes[p.target as usize].id),
                    ])
                },
            )));
        }
        if args[0].eq_ignore_ascii_case(b"MIGRATE") {
            if let Some(reply) = self.migration_route(args) {
                return Ok(Some(reply));
            }
            return self.migrate(args, engine, sink).map(Some);
        }
        if args[0].eq_ignore_ascii_case(b"PGFLARO.FINISH") {
            return self.finish(args, engine, sink).map(Some);
        }
        if args[0].eq_ignore_ascii_case(b"PGFLARO.IMPORT") {
            return self.import(args, engine, sink).map(Some);
        }
        if !args[0].eq_ignore_ascii_case(b"CLUSTER") {
            return Ok(None);
        }
        if let Some(reply) = self.execute_read(args, engine, now_ms()) {
            return Ok(Some(reply));
        }
        let reply = match args {
            [_, sub, slot, mode, tail @ ..] if sub.eq_ignore_ascii_case(b"SETSLOT") => {
                self.setslot(slot, mode, tail, engine, sink)?
            }
            _ => Reply::Error("ERR unsupported CLUSTER subcommand or wrong arity"),
        };
        Ok(Some(reply))
    }
    fn setslot(
        &mut self,
        slot: &[u8],
        mode: &[u8],
        tail: &[&[u8]],
        engine: &Engine,
        sink: &mut Sink,
    ) -> io::Result<Reply> {
        let Some(slot) = number(slot).filter(|s| (*s as usize) < SLOTS) else {
            return Ok(Reply::Error("ERR Invalid slot"));
        };
        if self
            .topology
            .pending
            .as_ref()
            .is_some_and(|p| p.slot == slot)
        {
            return Ok(Reply::Error(
                "TRYAGAIN Resume pending key transfer before changing slot state",
            ));
        }
        let mut next = self.topology.clone();
        let owner = next.owners[slot as usize];
        if mode.eq_ignore_ascii_case(b"STABLE") && tail.is_empty() {
            let migrating = next.migrating.remove(&slot).is_some();
            let importing = next.importing.remove(&slot).is_some();
            if migrating || importing {
                next.epoch = next
                    .epoch
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("cluster epoch exhausted"))?;
                sink.barrier(engine)?;
                self.persist(next)?;
            }
            return Ok(Reply::Simple("OK"));
        }
        let [id] = tail else {
            return Ok(Reply::Error("ERR wrong number of arguments"));
        };
        let Some(peer) = next.node_index(id) else {
            return Ok(Reply::Error("ERR Unknown node"));
        };
        if mode.eq_ignore_ascii_case(b"MIGRATING") {
            if owner != next.local
                || peer == next.local
                || next.migrating.get(&slot).is_some_and(|p| *p != peer)
            {
                return Ok(Reply::Error(
                    "ERR slot is not locally owned or has another migration target",
                ));
            }
            next.migrating.insert(slot, peer);
        } else if mode.eq_ignore_ascii_case(b"IMPORTING") {
            if owner != peer || peer == next.local {
                return Ok(Reply::Error("ERR import source must own the slot"));
            }
            next.importing.insert(slot, peer);
        } else if mode.eq_ignore_ascii_case(b"NODE") {
            if owner == peer
                && !next.migrating.contains_key(&slot)
                && !next.importing.contains_key(&slot)
            {
                return Ok(Reply::Simple("OK"));
            }
            if owner == next.local
                && peer != next.local
                && (next.migrating.get(&slot) != Some(&peer)
                    || engine.slot_count(slot, now_ms()) != 0)
            {
                return Ok(Reply::Error(
                    "ERR migrate all slot keys before assigning the new owner",
                ));
            }
            if peer == next.local
                && owner != next.local
                && next.importing.get(&slot) != Some(&owner)
            {
                return Ok(Reply::Error(
                    "ERR slot must be importing from its current owner",
                ));
            }
            if next.importing.contains_key(&slot) && peer != next.local
                || next.migrating.contains_key(&slot) && peer == next.local
            {
                return Ok(Reply::Error("ERR cannot cancel an active migration"));
            }
            next.owners[slot as usize] = peer;
            next.migrating.remove(&slot);
            next.importing.remove(&slot);
        } else {
            return Ok(Reply::Error("ERR unsupported SETSLOT state"));
        }
        next.epoch = next
            .epoch
            .checked_add(1)
            .ok_or_else(|| io::Error::other("cluster epoch exhausted"))?;
        // Persist earlier key writes before publishing metadata which depends on them.
        sink.barrier(engine)?;
        self.persist(next)?;
        Ok(Reply::Simple("OK"))
    }
}

#[cfg(test)]
mod string_metadata_tests {
    use super::*;
    #[test]
    fn object_subcommands_discover_keys_and_read_only_flags() {
        for sub in [b"IDLETIME".as_slice(), b"FREQ", b"REFCOUNT"] {
            let args: &[&[u8]] = &[b"OBJECT", sub, b"{slot}key"];
            assert!(validate_command(args).is_ok());
            assert_eq!(command_keys(args).as_slice(), &[b"{slot}key".as_slice()]);
            assert_eq!(
                key_access(args),
                vec![(b"{slot}key".as_slice(), &["RO"][..])]
            );
            assert_eq!(
                command(&[b"COMMAND", b"GETKEYS", b"OBJECT", sub, b"{slot}key"]),
                Reply::Array(vec![bulk(b"{slot}key")])
            );
            assert_eq!(
                command(&[b"COMMAND", b"GETKEYSANDFLAGS", b"OBJECT", sub, b"{slot}key"]),
                Reply::Array(vec![Reply::Array(vec![
                    bulk(b"{slot}key"),
                    Reply::Array(vec![Reply::Simple("RO")])
                ])])
            );
            assert_eq!(validate_script_command(args, true), Ok(false));
            assert!(validate_command(&[b"OBJECT", sub]).is_err());
        }
        assert!(command_keys(&[b"OBJECT", b"HELP"]).is_empty());
        assert_eq!(
            command(&[b"COMMAND", b"GETKEYS", b"OBJECT", b"HELP"]),
            Reply::Error("ERR The command has no key arguments")
        );
        assert_eq!(
            command(&[b"COMMAND", b"GETKEYS", b"OBJECT", b"FREQ"]),
            Reply::Error("ERR Invalid number of arguments specified for command")
        );
        assert!(validate_command(&[b"OBJECT", b"unknown"]).is_err());
    }

    #[test]
    fn function_key_discovery_and_management_validation() {
        for name in [b"FCALL".as_slice(), b"FCALL_RO"] {
            assert_eq!(
                command(&[b"COMMAND", b"GETKEYS", name, b"f", b"2", b"a", b"b", b"arg"]),
                Reply::Array(vec![bulk(b"a"), bulk(b"b")])
            );
            assert_eq!(
                command_keys(&[name, b"f", b"2", b"a", b"b", b"arg"]).as_slice(),
                &[b"a".as_slice(), b"b"]
            );
            assert_eq!(
                command(&[b"COMMAND", b"GETKEYS", name, b"f", b"0"]),
                Reply::Array(vec![])
            );
        }
        assert!(validate_command(&[b"FUNCTION", b"KILL"]).is_ok());
        assert!(validate_command(&[b"FUNCTION", b"KILL", b"extra"]).is_err());
        assert!(validate_command(&[b"FUNCTION", b"LOAD"]).is_err());
    }
    #[test]
    fn advertised_reference_arities_match_command_validation() {
        for spec in listed_specs() {
            if let Some((arity, _, _)) = super::super::command_info::header(spec.name) {
                assert_eq!(spec.arity, arity, "{}", spec.name);
            }
        }
    }

    #[test]
    fn string_keys_and_access_modes_match_execution() {
        for (name, arity, write) in [
            ("append", 3, true),
            ("strlen", 2, false),
            ("decr", 2, true),
            ("decrby", 3, true),
            ("getdel", 2, true),
            ("getset", 3, true),
            ("setnx", 3, true),
            ("getrange", 4, false),
            ("substr", 4, false),
            ("setrange", 4, true),
        ] {
            let spec = spec(name.as_bytes()).unwrap();
            assert_eq!(spec.arity, arity);
            assert_eq!(spec.write, write);
            let mut args = vec![name.as_bytes(), b"{tag}key"];
            args.resize(arity as usize, b"0");
            assert_eq!(keys(&args).unwrap().as_slice(), &[b"{tag}key".as_slice()]);
            args.pop();
            assert!(keys(&args).is_none());
        }
        assert_eq!(
            keys(&[b"MSETNX", b"{t}a", b"a", b"{t}b", b"b"])
                .unwrap()
                .as_slice(),
            &[b"{t}a".as_slice(), b"{t}b"]
        );
        assert!(keys(&[b"MSETNX", b"a", b"v", b"b"]).is_none());
    }
}
