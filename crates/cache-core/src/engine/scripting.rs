//! Lua 5.1 script validation and ephemeral script-cache management.
mod acl_check;
#[allow(dead_code)] // Wired when library persistence and FCALL are implemented.
mod functions;
// The execution dispatcher will consume this bridge in the next scripting layer.
#[allow(dead_code)]
mod compiled;
mod control;
#[allow(dead_code)]
mod errors;
#[allow(dead_code)]
mod execution;
#[cfg(test)]
mod fixture_wire;
mod function_stats;
#[allow(dead_code)]
mod helpers;
#[allow(dead_code)]
mod limits;
mod logging;
#[allow(dead_code)]
mod reply;
#[allow(dead_code)]
mod request;
#[allow(dead_code)]
mod routing;
#[allow(dead_code)]
mod runtime;
#[allow(dead_code)]
mod sandbox;
#[allow(dead_code)] // The scheduler is not yet connected to the live socket loop.
mod service;
pub(crate) mod session;
use super::{eq, Bytes, Engine};
use crate::protocol::Reply;
pub(crate) use control::Control;
use mlua::{chunk::ChunkMode, Lua, LuaOptions, StdLib};
pub(crate) use session::{is_invocation, is_kill, Session};
use sha1::{Digest, Sha1};
use std::sync::{
    mpsc::{self, Sender},
    Arc, OnceLock,
};

#[derive(Clone, Debug)]
struct Script {
    identity: Arc<()>,
    body: Bytes,
    // Retained for the execution layer; SHA-1 always covers the original body.
    flags: u8,
    body_offset: usize,
}
#[derive(Clone, Default)]
pub(super) struct Cache {
    generation: Arc<()>,
    scripts: im::HashMap<Bytes, Script>,
    bytes: usize,
}
const CACHE_LIMIT: usize = 8 * 1024 * 1024;

impl Engine {
    #[allow(dead_code)] // CLIENT PAUSE needs flags before execution/compilation.
    pub(crate) fn script_may_write(&self, args: &[&[u8]]) -> Option<bool> {
        let command = *args.first()?;
        if !session::is_eval(command) {
            return None;
        }
        let body = *args.get(1)?;
        let sha_form = eq(command, b"EVALSHA") || eq(command, b"EVALSHA_RO");
        let flags = if sha_form {
            if body.len() != 40 {
                return None;
            }
            self.scripts
                .scripts
                .get(body.to_ascii_lowercase().as_slice())?
                .flags
        } else {
            self.scripts
                .scripts
                .get(&digest(body))
                .map(|script| script.flags)
                .or_else(|| shebang(body).ok().map(|(flags, _)| flags))?
        };
        (flags & 128 == 0).then_some(flags & 1 == 0)
    }
}

impl Cache {
    fn load(&mut self, body: &[u8]) -> Result<(Bytes, Script), Reply> {
        let sha = digest(body);
        if let Some(script) = self.scripts.get(&sha) {
            return Ok((sha, script.clone()));
        }
        let (flags, body_offset) = validate(body)?;
        let bytes = body.len().saturating_add(192);
        if self.bytes.saturating_add(bytes) > CACHE_LIMIT {
            return Err(Reply::Error(
                "OOM script cache exceeds configured memory limit",
            ));
        }
        let script = Script {
            identity: Arc::new(()),
            body: body.into(),
            flags,
            body_offset,
        };
        self.scripts.insert(sha.clone(), script.clone());
        self.bytes += bytes;
        Ok((sha, script))
    }
}

fn error(message: impl AsRef<str>) -> Reply {
    Reply::OwnedError(format!(
        "ERR {}",
        message.as_ref().replace(['\r', '\n'], " ")
    ))
}
fn digest(body: &[u8]) -> Bytes {
    format!("{:x}", Sha1::digest(body)).into_bytes().into()
}
fn validate(body: &[u8]) -> Result<(u8, usize), Reply> {
    let (flags, offset) = shebang(body)?;
    let lua =
        Lua::new_with(StdLib::NONE, LuaOptions::default()).map_err(|e| error(e.to_string()))?;
    lua.set_memory_limit(16 * 1024 * 1024)
        .map_err(|e| error(e.to_string()))?;
    lua.load(&body[offset..])
        .set_name("@user_script")
        .set_mode(ChunkMode::Text)
        .into_function()
        .map_err(|e| {
            let message = match e {
                mlua::Error::SyntaxError { message, .. } => message,
                other => other.to_string(),
            };
            error(format!("Error compiling script (new function): {message}"))
        })?;
    Ok((flags, offset))
}
fn shebang(body: &[u8]) -> Result<(u8, usize), Reply> {
    if !body.starts_with(b"#!") {
        return Ok((128, 0));
    }
    let offset = body
        .iter()
        .take_while(|byte| **byte != 0)
        .position(|byte| *byte == b'\n')
        .ok_or_else(|| error("Invalid script shebang"))?;
    let parts = crate::protocol::inline::split_line(&body[..offset])
        .map_err(|_| error("Invalid engine in script shebang"))?;
    let first = parts
        .first()
        .ok_or_else(|| error("Invalid engine in script shebang"))?;
    let first = first.split(|byte| *byte == 0).next().unwrap();
    if first != b"#!lua" {
        return Err(error(format!(
            "Unexpected engine in script shebang: {}",
            String::from_utf8_lossy(first)
        )));
    }
    let mut flags = 0;
    for part in &parts[1..] {
        let Some(list) = part.strip_prefix(b"flags=") else {
            return Err(error(format!(
                "Unknown lua shebang option: {}",
                String::from_utf8_lossy(part)
            )));
        };
        if list.is_empty() {
            continue;
        }
        for flag in list.split(|byte| *byte == b',') {
            let flag = flag.split(|byte| *byte == 0).next().unwrap();
            flags |= match flag {
                b"no-writes" => 1,
                b"allow-oom" => 2,
                b"allow-stale" => 4,
                b"no-cluster" => 8,
                b"allow-cross-slot-keys" => 16,
                _ => {
                    return Err(error(format!(
                        "Unexpected flag in script shebang: {}",
                        String::from_utf8_lossy(flag)
                    )))
                }
            };
        }
    }
    Ok((flags, offset))
}
fn worker() -> Result<&'static Sender<Cache>, Reply> {
    static WORKER: OnceLock<Result<Sender<Cache>, &'static str>> = OnceLock::new();
    WORKER
        .get_or_init(|| {
            let (sender, receiver) = mpsc::channel::<Cache>();
            std::thread::Builder::new()
                .name("pg-flaro-script-free".into())
                .spawn(move || {
                    for cache in receiver {
                        drop(cache);
                    }
                })
                .map_err(|_| "unable to start script-cache reclamation worker")?;
            Ok(sender)
        })
        .as_ref()
        .map_err(error)
}
pub(super) fn reclaim(caches: Vec<Cache>) {
    if caches.is_empty() {
        return;
    }
    if let Ok(sender) = worker() {
        for cache in caches {
            let _ = sender.send(cache);
        }
    }
}
pub(super) fn execute(engine: &mut Engine, args: &[&[u8]]) -> Option<Reply> {
    if !eq(args[0], b"SCRIPT") {
        return None;
    }
    Some(run(engine, args).unwrap_or_else(|error| error))
}
fn run(engine: &mut Engine, args: &[&[u8]]) -> Result<Reply, Reply> {
    if args.len() < 2 {
        return Err(error("wrong number of arguments for 'script' command"));
    }
    let sub = args[1];
    if eq(sub, b"KILL") {
        if args.len() != 2 {
            return Err(error("wrong number of arguments for 'script|kill' command"));
        }
        // Active network executions use their session/controller directly.
        return Ok(Reply::Error("NOTBUSY No scripts in execution right now."));
    }
    if eq(sub, b"LOAD") {
        if args.len() != 3 {
            return Err(error("wrong number of arguments for 'script|load' command"));
        }
        let (sha, _) = engine.scripts.load(args[2])?;
        return Ok(Reply::Bulk(Some(sha.to_vec())));
    }
    if eq(sub, b"EXISTS") {
        if args.len() < 3 {
            return Err(error(
                "wrong number of arguments for 'script|exists' command",
            ));
        }
        if args.len().saturating_mul(32) > 2 * crate::protocol::MAX_FRAME {
            return Err(error("response exceeds configured limit"));
        }
        return Ok(Reply::Array(
            args[2..]
                .iter()
                .map(|sha| {
                    let sha = sha.split(|byte| *byte == 0).next().unwrap();
                    Reply::Integer(i64::from(
                        sha.len() == 40
                            && engine
                                .scripts
                                .scripts
                                .contains_key(sha.to_ascii_lowercase().as_slice()),
                    ))
                })
                .collect(),
        ));
    }
    if eq(sub, b"FLUSH") {
        let mode = args
            .get(2)
            .map(|arg| arg.split(|byte| *byte == 0).next().unwrap());
        let asynchronous = args.len() == 3 && mode.is_some_and(|mode| eq(mode, b"ASYNC"));
        if !(args.len() == 2
            || asynchronous
            || (args.len() == 3 && mode.is_some_and(|mode| eq(mode, b"SYNC"))))
        {
            return Err(error("SCRIPT FLUSH only support SYNC|ASYNC option"));
        }
        if asynchronous {
            worker()?;
        }
        let old = std::mem::take(&mut engine.scripts);
        if asynchronous {
            if let Some(undo) = &mut engine.undo {
                undo.script_garbage.push(old);
            } else {
                reclaim(vec![old]);
            }
        }
        return Ok(Reply::Simple("OK"));
    }
    Err(error(format!(
        "unknown subcommand '{}'. Try SCRIPT HELP.",
        String::from_utf8_lossy(sub)
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_lua51_without_running_scripts_and_deduplicates_cache() {
        let mut engine = Engine::new(1 << 20);
        let body = b"while true do end";
        let sha = digest(body);
        assert_eq!(
            engine.execute(&[b"SCRIPT", b"LOAD", body], 0, |_| panic!("no persistence")),
            Reply::Bulk(Some(sha.to_vec()))
        );
        let used = engine.scripts.bytes;
        engine.execute(&[b"SCRIPT", b"LOAD", body], 0, |_| true);
        assert_eq!(engine.scripts.bytes, used);
        assert_eq!(
            engine.scripts.scripts.get(&sha).unwrap().body.as_ref(),
            body
        );
        assert!(matches!(
            engine.execute(&[b"SCRIPT", b"LOAD", b"return +"], 0, |_| true),
            Reply::OwnedError(_)
        ));
        assert_eq!(engine.scripts.scripts.len(), 1);
        let mut uppercase = sha.to_ascii_uppercase();
        uppercase.extend_from_slice(b"\0ignored");
        assert_eq!(
            engine.execute(&[b"SCRIPT", b"EXISTS", &uppercase], 0, |_| true),
            Reply::Array(vec![Reply::Integer(1)])
        );
    }
    #[test]
    fn cache_limit_rejects_new_scripts_without_invalidating_existing_scripts() {
        let mut engine = Engine::new(1 << 20);
        engine.execute(&[b"SCRIPT", b"LOAD", b"return 1"], 0, |_| true);
        engine.scripts.bytes = CACHE_LIMIT;
        assert_eq!(
            engine.execute(&[b"SCRIPT", b"LOAD", b"return 1"], 0, |_| true),
            Reply::Bulk(Some(digest(b"return 1").to_vec()))
        );
        assert_eq!(
            engine.execute(&[b"SCRIPT", b"LOAD", b"return 2"], 0, |_| true),
            Reply::Error("OOM script cache exceeds configured memory limit")
        );
        assert_eq!(engine.scripts.scripts.len(), 1);
        engine.execute(&[b"SCRIPT", b"FLUSH"], 0, |_| true);
        assert_eq!(engine.scripts.bytes, 0);
    }
    #[test]
    fn cache_changes_rollback_with_rejected_exec_and_flush_clears_immediately() {
        let mut engine = Engine::new(1 << 20);
        engine.execute(&[b"SCRIPT", b"LOAD", b"return 1"], 0, |_| true);
        let sha = digest(b"return 1");
        assert!(engine
            .transact(
                |engine, submit| vec![
                    engine.execute(&[b"SCRIPT", b"FLUSH", b"ASYNC"], 0, &mut *submit),
                    engine.execute(&[b"SET", b"k", b"v"], 0, submit),
                ],
                |_| false
            )
            .is_err());
        assert!(engine.scripts.scripts.contains_key(&sha));
        engine.execute(&[b"SCRIPT", b"FLUSH", b"ASYNC"], 0, |_| true);
        assert!(engine.scripts.scripts.is_empty());
        assert_eq!(engine.scripts.bytes, 0);
    }
}
