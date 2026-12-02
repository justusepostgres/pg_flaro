//! Preparation shared by the four EVAL forms. Does not execute user code.
use super::{error, Cache, Script};
use crate::{
    engine::{eq, integer, Bytes},
    protocol::Reply,
};
const NO_WRITES: u8 = 1;
const ALLOW_OOM: u8 = 2;
const ALLOW_STALE: u8 = 4;
const NO_CLUSTER: u8 = 8;
const CROSS_SLOT: u8 = 16;
const LEGACY: u8 = 128;
const NOSCRIPT: &str = "NOSCRIPT No matching script. Please use EVAL.";

pub(super) struct Prepared<'a> {
    pub(super) generation: std::sync::Arc<()>,
    pub(super) identity: std::sync::Arc<()>,
    pub sha: Bytes,
    script: Script,
    pub keys: &'a [&'a [u8]],
    pub args: &'a [&'a [u8]],
    pub read_only: bool,
}
impl Prepared<'_> {
    pub fn source(&self) -> &[u8] {
        &self.script.body[self.script.body_offset..]
    }
    pub fn allow_oom(&self) -> bool {
        self.script.flags & (ALLOW_OOM | NO_WRITES) != 0
    }
    pub fn allow_stale(&self) -> bool {
        self.script.flags & ALLOW_STALE != 0
    }
    pub fn allow_cross_slot_keys(&self) -> bool {
        self.script.flags & (CROSS_SLOT | LEGACY) != 0
    }
    pub fn legacy(&self) -> bool {
        self.script.flags & LEGACY != 0
    }
}
pub(super) fn prepare<'a>(
    cache: &mut Cache,
    args: &'a [&'a [u8]],
    cluster: bool,
) -> Result<Prepared<'a>, Reply> {
    let name = args.first().copied().unwrap_or_default();
    let (sha_form, read_only, name) = if eq(name, b"EVAL") {
        (false, false, "eval")
    } else if eq(name, b"EVAL_RO") {
        (false, true, "eval_ro")
    } else if eq(name, b"EVALSHA") {
        (true, false, "evalsha")
    } else if eq(name, b"EVALSHA_RO") {
        (true, true, "evalsha_ro")
    } else {
        return Err(error("unsupported script invocation"));
    };
    if args.len() < 3 {
        return Err(error(format!(
            "wrong number of arguments for '{name}' command"
        )));
    }
    // EVALSHA checks the full digest length before parsing numkeys. In contrast,
    // SCRIPT EXISTS deliberately has C-string prefix semantics.
    if sha_form && args[1].len() != 40 {
        return Err(Reply::Error(NOSCRIPT));
    }
    let count =
        integer(args[2]).ok_or(Reply::Error("ERR value is not an integer or out of range"))?;
    if count > (args.len() - 3) as i64 {
        return Err(error("Number of keys can't be greater than number of args"));
    }
    if count < 0 {
        return Err(error("Number of keys can't be negative"));
    }
    let (sha, script) = if sha_form {
        let sha: Bytes = args[1].to_ascii_lowercase().into();
        let script = cache
            .scripts
            .get(&sha)
            .cloned()
            .ok_or(Reply::Error(NOSCRIPT))?;
        (sha, script)
    } else {
        cache.load(args[1])?
    };
    // Compilation/cache insertion precedes execution policy rejection in Redis.
    if cluster && script.flags & NO_CLUSTER != 0 {
        return Err(error(
            "Can not run script on cluster, 'no-cluster' flag is set.",
        ));
    }
    if read_only && script.flags & (LEGACY | NO_WRITES) == 0 {
        return Err(error(
            "Can not execute a script with write flag using *_ro command.",
        ));
    }
    Ok(Prepared {
        generation: cache.generation.clone(),
        identity: script.identity.clone(),
        sha,
        read_only: read_only || script.flags & NO_WRITES != 0,
        script,
        keys: &args[3..3 + count as usize],
        args: &args[3 + count as usize..],
    })
}

#[cfg(test)]
mod tests {
    use super::super::fixture_wire::canonical_hex;
    use super::*;
    use crate::engine::{
        scripting::{limits, runtime::Runtime},
        Engine,
    };
    use std::sync::atomic::AtomicBool;
    fn wire(reply: &Reply, resp3: bool) -> String {
        let mut bytes = Vec::new();
        if resp3 {
            crate::protocol::resp3::encode(&[b"EVAL"], reply, &mut bytes);
        } else {
            reply.encode(&mut bytes);
        }
        canonical_hex(
            &bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
        )
    }
    #[test]
    fn eval_request_results_and_cache_effects_match_native_redis() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("request-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 370);
        let mut runtime = Runtime::new().unwrap();
        for case in cases {
            let mut engine = Engine::new(1024 * 1024);
            for setup in case["setup"].as_array().unwrap() {
                let args: Vec<&[u8]> = setup
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| arg.as_str().unwrap().as_bytes())
                    .collect();
                assert!(matches!(
                    engine.execute(&args, 1000, |_| true),
                    Reply::Bulk(Some(_))
                ));
            }
            let args: Vec<&[u8]> = case["command"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| arg.as_str().unwrap().as_bytes())
                .collect();
            let response = super::super::execution::execute(
                &mut engine,
                &mut runtime,
                &args,
                None,
                1000,
                limits::Limits {
                    instructions: Some(10000),
                    deadline: None,
                    cancel: &AtomicBool::new(false),
                    policy: None,
                    control: None,
                    service: None,
                },
                |_| true,
            )
            .unwrap();
            let resp3 = case["client_resp"] == 3;
            assert_eq!(
                wire(&response, resp3),
                canonical_hex(case["wire"].as_str().unwrap()),
                "{case}"
            );
            let exists = engine.execute(
                &[
                    b"SCRIPT",
                    b"EXISTS",
                    case["sha"].as_str().unwrap().as_bytes(),
                ],
                1000,
                |_| true,
            );
            assert_eq!(
                wire(&exists, resp3),
                canonical_hex(case["exists"].as_str().unwrap()),
                "cache: {case}"
            );
        }
    }
    #[test]
    fn preparation_preserves_arguments_flags_and_cluster_policy_without_execution() {
        let mut cache = Cache::default();
        let args: &[&[u8]] = &[
            b"EVAL",
            b"#!lua flags=no-writes,allow-stale,allow-cross-slot-keys\nwhile true do end",
            b"1",
            b"key\0\xff",
            b"arg\0\xfe",
        ];
        let request = prepare(&mut cache, args, false).unwrap();
        assert_eq!(request.source(), b"\nwhile true do end");
        assert_eq!(request.keys, &[b"key\0\xff".as_slice()]);
        assert_eq!(request.args, &[b"arg\0\xfe".as_slice()]);
        assert!(
            request.read_only
                && request.allow_oom()
                && request.allow_stale()
                && request.allow_cross_slot_keys()
        );
        assert!(!request.legacy());
        let sha = request.sha.clone();
        let sha_args: &[&[u8]] = &[b"EVALSHA", &sha, b"0"];
        let request = prepare(&mut cache, sha_args, false).unwrap();
        assert!(request.read_only);
        let body = b"#!lua flags=no-cluster\nreturn 1";
        assert!(
            matches!(prepare(&mut cache,&[b"EVAL",body,b"0"],true),Err(Reply::OwnedError(message)) if message=="ERR Can not run script on cluster, 'no-cluster' flag is set.")
        );
        assert!(cache.scripts.contains_key(&super::super::digest(body)));
        let args: &[&[u8]] = &[b"EVAL_RO", b"while true do end", b"0"];
        let legacy = prepare(&mut cache, args, false).unwrap();
        assert!(legacy.legacy() && legacy.read_only && legacy.allow_cross_slot_keys());
        assert!(!legacy.allow_oom() && !legacy.allow_stale());
    }
}
