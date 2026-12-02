//! Cluster routing for a script invocation. Declared keys receive normal client
//! redirects; individual Lua commands receive Redis's script-specific errors.
use super::request::Prepared;
use crate::{
    cluster::{self, Cluster},
    engine::{integer, Engine},
    protocol::Reply,
};

pub(super) struct Routing<'a> {
    cluster: Option<(&'a Cluster, bool)>,
    slot: Option<u16>,
    allow_cross_slot: bool,
}
fn declared_keys<'a>(args: &'a [&'a [u8]]) -> Option<&'a [&'a [u8]]> {
    if args.len() < 3
        || ![
            b"EVAL".as_slice(),
            b"EVAL_RO",
            b"EVALSHA",
            b"EVALSHA_RO",
            b"FCALL",
            b"FCALL_RO",
        ]
        .iter()
        .any(|name| args[0].eq_ignore_ascii_case(name))
    {
        return None;
    }
    let count = usize::try_from(integer(args[2])?).ok()?;
    if count > args.len() - 3 {
        return None;
    }
    Some(&args[3..3 + count])
}
impl<'a> Routing<'a> {
    pub fn new(
        cluster: Option<(&'a Cluster, bool)>,
        args: &[&[u8]],
        engine: &Engine,
        now: i64,
    ) -> Result<Self, Reply> {
        let keys = declared_keys(args).unwrap_or_default();
        if let Some((cluster, asking)) = cluster {
            if let Some(error) = cluster.route_keys(keys.iter().copied(), asking, engine, now) {
                return Err(error);
            }
        }
        Ok(Self {
            cluster,
            slot: keys.first().map(|key| cluster::keyslot(key)),
            allow_cross_slot: false,
        })
    }
    pub fn configure(&mut self, request: &Prepared<'_>) {
        self.allow_cross_slot = request.allow_cross_slot_keys();
    }
    pub fn set_cross_slot_allowed(&mut self, allowed: bool) {
        self.allow_cross_slot = allowed;
    }
    pub fn check(&mut self, args: &[&[u8]], engine: &Engine, now: i64) -> Option<Reply> {
        let (cluster, asking) = self.cluster?;
        if let Some(error) = cluster.route(args, asking, engine, now) {
            let message = match &error {
                Reply::Error(s) => *s,
                Reply::OwnedError(s) => s.as_str(),
                _ => return Some(error),
            };
            let name = String::from_utf8_lossy(args[0]).to_ascii_lowercase();
            let script_error = if message.starts_with("CROSSSLOT ") {
                format!("ERR Command '{name}' in script attempted to access keys that don't hash to the same slot")
            } else if message.starts_with("MOVED ") || message.starts_with("ASK ") {
                "ERR Script attempted to access a non local key in a cluster node".into()
            } else if message.starts_with("TRYAGAIN ") {
                format!("ERR Unable to execute command '{name}' in script because undeclared keys were accessed during rehashing of the slot")
            } else {
                return Some(error);
            };
            return Some(Reply::OwnedError(script_error));
        }
        if !self.allow_cross_slot {
            if let Some(key) = cluster::command_keys(args).first() {
                let slot = cluster::keyslot(key);
                if self.slot.is_some_and(|previous| previous != slot) {
                    return Some(Reply::Error(
                        "ERR Script attempted to access keys that do not hash to the same slot",
                    ));
                }
                self.slot = Some(slot);
            }
        }
        None
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::scripting::{execution, limits, runtime::Runtime};
    use std::sync::{atomic::AtomicBool, mpsc};
    #[test]
    fn script_routing_matches_two_native_redis_cluster_nodes() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("cluster-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 89);
        let moving_slot = fixtures["moving_slot"].as_u64().unwrap() as u16;
        let mut runtime = Runtime::new().unwrap();
        for case in cases {
            let node = case["node"].as_u64().unwrap() as usize;
            let mut cluster = cluster(node);
            if case["phase"] == "migration" {
                if node == 0 {
                    cluster.topology.migrating.insert(moving_slot, 1);
                } else {
                    cluster.topology.importing.insert(moving_slot, 0);
                }
            }
            let mut engine = Engine::new(1024 * 1024);
            for initial in case["initial"].as_array().unwrap() {
                engine.execute(
                    &[
                        b"SET",
                        initial[0].as_str().unwrap().as_bytes(),
                        initial[1].as_str().unwrap().as_bytes(),
                    ],
                    1000,
                    |_| true,
                );
            }
            let owned: Vec<Vec<u8>> = case["command"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| {
                    arg.as_str()
                        .map_or_else(|| arg.to_string().into_bytes(), |s| s.as_bytes().to_vec())
                })
                .collect();
            let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
            let response = run(
                &cluster,
                case["asking"].as_bool().unwrap(),
                &mut engine,
                &mut runtime,
                &args,
            );
            let mut wire = Vec::new();
            response.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
    pub(in crate::engine::scripting) fn cluster(local: usize) -> Cluster {
        let ids = ["1".repeat(40), "2".repeat(40)];
        let json = serde_json::json!({"local_id":ids[local],"nodes":[
            {"id":ids[0],"host":"127.0.0.1","port":6380,"slots":[[0,8191]]},
            {"id":ids[1],"host":"127.0.0.1","port":6381,"slots":[[8192,16383]]}
        ]});
        let topology = crate::cluster::Config::parse(&json.to_string())
            .unwrap()
            .bootstrap()
            .unwrap();
        Cluster::new(topology, mpsc::sync_channel(1).0)
    }
    fn keys() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        let local: Vec<Vec<u8>> = (0..100)
            .map(|i| format!("key-{i}").into_bytes())
            .filter(|key| cluster::keyslot(key) < 8192)
            .take(2)
            .collect();
        let remote = (0..100)
            .map(|i| format!("key-{i}").into_bytes())
            .find(|key| cluster::keyslot(key) >= 8192)
            .unwrap();
        assert_ne!(cluster::keyslot(&local[0]), cluster::keyslot(&local[1]));
        (local[0].clone(), local[1].clone(), remote)
    }
    fn run(
        cluster: &Cluster,
        asking: bool,
        engine: &mut Engine,
        runtime: &mut Runtime,
        args: &[&[u8]],
    ) -> Reply {
        execution::execute(
            engine,
            runtime,
            args,
            Some((cluster, asking)),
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
        .unwrap()
    }
    fn message(reply: Reply) -> String {
        match reply {
            Reply::Error(s) => s.into(),
            Reply::OwnedError(s) => s,
            Reply::BinaryError(s) => String::from_utf8(s).unwrap(),
            other => panic!("expected error, got {other:?}"),
        }
    }
    #[test]
    fn declared_keys_redirect_before_compilation_and_never_relax_crossslot() {
        let cluster = cluster(0);
        let (a, b, remote) = keys();
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let reply = run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", b"invalid syntax!", b"1", &remote],
        );
        assert!(message(reply).starts_with("MOVED "));
        assert!(engine.scripts.scripts.is_empty());
        let reply = run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[
                b"EVAL",
                b"#!lua flags=allow-cross-slot-keys\nreturn 1",
                b"2",
                &a,
                &b,
            ],
        );
        assert_eq!(
            message(reply),
            "CROSSSLOT Keys in request don't hash to the same slot"
        );
        assert!(engine.scripts.scripts.is_empty());
        let reply = run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", b"#!lua flags=no-cluster\nreturn 1", b"1", &a],
        );
        assert_eq!(
            message(reply),
            "ERR Can not run script on cluster, 'no-cluster' flag is set."
        );
        assert_eq!(engine.scripts.scripts.len(), 1);
    }
    #[test]
    fn script_slot_policy_distinguishes_legacy_flagged_and_nonlocal_access() {
        let cluster = cluster(0);
        let (a, b, remote) = keys();
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let source = "redis.call('GET',ARGV[1]);redis.call('GET',ARGV[2]);return 42";
        for prefix in ["", "#!lua flags=allow-cross-slot-keys\n"] {
            let body = format!("{prefix}{source}");
            assert_eq!(
                run(
                    &cluster,
                    false,
                    &mut engine,
                    &mut runtime,
                    &[b"EVAL", body.as_bytes(), b"0", &a, &b]
                ),
                Reply::Integer(42)
            );
        }
        let body = format!("#!lua\n{source}");
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", body.as_bytes(), b"0", &a, &b]
        ))
        .starts_with(
            "ERR Script attempted to access keys that do not hash to the same slot script:"
        ));
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[
                b"EVAL",
                b"#!lua\nreturn redis.call('GET',ARGV[1])",
                b"1",
                &a,
                &b
            ]
        ))
        .starts_with(
            "ERR Script attempted to access keys that do not hash to the same slot script:"
        ));
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", source.as_bytes(), b"0", &a, &remote]
        ))
        .starts_with("ERR Script attempted to access a non local key in a cluster node script:"));
        assert!(message(run(&cluster,false,&mut engine,&mut runtime,&[b"EVAL",b"return redis.call('MGET',ARGV[1],ARGV[2])",b"0",&a,&b])).starts_with("ERR Command 'mget' in script attempted to access keys that don't hash to the same slot script:"));
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[
                b"EVAL_RO",
                b"return redis.call('SET',ARGV[1],'value')",
                b"0",
                &remote
            ]
        ))
        .starts_with("ERR Write commands are not allowed from read-only scripts. script:"));
    }
    #[test]
    fn migrating_slots_distinguish_declared_ask_from_inner_nonlocal_and_unstable_errors() {
        let mut cluster = cluster(0);
        let (tag, _, _) = keys();
        let tag = String::from_utf8(tag).unwrap();
        let a = format!("{{{tag}}}:a");
        let b = format!("{{{tag}}}:b");
        cluster
            .topology
            .migrating
            .insert(cluster::keyslot(a.as_bytes()), 1);
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        engine.execute(&[b"SET", a.as_bytes(), b"present"], 1000, |_| true);
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", b"return 1", b"1", b.as_bytes()]
        ))
        .starts_with("ASK "));
        assert!(engine.scripts.scripts.is_empty());
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[
                b"EVAL",
                b"return redis.call('GET',ARGV[1])",
                b"0",
                b.as_bytes()
            ]
        ))
        .starts_with("ERR Script attempted to access a non local key in a cluster node script:"));
        assert!(message(run(&cluster,false,&mut engine,&mut runtime,&[b"EVAL",b"return redis.call('MGET',ARGV[1],ARGV[2])",b"0",a.as_bytes(),b.as_bytes()])).starts_with("ERR Unable to execute command 'mget' in script because undeclared keys were accessed during rehashing of the slot script:"));
    }
    #[test]
    fn importing_slots_apply_asking_to_inner_commands_and_preserve_presence_checks() {
        let mut cluster = cluster(1);
        let (tag, _, _) = keys();
        let tag = String::from_utf8(tag).unwrap();
        let a = format!("{{{tag}}}:a");
        let b = format!("{{{tag}}}:b");
        cluster
            .topology
            .importing
            .insert(cluster::keyslot(a.as_bytes()), 0);
        let mut engine = Engine::new(1024 * 1024);
        let mut runtime = Runtime::new().unwrap();
        let body = b"return redis.call('SET',ARGV[1],'imported')";
        assert!(message(run(
            &cluster,
            false,
            &mut engine,
            &mut runtime,
            &[b"EVAL", body, b"0", a.as_bytes()]
        ))
        .starts_with("ERR Script attempted to access a non local key in a cluster node script:"));
        assert_eq!(
            run(
                &cluster,
                true,
                &mut engine,
                &mut runtime,
                &[b"EVAL", body, b"0", a.as_bytes()]
            ),
            Reply::BinarySimple(b"OK".to_vec())
        );
        assert!(message(run(
            &cluster,
            true,
            &mut engine,
            &mut runtime,
            &[b"EVAL", b"return 1", b"2", a.as_bytes(), b.as_bytes()]
        ))
        .starts_with("TRYAGAIN "));
        assert!(message(run(
            &cluster,
            true,
            &mut engine,
            &mut runtime,
            &[
                b"EVAL",
                b"return redis.call('MGET',ARGV[1],ARGV[2])",
                b"0",
                a.as_bytes(),
                b.as_bytes()
            ]
        ))
        .starts_with("ERR Unable to execute command 'mget' in script"));
    }
}
