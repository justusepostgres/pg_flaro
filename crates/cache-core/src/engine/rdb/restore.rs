use super::{
    super::{eq, integer, Engine, Entry, Mutations, SYNTAX},
    decode,
};
use crate::protocol::Reply;

pub(super) fn execute(
    engine: &mut Engine,
    args: &[&[u8]],
    now: i64,
    submit: &mut impl FnMut(Mutations) -> bool,
) -> Reply {
    run(engine, args, now, submit).unwrap_or_else(|error| error)
}
fn run(
    engine: &mut Engine,
    args: &[&[u8]],
    now: i64,
    submit: &mut impl FnMut(Mutations) -> bool,
) -> Result<Reply, Reply> {
    if args.len() < 4 {
        return Err(Reply::Error(
            "ERR wrong number of arguments for 'restore' command",
        ));
    }
    let mut replace = false;
    let mut absolute = false;
    let mut idle = None;
    let mut frequency = None;
    let mut i = 4;
    while i < args.len() {
        // Redis's option parser uses C-string comparisons.
        let option = args[i].split(|byte| *byte == 0).next().unwrap();
        if eq(option, b"REPLACE") {
            replace = true;
        } else if eq(option, b"ABSTTL") {
            absolute = true;
        } else if eq(option, b"IDLETIME") && i + 1 < args.len() && frequency.is_none() {
            i += 1;
            let value = number(args[i])?;
            if value < 0 {
                return Err(Reply::Error("ERR Invalid IDLETIME value, must be >= 0"));
            }
            idle = Some(value);
        } else if eq(option, b"FREQ") && i + 1 < args.len() && idle.is_none() {
            i += 1;
            let value = number(args[i])?;
            if !(0..=255).contains(&value) {
                return Err(Reply::Error(
                    "ERR Invalid FREQ value, must be >= 0 and <= 255",
                ));
            }
            frequency = Some(value as u8);
        } else {
            return Err(SYNTAX);
        }
        i += 1;
    }
    let access_before = engine.access_checkpoint(args[1]);
    let existed = engine.lookup_key(args[1], now).is_some();
    if !replace && existed {
        return Err(Reply::Error("BUSYKEY Target key name already exists."));
    }
    let ttl = number(args[2])?;
    if ttl < 0 {
        return Err(Reply::Error("ERR Invalid TTL value, must be >= 0"));
    }
    let value = decode::decode(args[3])?;
    // Redis uses signed addition here; match its 64-bit deadline behavior.
    let expires = (ttl != 0).then(|| if absolute { ttl } else { ttl.wrapping_add(now) });
    if expires.is_some_and(|deadline| deadline <= now) {
        if !existed {
            return Ok(Reply::Simple("OK"));
        }
        let reply = engine.apply_typed(vec![(args[1].to_vec(), None)], Reply::Simple("OK"), submit);
        return Ok(super::super::strings::restore_on_error(
            engine,
            args[1],
            access_before,
            reply,
        ));
    }
    let reply = engine.apply_typed(
        vec![(
            args[1].to_vec(),
            Some(Entry {
                value,
                expires_at_ms: expires,
            }),
        )],
        Reply::Simple("OK"),
        submit,
    );
    if reply == Reply::Simple("OK") {
        if let Some(entry) = engine.entries.get(args[1]) {
            entry.access.set(super::super::access::Access::restored(
                engine.access_policy,
                now,
                idle,
                frequency,
            ));
        }
    }
    Ok(super::super::strings::restore_on_error(
        engine,
        args[1],
        access_before,
        reply,
    ))
}
fn number(value: &[u8]) -> Result<i64, Reply> {
    integer(value).ok_or(Reply::Error("ERR value is not an integer or out of range"))
}
