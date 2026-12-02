//! MIGRATE option parsing, separate from routing and durable transfer execution.
use crate::protocol::Reply;
pub(super) struct Options<'a> {
    pub host: &'a [u8],
    pub port: &'a [u8],
    pub keys: Vec<&'a [u8]>,
    pub copy: bool,
    pub replace: bool,
    pub timeout: u64,
    pub database: i64,
    pub authentication: Option<Vec<u8>>,
}
impl<'a> Options<'a> {
    pub(super) fn parse(args: &[&'a [u8]]) -> Result<Self, Reply> {
        if args.len() < 6 {
            return Err(Reply::Error("ERR syntax error"));
        }
        let mut copy = false;
        let mut replace = false;
        let mut keys = vec![args[3]];
        let mut username = None;
        let mut password = None;
        let mut index = 6;
        while index < args.len() {
            let arg = args[index]
                .split(|byte| *byte == 0)
                .next()
                .unwrap_or_default();
            if arg.eq_ignore_ascii_case(b"COPY") {
                copy = true;
            } else if arg.eq_ignore_ascii_case(b"REPLACE") {
                replace = true;
            } else if arg.eq_ignore_ascii_case(b"AUTH") {
                password = Some(
                    *args
                        .get(index + 1)
                        .ok_or(Reply::Error("ERR syntax error"))?,
                );
                index += 1;
            } else if arg.eq_ignore_ascii_case(b"AUTH2") {
                username = Some(
                    *args
                        .get(index + 1)
                        .ok_or(Reply::Error("ERR syntax error"))?,
                );
                password = Some(
                    *args
                        .get(index + 2)
                        .ok_or(Reply::Error("ERR syntax error"))?,
                );
                index += 2;
            } else if arg.eq_ignore_ascii_case(b"KEYS") {
                if !args[3].is_empty() {
                    return Err(Reply::Error("ERR When using MIGRATE KEYS option, the key argument must be set to the empty string"));
                }
                keys = args[index + 1..].to_vec();
                break;
            } else {
                return Err(Reply::Error("ERR syntax error"));
            }
            index += 1;
        }
        let authentication = password.map(|password| match username {
            Some(username) => super::request(&[b"AUTH", username, password]),
            None => super::request(&[b"AUTH", password]),
        });
        let timeout = crate::collections::integer(args[5])?;
        let database = crate::collections::integer(args[4])?;
        Ok(Self {
            host: args[1],
            port: args[2],
            keys,
            copy,
            replace,
            timeout: if timeout <= 0 { 1000 } else { timeout as u64 },
            database,
            authentication,
        })
    }
}
