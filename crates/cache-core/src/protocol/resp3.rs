//! One borrowed traversal defines command-specific RESP3 shapes for both the
//! network encoder and Lua redis.call conversion. No intermediate reply clone.
use super::Reply;
use std::convert::Infallible;

#[derive(Clone, Copy)]
pub(crate) enum Container {
    Array,
    Map,
    Set,
}
pub(crate) trait Sink {
    type Error;
    fn start(&mut self, kind: Container, len: usize) -> Result<(), Self::Error>;
    fn end(&mut self) -> Result<(), Self::Error>;
    fn scalar(&mut self, reply: &Reply) -> Result<(), Self::Error>;
    fn double(&mut self, text: &[u8]) -> Result<(), Self::Error>;
}
struct Wire<'a>(&'a mut Vec<u8>);
fn header(prefix: u8, n: usize, out: &mut Vec<u8>) {
    out.push(prefix);
    out.extend_from_slice(itoa::Buffer::new().format(n).as_bytes());
    out.extend_from_slice(b"\r\n");
}
impl Sink for Wire<'_> {
    type Error = Infallible;
    fn start(&mut self, kind: Container, len: usize) -> Result<(), Infallible> {
        header(
            match kind {
                Container::Array => b'*',
                Container::Map => b'%',
                Container::Set => b'~',
            },
            len,
            self.0,
        );
        Ok(())
    }
    fn end(&mut self) -> Result<(), Infallible> {
        Ok(())
    }
    fn scalar(&mut self, reply: &Reply) -> Result<(), Infallible> {
        match reply {
            Reply::Boolean(value) => {
                self.0
                    .extend_from_slice(if *value { b"#t\r\n" } else { b"#f\r\n" })
            }
            Reply::Double(value) => self.double(value.as_bytes())?,
            Reply::BigNumber(value) => {
                self.0.push(b'(');
                self.0.extend_from_slice(value);
                self.0.extend_from_slice(b"\r\n");
            }
            Reply::Verbatim { format, text } => {
                header(b'=', text.len() + 4, self.0);
                self.0.extend_from_slice(format);
                self.0.push(b':');
                self.0.extend_from_slice(text);
                self.0.extend_from_slice(b"\r\n");
            }
            Reply::Bulk(None) | Reply::NullArray => self.0.extend_from_slice(b"_\r\n"),
            other => other.encode(self.0),
        }
        Ok(())
    }
    fn double(&mut self, text: &[u8]) -> Result<(), Infallible> {
        self.0.push(b',');
        self.0.extend_from_slice(text);
        self.0.extend_from_slice(b"\r\n");
        Ok(())
    }
}
fn generic<S: Sink>(reply: &Reply, out: &mut S) -> Result<(), S::Error> {
    match reply {
        Reply::Map(pairs) => {
            out.start(Container::Map, pairs.len())?;
            for (key, value) in pairs {
                generic(key, out)?;
                generic(value, out)?;
            }
            out.end()
        }
        Reply::Array(values) => sequence(Container::Array, values, out),
        Reply::Set(values) => sequence(Container::Set, values, out),
        other => out.scalar(other),
    }
}
fn sequence<S: Sink>(kind: Container, values: &[Reply], out: &mut S) -> Result<(), S::Error> {
    out.start(kind, values.len())?;
    for value in values {
        generic(value, out)?;
    }
    out.end()
}
fn double<S: Sink>(reply: &Reply, out: &mut S) -> Result<(), S::Error> {
    if let Reply::Bulk(Some(value)) = reply {
        out.double(value)
    } else {
        generic(reply, out)
    }
}
fn pairs<S: Sink>(
    values: &[Reply],
    scores: bool,
    nested: bool,
    out: &mut S,
) -> Result<(), S::Error> {
    out.start(
        Container::Array,
        if nested {
            values.len() / 2
        } else {
            values.len()
        },
    )?;
    for pair in values.chunks_exact(2) {
        if nested {
            out.start(Container::Array, 2)?;
        }
        generic(&pair[0], out)?;
        if scores {
            double(&pair[1], out)?;
        } else {
            generic(&pair[1], out)?;
        }
        if nested {
            out.end()?;
        }
    }
    out.end()
}
fn doubles<S: Sink>(reply: &Reply, out: &mut S) -> Result<(), S::Error> {
    if let Reply::Array(values) = reply {
        out.start(Container::Array, values.len())?;
        for value in values {
            double(value, out)?;
        }
        out.end()
    } else {
        generic(reply, out)
    }
}
pub(crate) fn encode(args: &[&[u8]], reply: &Reply, out: &mut Vec<u8>) {
    visit(args, reply, &mut Wire(out)).unwrap();
}
pub(crate) fn visit<S: Sink>(args: &[&[u8]], reply: &Reply, out: &mut S) -> Result<(), S::Error> {
    let Some(name) = args.first() else {
        return generic(reply, out);
    };
    let is = |other: &[u8]| name.eq_ignore_ascii_case(other);
    let option = |start: usize, flag: &[u8]| {
        args.get(start..)
            .is_some_and(|a| a.iter().any(|v| v.eq_ignore_ascii_case(flag)))
    };
    if is(b"ZSCORE") || is(b"ZINCRBY") || is(b"ZADD") {
        return double(reply, out);
    }
    let Reply::Array(values) = reply else {
        return generic(reply, out);
    };
    if is(b"GEOSEARCH") || name.to_ascii_lowercase().starts_with(b"georadius") {
        out.start(Container::Array, values.len())?;
        for value in values {
            if let Reply::Array(row) = value {
                out.start(Container::Array, row.len())?;
                for field in row {
                    doubles(field, out)?;
                }
                out.end()?;
            } else {
                generic(value, out)?;
            }
        }
        out.end()
    } else if is(b"GEOPOS") {
        out.start(Container::Array, values.len())?;
        for value in values {
            doubles(value, out)?;
        }
        out.end()
    } else if is(b"COMMAND")
        && args
            .get(1)
            .is_some_and(|s| s.eq_ignore_ascii_case(b"GETKEYSANDFLAGS"))
    {
        out.start(Container::Array, values.len())?;
        for key in values {
            if let Reply::Array(pair) = key {
                out.start(Container::Array, pair.len())?;
                generic(&pair[0], out)?;
                if let Reply::Array(flags) = &pair[1] {
                    sequence(Container::Set, flags, out)?;
                } else {
                    generic(&pair[1], out)?;
                }
                out.end()?;
            } else {
                generic(key, out)?;
            }
        }
        out.end()
    } else if is(b"HELLO") || is(b"HGETALL") || (is(b"LCS") && option(3, b"IDX")) {
        out.start(Container::Map, values.len() / 2)?;
        for value in values {
            generic(value, out)?;
        }
        out.end()
    } else if is(b"SMEMBERS")
        || is(b"SUNION")
        || is(b"SINTER")
        || is(b"SDIFF")
        || (is(b"SPOP") && args.len() == 3)
    {
        sequence(Container::Set, values, out)
    } else if is(b"ZMSCORE") {
        doubles(reply, out)
    } else if (is(b"ZRANK") || is(b"ZREVRANK")) && args.len() == 4 && values.len() == 2 {
        out.start(Container::Array, 2)?;
        generic(&values[0], out)?;
        double(&values[1], out)?;
        out.end()
    } else if is(b"HRANDFIELD") && args.len() == 4 {
        pairs(values, false, true, out)
    } else if is(b"ZRANDMEMBER") && args.len() == 4 {
        pairs(values, true, true, out)
    } else if is(b"ZPOPMIN") || is(b"ZPOPMAX") {
        pairs(values, true, args.len() == 3, out)
    } else if (is(b"ZRANGE") || is(b"ZREVRANGE") || is(b"ZRANGEBYSCORE") || is(b"ZREVRANGEBYSCORE"))
        && option(4, b"WITHSCORES")
        || (is(b"ZUNION") || is(b"ZINTER") || is(b"ZDIFF"))
            && args
                .get(1)
                .and_then(|v| std::str::from_utf8(v).ok())
                .and_then(|s| s.parse::<usize>().ok())
                .is_some_and(|n| option(2 + n, b"WITHSCORES"))
    {
        pairs(values, true, true, out)
    } else if (is(b"BZPOPMIN") || is(b"BZPOPMAX")) && values.len() == 3 {
        out.start(Container::Array, 3)?;
        generic(&values[0], out)?;
        generic(&values[1], out)?;
        double(&values[2], out)?;
        out.end()
    } else if (is(b"ZMPOP") || is(b"BZMPOP")) && values.len() == 2 {
        out.start(Container::Array, 2)?;
        generic(&values[0], out)?;
        if let Reply::Array(members) = &values[1] {
            out.start(Container::Array, members.len())?;
            for member in members {
                if let Reply::Array(pair) = member {
                    pairs(pair, true, false, out)?;
                } else {
                    generic(member, out)?;
                }
            }
            out.end()?;
        } else {
            generic(&values[1], out)?;
        }
        out.end()
    } else {
        generic(reply, out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn bulk(v: &[u8]) -> Reply {
        Reply::Bulk(Some(v.to_vec()))
    }
    #[test]
    fn resp3_null_maps_sets_and_scores_have_distinct_wire_types() {
        let mut out = Vec::new();
        encode(&[b"GET", b"k"], &Reply::Bulk(None), &mut out);
        assert_eq!(out, b"_\r\n");
        out.clear();
        encode(
            &[b"HGETALL", b"h"],
            &Reply::Array(vec![bulk(b"f"), bulk(b"v")]),
            &mut out,
        );
        assert_eq!(out, b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n");
        out.clear();
        encode(
            &[b"SMEMBERS", b"s"],
            &Reply::Array(vec![bulk(b"v")]),
            &mut out,
        );
        assert_eq!(out, b"~1\r\n$1\r\nv\r\n");
        out.clear();
        encode(
            &[b"ZRANGE", b"z", b"0", b"-1", b"WITHSCORES"],
            &Reply::Array(vec![bulk(b"m"), bulk(b"1.5")]),
            &mut out,
        );
        assert_eq!(out, b"*1\r\n*2\r\n$1\r\nm\r\n,1.5\r\n");
    }
}
