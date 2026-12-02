//! Redis MIGRATE key-spec fallback, independent of transfer option support.
use smallvec::{smallvec, SmallVec};
fn keyword(arg: &[u8], expected: &[u8]) -> bool {
    arg.split(|byte| *byte == 0)
        .next()
        .unwrap_or_default()
        .eq_ignore_ascii_case(expected)
}
pub(super) fn keys<'a>(args: &[&'a [u8]]) -> Option<SmallVec<[&'a [u8]; 4]>> {
    let key = *args.get(3)?;
    // The incomplete KEYS specification searches backward from the penultimate
    // argument, stopping before the host argument. Without a match, native discovery uses only the fixed key spec.
    if !args[2..args.len().saturating_sub(1)]
        .iter()
        .any(|arg| keyword(arg, b"KEYS"))
    {
        return Some(smallvec![key]);
    }
    let mut index = 6;
    while index < args.len() {
        if keyword(args[index], b"KEYS") {
            return (key.is_empty() && index + 1 < args.len())
                .then(|| args[index + 1..].iter().copied().collect());
        }
        index += if keyword(args[index], b"AUTH2") {
            3
        } else if keyword(args[index], b"AUTH") {
            2
        } else {
            1
        };
    }
    Some(smallvec![key])
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn auth_operands_and_terminal_keywords_match_native_discovery() {
        let base: &[&[u8]] = &[b"MIGRATE", b"host", b"1", b"", b"0", b"100"];
        let mut args = base.to_vec();
        args.extend_from_slice(&[b"AUTH2", b"user", b"KEYS", b"KEYS", b"a", b"b", b"a"]);
        assert_eq!(keys(&args).unwrap().as_slice(), &[b"a", b"b", b"a"]);
        let mut args = base.to_vec();
        args.push(b"KEYS");
        assert_eq!(keys(&args).unwrap().as_slice(), &[b""]);
        args[3] = b"fixed";
        args.push(b"a");
        assert!(keys(&args).is_none());
    }
}
