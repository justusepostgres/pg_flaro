//! Numeric parsing for Redis's MEMORY_CONFIG | PERCENT_CONFIG setting.
unsafe extern "C" {
    fn pgcache_config_unsigned(bytes: *const u8, length: usize, value: *mut u64) -> libc::c_int;
}

const INVALID: &str = "argument must be a memory or percent value";
const RANGE: &str = "percentage argument must be less or equal to 100";

pub(super) fn parse(value: &[u8]) -> Result<i64, &'static str> {
    let parsed = memory(value)
        .or_else(|| {
            let digits = value.strip_suffix(b"%")?;
            let percent = crate::collections::integer(digits).ok()?;
            (percent >= 0).then(|| -percent)
        })
        .ok_or(INVALID)?;
    if parsed < -100 {
        Err(RANGE)
    } else {
        Ok(parsed)
    }
}

fn memory(value: &[u8]) -> Option<i64> {
    // Native memtoull sees a C string, while percentage parsing uses SDS length.
    let value = value.split(|byte| *byte == 0).next().unwrap_or_default();
    let count = value
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if count >= 128 {
        return None;
    }
    let suffix = &value[count..];
    let multiplier: u64 = if suffix.is_empty() || suffix.eq_ignore_ascii_case(b"b") {
        1
    } else if suffix.eq_ignore_ascii_case(b"k") {
        1000
    } else if suffix.eq_ignore_ascii_case(b"kb") {
        1024
    } else if suffix.eq_ignore_ascii_case(b"m") {
        1_000_000
    } else if suffix.eq_ignore_ascii_case(b"mb") {
        1 << 20
    } else if suffix.eq_ignore_ascii_case(b"g") {
        1_000_000_000
    } else if suffix.eq_ignore_ascii_case(b"gb") {
        1 << 30
    } else {
        return None;
    };
    // Redis's strtoull path ignores ERANGE and multiplies unsigned values with
    // wrapping arithmetic before assigning to signed long long. Preserve these
    // observable results, including wrapped values interpreted as percentages.
    let mut number = 0;
    // SAFETY: value points to at least count initialized bytes, count < 128,
    // and number is writable. The C helper owns its terminated stack buffer.
    if unsafe { pgcache_config_unsigned(value.as_ptr(), count, &mut number) } == 0 {
        return None;
    }
    Some(number.wrapping_mul(multiplier) as i64)
}

#[cfg(test)]
mod tests {
    use super::super::Limit;
    #[test]
    fn setting_and_canonical_values_match_native_including_overflow_and_nul() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../client-limit-config-fixtures.json")).unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let argument = case["value"]
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>();
            let prefix = argument.split(|byte| *byte == 0).next().unwrap_or_default();
            if fixture["platform"] != std::env::consts::OS
                && !prefix.first().is_some_and(u8::is_ascii_digit)
                && [b"".as_slice(), b"kb", b"Gb"].contains(&prefix)
            {
                // Empty strtoull input can set EINVAL on one libc but not
                // another. Regenerate native fixtures on the target platform.
                continue;
            }
            let mut stored = Limit::Bytes(4096);
            let reply = match Limit::from_bytes(&argument) {
                Ok(value) => { stored = value; "OK".to_owned() },
                Err(error) => format!("ERR CONFIG SET failed (possibly related to argument 'maxmemory-clients') - {error}"),
            };
            assert_eq!(reply, case["reply"].as_str().unwrap(), "{argument:?}");
            assert_eq!(
                stored.configuration_value(),
                case["after"].as_str().unwrap(),
                "{argument:?}"
            );
        }
    }
}
