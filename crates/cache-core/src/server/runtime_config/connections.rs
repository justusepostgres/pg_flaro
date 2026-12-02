//! Redis unsigned integer syntax and the host descriptor budget.
pub(super) fn parse(value: &[u8]) -> Result<usize, &'static str> {
    let value = crate::collections::integer(value)
        .map_err(|_| "argument couldn't be parsed into an integer")?;
    if value < 0 {
        return Err("argument must be greater or equal to 0");
    }
    if !(1..=i64::from(u32::MAX)).contains(&value) {
        return Err("argument must be between 1 and 4294967295 inclusive");
    }
    Ok(value as usize)
}

pub(super) fn parse_seconds(value: &[u8]) -> Result<u32, &'static str> {
    let value = crate::collections::integer(value)
        .map_err(|_| "argument couldn't be parsed into an integer")?;
    if !(0..=i64::from(i32::MAX)).contains(&value) {
        return Err("argument must be between 0 and 2147483647 inclusive");
    }
    Ok(value as u32)
}

pub(super) fn validate_capacity(requested: usize) -> Result<(), String> {
    let mut limit = std::mem::MaybeUninit::<libc::rlimit>::uninit();
    // SAFETY: getrlimit writes one rlimit to the valid output pointer. The
    // value is read only after success. This does not change process limits.
    let available = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limit.as_mut_ptr()) } == 0 {
        // SAFETY: successful getrlimit initialized the structure above.
        let limit = unsafe { limit.assume_init() };
        limit
            .rlim_cur
            .saturating_sub(32)
            .min(u32::MAX as libc::rlim_t) as usize
    } else {
        1024 - 32
    };
    if requested <= available {
        Ok(())
    } else {
        Err(format!("The operating system is not able to handle the specified number of clients, try with {available}"))
    }
}
