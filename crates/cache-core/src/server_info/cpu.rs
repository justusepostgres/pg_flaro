//! OS CPU time, scoped to the hosting process and the calling RESP thread.
use std::fmt::Write;

pub(super) fn report() -> String {
    let mut report = String::from("# CPU\r\n");
    append_usage(&mut report, libc::RUSAGE_SELF, "");
    append_usage(&mut report, libc::RUSAGE_CHILDREN, "_children");
    #[cfg(target_os = "linux")]
    append_usage(&mut report, libc::RUSAGE_THREAD, "_main_thread");
    report
}

fn append_usage(report: &mut String, who: libc::c_int, suffix: &str) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage receives a valid writable structure and an OS selector.
    if unsafe { libc::getrusage(who, usage.as_mut_ptr()) } != 0 {
        // Do not invent measurements if the OS refuses this accounting query.
        return;
    }
    // SAFETY: a successful getrusage initializes the entire structure.
    let usage = unsafe { usage.assume_init() };
    for (name, value) in [("sys", usage.ru_stime), ("user", usage.ru_utime)] {
        write!(
            report,
            "used_cpu_{name}{suffix}:{}.{:06}\r\n",
            value.tv_sec, value.tv_usec
        )
        .expect("writing to a String");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cpu_fields_use_microsecond_precision_and_monotonic_os_totals() {
        fn values() -> Vec<(String, u64)> {
            report()
                .lines()
                .skip(1)
                .map(|line| {
                    let (name, time) = line.split_once(':').unwrap();
                    let (seconds, micros) = time.split_once('.').unwrap();
                    assert_eq!(micros.len(), 6);
                    let total = seconds.parse::<u64>().unwrap() * 1_000_000
                        + micros.parse::<u64>().unwrap();
                    (name.to_owned(), total)
                })
                .collect()
        }
        let before = values();
        let after = values();
        assert_eq!(before.len(), if cfg!(target_os = "linux") { 6 } else { 4 });
        for ((name, first), (other, last)) in before.iter().zip(after.iter()) {
            assert_eq!(name, other);
            assert!(last >= first);
        }
    }
}
