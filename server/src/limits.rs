//! The process's limits: on open files, and on memory.
//!
//! Every connection is a file descriptor, and so is every file a checkpoint
//! or a merge writes. Many systems start a process with a soft limit of
//! 1,024: a thousand slow clients then use every descriptor the process may
//! have, and the next checkpoint fails to open its files. The soft limit may
//! rise, without privilege, to the hard limit, which is commonly in the
//! hundreds of thousands or more: the server raises it at start, as the Go
//! runtime and most database servers do.

/// Raise the soft limit on open files to the hard limit, and return the
/// limit the process has after it (None where it is unlimited or unknown).
/// A failure leaves the limit as it was.
#[cfg(target_os = "linux")]
pub(crate) fn raise_open_files() -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limit = getrlimit(Resource::Nofile);
    if limit.current != limit.maximum {
        let raised = Rlimit {
            current: limit.maximum,
            maximum: limit.maximum,
        };
        if setrlimit(Resource::Nofile, raised).is_ok() {
            return limit.maximum;
        }
    }
    limit.current
}

/// Elsewhere the process keeps the limit it was started with.
#[cfg(not(target_os = "linux"))]
pub(crate) fn raise_open_files() -> Option<u64> {
    None
}

/// The memory the process may use, in bytes: the machine's, or the least that
/// a control group it is in allows, as a container's limit does. None where
/// neither is known.
#[cfg(target_os = "linux")]
pub(crate) fn memory() -> Option<usize> {
    use std::fs::read_to_string;
    use std::path::Path;

    let machine = read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| total_memory(&text));
    // Version 2 of control groups, which has one hierarchy, on the line that
    // starts with "0::"; a limit of a group holds for the groups in it.
    let group = read_to_string("/proc/self/cgroup").unwrap_or_default();
    let group = group.lines().find_map(|line| line.strip_prefix("0::/"));
    let groups = group.into_iter().flat_map(|group| {
        Path::new(group).ancestors().filter_map(|group| {
            let limit = Path::new("/sys/fs/cgroup").join(group).join("memory.max");
            // "max" where there is none.
            read_to_string(limit).ok()?.trim().parse().ok()
        })
    });
    machine.into_iter().chain(groups).min()
}

/// The `MemTotal` of `/proc/meminfo`, in bytes.
#[cfg(target_os = "linux")]
fn total_memory(meminfo: &str) -> Option<usize> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib: usize = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

/// Elsewhere it is not known.
#[cfg(not(target_os = "linux"))]
pub(crate) fn memory() -> Option<usize> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use rustix::process::{Resource, getrlimit};

    use super::{memory, raise_open_files, total_memory};

    #[test]
    fn the_memory_is_the_machines_or_less() {
        let text = "MemFree:  1 kB\nMemTotal:       16059904 kB\nBuffers: 2 kB\n";
        assert_eq!(total_memory(text), Some(16_059_904 << 10));
        assert_eq!(total_memory("MemFree: 1 kB\n"), None);
        let machine = std::fs::read_to_string("/proc/meminfo").expect("meminfo");
        let machine = total_memory(&machine).expect("a total");
        let may_use = memory().expect("known on Linux");
        assert!(may_use > 0 && may_use <= machine, "{may_use} of {machine}");
    }

    #[test]
    fn the_soft_limit_rises_to_the_hard_limit() {
        let after = raise_open_files();
        let limit = getrlimit(Resource::Nofile);
        assert_eq!(limit.current, limit.maximum, "soft limit {limit:?}");
        assert_eq!(after, limit.current);
    }
}
