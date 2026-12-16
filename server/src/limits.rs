//! The process's limit on open files.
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use rustix::process::{Resource, getrlimit};

    use super::raise_open_files;

    #[test]
    fn the_soft_limit_rises_to_the_hard_limit() {
        let after = raise_open_files();
        let limit = getrlimit(Resource::Nofile);
        assert_eq!(limit.current, limit.maximum, "soft limit {limit:?}");
        assert_eq!(after, limit.current);
    }
}
