//! A thread that the node cannot do without ends the process when it panics.
//!
//! Such a thread takes its work from a queue. Were it only to unwind, the node
//! would go on listening with nobody behind the queue, and nothing would
//! restart it. Ending the process is the crash that recovery is made for.

use std::time::Duration;

use crate::log::Log;

/// How long the last log lines have to be read before the process ends.
const LAST_LINES: Duration = Duration::from_secs(1);

/// Ends the process if the thread that holds it unwinds: the first local of
/// the thread's closure.
pub(crate) struct OnPanic {
    log: Log,
    thread: &'static str,
}

impl OnPanic {
    pub(crate) fn new(log: Log, thread: &'static str) -> Self {
        Self { log, thread }
    }
}

impl Drop for OnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.log.error(
                "write_failed",
                &[
                    ("stage", "panic".into()),
                    ("thread", self.thread.into()),
                    ("error", "the thread panicked: the node ends".into()),
                ],
            );
            self.log.flush(LAST_LINES);
            std::process::abort();
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;

    use super::*;

    const CHILD: &str = "HASHTALLY_PANIC_CHILD";

    /// Run again as a child, where a thread panics while it holds the guard.
    #[test]
    fn a_panic_ends_the_process() {
        if std::env::var_os(CHILD).is_some() {
            let _ = std::thread::spawn(|| {
                let _guard = OnPanic::new(Log::stdout(), "apply");
                panic!("on purpose");
            })
            .join();
            // Reached only if the guard let the thread unwind.
            return;
        }
        let test = std::thread::current();
        let child = Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                test.name().expect("the test's name"),
                "--exact",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .expect("the child");
        // SIGABRT.
        assert_eq!(child.status.signal(), Some(6), "{child:?}");
        let out = String::from_utf8_lossy(&child.stdout);
        assert!(out.contains(r#""stage":"panic","thread":"apply""#), "{out}");
    }
}
