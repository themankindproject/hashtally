//! What a log call can fail with.

use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::path::PathBuf;

/// Why a log call failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// A call on a file or directory of the log failed.
    Io(io::Error),
    /// A file of the log is damaged where a crash cannot explain it: a
    /// sealed segment, a segment header, the purge record, or a hole between
    /// segments. The node must stop; it rejoins from a peer.
    Corrupt {
        /// The damaged file.
        path: PathBuf,
        /// Where its valid bytes stop, as an offset into the file.
        offset: u64,
        /// What was wrong.
        reason: &'static str,
    },
    /// An earlier write or sync failed, so the log refuses every write: after
    /// a failed sync the file's state is unknown, and a retry could report
    /// success for bytes that never reached the disk. Restart the node; the
    /// restart cuts whatever torn tail the failure left.
    Failed {
        /// The kind of the first failure.
        kind: io::ErrorKind,
        /// What it said.
        message: String,
    },
    /// An append did not start at the log's next index.
    Gap {
        /// The index the log takes next.
        expected: u64,
        /// The index the append started at.
        got: u64,
    },
    /// A payload longer than [`MAX_PAYLOAD`](super::MAX_PAYLOAD).
    TooLarge {
        /// The payload's length.
        len: usize,
        /// The longest one the log takes.
        max: usize,
    },
    /// A call the log's state cannot honour: a purge past its last record, a
    /// truncation below its purge point, settings out of range.
    Invalid(String),
    /// The log's sync thread is gone, so the append may or may not be
    /// durable.
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "log i/o: {e}"),
            Self::Corrupt {
                path,
                offset,
                reason,
            } => write!(
                f,
                "{} is damaged at byte {offset}: {reason}",
                path.display()
            ),
            Self::Failed { kind, message } => {
                write!(
                    f,
                    "log stopped after a failed write or sync ({kind}): {message}"
                )
            }
            Self::Gap { expected, got } => {
                write!(f, "append starts at index {got}, the log takes {expected}")
            }
            Self::TooLarge { len, max } => write!(f, "payload of {len} bytes, at most {max}"),
            Self::Invalid(why) => f.write_str(why),
            Self::Closed => f.write_str("log is closed"),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// The first failed write or sync, kept so that every later call can say what
/// it was.
#[derive(Clone, Debug)]
pub(crate) struct Failure {
    pub(crate) kind: io::ErrorKind,
    pub(crate) message: String,
}

impl From<&io::Error> for Failure {
    fn from(e: &io::Error) -> Self {
        Self {
            kind: e.kind(),
            message: e.to_string(),
        }
    }
}

impl From<Failure> for Error {
    fn from(f: Failure) -> Self {
        Self::Failed {
            kind: f.kind,
            message: f.message,
        }
    }
}
