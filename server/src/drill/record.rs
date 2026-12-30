//! The record of the last drill, kept in the archive for the nodes to report.
//!
//! A drill is a command that runs and ends, and Prometheus reads servers. The
//! command therefore puts its verdict, in a few lines, in the archive it has just
//! proven, under `drills/last.json`, and every node that has the archive reads it
//! now and then and reports it in `/metrics` (see [`watch`](super::watch)). The
//! record lives with the thing it vouches for, it needs no host to scrape and no
//! gateway to push to, and a node that is replaced finds it again.
//!
//! One object, replaced whole each time (a put is whole or absent). It keeps
//! when the last drill that passed began, so that a drill that fails does not
//! forget the last one that held.

use std::path::Path;

use serde::{Deserialize, Serialize};

use super::Verdict;
use crate::archive::{Archive, Error};

/// The key of the record.
pub const KEY: &str = "drills/last.json";

/// The version of the record this build writes and reads.
const FORMAT: u32 = 1;

/// The failures a record keeps, and the bytes of each: it is read by a person,
/// and the verdict has them all.
const FAILURES: usize = 8;
const FAILURE_BYTES: usize = 400;

/// What the archive says of the last drill.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The version of this record's layout.
    pub format: u32,
    /// When the last drill began, in Unix seconds.
    pub at: u64,
    /// When it began, as the verdict says it.
    pub started: String,
    /// Whether every condition held.
    pub pass: bool,
    /// The seed of its random point.
    pub seed: u64,
    /// How long it took, in milliseconds.
    pub total_ms: u64,
    /// The first of the sentences of what failed, as the verdict has them.
    pub failures: Vec<String>,
    /// When the last drill that passed began, in Unix seconds: this one's
    /// time if it passed, else the one the record had.
    pub last_success: Option<u64>,
}

impl Record {
    /// The record of a drill that began at `at` (Unix seconds) with `verdict`,
    /// after `before`.
    #[must_use]
    pub fn of(verdict: &Verdict, at: u64, before: Option<&Self>) -> Self {
        Self {
            format: FORMAT,
            at,
            started: verdict.started.clone(),
            pass: verdict.pass,
            seed: verdict.seed,
            total_ms: verdict.total_ms,
            failures: verdict
                .failures
                .iter()
                .take(FAILURES)
                .map(|failure| cut(failure))
                .collect(),
            last_success: if verdict.pass {
                Some(at)
            } else {
                before.and_then(|before| before.last_success)
            },
        }
    }
}

/// `text` in at most [`FAILURE_BYTES`] bytes, ending on a character.
fn cut(text: &str) -> String {
    let end = (0..=FAILURE_BYTES.min(text.len()))
        .rev()
        .find(|&end| text.is_char_boundary(end))
        .unwrap_or(0);
    text[..end].to_owned()
}

/// The record in `archive`, if there is one, read through the file `scratch`.
///
/// # Errors
///
/// The archive could not be read, or holds a record this build does not
/// understand: the message says which.
pub async fn read(archive: &impl Archive, scratch: &Path) -> Result<Option<Record>, String> {
    match archive.get(KEY, scratch).await {
        Ok(_) => {}
        Err(Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e.to_string()),
    }
    let bytes = std::fs::read(scratch).map_err(|e| format!("{}: {e}", scratch.display()))?;
    let _ = std::fs::remove_file(scratch);
    let record: Record =
        serde_json::from_slice(&bytes).map_err(|e| format!("the record is not one: {e}"))?;
    if record.format != FORMAT {
        return Err(format!(
            "the record is of format {}, which this build does not read (it reads {FORMAT})",
            record.format
        ));
    }
    Ok(Some(record))
}

/// Put `record` in `archive`, through the file `scratch`, replacing the one
/// there.
///
/// # Errors
///
/// The file or the archive failed: the message says which.
pub async fn write(archive: &impl Archive, scratch: &Path, record: &Record) -> Result<(), String> {
    let json = serde_json::to_vec_pretty(record).map_err(|e| e.to_string())?;
    std::fs::write(scratch, json).map_err(|e| format!("{}: {e}", scratch.display()))?;
    let put = archive.put(KEY, scratch).await;
    let _ = std::fs::remove_file(scratch);
    put.map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::archive::DirArchive;

    fn verdict(pass: bool, failures: &[&str]) -> Verdict {
        Verdict {
            event: "drill",
            pass,
            started: "2026-12-21T03:00:00Z".to_owned(),
            seed: 7,
            total_ms: 1500,
            limit_seconds: 1800,
            archive: None,
            follower: None,
            restores: Vec::new(),
            failures: failures.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn a_failed_drill_keeps_the_time_of_the_last_one_that_held() {
        let first = Record::of(&verdict(true, &[]), 1_000, None);
        assert_eq!(first.last_success, Some(1_000));
        let second = Record::of(
            &verdict(false, &["latest.digests: keys differ"]),
            2_000,
            Some(&first),
        );
        assert_eq!((second.at, second.pass), (2_000, false));
        assert_eq!(second.last_success, Some(1_000));
        assert_eq!(second.failures, ["latest.digests: keys differ"]);
        let never = Record::of(&verdict(false, &["archive: nothing"]), 3_000, None);
        assert_eq!(never.last_success, None);
        let third = Record::of(&verdict(true, &[]), 4_000, Some(&second));
        assert_eq!(third.last_success, Some(4_000));
    }

    #[test]
    fn failures_are_few_and_short() {
        let long = "é".repeat(FAILURE_BYTES);
        let many: Vec<&str> = (0..20).map(|_| long.as_str()).collect();
        let record = Record::of(&verdict(false, &many), 1, None);
        assert_eq!(record.failures.len(), FAILURES);
        for failure in &record.failures {
            assert!(failure.len() <= FAILURE_BYTES && failure.chars().all(|c| c == 'é'));
        }
    }

    #[tokio::test]
    async fn a_record_is_written_replaced_and_read_back() {
        let dir = std::env::temp_dir().join(format!("hashtally-record-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let archive = DirArchive::open(dir.join("archive")).expect("an archive");
        std::fs::create_dir_all(&dir).expect("a directory");
        let scratch = dir.join("record.json");
        assert_eq!(read(&archive, &scratch).await, Ok(None), "none yet");
        let record = Record::of(&verdict(true, &[]), 1_700_000_000, None);
        write(&archive, &scratch, &record).await.expect("written");
        assert_eq!(read(&archive, &scratch).await, Ok(Some(record.clone())));
        let failed = Record::of(&verdict(false, &["x"]), 1_700_600_000, Some(&record));
        write(&archive, &scratch, &failed).await.expect("replaced");
        assert_eq!(read(&archive, &scratch).await, Ok(Some(failed)));
        assert!(!scratch.exists(), "the scratch file is gone");
        // A record of a format this build does not know is an error, not a
        // drill that never ran.
        std::fs::write(&scratch, br#"{"format":2}"#).expect("a file");
        archive.put(KEY, &scratch).await.expect("put");
        let why = read(&archive, &scratch).await.unwrap_err();
        assert!(why.contains("not one") || why.contains("format"), "{why}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
