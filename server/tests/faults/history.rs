//! The history of a run: what every client did and saw, and what was done to
//! the group, one JSON object a line, for the checker (`checker/`) to read.
//!
//! Times are nanoseconds since the run began, from one monotonic clock that
//! every thread reads, so the order of two of them is the order things
//! happened in. A client that updates what it has seen (`high`) does it
//! before it takes the time of its answer, and one that reads `high` does it
//! after it takes the time of its invocation: an operation that began after
//! another was answered therefore carries a position at least the other's.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use serde_json::{Value, json};

/// The history file and its clock.
#[derive(Debug)]
pub struct History {
    started: Instant,
    out: Mutex<BufWriter<File>>,
    ids: AtomicU64,
}

impl History {
    /// Make the file and write its first line.
    pub fn create(path: &Path, meta: &Value) -> std::io::Result<Self> {
        let history = Self {
            started: Instant::now(),
            out: Mutex::new(BufWriter::with_capacity(1 << 20, File::create(path)?)),
            ids: AtomicU64::new(1),
        };
        history.push(meta);
        Ok(history)
    }

    /// Nanoseconds since the run began.
    pub fn now(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// A number nothing else in the history has.
    pub fn id(&self) -> u64 {
        self.ids.fetch_add(1, Ordering::Relaxed)
    }

    /// Append a line.
    pub fn push(&self, line: &Value) {
        let mut out = self.out.lock().unwrap_or_else(PoisonError::into_inner);
        serde_json::to_writer(&mut *out, line).expect("JSON is written to a file");
        out.write_all(b"\n").expect("the history file is written");
    }

    pub fn flush(&self) {
        let _ = self
            .out
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .flush();
    }

    /// Something that is not an operation, that the checker must report.
    pub fn problem(&self, message: &str) {
        eprintln!("PROBLEM: {message}");
        self.push(&json!({"e": "problem", "t": self.now(), "msg": message}));
    }

    /// Something the service did wrong that the driver saw for itself, under the
    /// checker's name for its kind.
    pub fn finding(&self, kind: &str, message: &str) {
        eprintln!("FINDING ({kind}): {message}");
        self.push(&json!({"e": "finding", "t": self.now(), "kind": kind, "msg": message}));
    }

    /// A node started, was killed, paused or resumed, or left the group.
    pub fn node(&self, node: u64, what: &str) {
        self.push(&json!({"e": "node", "t": self.now(), "node": node, "what": what}));
    }

    /// A fault that held from `start` to `end`: both are taken while the fault is
    /// in force, `start` after it was made and `end` before it was lifted.
    pub fn fault(&self, kind: &str, start: u64, end: u64, nodes: &[u64], detail: &str) {
        self.push(&json!({
            "e": "fault", "kind": kind, "start": start, "end": end,
            "nodes": nodes, "detail": detail,
        }));
    }
}

/// The history's first line.
pub fn meta(seed: u64, hash_base: u32, vmax: u64, nodes: &[u64], variant: &str) -> Value {
    json!({
        "e": "meta", "version": 1, "seed": seed, "hash_base": hash_base,
        "vmax": vmax, "nodes": nodes, "variant": variant,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_json_and_times_do_not_go_back() {
        let dir = std::env::temp_dir().join(format!("faults-history-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a directory");
        let path = dir.join("h.jsonl");
        let history =
            History::create(&path, &meta(7, 1000, 100, &[1, 2, 3], "unit")).expect("file");
        let a = history.now();
        let b = history.now();
        assert!(b >= a);
        assert_ne!(history.id(), history.id());
        history.node(2, "kill");
        history.fault("isolate", a, b, &[2], "the leader");
        history.flush();
        let text = std::fs::read_to_string(&path).expect("the file");
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).expect("a JSON line"))
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0]["e"], "meta");
        assert_eq!(lines[1]["what"], "kill");
        assert_eq!(lines[2]["nodes"], json!([2]));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
