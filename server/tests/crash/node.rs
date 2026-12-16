//! The server as a child process: started with the flags and environment a
//! round asks for, waited for until it listens, read for what it logs, and
//! ended with SIGKILL.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::Value;

/// How long a node may take to listen: opening a store replays its log.
const START_LIMIT: Duration = Duration::from_secs(60);

/// What a node's `store_opened` event says: where recovery left it.
#[derive(Clone, Copy, Debug, Default)]
pub struct Opened {
    /// The log position the node stands at: the last operation applied.
    pub lsn: u64,
    /// The log position of the checkpoint the store was opened at; 0 for
    /// none.
    pub checkpoint_lsn: u64,
    /// Operations of the log applied on top of the checkpoint.
    pub replayed: u64,
}

/// How to start a node.
#[derive(Debug)]
pub struct Launch {
    /// The server binary.
    pub binary: PathBuf,
    /// `--store`.
    pub store: PathBuf,
    /// `--wal`.
    pub wal: PathBuf,
    /// More flags.
    pub flags: Vec<String>,
    /// More environment, for a shim that is preloaded.
    pub env: Vec<(String, String)>,
}

/// What the reader threads saw.
enum Seen {
    /// The `listening` event, with the address.
    Listening(SocketAddr),
    /// The `store_opened` event.
    Opened(Opened),
}

/// A node running as a child process. Dropping it kills the process, so
/// that a test that fails does not leave servers behind.
#[derive(Debug)]
pub struct Node {
    /// The process.
    child: Child,
    /// What the reader threads make of the node's log, as it comes.
    events: Receiver<Seen>,
    /// Every line the node has logged, on either stream.
    lines: Arc<Mutex<Vec<String>>>,
    /// The threads that read the two streams, until the process ends.
    readers: Vec<JoinHandle<()>>,
    /// Where it listens, once it does.
    pub addr: Option<SocketAddr>,
    /// What recovery did, once it has.
    pub opened: Option<Opened>,
}

impl Node {
    /// Start the process; it is not listening yet (see [`Node::wait`]).
    pub fn spawn(launch: &Launch) -> Result<Self, String> {
        let mut command = Command::new(&launch.binary);
        command
            .arg("--store")
            .arg(&launch.store)
            .arg("--wal")
            .arg(&launch.wal)
            .args(["--listen", "127.0.0.1:0"])
            .args(&launch.flags)
            .envs(launch.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn()
            .map_err(|e| format!("starting {}: {e}", launch.binary.display()))?;
        let (send, events) = mpsc::channel();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let mut readers = Vec::new();
        let stdout = child.stdout.take().expect("stdout is piped");
        let stderr = child.stderr.take().expect("stderr is piped");
        for stream in [
            Box::new(stdout) as Box<dyn std::io::Read + Send>,
            Box::new(stderr),
        ] {
            let (send, lines) = (send.clone(), lines.clone());
            readers.push(thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    if let Ok(event) = serde_json::from_str::<Value>(&line) {
                        match event["event"].as_str() {
                            Some("listening") => {
                                if let Some(addr) =
                                    event["addr"].as_str().and_then(|a| a.parse().ok())
                                {
                                    let _ = send.send(Seen::Listening(addr));
                                }
                            }
                            Some("store_opened") => {
                                let field = |name: &str| event[name].as_u64().unwrap_or(0);
                                let _ = send.send(Seen::Opened(Opened {
                                    lsn: field("lsn"),
                                    checkpoint_lsn: field("checkpoint_lsn"),
                                    replayed: field("log_operations"),
                                }));
                            }
                            _ => {}
                        }
                    }
                    lines
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(line);
                }
            }));
        }
        Ok(Self {
            child,
            events,
            lines,
            readers,
            addr: None,
            opened: None,
        })
    }

    /// Wait until the node listens. An error says why it did not: it ended
    /// (a store it refuses to open, say) or took too long, with the end of
    /// what it logged.
    pub fn wait(&mut self) -> Result<SocketAddr, String> {
        let started = Instant::now();
        loop {
            match self.events.recv_timeout(Duration::from_millis(5)) {
                Ok(Seen::Listening(addr)) => {
                    self.addr = Some(addr);
                    return Ok(addr);
                }
                Ok(Seen::Opened(opened)) => self.opened = Some(opened),
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {}
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                // What it said before it ended may still be in the pipes.
                thread::sleep(Duration::from_millis(50));
                return Err(format!(
                    "the node ended before it listened ({status}); it logged:\n{}",
                    self.tail(20)
                ));
            }
            if started.elapsed() > START_LIMIT {
                return Err(format!(
                    "the node did not listen within {START_LIMIT:?}; it logged:\n{}",
                    self.tail(20)
                ));
            }
        }
    }

    /// Whether the process has ended, and how.
    pub fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().ok().flatten()
    }

    /// Send SIGKILL and wait for the process: nothing it has written is
    /// taken back, and nothing it has not is written. Safe to call on a
    /// process that ended already.
    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
        while let Ok(Seen::Opened(opened)) = self.events.try_recv() {
            self.opened = Some(opened);
        }
    }

    /// The last `n` lines it logged, as text.
    pub fn tail(&self, n: usize) -> String {
        let lines = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        lines[lines.len().saturating_sub(n)..].join("\n")
    }

    /// How many events named `name` it has logged.
    pub fn count(&self, name: &str) -> usize {
        let needle = format!("\"event\":\"{name}\"");
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|line| line.contains(&needle))
            .count()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The flags that make a node checkpoint, merge and roll its log far more
/// often than a deployed one would, so that a crash is likely to land in
/// each of them: checkpoints every few operations, a buffer that is flushed
/// into a segment every few references, merges joined on their own thread,
/// and log segments of a few KiB.
#[derive(Clone, Debug)]
pub struct Pressure {
    /// `--checkpoint-entries`.
    pub checkpoint_entries: u64,
    /// `--checkpoint-ms`.
    pub checkpoint_ms: u64,
    /// `--buffer-postings`.
    pub buffer_postings: u64,
    /// `--merge-limit`.
    pub merge_limit: u64,
    /// `--wal-segment-bytes`.
    pub wal_segment_bytes: u64,
}

impl Pressure {
    /// The command line flags.
    pub fn flags(&self) -> Vec<String> {
        let mut flags = Vec::new();
        for (name, value) in [
            ("--checkpoint-entries", self.checkpoint_entries),
            ("--checkpoint-ms", self.checkpoint_ms),
            ("--buffer-postings", self.buffer_postings),
            ("--merge-limit", self.merge_limit),
            ("--wal-segment-bytes", self.wal_segment_bytes),
        ] {
            flags.push(name.to_owned());
            flags.push(value.to_string());
        }
        // Few threads: a round is short, and a CI machine has few cores.
        for (name, value) in [("--search-threads", "2"), ("--io-threads", "2")] {
            flags.push(name.to_owned());
            flags.push(value.to_owned());
        }
        flags
    }
}

/// Whether `dir` holds a file that is being written: a name ending in
/// `.tmp`, which a checkpoint makes before it renames the file into place.
pub fn has_temporary(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
    })
}
