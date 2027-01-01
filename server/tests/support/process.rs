//! The server binary as a process.

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde_json::Value;

use super::credentials::ClientFiles;

pub const BINARY: &str = env!("CARGO_BIN_EXE_hashtally-server");

/// A server process, and the lines it writes. Dropping it kills it.
pub struct Server {
    pub child: Child,
    pub addr: SocketAddr,
    lines: Arc<Mutex<Vec<String>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Server {
    /// Start the binary, and wait until it says it listens.
    pub fn spawn<S: AsRef<OsStr>>(args: impl IntoIterator<Item = S>, env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(BINARY)
            .args(args)
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the server starts");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (send, listening) = std::sync::mpsc::channel();
        let streams: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        let readers = streams
            .into_iter()
            .map(|stream| {
                let (lines, send) = (lines.clone(), send.clone());
                thread::spawn(move || {
                    for line in BufReader::new(stream).lines().map_while(Result::ok) {
                        if let Ok(event) = serde_json::from_str::<Value>(&line)
                            && event["event"] == "listening"
                            && let Some(addr) = event["addr"].as_str().and_then(|a| a.parse().ok())
                        {
                            let _ = send.send(addr);
                        }
                        lines
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .push(line);
                    }
                })
            })
            .collect();
        let addr = listening
            .recv_timeout(Duration::from_secs(90))
            .unwrap_or_else(|_| {
                let _ = child.kill();
                let lines = lines.lock().unwrap_or_else(PoisonError::into_inner);
                panic!("the server did not listen:\n{}", lines.join("\n"))
            });
        Self {
            child,
            addr,
            lines,
            readers,
        }
    }

    /// Start a node over the catalog of `scratch`, made with one reference if
    /// it is not there, with the files `files` and the flags `extra`.
    pub fn start(scratch: &Path, files: &ClientFiles, extra: &[&str]) -> Self {
        let dir = scratch.join("catalog");
        if !dir.exists() {
            super::refs::seed(&dir);
        }
        let mut args: Vec<&OsStr> = vec!["--dir".as_ref(), dir.as_ref()];
        args.extend(["--listen", "127.0.0.1:0", "--search-threads", "2"].map(OsStr::new));
        args.extend(["--poll-ms", "60000"].map(OsStr::new));
        for (flag, path) in [
            ("--tls-cert", &files.cert),
            ("--tls-key", &files.key),
            ("--tokens", &files.tokens),
        ] {
            args.extend([OsStr::new(flag), path.as_ref()]);
        }
        args.extend(extra.iter().map(OsStr::new));
        Self::spawn(args, &[])
    }

    /// The lines the process has written so far.
    pub fn lines(&self) -> Vec<String> {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// [`Server::lines`] as one text.
    pub fn log(&self) -> String {
        self.lines().join("\n")
    }

    /// Send the signal `name` (`-HUP`, `-TERM`).
    pub fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(sent.success());
    }

    /// Kill it, and wait until it and the readers of its output have ended.
    pub fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}
