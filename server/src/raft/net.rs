//! The peer transport: openraft's network over mutual TLS.
//!
//! Every node listens on a **peer port** (`--peer-listen`) and dials the others
//! at the addresses in the membership. Everything that passes is a [frame](wire)
//! in a TLS 1.3 connection that both ends have authenticated against the
//! group's authority ([`tls`]). What passes is what openraft sends: append
//! entries and heartbeats, votes (and pre-votes), a leadership transfer, and
//! a checkpoint as a snapshot, and the one thing that is not openraft's: the
//! writes a follower forwards to the leader ([`forward`]).
//!
//! # Connections
//!
//! A connection is made for one purpose, which its hello says, and is used by
//! one thing at a time, so that a request is answered by the next frame
//! back and nothing needs an id:
//!
//! - a **replication** connection per peer and leader, which carries the
//!   append requests of log replication, pipelined, and the votes of an
//!   election between them;
//! - a **heartbeat** connection of its own, so that a heartbeat is never held
//!   behind a request of a megabyte, as openraft asks for;
//! - a **snapshot** connection for the copy of a checkpoint, so that gigabytes
//!   of files never stand in front of either;
//! - a **forward** connection from a follower to the leader, the one kind that
//!   is shared: it carries the writes of every client of the follower at once,
//!   each with an id of its own (see below).
//!
//! A connection stays open between uses and is handed on: a link that is done
//! with one that is whole gives it to the peer's small pool, and a link that
//! needs one (a vote, a replication stream of the next leader) takes it before
//! it dials. One that was left with a request unanswered, a request half
//! written or a failure is closed, never reused. TCP keep-alive (Linux)
//! finds a peer that vanished without a close in about 25 s; a connection no
//! one used for a minute is closed rather than trusted. Every voter keeps two idle
//! to each other voter, so that an election does not begin with a dial; see
//! [`ready`].
//!
//! Each end splits a connection into a reading and a writing task, so that a
//! request that is being written never stops its answers from being read
//! (and the other way round: neither end can wait for the other to read
//! before it reads).
//!
//! # Forwarded writes
//!
//! A write that reaches a follower goes to the leader over a forward connection
//! and the leader's answer comes back as the follower's own. Many writes are in
//! flight on the one connection, so it is the exception to "a reply is the next
//! frame": a request is an id and the body of a `/v1/refs:batch` (the follower
//! hands over the bytes it read, and the leader decodes them again before it
//! appends anything), and the reply names the id and says, for each operation,
//! what it did and at which log position, or why it was refused (not the leader,
//! discarded in a change of leader, bad, too large, failed). The connection is
//! dialed when a write needs it, and closed when the leader changes or goes
//! silent for `--peer-timeout-ms`; see [`forward`].
//!
//! # Append requests
//!
//! openraft hands its network a stream of append requests and expects a
//! stream of answers, in the order of the requests. This transport
//! pipelines: a request is written as soon as openraft has made it, without
//! waiting for the answer to the one before, as long as the requests in flight
//! stay within a window of a number of requests and of bytes
//! (`--peer-window`, `--peer-window-bytes`). openraft reads the log for a
//! request when the stream is asked for one, so the window is what bounds the
//! memory a slow follower costs the leader: it is not asked for the next while
//! the window is full. The follower feeds the requests to openraft's own
//! pipeline, which answers in order after each one is on disk.
//!
//! When the follower answers a request with a conflict or a higher vote it
//! ends the stream and closes the connection, since the requests behind it
//! are no longer to be answered; the leader opens another for the next
//! attempt.
//!
//! # Checkpoints
//!
//! openraft's snapshot is a pinned directory, not bytes (see
//! [`StateMachine`](super::StateMachine)); the [`copy`] module sends it file by
//! file, verifies it and resumes it after a cut, and then asks the follower's
//! openraft to install it.
//!
//! # What a peer may do
//!
//! A peer that has a certificate of the group's authority is a member as far as
//! this module goes: it may append, vote, and send a checkpoint. Which
//! members the group has is the membership's business, not the transport's.

pub(crate) mod append;
pub(crate) mod client;
pub(crate) mod copy;
pub(crate) mod forward;
pub(crate) mod ready;
pub(crate) mod server;
pub(crate) mod tls;
pub(crate) mod wire;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::task::AbortHandle;

use crate::config::GroupConfig;
use crate::log::Log;
use crate::metrics::Histogram;
use crate::release::{self, Level, PeerRelease};
use tls::Tls;

/// How long a connection that no one used is trusted: past it a link dials
/// anew rather than send a request into a connection the other end may have
/// closed.
pub(crate) const IDLE: Duration = Duration::from_secs(60);

/// How long an end waits for the next frame of a connection nothing is
/// expected of before it closes it: five times the time a link trusts one.
pub(crate) const SERVER_IDLE: Duration = Duration::from_secs(300);

/// How long the handshake of a connection may take, hello included.
pub(crate) const HANDSHAKE: Duration = Duration::from_secs(5);

/// The tunables of the transport.
#[derive(Clone, Debug)]
pub(crate) struct Options {
    /// Dialing a peer, handshake included.
    pub(crate) connect_timeout: Duration,
    /// A peer silent for this long while a request waits is given up on.
    pub(crate) timeout: Duration,
    /// Append requests in flight to a peer.
    pub(crate) window: usize,
    /// Bytes of append requests in flight to a peer, one request over.
    pub(crate) window_bytes: usize,
    /// Bytes a second a checkpoint is sent at; 0 for no limit.
    pub(crate) copy_rate: u64,
}

impl Options {
    pub(crate) fn of(group: &GroupConfig) -> Self {
        Self {
            connect_timeout: group.connect_timeout,
            timeout: group.timeout,
            window: group.window,
            window_bytes: group.window_bytes,
            copy_rate: group.copy_rate,
        }
    }
}

impl Default for Options {
    fn default() -> Self {
        Self::of(&GroupConfig::new(
            0,
            ([127, 0, 0, 1], 0).into(),
            std::collections::BTreeMap::new(),
            std::path::PathBuf::default(),
            std::path::PathBuf::default(),
            std::path::PathBuf::default(),
        ))
    }
}

/// What the dialing and the accepting side of a node share.
#[derive(Debug)]
pub(crate) struct Net {
    /// This node's id, which its hellos carry.
    pub(crate) node: u64,
    pub(crate) tls: Tls,
    pub(crate) options: Options,
    pub(crate) stats: Stats,
    /// The releases this node runs beside: what its hellos say, which peers it
    /// takes, and what it has seen of each.
    pub(crate) versions: Versions,
    pub(crate) log: Log,
}

/// What a node knows of the releases of its peers, and the rule for taking
/// them (see [`crate::release`]).
///
/// Every hello, dialed or accepted, says the release of the node that sent
/// it, and is noted here by node: that is how `/status` tells an operator which
/// nodes run which release during an upgrade, and how the leader's
/// `finalize` knows it has asked each member (see `Admin::finalize`). A hello
/// that the rule refuses is noted too, and counted.
#[derive(Debug)]
pub(crate) struct Versions {
    /// The level this node writes at, which a finalized group raises.
    pub(crate) level: Level,
    /// The release this node says in its hello: [`release::RELEASE`], except in a
    /// test that makes a node of another.
    pub(crate) release: u16,
    seen: Mutex<BTreeMap<u64, Seen>>,
    /// Hellos refused for a gap of more than one release.
    refused_gap: AtomicU64,
    /// Hellos refused for a release below the level of a finalized group.
    refused_level: AtomicU64,
}

/// The most peers whose releases are noted: a group has a handful of nodes, and
/// a hello says its node's id, so a table that took every id would grow with
/// whoever holds a certificate of the group's authority.
const MAX_SEEN: usize = 64;

#[derive(Clone, Copy, Debug)]
struct Seen {
    release: u16,
    at: Instant,
}

impl Versions {
    /// A node of this build's release, at `level`.
    pub(crate) fn new(level: Level) -> Self {
        Self::of_release(level, release::RELEASE)
    }

    /// A node that says it is of release `release`.
    pub(crate) fn of_release(level: Level, release: u16) -> Self {
        Self {
            level,
            release,
            seen: Mutex::new(BTreeMap::new()),
            refused_gap: AtomicU64::new(0),
            refused_level: AtomicU64::new(0),
        }
    }

    /// Note that `node` says it is of release `peer`, and say whether this node
    /// takes it.
    ///
    /// # Errors
    ///
    /// The refusal, counted, for a release that is not taken.
    pub(crate) fn admit(&self, node: u64, peer: u16) -> Result<(), release::Refusal> {
        {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            if seen.len() < MAX_SEEN || seen.contains_key(&node) {
                seen.insert(
                    node,
                    Seen {
                        release: peer,
                        at: Instant::now(),
                    },
                );
            }
        }
        let verdict = release::admits(self.release, self.level.get(), peer);
        match verdict {
            Err(release::Refusal::Gap) => self.refused_gap.fetch_add(1, Relaxed),
            Err(release::Refusal::BelowLevel(_)) => self.refused_level.fetch_add(1, Relaxed),
            Ok(()) => 0,
        };
        verdict
    }

    /// The release each peer last said, by node.
    pub(crate) fn peers(&self) -> Vec<PeerRelease> {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(&node, seen)| PeerRelease {
                node,
                release: seen.release,
                seen_ms_ago: u64::try_from(seen.at.elapsed().as_millis()).unwrap_or(u64::MAX),
            })
            .collect()
    }

    /// The text of `/metrics`: each peer's release, and the hellos refused.
    pub(crate) fn render(&self, out: &mut String) {
        let peers = self.peers();
        if !peers.is_empty() {
            out.push_str(
                "# HELP hashtally_peer_release The release the peer said it is of, in its last hello to or from this node.\n# TYPE hashtally_peer_release gauge\n",
            );
            for peer in peers {
                let _ = writeln!(
                    out,
                    "hashtally_peer_release{{node=\"{}\"}} {}",
                    peer.node, peer.release
                );
            }
        }
        out.push_str(
            "# HELP hashtally_peer_hellos_refused_total Peer connections refused for their release: more than one away from this node's, or below the level of a finalized group.\n# TYPE hashtally_peer_hellos_refused_total counter\n",
        );
        for (reason, count) in [
            ("gap", &self.refused_gap),
            ("below_level", &self.refused_level),
        ] {
            let _ = writeln!(
                out,
                "hashtally_peer_hellos_refused_total{{reason=\"{reason}\"}} {}",
                count.load(Relaxed)
            );
        }
    }
}

/// Counters of what the transport did, for `/metrics`.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) dialed: AtomicU64,
    pub(crate) dial_failures: AtomicU64,
    pub(crate) accepted: AtomicU64,
    pub(crate) appends_sent: AtomicU64,
    pub(crate) append_bytes_sent: AtomicU64,
    pub(crate) appends_received: AtomicU64,
    pub(crate) append_bytes_received: AtomicU64,
    pub(crate) snapshots_sent: AtomicU64,
    pub(crate) snapshot_files_sent: AtomicU64,
    pub(crate) snapshot_files_skipped: AtomicU64,
    pub(crate) snapshot_bytes_sent: AtomicU64,
    pub(crate) snapshots_installed: AtomicU64,
    pub(crate) snapshot_files_received: AtomicU64,
    pub(crate) snapshot_bytes_received: AtomicU64,
    pub(crate) snapshot_faults: AtomicU64,
    /// Writes this node sent to the leader, the ones that got no answer from
    /// it (the leader could not be reached, or the connection broke or fell
    /// silent), and the round trip of each.
    pub(crate) forwards_sent: AtomicU64,
    pub(crate) forward_failures: AtomicU64,
    pub(crate) forward: Histogram,
    /// Writes this node took from a follower, and the ones it refused.
    pub(crate) forwards_received: AtomicU64,
    pub(crate) forwards_refused: AtomicU64,
}

impl Stats {
    /// The counters in the Prometheus text format.
    pub(crate) fn render(&self, out: &mut String) {
        let counters: [(&str, &str, &AtomicU64); 15] = [
            (
                "hashtally_peer_connections_dialed_total",
                "Connections made to peers.",
                &self.dialed,
            ),
            (
                "hashtally_peer_dial_failures_total",
                "Connections to peers that failed to open.",
                &self.dial_failures,
            ),
            (
                "hashtally_peer_connections_accepted_total",
                "Connections peers made to this node.",
                &self.accepted,
            ),
            (
                "hashtally_peer_appends_sent_total",
                "Append requests sent to peers.",
                &self.appends_sent,
            ),
            (
                "hashtally_peer_append_bytes_sent_total",
                "Bytes of append requests sent to peers.",
                &self.append_bytes_sent,
            ),
            (
                "hashtally_peer_appends_received_total",
                "Append requests received from peers.",
                &self.appends_received,
            ),
            (
                "hashtally_peer_append_bytes_received_total",
                "Bytes of append requests received from peers.",
                &self.append_bytes_received,
            ),
            (
                "hashtally_peer_snapshots_sent_total",
                "Checkpoints sent to peers and installed by them.",
                &self.snapshots_sent,
            ),
            (
                "hashtally_peer_snapshot_files_sent_total",
                "Checkpoint files sent to peers.",
                &self.snapshot_files_sent,
            ),
            (
                "hashtally_peer_snapshot_files_skipped_total",
                "Checkpoint files a peer held whole already.",
                &self.snapshot_files_skipped,
            ),
            (
                "hashtally_peer_snapshot_bytes_sent_total",
                "Bytes of checkpoint files sent to peers.",
                &self.snapshot_bytes_sent,
            ),
            (
                "hashtally_peer_snapshots_installed_total",
                "Checkpoints received from peers and installed.",
                &self.snapshots_installed,
            ),
            (
                "hashtally_peer_snapshot_files_received_total",
                "Checkpoint files received from peers.",
                &self.snapshot_files_received,
            ),
            (
                "hashtally_peer_snapshot_bytes_received_total",
                "Bytes of checkpoint files received from peers.",
                &self.snapshot_bytes_received,
            ),
            (
                "hashtally_peer_snapshot_faults_total",
                "Checkpoints received that failed verification.",
                &self.snapshot_faults,
            ),
        ];
        counter_lines(out, counters);
        self.render_forwards(out);
    }

    /// The counters and the histogram of writes forwarded to the leader.
    fn render_forwards(&self, out: &mut String) {
        let counters: [(&str, &str, &AtomicU64); 4] = [
            (
                "hashtally_forwarded_writes_total",
                "Writes this node sent to the leader.",
                &self.forwards_sent,
            ),
            (
                "hashtally_forward_failures_total",
                "Forwarded writes the leader did not answer: unreachable, broken or silent.",
                &self.forward_failures,
            ),
            (
                "hashtally_forwards_received_total",
                "Writes this node took from followers.",
                &self.forwards_received,
            ),
            (
                "hashtally_forwards_refused_total",
                "Writes taken from followers that were refused: not the leader, or a bad batch.",
                &self.forwards_refused,
            ),
        ];
        counter_lines(out, counters);
        self.forward.render(
            out,
            "hashtally_forward_seconds",
            "A write forwarded to the leader, from its send to the answer.",
        );
    }
}

/// Counters in the Prometheus text format.
fn counter_lines<'a>(
    out: &mut String,
    counters: impl IntoIterator<Item = (&'a str, &'a str, &'a AtomicU64)>,
) {
    for (name, help, counter) in counters {
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}",
            counter.load(Relaxed)
        );
    }
}

/// Aborts the tasks it holds when it is dropped.
#[derive(Debug, Default)]
pub(crate) struct Tasks(Vec<AbortHandle>);

impl Tasks {
    pub(crate) fn add(&mut self, handle: AbortHandle) {
        self.0.push(handle);
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

/// Ask the kernel to probe a connection that has been quiet and close it when
/// the peer does not answer: a peer that lost power sends no FIN.
#[cfg(target_os = "linux")]
pub(crate) fn keep_alive(stream: &tokio::net::TcpStream) {
    use rustix::net::sockopt;
    let _ = sockopt::set_socket_keepalive(stream, true);
    let _ = sockopt::set_tcp_keepidle(stream, Duration::from_secs(10));
    let _ = sockopt::set_tcp_keepintvl(stream, Duration::from_secs(5));
    let _ = sockopt::set_tcp_keepcnt(stream, 3);
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn keep_alive(_stream: &tokio::net::TcpStream) {}
