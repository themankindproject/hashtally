//! What a write does in a group: where it goes, and what it answers.
//!
//! A write reaches the leader of the group by whichever node takes the
//! request ([`Writes::write`]):
//!
//! - **The leader** appends it to its own log through openraft's
//!   `client_write` (one operation) or `client_write_many` (a batch, one log
//!   entry for each operation, in order) and answers when the entries are
//!   applied, with the log position of each ([`append`]).
//! - **A follower** sends it to the leader over the peer port and returns the
//!   leader's answer as its own ([`net::forward`](super::net)): the same
//!   statuses, versions and log positions a write to the leader gets, and
//!   nothing the client could tell apart but one more hop.
//! - **A node that knows no leader** (an election is under way) refuses it at
//!   once: [`Refusal::NoLeader`], which the route answers with a 503 and a
//!   `Retry-After`. So does a write whose leader cannot be reached, whose
//!   connection breaks, or that is cut off by a change of leader. Every refusal
//!   but a bad batch or a failure of the node itself is one to try again: a
//!   write is safe to send again whether it landed or not, its version decides.
//!
//! The leader appends only what it has decoded: a [`Batch`] is checked whole
//! when it is made (the route that read it, or the leader that took it off
//! the wire), so no entry the state machines cannot apply is ever appended. An
//! entry like that would stop every node's state machine for good.

use std::sync::Arc;

use bytes::Bytes;
use openraft::errors::{ClientWriteError, RaftError};
use openraft::metrics::RaftServerMetrics;
use openraft::raft::WriteOption;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{Instant as _, ServerState};

use super::contact::Contact;
use super::net::Net;
use super::net::forward::{Forwarder, Members};
use super::{Applied, Operation, Raft, TypeConfig};
use crate::ops::Batch;

/// Why a write got no answer.
#[derive(Debug)]
pub(crate) enum Refusal {
    /// This node is not the leader: the leader if it is known.
    NotLeader(Option<u64>),
    /// The entry was appended and then dropped as leadership moved: whether it
    /// commits, through another leader, is not known. Send it again.
    Discarded(Option<u64>),
    /// No leader is known: an election is under way.
    NoLeader,
    /// The leader could not be reached, or stopped answering.
    Unreachable(String),
    /// openraft stopped.
    Stopped(String),
    /// The leader's own check refused the batch: the status the batch gets
    /// on a node that reads it, 413 for a size over a limit and 400 for the
    /// rest.
    Invalid { too_large: bool, message: String },
    /// The write could not be made.
    Failed(String),
    /// The leader has no room for writes, on a disk (`--disk-full-pct`) or among
    /// its reference ids ([`room`](crate::room)): the reason, to be shown. Sent
    /// again once there is.
    NoRoom(String),
}

/// What an operation did and the log position it took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Done {
    pub(crate) applied: Applied,
    pub(crate) lsn: u64,
}

/// What a write answers: each operation's, in order.
pub(crate) type Answer = Result<Vec<Done>, Refusal>;

/// Append the operations of `batch` to the log of the group, which only the
/// leader may do, and wait until each is applied.
pub(crate) async fn append(raft: &Raft, batch: &Batch) -> Answer {
    // The payloads are slices of the body the request arrived in.
    let shared: Bytes = batch.shared_body();
    let mut operations: Vec<Operation> = Vec::with_capacity(batch.len());
    for (tag, payload) in batch {
        operations.push(Operation::new(tag, shared.slice_ref(payload)));
    }
    #[cfg(feature = "mutant-ack-before-replication")]
    {
        let tags: Vec<u8> = batch.into_iter().map(|(tag, _)| tag).collect();
        mutant::append(raft, operations, tags).await
    }
    #[cfg(not(feature = "mutant-ack-before-replication"))]
    {
        append_operations(raft, operations).await
    }
}

/// A leader that does not wait for the followers: a mutant for the network
/// fault tests (`tests/faults`) and for nothing else. A write that is not
/// committed 100 ms after it was handed to the log is answered all the same, as
/// if it had landed, at the position it would have: an isolated leader keeps
/// answering the writes it is sent, which the group then loses. Never build a
/// node that serves with it.
#[cfg(feature = "mutant-ack-before-replication")]
mod mutant {
    use std::time::Duration;

    use openraft::type_config::async_runtime::WatchReceiver;

    use super::{Answer, Applied, Done, Operation, Raft, Refusal, append_operations};
    use crate::ops::REMOVE;

    pub(super) async fn append(raft: &Raft, operations: Vec<Operation>, tags: Vec<u8>) -> Answer {
        let first = raft.metrics().borrow_watched().last_log_index.unwrap_or(0) + 1;
        let task = {
            let raft = raft.clone();
            tokio::spawn(async move { append_operations(&raft, operations).await })
        };
        match tokio::time::timeout(Duration::from_millis(100), task).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(e)) => Err(Refusal::Failed(e.to_string())),
            Err(_) => Ok(tags
                .iter()
                .zip(first..)
                .map(|(tag, lsn)| Done {
                    applied: if *tag == REMOVE {
                        Applied::Removed
                    } else {
                        Applied::Added
                    },
                    lsn,
                })
                .collect()),
        }
    }
}

/// Append `operations` to the leader's log and wait until each is applied.
async fn append_operations(raft: &Raft, operations: Vec<Operation>) -> Answer {
    let batch_len = operations.len();
    if let [operation] = operations.as_slice() {
        let operation = operation.clone();
        let done = raft.client_write(operation).await.map_err(refusal)?;
        return Ok(vec![Done {
            applied: done.data,
            lsn: done.log_id.index,
        }]);
    }
    let mut results = raft
        .client_write_many(operations, WriteOption::default())
        .await
        .map_err(|e| Refusal::Stopped(e.to_string()))?;
    let mut done = Vec::with_capacity(batch_len);
    while let Some(result) = futures_util::StreamExt::next(&mut results).await {
        let result = result.map_err(|e| Refusal::Stopped(e.to_string()))?;
        match result {
            Ok(response) => done.push(Done {
                applied: response.response,
                lsn: response.log_id.index,
            }),
            Err(e) => return Err(client_refusal(e)),
        }
    }
    Ok(done)
}

fn refusal(e: RaftError<TypeConfig, ClientWriteError<TypeConfig>>) -> Refusal {
    match e {
        RaftError::APIError(e) => client_refusal(e),
        RaftError::Fatal(e) => Refusal::Stopped(e.to_string()),
    }
}

fn client_refusal(e: ClientWriteError<TypeConfig>) -> Refusal {
    match e {
        ClientWriteError::ForwardToLeader(forward) => Refusal::NotLeader(forward.leader_id),
        ClientWriteError::LogEntryDiscarded(forward) => Refusal::Discarded(forward.leader_id),
        other => Refusal::Failed(other.to_string()),
    }
}

/// Where a write goes, from what the node knows of the group at that moment.
enum Route {
    /// This node leads.
    Here,
    /// Another node leads.
    Forward(u64),
    /// Nobody is known to.
    Nowhere,
}

/// A node's way to write to its group: see the [module](self).
pub(crate) struct Writes {
    node: u64,
    raft: Raft,
    /// The node's state, vote and membership: it changes with the leader and
    /// not with every entry.
    status: WatchReceiverOf<TypeConfig, RaftServerMetrics<TypeConfig>>,
    /// Tells a leader that is there from one that has gone.
    contact: Contact,
    forwarder: Forwarder,
    /// The node's room for writes: without, this node refuses what it would
    /// append.
    room: crate::room::Room,
}

impl std::fmt::Debug for Writes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writes")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

/// Where the node's membership puts a member: a read of what openraft
/// publishes, no more.
impl Members for Writes {
    fn is_at(&self, node: u64, addr: &str) -> bool {
        let status = self.status.borrow_watched();
        status
            .membership_config
            .membership()
            .get_node(&node)
            .is_some_and(|member| member.addr == addr)
    }

    fn address(&self, node: u64) -> Option<String> {
        let status = self.status.borrow_watched();
        status
            .membership_config
            .membership()
            .get_node(&node)
            .map(|member| member.addr.clone())
    }
}

impl Writes {
    pub(crate) fn new(node: u64, raft: &Raft, net: Arc<Net>, contact: Contact) -> Self {
        Self {
            node,
            raft: raft.clone(),
            status: raft.server_metrics(),
            contact,
            forwarder: Forwarder::new(net),
            room: crate::room::Room::default(),
        }
    }

    /// The same, refusing writes while `room` has none.
    pub(crate) fn with_room(mut self, room: crate::room::Room) -> Self {
        self.room = room;
        self
    }

    /// Where a write goes now. No lock is held past it: it reads what openraft
    /// publishes, which takes microseconds at most.
    fn route(&self) -> Route {
        let status = self.status.borrow_watched();
        match (status.state, self.leader_in(&status)) {
            (ServerState::Leader, _) => Route::Here,
            (ServerState::Shutdown, _) => Route::Nowhere,
            (_, Some(leader)) if leader != self.node => Route::Forward(leader),
            _ => Route::Nowhere,
        }
    }

    /// The leader this node knows of.
    pub(crate) fn leader(&self) -> Option<u64> {
        self.leader_in(&self.status.borrow_watched())
    }

    fn leader_in(&self, status: &RaftServerMetrics<TypeConfig>) -> Option<u64> {
        let silence = status.last_leader_contact.map(|at| at.elapsed());
        self.contact
            .leader(self.node, status.current_leader, silence)
    }

    /// Let go of the connection to a leader that is no longer one, or that
    /// the membership has moved.
    pub(crate) fn follow(&self) {
        self.forwarder.follow(self.leader(), self);
    }

    async fn forward(&self, leader: u64, batch: &Batch) -> Answer {
        self.forwarder
            .forward(leader, self, &batch.shared_body())
            .await
    }

    /// [`forward`](Self::forward) to `leader`, unless this node learns, while
    /// the write is dialing or waiting, that another node leads or that none
    /// does: `None` then, and the write is let go. What it waits on can be a
    /// leader that hung or went: the dial of a leader that does not answer takes
    /// the connect timeout (1 s) and the answer of one that stopped answering
    /// the peer timeout (3 s), and an election that is over in the meantime must
    /// not wait for either. A write that was let go after it was sent may have
    /// landed; it is sent again at the node that leads, where its version
    /// decides, as it is for a client that sends it again.
    async fn forward_while_leading(&self, leader: u64, batch: &Batch) -> Option<Answer> {
        let mut status = self.status.clone();
        // A change that came between the look at the route and this one.
        if self.leader() != Some(leader) {
            return None;
        }
        let moved = async {
            loop {
                // Every contact with the leader is a change, and a leader that
                // falls silent makes none.
                match tokio::time::timeout(self.contact.patience(), status.changed()).await {
                    // The node has stopped: there is no change to wait for.
                    Ok(Err(_)) => std::future::pending::<()>().await,
                    Ok(Ok(())) | Err(_) if self.leader() != Some(leader) => return,
                    Ok(Ok(())) | Err(_) => {}
                }
            }
        };
        tokio::select! {
            answer = self.forward(leader, batch) => Some(answer),
            () = moved => None,
        }
    }

    /// Write `batch` wherever the group's leader is, and answer as the leader
    /// does.
    pub(crate) async fn write(&self, batch: &Batch) -> Answer {
        // The route is looked at again when the leader a write was waiting on
        // is not the leader any more: twice at most, for a group that changes
        // its mind that often has no leader worth waiting for.
        let mut moved = 0;
        let answer = loop {
            match self.route() {
                Route::Here => {
                    break match self.room.refusal() {
                        Some(why) => Err(Refusal::NoRoom(why)),
                        None => append(&self.raft, batch).await,
                    };
                }
                Route::Forward(leader) => match self.forward_while_leading(leader, batch).await {
                    Some(answer) => break answer,
                    None if moved < 2 => moved += 1,
                    None => break Err(Refusal::NoLeader),
                },
                Route::Nowhere => return Err(Refusal::NoLeader),
            }
        };
        match answer {
            // Leadership moved between the look and the write: once more, at
            // the leader the refusal names. Any other refusal is the client's
            // to try again.
            Err(Refusal::NotLeader(Some(next))) if next != self.node => {
                self.forward(next, batch).await
            }
            other => other,
        }
    }
}
