//! Membership changes: what the admin routes ask of a node of a group.
//!
//! A group's members change one at a time, and only through its leader:
//!
//! - **Add** ([`Admin::put`]): a node that is not a member becomes a **learner**
//!   at the address given. It receives the log and takes no part in a quorum,
//!   so a node that is far behind, or never comes, costs the group nothing. Where
//!   the node already is a member, the address is set, which is how a member that
//!   moved is told where to be reached; at the address it has already, nothing
//!   changes.
//! - **Promote** ([`Admin::promote`]): a learner becomes a voter once the
//!   leader's log says it has caught up to within a number of entries (a voter
//!   that is behind holds up the commit of every write that needs it for its
//!   quorum). A voter is promoted already: nothing changes.
//! - **Remove** ([`Admin::remove`]): a member, voter or learner, leaves the
//!   group (not as a learner: gone from the membership). The last voter cannot
//!   leave. A node that is not a member is removed already: nothing changes.
//!
//! Each is **idempotent**: what it asks for may already be so, and that is an
//! answer (`false`: nothing changed), not an error, so a request that timed out
//! is sent again without a second thought.
//!
//! # One change at a time
//!
//! A change is refused ([`Refused::InProgress`]) while another is under way,
//! not queued behind it. Three things say one is: another request is being served
//! by this node (a lock tried, never waited for), the membership entry in effect
//! is not yet committed (the leader's own change, or one its predecessor left in
//! the log), or the membership is a joint one (these calls never make one, as
//! each moves a single voter; it is a group another tool left between the two
//! steps of a change, and it is reported and not added to, as it was found).
//! openraft checks the same itself (`InProgress`) and the change is made only if
//! the membership is still the one this request looked at (`Precondition::
//! LastMembershipLogId`), so a change that slipped in from another node's request
//! cannot be overwritten. A change that does not commit within a wait (a quorum
//! is not answering) is answered [`Refused::Timeout`]; it is in the log and takes
//! effect when a quorum is back, and until it does every other change is refused.
//!
//! Voter changes move one voter at a time, so openraft proves every old quorum
//! meets every new one and writes the new membership as a single entry: no
//! joint configuration is made by these calls.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use openraft::errors::{ChangeMembershipError, ClientWriteError, RaftError};
use openraft::impls::BasicNode;
use openraft::metrics::RaftMetrics;
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{ChangeMembers, Precondition, ServerState};
use serde::Serialize;
use tokio::sync::Mutex;

use super::{LogId, Raft, TypeConfig};
use crate::auth::Role;
use crate::log::Log;

/// How long a change may take to commit before the request is answered that it
/// has not (it goes on in the log).
pub(crate) const CHANGE_WAIT: Duration = Duration::from_secs(30);

/// How long, after a change was answered, the node waits for its own metrics to
/// show it committed, so that the next request finds the membership settled.
const SETTLE: Duration = Duration::from_secs(2);

/// How many entries behind the leader's log a learner may be and still be
/// promoted, unless the request says otherwise: what openraft's own
/// `replication_lag_threshold` is.
pub(crate) const MAX_LAG: u64 = 1_000;

/// A member as the node sees it.
#[derive(Debug, Serialize)]
pub(crate) struct Member {
    pub(crate) id: u64,
    /// The peer address the others reach it at.
    pub(crate) addr: String,
    /// `voter` or `learner`.
    pub(crate) role: &'static str,
    /// On the leader: the last log position the member is known to have.
    pub(crate) matched: Option<u64>,
    /// On the leader: how many entries it is behind the leader's last.
    pub(crate) lag: Option<u64>,
}

/// The group's membership as this node knows it.
#[derive(Debug, Serialize)]
pub(crate) struct Roster {
    /// The node that answers.
    pub(crate) node: u64,
    /// The leader it knows of.
    pub(crate) leader: Option<u64>,
    /// The log position of the entry that holds the membership in effect.
    pub(crate) log_index: Option<u64>,
    /// The membership in effect is committed and is not a joint one: no change
    /// is under way, and the next may be made.
    pub(crate) settled: bool,
    pub(crate) members: Vec<Member>,
}

/// What a member of the leader's replication looks like to a status: how far
/// each other node has matched the leader's log.
#[derive(Debug, Serialize)]
pub(crate) struct Replica {
    pub(crate) node: u64,
    pub(crate) role: &'static str,
    /// The last log position the leader knows it has; `null` while it has none
    /// of the log.
    pub(crate) matched: Option<u64>,
    /// Entries behind the leader's last.
    pub(crate) lag: u64,
}

/// Why a change was not made.
#[derive(Debug)]
pub(crate) enum Refused {
    /// This node is not the leader: who it knows to be, if it knows.
    NotLeader(Option<u64>),
    /// Another change is under way.
    InProgress,
    /// The membership is joint: a change made by other means was cut short.
    Joint,
    /// The leader has not yet committed an entry of its own term (it was
    /// elected a moment ago): try again.
    LeaderNotReady,
    /// The node is not a member.
    NotAMember,
    /// The learner is not within `max_lag` entries of the leader's log:
    /// `lag` if the leader has heard of it at all.
    NotCaughtUp { lag: Option<u64>, max_lag: u64 },
    /// The change would leave the group no voter.
    LastVoter,
    /// The address is another member's.
    AddressTaken(u64),
    /// The entry was written and the leader changed before it committed: not
    /// known whether it did.
    Discarded,
    /// The change did not commit within the wait: it is in the log.
    Timeout,
    /// openraft stopped.
    Stopped(String),
    /// The change could not be made.
    Failed(String),
}

/// What the node knows of its membership at one moment, taken in one look.
struct View {
    leader: Option<u64>,
    leading: bool,
    log_id: Option<LogId>,
    committed: bool,
    joint: bool,
    nodes: BTreeMap<u64, String>,
    voters: BTreeSet<u64>,
    last: Option<u64>,
    /// On the leader: what each node has matched.
    matched: Option<BTreeMap<u64, Option<u64>>>,
}

impl View {
    fn of(metrics: &RaftMetrics<TypeConfig>) -> Self {
        let stored = &metrics.membership_config;
        let membership = stored.membership();
        Self {
            leader: metrics.current_leader,
            leading: metrics.state == ServerState::Leader,
            log_id: *stored.log_id(),
            committed: metrics.committed_membership_config.log_id() == stored.log_id(),
            joint: membership.get_joint_config().len() > 1,
            nodes: membership
                .nodes()
                .map(|(&id, node)| (id, node.addr.clone()))
                .collect(),
            voters: membership.voter_ids().collect(),
            last: metrics.last_log_index,
            matched: metrics.replication.as_ref().map(|replication| {
                replication
                    .iter()
                    .map(|(&id, matched)| (id, matched.map(|m| m.index)))
                    .collect()
            }),
        }
    }

    fn role(&self, id: u64) -> &'static str {
        if self.voters.contains(&id) {
            "voter"
        } else {
            "learner"
        }
    }

    /// Entries behind the leader's last the node `id` is, as the leader sees
    /// it; `None` where this node does not lead or has not heard of it.
    fn lag(&self, id: u64) -> Option<u64> {
        let matched = *self.matched.as_ref()?.get(&id)?;
        matched.map(|matched| lag(self.last, Some(matched)))
    }

    fn address_taken(&self, id: u64, addr: &str) -> Option<u64> {
        self.nodes
            .iter()
            .find(|&(&other, at)| other != id && at == addr)
            .map(|(&other, _)| other)
    }
}

/// How many entries a node that has matched `matched` is behind a log that ends
/// at `last`; one that matched nothing is behind them all.
pub(crate) fn lag(last: Option<u64>, matched: Option<u64>) -> u64 {
    match (last, matched) {
        (Some(last), Some(matched)) => last.saturating_sub(matched),
        (Some(last), None) => last + 1,
        (None, _) => 0,
    }
}

/// What each node other than this has matched, on the leader: the members the
/// leader replicates to, voters and learners.
pub(crate) fn replicas(metrics: &RaftMetrics<TypeConfig>) -> Option<Vec<Replica>> {
    let replication = metrics.replication.as_ref()?;
    let membership = metrics.membership_config.membership();
    let last = metrics.last_log_index;
    Some(
        replication
            .iter()
            .map(|(&node, matched)| {
                let matched = matched.map(|m| m.index);
                Replica {
                    node,
                    role: if membership.voter_ids().any(|id| id == node) {
                        "voter"
                    } else {
                        "learner"
                    },
                    matched,
                    lag: lag(last, matched),
                }
            })
            .collect(),
    )
}

/// Whether a membership change is under way: the entry that holds the
/// membership in effect is not committed, or the membership is a joint one.
pub(crate) fn changing(metrics: &RaftMetrics<TypeConfig>) -> bool {
    let stored = &metrics.membership_config;
    metrics.committed_membership_config.log_id() != stored.log_id()
        || stored.membership().get_joint_config().len() > 1
}

/// A node's way to change the membership of its group: see the [module](self).
pub(crate) struct Admin {
    node: u64,
    raft: Raft,
    /// Held while a request of this node changes the membership.
    busy: Mutex<()>,
    /// How long a change may take to commit.
    wait: Duration,
    /// Changes made: counted when they are committed.
    changes: AtomicU64,
    log: Log,
}

impl std::fmt::Debug for Admin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admin")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl Admin {
    pub(crate) fn new(node: u64, raft: &Raft, log: Log) -> Self {
        Self::waiting(node, raft, log, CHANGE_WAIT)
    }

    /// An `Admin` whose changes wait `wait` for their commit.
    pub(crate) fn waiting(node: u64, raft: &Raft, log: Log, wait: Duration) -> Self {
        Self {
            node,
            raft: raft.clone(),
            busy: Mutex::new(()),
            wait,
            changes: AtomicU64::new(0),
            log,
        }
    }

    /// Membership changes committed through this node.
    pub(crate) fn changes(&self) -> u64 {
        self.changes.load(Relaxed)
    }

    fn view(&self) -> View {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        View::of(&metrics)
    }

    /// The membership as this node knows it, with each member's place in the
    /// leader's log where this node leads.
    pub(crate) fn members(&self) -> Roster {
        let view = self.view();
        let members = view
            .nodes
            .iter()
            .map(|(&id, addr)| {
                let (matched, behind) = match &view.matched {
                    None => (None, None),
                    Some(_) if id == self.node => (view.last, Some(0)),
                    Some(matched) => {
                        let matched = matched.get(&id).copied().flatten();
                        (matched, Some(lag(view.last, matched)))
                    }
                };
                Member {
                    id,
                    addr: addr.clone(),
                    role: view.role(id),
                    matched,
                    lag: behind,
                }
            })
            .collect();
        Roster {
            node: self.node,
            leader: view.leader,
            log_index: view.log_id.map(|id| id.index),
            settled: view.committed && !view.joint,
            members,
        }
    }

    /// The membership this node may change: it leads, and the membership in
    /// effect is committed and not joint.
    fn settled(&self) -> Result<View, Refused> {
        let view = self.view();
        if !view.leading {
            return Err(Refused::NotLeader(view.leader.filter(|&l| l != self.node)));
        }
        if !view.committed {
            return Err(Refused::InProgress);
        }
        if view.joint {
            return Err(Refused::Joint);
        }
        Ok(view)
    }

    /// Make `id` a member at `addr`: a learner if it is none, at the address
    /// otherwise. `false` if it is one there already.
    pub(crate) async fn put(&self, id: u64, addr: &str) -> Result<bool, Refused> {
        let _busy = self.busy.try_lock().map_err(|_| Refused::InProgress)?;
        let view = self.settled()?;
        let node = BasicNode::new(addr);
        let (edit, what) = match view.nodes.get(&id) {
            Some(at) if at == addr => return Ok(false),
            Some(_) => (
                ChangeMembers::SetNodes(BTreeMap::from([(id, node)])),
                "address",
            ),
            None => (
                ChangeMembers::AddNodes(BTreeMap::from([(id, node)])),
                "learner",
            ),
        };
        if let Some(other) = view.address_taken(id, addr) {
            return Err(Refused::AddressTaken(other));
        }
        self.change(edit, &view, what, id).await?;
        Ok(true)
    }

    /// Make the learner `id` a voter, if the leader's log says it is within
    /// `max_lag` entries of its own. `false` if it is a voter already.
    pub(crate) async fn promote(&self, id: u64, max_lag: u64) -> Result<bool, Refused> {
        let _busy = self.busy.try_lock().map_err(|_| Refused::InProgress)?;
        let view = self.settled()?;
        if !view.nodes.contains_key(&id) {
            return Err(Refused::NotAMember);
        }
        if view.voters.contains(&id) {
            return Ok(false);
        }
        let behind = view.lag(id);
        if behind.is_none_or(|behind| behind > max_lag) {
            return Err(Refused::NotCaughtUp {
                lag: behind,
                max_lag,
            });
        }
        let edit = ChangeMembers::AddVoterIds(BTreeSet::from([id]));
        self.change(edit, &view, "promoted", id).await?;
        Ok(true)
    }

    /// Take `id` out of the membership. `false` if it is not a member.
    pub(crate) async fn remove(&self, id: u64) -> Result<bool, Refused> {
        let _busy = self.busy.try_lock().map_err(|_| Refused::InProgress)?;
        let view = self.settled()?;
        if !view.nodes.contains_key(&id) {
            return Ok(false);
        }
        let (edit, what) = if view.voters.contains(&id) {
            if view.voters.len() == 1 {
                return Err(Refused::LastVoter);
            }
            (
                ChangeMembers::RemoveVoters(BTreeSet::from([id])),
                "removed voter",
            )
        } else {
            (
                ChangeMembers::RemoveNodes(BTreeSet::from([id])),
                "removed learner",
            )
        };
        self.change(edit, &view, what, id).await?;
        Ok(true)
    }

    /// Write `edit` if the membership is still `view`'s, and wait for it to
    /// commit.
    async fn change(
        &self,
        edit: ChangeMembers<u64, BasicNode>,
        view: &View,
        what: &'static str,
        id: u64,
    ) -> Result<(), Refused> {
        let guard = [Precondition::LastMembershipLogId {
            last_membership_log_id: view.log_id,
        }];
        let wrote = tokio::time::timeout(
            self.wait,
            self.raft.change_membership_if(edit, false, guard),
        )
        .await;
        let done = match wrote {
            Err(_) => return Err(Refused::Timeout),
            Ok(Err(e)) => return Err(refused(e)),
            Ok(Ok(done)) => done,
        };
        // The answer comes when the entry is applied; the node's metrics catch
        // up a moment later, and the next request must not find them behind.
        let index = done.log_id.index;
        let _ = self
            .raft
            .wait(Some(SETTLE))
            .metrics(
                |m| {
                    m.committed_membership_config.log_id().map(|l| l.index) >= Some(index)
                        && m.membership_config.log_id().map(|l| l.index)
                            == m.committed_membership_config.log_id().map(|l| l.index)
                },
                "the membership change is committed",
            )
            .await;
        self.changes.fetch_add(1, Relaxed);
        self.log.info(
            "membership_changed",
            &[
                ("role", Role::Admin.name().into()),
                ("change", what.into()),
                ("member", id.into()),
                ("index", index.into()),
            ],
        );
        Ok(())
    }
}

/// openraft's refusal of a change as ours.
fn refused(e: RaftError<TypeConfig, ClientWriteError<TypeConfig>>) -> Refused {
    let e = match e {
        RaftError::APIError(e) => e,
        RaftError::Fatal(e) => return Refused::Stopped(e.to_string()),
    };
    match e {
        ClientWriteError::ForwardToLeader(forward) => Refused::NotLeader(forward.leader_id),
        ClientWriteError::LogEntryDiscarded(_) => Refused::Discarded,
        // The membership changed between the look and the write.
        ClientWriteError::PreconditionFailed(_) => Refused::InProgress,
        ClientWriteError::ChangeMembershipError(e) => match e {
            ChangeMembershipError::InProgress(_) => Refused::InProgress,
            ChangeMembershipError::UncommittedLeaderLog(_) => Refused::LeaderNotReady,
            ChangeMembershipError::EmptyMembership(_) => Refused::LastVoter,
            ChangeMembershipError::LearnerNotFound(_) => Refused::NotAMember,
            other => Refused::Failed(other.to_string()),
        },
    }
}
