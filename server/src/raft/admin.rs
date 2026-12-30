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
//!
//! # Leadership
//!
//! **Transfer** ([`Admin::transfer`]) hands leadership to a voter, the one
//! asked for or the most caught up that answers: the old leader refuses what it
//! is sent from the moment it asks for the transfer, and the voter, whose log
//! is the leader's, stands for election at once, whatever lease the others
//! hold (openraft's transfer, which only queues the request: it is asked again
//! every few milliseconds until the voter leads, as a voter whose log was a
//! step behind when it was asked ignores it). It is answered when the voter
//! leads and has committed an entry of its own term, which takes a heartbeat
//! at most; a voter that has not taken over after two election timeouts is an
//! error (the old leader may lead on). A voter that has not answered the leader
//! within an election timeout, or is far behind, is refused as the successor
//! before anything is asked of it.
//!
//! **Stopping the leader** ([`Admin::step_down`]) hands leadership off first
//! too, when a voter can take it: the others would otherwise wait out the
//! lease of a leader that has gone, and refuse writes meanwhile.
//!
//! **Removing the leader** hands leadership off first, to the most caught up
//! voter of those that remain, and then answers that the node it asked is the
//! leader ([`Refused::HandedOff`]): the removal is made by the new leader, and
//! sent again there, as any change is. openraft would make the removal and
//! step the leader down a moment later; a hand-off before the removal leaves no
//! interval in which a node that is no member leads, and a removal that cannot
//! be followed by a successor (none answering) is refused with nothing changed.
//!
//! **Removing a voter** is refused while the voters that would remain are not
//! reachable by a majority: with two of three voters answering, taking out a
//! third that is down is fine (two of two remain), and taking out one of those
//! that answer is not (one of two would). A voter is reachable if it
//! acknowledged the leader's heartbeat within an election timeout (the
//! leader always is). A learner takes no part in a quorum and is removed
//! whatever it answers.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use openraft::errors::{ChangeMembershipError, ClientWriteError, RaftError};
use openraft::impls::BasicNode;
use openraft::metrics::RaftMetrics;
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{ChangeMembers, Instant as _, Precondition, ServerState};
use serde::Serialize;
use tokio::sync::Mutex;

use super::contact::Contact;
use super::net::{Net, client};
use super::{LogId, Operation, Raft, TypeConfig};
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

/// How often a transfer that has not taken is asked for again, while the first
/// ask is within its window.
const RETRIGGER: Duration = Duration::from_millis(20);

/// How long a node may have been silent to the leader and still be taken for
/// reachable, and how long a transfer waits for its voter to lead, unless
/// the node's timers say otherwise (see [`Admin::timed`]).
const REACH: Duration = Duration::from_millis(750);
const TRANSFER_WAIT: Duration = Duration::from_secs(3);

/// How long a checkpoint asked for may take before the request is answered
/// that it has not (it goes on).
pub(crate) const CHECKPOINT_WAIT: Duration = Duration::from_secs(600);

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
    /// The node is a member and not a voter, where a voter is needed (a
    /// leader's successor).
    NotAVoter,
    /// The node has not answered the leader for `silent` (never, since the
    /// leader was elected, for `None`): it is not asked to lead.
    Silent { silent: Option<Duration> },
    /// No voter but this node answers the leader and is near enough to its log
    /// to take over.
    NoSuccessor,
    /// The voter did not take over within the wait: who leads now, as this
    /// node sees it (this node, if it went on).
    NotTransferred(Option<u64>),
    /// The voters that would remain are not answering by a majority.
    QuorumUnreachable { reachable: usize, needed: usize },
    /// This node was the leader and asked for leadership to move to the node,
    /// which has it: the request is sent there.
    HandedOff(u64),
    /// The checkpoint did not finish within the wait: it goes on.
    CheckpointPending,
    /// Members that do not run this release (or did not answer): the group is
    /// finalized when every member does.
    Releases(Vec<Behind>),
    /// The node has no way to ask the others their release: it is not a node of
    /// a group that runs the peer transport.
    NoTransport,
}

/// What a hand-off did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Handoff {
    /// The node that leads.
    pub(crate) to: u64,
    /// Leadership moved: it did not lead already.
    pub(crate) moved: bool,
}

/// A member the leader found not to run the release that is being finalized:
/// the release it said, or none if it did not answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Behind {
    pub(crate) node: u64,
    /// The release the member said it is of; `null` when it did not answer.
    pub(crate) release: Option<u16>,
}

/// What a finalize did.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Finalized {
    /// The entry was written now: the group was not finalized at this release.
    pub(crate) changed: bool,
    /// The release the group is finalized at.
    pub(crate) release: u16,
    /// The log position of the entry (the position before it is the last the
    /// release before can restore to); `null` when the group was finalized
    /// already.
    pub(crate) index: Option<u64>,
    /// The node that answered, which led.
    pub(crate) node: u64,
}

/// What a checkpoint asked for did.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Checkpointed {
    /// A checkpoint was made: none covered what was applied.
    pub(crate) changed: bool,
    pub(crate) node: u64,
    /// The log position of the node's checkpoint after it.
    pub(crate) snapshot: Option<u64>,
    /// The log position the node had applied when it was asked.
    pub(crate) applied: Option<u64>,
}

/// What the node knows of its membership at one moment, taken in one look.
struct View {
    me: u64,
    /// On the leader: how long ago each other node last answered it; `None`
    /// for one that has not since this node became the leader.
    silence: Option<BTreeMap<u64, Option<Duration>>>,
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
    fn of(metrics: &RaftMetrics<TypeConfig>, contact: Contact) -> Self {
        let stored = &metrics.membership_config;
        let membership = stored.membership();
        Self {
            me: metrics.id,
            silence: metrics.heartbeat.as_ref().map(|beats| {
                beats
                    .iter()
                    .map(|(&id, at)| (id, at.as_ref().map(|at| at.elapsed())))
                    .collect()
            }),
            leader: leader_in(metrics, contact),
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

    /// How long ago the leader (this node) last heard `id`; `None` if it has
    /// not, or this node does not lead.
    fn silence(&self, id: u64) -> Option<Duration> {
        self.silence.as_ref()?.get(&id).copied().flatten()
    }

    /// Whether `id` answered the leader within `reach`: the leader itself
    /// always did.
    fn reaches(&self, id: u64, reach: Duration) -> bool {
        id == self.me || self.silence(id).is_some_and(|silent| silent <= reach)
    }

    /// The voter to hand leadership to: `to`, if it is one that can take over,
    /// or else the one of the other voters that is nearest the leader's log
    /// (the lowest id among equals), if any can.
    fn successor(&self, to: Option<u64>, reach: Duration) -> Result<u64, Refused> {
        let fit =
            |id: u64| self.reaches(id, reach) && self.lag(id).is_some_and(|lag| lag <= MAX_LAG);
        if let Some(to) = to {
            if !self.nodes.contains_key(&to) {
                return Err(Refused::NotAMember);
            }
            if !self.voters.contains(&to) {
                return Err(Refused::NotAVoter);
            }
            if !self.reaches(to, reach) {
                return Err(Refused::Silent {
                    silent: self.silence(to),
                });
            }
            let behind = self.lag(to);
            if behind.is_none_or(|behind| behind > MAX_LAG) {
                return Err(Refused::NotCaughtUp {
                    lag: behind,
                    max_lag: MAX_LAG,
                });
            }
            return Ok(to);
        }
        self.voters
            .iter()
            .copied()
            .filter(|&id| id != self.me && fit(id))
            .min_by_key(|&id| (self.lag(id), id))
            .ok_or(Refused::NoSuccessor)
    }

    /// Whether the voters left once `id` is out are reachable by a majority.
    fn quorum_without(&self, id: u64, reach: Duration) -> Result<(), Refused> {
        let left: Vec<u64> = self.voters.iter().copied().filter(|&v| v != id).collect();
        let needed = left.len() / 2 + 1;
        let reachable = left.iter().filter(|&&v| self.reaches(v, reach)).count();
        if reachable < needed {
            return Err(Refused::QuorumUnreachable { reachable, needed });
        }
        Ok(())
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

/// The leader of the group as the node whose `metrics` these are knows it.
pub(crate) fn leader_in(metrics: &RaftMetrics<TypeConfig>, contact: Contact) -> Option<u64> {
    let silence = metrics.last_leader_contact.map(|at| at.elapsed());
    contact.leader(metrics.id, metrics.current_leader, silence)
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
    /// Hand-offs of leadership made: counted when the voter leads.
    transfers: AtomicU64,
    /// How long ago a node may last have answered the leader and be taken for
    /// reachable: the election timeout.
    reach: Duration,
    /// How long a hand-off waits for the voter to lead.
    transfer_wait: Duration,
    /// Tells a leader that is there from one that has gone.
    contact: Contact,
    /// The transport, which a finalize asks the members their release over.
    net: Option<Arc<Net>>,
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
            transfers: AtomicU64::new(0),
            reach: REACH,
            transfer_wait: TRANSFER_WAIT,
            contact: Contact::new(TRANSFER_WAIT / 2),
            net: None,
            log,
        }
    }

    /// The same, with the transport a finalize asks the members their release
    /// over.
    pub(crate) fn asking(mut self, net: Arc<Net>) -> Self {
        self.net = Some(net);
        self
    }

    /// The same, with the node's election timers: a node that answered the
    /// leader within `election_min` is reachable, and a hand-off waits two
    /// `election_max` for the voter to lead (the old leader gives it one, then
    /// stands for election itself, and one more is the election).
    pub(crate) fn timed(mut self, election_min: Duration, election_max: Duration) -> Self {
        self.reach = election_min;
        self.transfer_wait = election_max * 2;
        self.contact = Contact::new(election_max);
        self
    }

    /// Membership changes committed through this node.
    pub(crate) fn changes(&self) -> u64 {
        self.changes.load(Relaxed)
    }

    /// Hand-offs of leadership made by this node.
    pub(crate) fn transfers(&self) -> u64 {
        self.transfers.load(Relaxed)
    }

    /// Hold the one change at a time, as a request that is being served does.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.busy.try_lock().expect("no change is under way")
    }

    fn view(&self) -> View {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        View::of(&metrics, self.contact)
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

    /// Take `id` out of the membership. `false` if it is not a member. A voter
    /// goes only if a majority of those that remain answer; the leader is
    /// removed by handing leadership to another voter first and being
    /// [`Refused::HandedOff`].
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
            self.hearing(|now| now.quorum_without(id, self.reach))
                .await?;
            if id == self.node {
                let to = self.hearing(|now| now.successor(None, self.reach)).await?;
                self.hand_to(to, Some(Role::Admin)).await?;
                return Err(Refused::HandedOff(to));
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

    /// Hand leadership to the voter `to` if it is given, or to the voter that
    /// is nearest this node's log of those that answer, and answer when it
    /// leads. Nothing changes if `to` leads already.
    pub(crate) async fn transfer(&self, to: Option<u64>) -> Result<Handoff, Refused> {
        self.hand_over(to, Some(Role::Admin)).await
    }

    /// [`Admin::transfer`], asked for by a caller of the role `asked`, or by
    /// the node itself.
    async fn hand_over(&self, to: Option<u64>, asked: Option<Role>) -> Result<Handoff, Refused> {
        let _busy = self.busy.try_lock().map_err(|_| Refused::InProgress)?;
        // Asked again, at the node that took over, or of one that has said it
        // leads: nothing to do, which is an answer.
        if let Some(to) = to
            && self.view().leader == Some(to)
        {
            return Ok(Handoff { to, moved: false });
        }
        self.settled()?;
        let to = self.hearing(|now| now.successor(to, self.reach)).await?;
        self.hand_to(to, asked).await?;
        Ok(Handoff { to, moved: true })
    }

    /// Hand leadership over before this node stops, if it leads and another
    /// voter can take it, so that the group goes on without waiting for this
    /// node's lease to run out. A change that is under way is let finish
    /// first. Gives up after the longest election timeout: the others are
    /// about as fast without it from then on.
    pub(crate) async fn step_down(&self) {
        let view = self.view();
        if !view.leading || view.voters.iter().all(|&id| id == self.node) {
            return;
        }
        let handing = async {
            loop {
                match self.hand_over(None, None).await {
                    Err(Refused::InProgress | Refused::Joint) => {
                        tokio::time::sleep(RETRIGGER).await;
                    }
                    other => break other,
                }
            }
        };
        let error = match tokio::time::timeout(self.transfer_wait / 2, handing).await {
            // Another node leads: this one has nothing to hand over.
            Ok(Ok(_) | Err(Refused::NotLeader(_))) => return,
            Ok(Err(refused)) => format!("{refused:?}"),
            Err(_) => "no voter took over in time".to_owned(),
        };
        self.log.warn(
            "leadership_not_transferred",
            &[("from", self.node.into()), ("error", error.as_str().into())],
        );
    }

    /// `check` against what this node sees now, until it passes or `reach` has
    /// gone by: the answers it is made of are the voters' last heartbeats, and a
    /// leader that was elected a moment ago (by a hand-off, which is how a
    /// leader is removed) has had none yet, and a voter whose answer was
    /// late by a stall is not one that is gone. The last refusal is the answer
    /// when none passes; one that does not depend on hearing (not a member, not a
    /// voter) is given at once.
    async fn hearing<T>(&self, check: impl Fn(&View) -> Result<T, Refused>) -> Result<T, Refused> {
        let began = Instant::now();
        loop {
            match check(&self.view()) {
                Err(
                    Refused::Silent { .. }
                    | Refused::NotCaughtUp { .. }
                    | Refused::NoSuccessor
                    | Refused::QuorumUnreachable { .. },
                ) if began.elapsed() < self.reach => tokio::time::sleep(RETRIGGER).await,
                other => return other,
            }
        }
    }

    /// Ask openraft to move leadership to `to`, and wait until it has.
    ///
    /// openraft only queues the request. The old leader refuses what it is
    /// sent until `to` leads, or until an election timeout has passed (then it
    /// stands for election itself, and may win again): the request is made again
    /// every [`RETRIGGER`] for as long as that first window is open, because a
    /// voter whose log is a step behind the leader's when it is asked ignores
    /// it, which a leader that is taking writes makes likely. The voter leads
    /// when this node's metrics say so; the answer waits for the first entry of
    /// its term to commit, as far as this node sees it, so that what is sent
    /// to it next finds a leader that takes writes.
    async fn hand_to(&self, to: u64, asked: Option<Role>) -> Result<(), Refused> {
        let began = Instant::now();
        // The first ask's window: the shortest an election timeout is.
        let window = self.reach;
        loop {
            if began.elapsed() < window {
                self.raft
                    .trigger()
                    .transfer_leader(to)
                    .await
                    .map_err(|e| Refused::Stopped(e.to_string()))?;
            }
            let left = self.transfer_wait.saturating_sub(began.elapsed());
            let step = if began.elapsed() < window {
                RETRIGGER
            } else {
                left
            };
            if left.is_zero() {
                break;
            }
            let led = self
                .raft
                .wait(Some(step.min(left)))
                .metrics(|m| m.current_leader == Some(to), "the voter leads")
                .await;
            if led.is_ok() {
                let _ = self
                    .raft
                    .wait(Some(SETTLE))
                    .metrics(
                        |m| {
                            m.last_applied
                                .as_ref()
                                .is_some_and(|id| id.leader_id.term == m.current_term)
                        },
                        "an entry of the new term is committed",
                    )
                    .await;
                self.transfers.fetch_add(1, Relaxed);
                self.log.info(
                    "leadership_transferred",
                    &[
                        ("role", asked.map_or("node", Role::name).into()),
                        ("from", self.node.into()),
                        ("to", to.into()),
                        ("took_ms", (began.elapsed().as_millis() as u64).into()),
                    ],
                );
                return Ok(());
            }
        }
        Err(Refused::NotTransferred(
            self.raft.metrics().borrow_watched().current_leader,
        ))
    }

    /// Finalize the group at this node's release: every node writes the formats
    /// of the release from the entry on, and a node of the release before can no
    /// longer take part (see [`crate::release`]). Only the leader may, and only
    /// when every member, voters and learners, answers a hello of its own saying it
    /// runs this release: the members are asked now, over fresh connections, and
    /// not what an earlier connection said. `changed: false` when the group is
    /// finalized already.
    pub(crate) async fn finalize(&self) -> Result<Finalized, Refused> {
        let net = self.net.as_ref().ok_or(Refused::NoTransport)?;
        let _busy = self.busy.try_lock().map_err(|_| Refused::InProgress)?;
        let view = self.settled()?;
        let (level, release) = (&net.versions.level, net.versions.release);
        if level.get() >= release {
            return Ok(Finalized {
                changed: false,
                release: level.get(),
                index: None,
                node: self.node,
            });
        }
        let asked =
            view.nodes
                .iter()
                .filter(|&(&id, _)| id != self.node)
                .map(|(&id, addr)| async move {
                    let said = client::probe(net, addr).await;
                    (id, addr.as_str(), said)
                });
        let mut behind = Vec::new();
        for (id, addr, said) in futures_util::future::join_all(asked).await {
            match said {
                Ok((node, said)) if node == id && said == release => {}
                Ok((node, said)) if node == id => behind.push(Behind {
                    node: id,
                    release: Some(said),
                }),
                other => {
                    // What went wrong names an address: for the log.
                    self.log.warn(
                        "finalize_member_not_asked",
                        &[
                            ("member", id.into()),
                            ("error", format!("{addr}: {other:?}").as_str().into()),
                        ],
                    );
                    behind.push(Behind {
                        node: id,
                        release: None,
                    });
                }
            }
        }
        if !behind.is_empty() {
            return Err(Refused::Releases(behind));
        }
        let wrote = tokio::time::timeout(
            self.wait,
            self.raft.client_write(Operation::finalize(release)),
        )
        .await;
        let done = match wrote {
            Err(_) => return Err(Refused::Timeout),
            Ok(Err(e)) => return Err(refused(e)),
            Ok(Ok(done)) => done,
        };
        let index = done.log_id.index;
        self.log.info(
            "finalize_committed",
            &[
                ("role", Role::Admin.name().into()),
                ("release", release.into()),
                ("index", index.into()),
            ],
        );
        Ok(Finalized {
            changed: true,
            release: level.get(),
            index: Some(index),
            node: self.node,
        })
    }

    /// Make a checkpoint of what this node has applied, if none covers it,
    /// and wait until it is made: the node's snapshot, written as the clock
    /// and the entries between two would write it. Any node may be asked.
    pub(crate) async fn checkpoint(&self, wait: Duration) -> Result<Checkpointed, Refused> {
        let (applied, snapshot) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            (
                metrics.last_applied.map(|id| id.index),
                metrics.snapshot.map(|id| id.index),
            )
        };
        let covered = |applied: Option<u64>, snapshot: Option<u64>| match applied {
            None => true,
            Some(applied) => snapshot.is_some_and(|snapshot| snapshot >= applied),
        };
        if covered(applied, snapshot) {
            return Ok(Checkpointed {
                changed: false,
                node: self.node,
                snapshot,
                applied,
            });
        }
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| Refused::Stopped(e.to_string()))?;
        let made = self
            .raft
            .wait(Some(wait))
            .metrics(
                |m| covered(applied, m.snapshot.map(|id| id.index)),
                "the checkpoint is made",
            )
            .await;
        match made {
            Ok(m) => Ok(Checkpointed {
                changed: true,
                node: self.node,
                snapshot: m.snapshot.map(|id| id.index),
                applied,
            }),
            Err(_) => Err(Refused::CheckpointPending),
        }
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
