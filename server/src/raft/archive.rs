//! What archiving checkpoints asks of a node of a group (see
//! [`checkpoint_archive`](crate::checkpoint_archive)): its role, and its
//! newest pin.

use std::collections::BTreeSet;
use std::future::{Future, ready};
use std::io;
use std::path::{Path, PathBuf};

use openraft::ServerState;
use openraft::type_config::async_runtime::WatchReceiver;

use super::admin::leader_in;
use super::contact::Contact;
use super::{Raft, StateMachine};
use crate::checkpoint_archive::{Held, Host, Role, work_dir};

/// A node of a group, as the thread that archives its checkpoints sees it.
pub(crate) struct GroupHost {
    raft: Raft,
    machine: StateMachine,
    node: u64,
    /// Tells a leader that is there from one that has gone.
    contact: Contact,
    work: PathBuf,
}

impl std::fmt::Debug for GroupHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupHost")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl GroupHost {
    /// The host of the node `node` whose state machine is `machine`.
    pub(crate) fn new(
        raft: Raft,
        machine: StateMachine,
        node: u64,
        contact: Contact,
    ) -> io::Result<Self> {
        let dir = machine
            .pins_dir()
            .parent()
            .map_or_else(|| PathBuf::from("."), Path::to_owned);
        Ok(Self {
            work: work_dir(&dir)?,
            raft,
            machine,
            node,
            contact,
        })
    }
}

/// What a node that is `state`, with `leader` as the leader it knows of and
/// `members` as the group's members (voters and learners), is to archiving.
pub(super) fn role_of(
    node: u64,
    state: ServerState,
    leader: Option<u64>,
    members: &BTreeSet<u64>,
) -> Role {
    match state {
        ServerState::Leader => {
            if members.iter().any(|&member| member != node) {
                Role::Leader
            } else {
                Role::Alone
            }
        }
        ServerState::Follower | ServerState::Learner => Role::Follower {
            rank: members
                .iter()
                .filter(|&&member| member < node && Some(member) != leader)
                .count(),
        },
        ServerState::Candidate | ServerState::Shutdown => Role::Idle,
    }
}

impl Host for GroupHost {
    fn node(&self) -> Option<u64> {
        Some(self.node)
    }

    fn role(&self) -> Role {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let membership = metrics.membership_config.membership();
        let members: BTreeSet<u64> = membership
            .voter_ids()
            .chain(membership.non_write_voter_ids())
            .collect();
        let leader = leader_in(&metrics, self.contact);
        if leader.is_none() && metrics.current_leader.is_some() {
            // Its leader has gone and no other is elected: it does as a node
            // that stands for election.
            return Role::Idle;
        }
        role_of(self.node, metrics.state, leader, &members)
    }

    fn scratch(&self) -> &Path {
        &self.work
    }

    fn newest_index(&self) -> impl Future<Output = Result<Option<u64>, String>> + Send {
        ready(Ok(self
            .machine
            .newest_pin()
            .and_then(|(meta, _)| meta.last_log_id.map(|id| id.index))))
    }

    fn newest(
        &self,
        newer_than: Option<u64>,
    ) -> impl Future<Output = Result<Option<Held>, String>> + Send {
        // The pin is the node's snapshot: whole, and held by the handle until
        // the upload is over, whatever the node checkpoints meanwhile.
        let Some((meta, pinned)) = self.machine.newest_pin() else {
            return ready(Ok(None));
        };
        let Some(index) = meta.last_log_id.map(|id| id.index) else {
            return ready(Ok(None));
        };
        if newer_than.is_some_and(|newer| index <= newer) {
            return ready(Ok(None));
        }
        let taken = std::fs::metadata(pinned.path())
            .and_then(|meta| meta.modified())
            .ok();
        ready(Ok(Some(Held::new(pinned.path().to_owned(), taken, pinned))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members(ids: &[u64]) -> BTreeSet<u64> {
        ids.iter().copied().collect()
    }

    #[test]
    fn followers_are_ranked_by_id_leaving_out_the_leader() {
        let all = members(&[1, 2, 3]);
        let follower = |node, leader| role_of(node, ServerState::Follower, Some(leader), &all);
        // Node 1 leads: 2 is first, 3 second.
        assert_eq!(follower(2, 1), Role::Follower { rank: 0 });
        assert_eq!(follower(3, 1), Role::Follower { rank: 1 });
        // Node 2 leads: 1 is first, 3 second; the leader does not count.
        assert_eq!(follower(1, 2), Role::Follower { rank: 0 });
        assert_eq!(follower(3, 2), Role::Follower { rank: 1 });
        // Node 3 leads: 1 and 2 follow in order.
        assert_eq!(follower(1, 3), Role::Follower { rank: 0 });
        assert_eq!(follower(2, 3), Role::Follower { rank: 1 });
    }

    #[test]
    fn learners_follow_and_an_unknown_leader_leaves_no_one_out() {
        let all = members(&[1, 2, 3, 4]);
        assert_eq!(
            role_of(4, ServerState::Learner, Some(1), &all),
            Role::Follower { rank: 2 }
        );
        assert_eq!(
            role_of(3, ServerState::Follower, None, &all),
            Role::Follower { rank: 2 }
        );
    }

    #[test]
    fn a_leader_with_company_is_the_leader_and_without_it_is_alone() {
        assert_eq!(
            role_of(1, ServerState::Leader, Some(1), &members(&[1, 2, 3])),
            Role::Leader
        );
        assert_eq!(
            role_of(1, ServerState::Leader, Some(1), &members(&[1])),
            Role::Alone,
            "a group of one"
        );
    }

    #[test]
    fn an_election_or_a_stopping_node_archives_nothing() {
        let all = members(&[1, 2, 3]);
        for state in [ServerState::Candidate, ServerState::Shutdown] {
            assert_eq!(role_of(2, state, None, &all), Role::Idle);
        }
    }
}
