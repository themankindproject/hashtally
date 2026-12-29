//! Connections kept ready between the voters of a group.
//!
//! What a follower has open is a connection to its leader, for the writes it
//! forwards. An election is between the others. When the leader is lost the
//! one that stands first would have to dial them: TCP, TLS and the hellos are three
//! round trips before the question goes out and a fourth for its answer, on a
//! network that has just lost a node. At a round trip of 200 ms that is most of
//! the 750 ms openraft waits for a vote, and one packet lost in it is a second
//! more, for that is when TCP repeats the first packet of a connection.
//!
//! So each voter keeps [`READY`] connections idle to each other voter, one for the
//! question and one for asking it again (see `Link::ask` in [`client`](super::client)),
//! and the streams of a new leader find them too. A connection nobody used for
//! [`QUIET`] is asked something that changes nothing, so that one that has
//! died is found before an election is.

use std::sync::Arc;
use std::time::Duration;

use openraft::type_config::async_runtime::WatchReceiver;
use tokio::task::{JoinHandle, JoinSet};

use super::Net;
use super::client::Peers;
use crate::raft::Raft;

/// The connections kept idle to each other voter.
const READY: usize = 2;

/// How often they are counted, which takes no request when none is missing.
const EVERY: Duration = Duration::from_secs(1);

/// How long a connection is idle before it is tried: well within the
/// [`IDLE`](super::IDLE) after which no link trusts it.
const QUIET: Duration = Duration::from_secs(20);

/// Keep connections ready from this node to the other voters of `raft`'s group,
/// for as long as it is one. Ends with the node, or when it is aborted.
pub(crate) fn keep(raft: &Raft, net: Arc<Net>, peers: Arc<Peers>) -> JoinHandle<()> {
    let metrics = raft.metrics();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(EVERY);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let voters: Vec<(u64, String)> = {
                let metrics = metrics.borrow_watched();
                if metrics.running_state.is_err() {
                    return;
                }
                let membership = metrics.membership_config.membership();
                if membership.voter_ids().any(|id| id == net.node) {
                    membership
                        .voter_ids()
                        .filter(|&id| id != net.node)
                        .filter_map(|id| Some((id, membership.get_node(&id)?.addr.clone())))
                        .collect()
                } else {
                    Vec::new()
                }
            };
            // At once, so that a voter that is down holds up only itself.
            let mut looks = JoinSet::new();
            for (id, addr) in voters {
                let (net, peer) = (net.clone(), peers.at(id, &addr));
                looks.spawn(async move {
                    // One that cannot be reached is counted with the dials that
                    // failed, and tried again at the next look.
                    let _ = peer.keep_ready(&net, READY, QUIET).await;
                });
            }
            while looks.join_next().await.is_some() {}
        }
    })
}
