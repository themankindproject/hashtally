//! A node whose log failed.
//!
//! The log (see [`wal`](crate::wal)) fails for good on a write or a sync that
//! returned an error: what the disk holds after one is unknown, and a node that
//! went on would acknowledge writes it cannot vouch for. openraft takes the
//! error as fatal and its core stops (`ServerState::Shutdown`, `running_state`
//! an error). What this module adds is what the rest of the node does about it:
//!
//! - **It stops taking anything.** The node clears `ready`, as a failure of the
//!   write path of a node of no group does: `/readyz` is 503 and so are the
//!   searches and the writes (a node that has stopped replicating answers from
//!   a catalog that goes stale, which a load balancer is better told). `/healthz`
//!   stays 200, so that the node is not restarted by what drains it. A
//!   restart replays the log and recovers what the disk really holds.
//! - **It steps down** because its core is gone: a leader sends no more
//!   heartbeats, and the followers elect another after the lease and the wait
//!   they draw (see `--election-min-ms`), as for a leader that crashed. A
//!   follower that failed is a vote and a copy the group does without.
//! - **It says so**: one `node_failed` error event naming the cause (which the
//!   operator's Sentry takes), `hashtally_raft_failed` 1, and `failure` in
//!   `/status`.
//!
//! A node that was asked to stop (`Fatal::Stopped`) did not fail.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use openraft::errors::Fatal;
use openraft::metrics::RaftMetrics;
use openraft::type_config::async_runtime::WatchReceiver;

use super::{Raft, TypeConfig};
use crate::log::Log;

/// Why openraft stopped, if it was not told to.
pub(crate) fn cause(metrics: &RaftMetrics<TypeConfig>) -> Option<String> {
    match &metrics.running_state {
        Ok(()) | Err(Fatal::Stopped) => None,
        Err(e) => Some(e.to_string()),
    }
}

/// Watch `raft` and, if it fails, clear `ready` and say so: the task ends
/// with the node (or with the failure, once it is told).
pub(crate) fn watch(raft: &Raft, ready: Arc<AtomicBool>, log: Log) {
    let mut metrics = raft.metrics();
    tokio::spawn(async move {
        loop {
            let (failed, stopped) = {
                let metrics = metrics.borrow_watched();
                (
                    cause(&metrics),
                    matches!(metrics.running_state, Err(Fatal::Stopped)),
                )
            };
            if let Some(cause) = failed {
                ready.store(false, Relaxed);
                log.error("node_failed", &[("cause", cause.as_str().into())]);
                return;
            }
            if stopped || metrics.changed().await.is_err() {
                return;
            }
        }
    });
}
