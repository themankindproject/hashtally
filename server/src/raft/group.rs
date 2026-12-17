//! A node of a group: openraft with this node's log, state machine and
//! network, started together, and what the HTTP routes ask of it.
//!
//! [`Group::start`] opens the log store and the state machine (which replay
//! what the last run left), binds the peer port, starts openraft over them
//! and, with `--bootstrap`, initializes a group that has no log yet. The node
//! then serves searches from the state machine's catalog, as a node that
//! leads its own log serves them from its apply path's; a write goes to
//! openraft's `client_write` on the leader. Where a follower sends a write
//! (forwarding) and what the routes answer during an election are not here.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;
use bytes::Bytes;
use openraft::errors::{ClientWriteError, InitializeError, RaftError};
use openraft::impls::BasicNode;
use openraft::raft::WriteOption;
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{ServerState, SnapshotPolicy};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use super::net::server::{Server, Shared};
use super::net::{Net, Options, client::Factory, tls::Tls};
use super::{Applied, LogStore, Operation, Raft, StateMachine, TypeConfig};
use crate::apply::Applier;
use crate::config::{Config, GroupConfig, Source};
use crate::metrics::Metrics;
use crate::ops::Batch;
use crate::source::Loaded;
use crate::wal;

/// Why a write got no answer.
#[derive(Debug)]
pub(crate) enum Refusal {
    /// This node is not the leader: the leader if it is known.
    NotLeader(Option<u64>),
    /// openraft stopped.
    Stopped(String),
    /// The write could not be made.
    Failed(String),
}

/// What an operation did and the log position it took.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Done {
    pub(crate) applied: Applied,
    pub(crate) lsn: u64,
}

/// What a node of the group says of itself, in `/status`.
#[derive(Debug, Serialize)]
pub(crate) struct GroupStatus {
    pub(crate) node: u64,
    /// `leader`, `follower`, `candidate`, `learner` or `shutdown`.
    pub(crate) state: &'static str,
    /// The leader this node knows of.
    pub(crate) leader: Option<u64>,
    pub(crate) term: u64,
    pub(crate) last_log: Option<u64>,
    pub(crate) applied: Option<u64>,
    pub(crate) committed: Option<u64>,
    /// The log position of the checkpoint that is the node's snapshot.
    pub(crate) snapshot: Option<u64>,
    /// The last log position purged.
    pub(crate) purged: Option<u64>,
    pub(crate) voters: Vec<u64>,
    pub(crate) learners: Vec<u64>,
    pub(crate) peer_addr: String,
}

/// A running node of a group.
pub(crate) struct Group {
    raft: Raft,
    machine: StateMachine,
    net: Arc<Net>,
    server: Mutex<Option<Server>>,
    peer_addr: SocketAddr,
    node: u64,
}

impl std::fmt::Debug for Group {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Group")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

/// openraft's configuration from the node's.
fn raft_config(config: &Config, group: &GroupConfig) -> Result<Arc<openraft::Config>, String> {
    let millis = |d: std::time::Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let snapshot_policy = if config.checkpoint_entries > 0 {
        SnapshotPolicy::LogsSinceLast(config.checkpoint_entries)
    } else {
        SnapshotPolicy::Never
    };
    openraft::Config {
        cluster_name: "hashtally".into(),
        heartbeat_interval: millis(group.heartbeat),
        election_timeout_min: millis(group.election_min),
        election_timeout_max: millis(group.election_max),
        snapshot_policy,
        max_in_snapshot_log_to_keep: group.log_keep,
        ..openraft::Config::default()
    }
    .validate()
    .map(Arc::new)
    .map_err(|e| format!("the raft configuration: {e}"))
}

impl Group {
    /// Start the node: see the [module](self).
    ///
    /// # Errors
    ///
    /// A log or a store that cannot be opened (or that must stop the node, as
    /// a log with a corrupt record), certificates that cannot be read, a peer
    /// port that cannot be bound.
    pub(crate) async fn start(
        config: &Config,
        group: &GroupConfig,
        ready: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
    ) -> Result<Self, String> {
        let Source::Store { path, wal: log_dir } = &config.source else {
            return Err("a group needs --store and --wal".into());
        };
        let tls = Tls::load(&group.ca, &group.cert, &group.key, &group.tls_name)?;
        let raft_config = raft_config(config, group)?;
        let listener = TcpListener::bind(group.peer_listen)
            .await
            .map_err(|e| format!("peer port {}: {e}", group.peer_listen))?;

        let options = wal::Options {
            observer: Some(metrics.sync_observer()),
            segment_bytes: config.wal_segment_bytes,
            ..wal::Options::default()
        };
        let log_dir = log_dir.clone();
        let log_store = tokio::task::spawn_blocking(move || {
            LogStore::open(&log_dir, options).map_err(|e| format!("{}: {e}", log_dir.display()))
        })
        .await
        .map_err(|e| e.to_string())??;
        let (opening, store_dir) = (config.clone(), path.clone());
        let (opened_ready, opened_metrics) = (ready.clone(), metrics.clone());
        let machine = tokio::task::spawn_blocking(move || {
            StateMachine::open_with(&opening, store_dir, opened_ready, opened_metrics)
        })
        .await
        .map_err(|e| e.to_string())??;

        let net = Arc::new(Net {
            node: group.node_id,
            tls,
            options: Options::of(group),
            stats: super::net::Stats::default(),
            log: config.log.clone(),
        });
        let raft = Raft::new(
            group.node_id,
            raft_config,
            Factory::new(net.clone()),
            log_store,
            machine.clone(),
        )
        .await
        .map_err(|e| format!("starting raft: {e}"))?;
        let shared = Arc::new(Shared {
            net: net.clone(),
            raft: raft.clone(),
            machine: machine.clone(),
            receiving: Semaphore::new(1),
        });
        let peer_addr = listener.local_addr().map_err(|e| e.to_string())?;
        let server = Server::start(listener, shared);
        config.log.info(
            "peer_listening",
            &[
                ("addr", peer_addr.to_string().as_str().into()),
                ("node", group.node_id.into()),
            ],
        );
        if group.bootstrap {
            let members: BTreeMap<u64, BasicNode> = group
                .members
                .iter()
                .map(|(&id, addr)| (id, BasicNode::new(addr.clone())))
                .collect();
            match raft.initialize(members).await {
                Ok(()) => config.log.info("group_initialized", &[]),
                // Initialized already, by this run or an earlier one, or by
                // another node's bootstrap.
                Err(RaftError::APIError(InitializeError::NotAllowed(_))) => {}
                Err(e) => return Err(format!("initializing the group: {e}")),
            }
        }
        Ok(Self {
            raft,
            machine,
            net,
            server: Mutex::new(Some(server)),
            peer_addr,
            node: group.node_id,
        })
    }

    /// The catalog searches read, which the state machine replaces as it
    /// applies entries.
    pub(crate) fn current(&self) -> Arc<ArcSwap<Loaded>> {
        self.machine.current().clone()
    }

    /// Write the operations of `batch` through the group, in order, and
    /// answer when each is applied: on the leader, or not at all.
    pub(crate) async fn write(&self, batch: &Batch) -> Result<Vec<Done>, Refusal> {
        // The payloads are slices of the body the request arrived in.
        let shared: Bytes = batch.shared_body();
        let mut operations: Vec<Operation> = Vec::with_capacity(batch.len());
        for (tag, payload) in batch {
            operations.push(Operation::new(tag, shared.slice_ref(payload)));
        }
        if let [operation] = operations.as_slice() {
            let operation = operation.clone();
            let done = self.raft.client_write(operation).await.map_err(refusal)?;
            return Ok(vec![Done {
                applied: done.data,
                lsn: done.log_id.index,
            }]);
        }
        let mut results = self
            .raft
            .client_write_many(operations, WriteOption::default())
            .await
            .map_err(|e| Refusal::Stopped(e.to_string()))?;
        let mut done = Vec::with_capacity(batch.len());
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

    /// What this node knows of the group.
    pub(crate) fn status(&self) -> GroupStatus {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let membership = metrics.membership_config.membership();
        GroupStatus {
            node: self.node,
            state: match metrics.state {
                ServerState::Leader => "leader",
                ServerState::Follower => "follower",
                ServerState::Candidate => "candidate",
                ServerState::Learner => "learner",
                ServerState::Shutdown => "shutdown",
            },
            leader: metrics.current_leader,
            term: metrics.current_term,
            last_log: metrics.last_log_index,
            applied: metrics.last_applied.map(|id| id.index),
            committed: metrics.local_committed.map(|id| id.index),
            snapshot: metrics.snapshot.map(|id| id.index),
            purged: metrics.purged.map(|id| id.index),
            voters: membership.voter_ids().collect(),
            learners: membership.non_write_voter_ids().collect(),
            peer_addr: self.peer_addr.to_string(),
        }
    }

    /// The catalog and keys the apply path holds between two entries, for a
    /// pass over the references that must not hold the entries up. `None` once
    /// the state machine has stopped.
    pub(crate) async fn snapshot(&self) -> Option<(hashtally::Catalog, hashtally::Keys)> {
        self.machine.inspect(Applier::snapshot).await
    }

    /// What the node's openraft reports, as gauges of `/metrics`.
    pub(crate) fn gauges(&self) -> Vec<(&'static str, &'static str, f64)> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let index = |id: Option<&crate::raft::LogId>| id.map_or(0.0, |id| id.index as f64);
        vec![
            (
                "hashtally_raft_leader",
                "1 when this node is the leader.",
                f64::from(u8::from(metrics.state == ServerState::Leader)),
            ),
            (
                "hashtally_raft_current_leader",
                "The node this node takes to lead, 0 for none.",
                metrics.current_leader.map_or(0.0, |id| id as f64),
            ),
            (
                "hashtally_raft_term",
                "The term this node is in.",
                metrics.current_term as f64,
            ),
            (
                "hashtally_raft_last_log_index",
                "The last log position appended on this node.",
                metrics.last_log_index.map_or(0.0, |i| i as f64),
            ),
            (
                "hashtally_raft_committed_index",
                "The last log position this node knows is committed.",
                index(metrics.local_committed.as_ref()),
            ),
            (
                "hashtally_raft_snapshot_index",
                "The log position of this node's snapshot.",
                index(metrics.snapshot.as_ref()),
            ),
            (
                "hashtally_raft_purged_index",
                "The last log position purged from this node's log.",
                index(metrics.purged.as_ref()),
            ),
        ]
    }

    /// The transport's counters, in the text of `/metrics`.
    pub(crate) fn render_metrics(&self, out: &mut String) {
        self.net.stats.render(out);
    }

    /// Stop: close the peer port, shut openraft down, and stop the state
    /// machine, which makes a last checkpoint. Blocks for that: call it where
    /// blocking is allowed (a blocking task). Safe to call twice.
    pub(crate) async fn stop(&self) {
        let server = self
            .server
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(server) = server {
            server.stop().await;
        }
        let _ = self.raft.shutdown().await;
        let machine = self.machine.clone();
        let _ = tokio::task::spawn_blocking(move || machine.stop()).await;
    }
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
        other => Refusal::Failed(other.to_string()),
    }
}
