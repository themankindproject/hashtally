//! A node of a group: openraft with this node's log, state machine and
//! network, started together, and what the HTTP routes ask of it.
//!
//! [`Group::start`] opens the log store and the state machine (which replay
//! what the last run left), binds the peer port, starts openraft over them
//! and, with `--bootstrap`, initializes a group that has no log yet. The node
//! then serves searches from the state machine's catalog, as a node that
//! leads its own log serves them from its apply path's. A write goes to the
//! leader, through this node when another leads (see [`Writes`]), and a node
//! that knows no leader refuses it. A task of its own checkpoints the node on a
//! clock and purges its log (see the `upkeep` module).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use arc_swap::ArcSwap;
use openraft::errors::{InitializeError, RaftError};
use openraft::impls::BasicNode;
use openraft::type_config::async_runtime::WatchReceiver;
use openraft::{ServerState, SnapshotPolicy};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::admin::{
    self, Admin, Checkpointed, Finalized, Handoff, Refused, Replica, Roster, changing,
};
use super::behind::Behind;
use super::contact::Contact;
use super::failure;
use super::net::server::{MAX_FORWARDS, Server, Shared};
use super::net::{Net, Options, client::Factory, tls::Tls};
use super::upkeep::{self, Counters, Policy};
use super::{Answer, LogStore, Raft, StateMachine, Writes};
use crate::apply::Applier;
use crate::archiver::{Applied, Archived, Lead};
use crate::config::{Config, GroupConfig, Source};
use crate::metrics::Metrics;
use crate::ops::Batch;
use crate::release::PeerRelease;
use crate::source::Loaded;
use crate::wal;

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
    /// The log position of the entry that holds the membership in effect.
    pub(crate) membership: Option<u64>,
    /// A membership change is under way: the entry that holds the membership is
    /// not committed yet, or the membership is a joint one.
    pub(crate) changing: bool,
    /// On the leader: how far each other member is behind its log.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) replication: Option<Vec<Replica>>,
    pub(crate) peer_addr: String,
    /// Why the node stopped, if it stopped for a failure of its log or its
    /// state machine and not because it was told to: it takes nothing until
    /// it is restarted (see `failure`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<String>,
}

/// A running node of a group.
pub(crate) struct Group {
    raft: Raft,
    /// The log, which the archiver reads.
    wal: wal::Wal,
    machine: StateMachine,
    net: Arc<Net>,
    writes: Arc<Writes>,
    admin: Admin,
    server: Mutex<Option<Server>>,
    /// The task that checkpoints on a clock and purges the log.
    upkeep: Mutex<Option<JoinHandle<()>>>,
    /// The task that keeps connections ready to the other voters.
    connections: JoinHandle<()>,
    counters: Arc<Counters>,
    /// How long the leader's peers have been behind it.
    behind: Arc<Behind>,
    peer_addr: SocketAddr,
    /// Tells a leader that is there from one that has gone.
    contact: Contact,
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
        // openraft purges nothing: the node does, by the clock (see
        // `upkeep`).
        max_in_snapshot_log_to_keep: u64::MAX,
        // A follower that was cut off or paused asks whether it could win
        // before it stands: without that it comes back with a higher term and
        // deposes a leader that is well.
        enable_pre_vote: Some(true),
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
    #[allow(clippy::too_many_lines, reason = "the steps of a start, in order")]
    pub(crate) async fn start(
        config: &Config,
        group: &GroupConfig,
        ready: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
        archived: Option<Arc<Archived>>,
    ) -> Result<Self, String> {
        let Source::Store { path, wal: log_dir } = &config.source else {
            return Err("a group needs --store and --wal".into());
        };
        let tls = Tls::load(&group.ca, &group.cert, &group.key, &group.tls_name)?;
        metrics.certificates.peer.store(tls.not_after, Relaxed);
        metrics
            .certificates
            .peer_ca
            .store(tls.ca_not_after, Relaxed);
        let raft_config = raft_config(config, group)?;
        let listener = TcpListener::bind(group.peer_listen)
            .await
            .map_err(|e| format!("peer port {}: {e}", group.peer_listen))?;

        let options = wal::Options {
            observer: Some(metrics.sync_observer()),
            segment_bytes: config.wal_segment_bytes,
            level: config.level.clone(),
            ..wal::Options::default()
        };
        let log_dir = log_dir.clone();
        let log_store = tokio::task::spawn_blocking(move || {
            LogStore::open(&log_dir, options).map_err(|e| format!("{}: {e}", log_dir.display()))
        })
        .await
        .map_err(|e| e.to_string())??;
        let log_wal = log_store.wal().clone();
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
            versions: super::net::Versions::new(config.level.clone()),
            log: config.log.clone(),
        });
        let factory = Factory::new(net.clone());
        let peers = factory.peers();
        let raft = Raft::new(
            group.node_id,
            raft_config,
            factory,
            log_store,
            machine.clone(),
        )
        .await
        .map_err(|e| format!("starting raft: {e}"))?;
        let shared = Arc::new(Shared {
            net: net.clone(),
            raft: raft.clone(),
            machine: machine.clone(),
            max_rows: config.max_rows,
            forwards: Arc::new(Semaphore::new(MAX_FORWARDS)),
            receiving: Semaphore::new(1),
            room: metrics.room.clone(),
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
        let contact = Contact::new(group.election_max);
        let writes = Arc::new(
            Writes::new(group.node_id, &raft, net.clone(), contact).with_room(metrics.room.clone()),
        );
        let admin = Admin::new(group.node_id, &raft, config.log.clone())
            .timed(group.election_min, group.election_max)
            .asking(net.clone());
        failure::watch(&raft, ready.clone(), config.log.clone());
        let connections = super::net::ready::keep(&raft, net.clone(), peers);
        let counters = Arc::new(Counters::default());
        let behind = Arc::new(Behind::default());
        let upkeep = upkeep::start(
            raft.clone(),
            writes.clone(),
            Policy {
                checkpoint_every: config.checkpoint_every,
                keep_for: group.log_keep_for,
                keep_entries: group.log_keep,
            },
            machine.snapshot_age(),
            counters.clone(),
            behind.clone(),
            config.log.clone(),
            archived,
        );
        Ok(Self {
            raft,
            wal: log_wal,
            machine,
            net,
            writes,
            admin,
            server: Mutex::new(Some(server)),
            upkeep: Mutex::new(Some(upkeep)),
            connections,
            counters,
            behind,
            peer_addr,
            contact,
            node: group.node_id,
        })
    }

    /// What archiving this node's checkpoints asks of it (see
    /// [`checkpoint_archive`](crate::checkpoint_archive)).
    pub(crate) fn archive_host(&self) -> std::io::Result<super::archive::GroupHost> {
        super::archive::GroupHost::new(
            self.raft.clone(),
            self.machine.clone(),
            self.node,
            self.contact,
        )
    }

    /// The catalog searches read, which the state machine replaces as it
    /// applies entries.
    pub(crate) fn current(&self) -> Arc<ArcSwap<Loaded>> {
        self.machine.current().clone()
    }

    /// The node's log: a handle on the files the group appends to, which the
    /// log archiver reads.
    pub(crate) fn wal(&self) -> wal::Wal {
        self.wal.clone()
    }

    /// The log position this node has applied, for the log archiver: the raft
    /// log's, which counts the blank entries of an election and the membership
    /// changes that the catalog's position does not.
    pub(crate) fn applied(&self) -> Applied {
        let metrics = self.raft.metrics();
        Arc::new(move || {
            metrics
                .borrow_watched()
                .last_applied
                .map_or(0, |id| id.index)
        })
    }

    /// Whether this node leads the group now, for the log archiver, which ships
    /// the log only from the leader.
    pub(crate) fn lead(&self) -> Lead {
        let metrics = self.raft.metrics();
        Arc::new(move || metrics.borrow_watched().state == ServerState::Leader)
    }

    /// The position of the catalog this node serves, told as it moves.
    pub(crate) fn progress(&self) -> tokio::sync::watch::Receiver<u64> {
        self.machine.progress()
    }

    /// Write the operations of `batch` through the group, in order, and answer
    /// when each is applied: on the leader, or through the leader.
    pub(crate) async fn write(&self, batch: &Batch) -> Answer {
        self.writes.write(batch).await
    }

    /// The membership of the group as this node knows it.
    pub(crate) fn members(&self) -> Roster {
        self.admin.members()
    }

    /// Make `id` a member at `addr`: see [`Admin::put`].
    pub(crate) async fn put_member(&self, id: u64, addr: &str) -> Result<bool, Refused> {
        self.admin.put(id, addr).await
    }

    /// Make the learner `id` a voter: see [`Admin::promote`].
    pub(crate) async fn promote(&self, id: u64, max_lag: u64) -> Result<bool, Refused> {
        self.admin.promote(id, max_lag).await
    }

    /// Take `id` out of the membership: see [`Admin::remove`].
    pub(crate) async fn remove_member(&self, id: u64) -> Result<bool, Refused> {
        self.admin.remove(id).await
    }

    /// Hand leadership to a voter: see [`Admin::transfer`].
    pub(crate) async fn transfer_leader(&self, to: Option<u64>) -> Result<Handoff, Refused> {
        self.admin.transfer(to).await
    }

    /// Hand leadership over before a stop: see [`Admin::step_down`].
    pub(crate) async fn step_down(&self) {
        self.admin.step_down().await;
    }

    /// Checkpoint this node now: see [`Admin::checkpoint`].
    pub(crate) async fn checkpoint(&self) -> Result<Checkpointed, Refused> {
        self.admin.checkpoint(admin::CHECKPOINT_WAIT).await
    }

    /// Finalize the group at this release: see [`Admin::finalize`].
    pub(crate) async fn finalize(&self) -> Result<Finalized, Refused> {
        self.admin.finalize().await
    }

    /// The release each peer last said, as this node's hellos to and from it
    /// told it.
    pub(crate) fn peer_releases(&self) -> Vec<PeerRelease> {
        self.net.versions.peers()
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
            leader: admin::leader_in(&metrics, self.contact),
            term: metrics.current_term,
            last_log: metrics.last_log_index,
            applied: metrics.last_applied.map(|id| id.index),
            committed: metrics.local_committed.map(|id| id.index),
            snapshot: metrics.snapshot.map(|id| id.index),
            purged: metrics.purged.map(|id| id.index),
            voters: membership.voter_ids().collect(),
            learners: membership.non_write_voter_ids().collect(),
            membership: metrics.membership_config.log_id().map(|id| id.index),
            changing: changing(&metrics),
            replication: admin::replicas(&metrics),
            peer_addr: self.peer_addr.to_string(),
            failure: failure::cause(&metrics),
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
        let membership = metrics.membership_config.membership();
        let mut gauges = vec![
            (
                "hashtally_raft_leader",
                "1 when this node is the leader.",
                f64::from(u8::from(metrics.state == ServerState::Leader)),
            ),
            (
                "hashtally_raft_current_leader",
                "The node this node takes to lead, 0 for none.",
                admin::leader_in(&metrics, self.contact).map_or(0.0, |id| id as f64),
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
                "hashtally_raft_applied_index",
                "The last log position this node's state machine applied.",
                index(metrics.last_applied.as_ref()),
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
            (
                "hashtally_raft_voters",
                "Nodes that vote, in the membership this node has.",
                membership.voter_ids().count() as f64,
            ),
            (
                "hashtally_raft_learners",
                "Nodes that receive the log and do not vote, in the membership this node has.",
                membership.non_write_voter_ids().count() as f64,
            ),
            (
                "hashtally_raft_membership_index",
                "The log position of the entry that holds the membership in effect.",
                index(metrics.membership_config.log_id().as_ref()),
            ),
            (
                "hashtally_raft_membership_changing",
                "1 while a membership change is under way: its entry is not committed, or the membership is joint.",
                f64::from(u8::from(changing(&metrics))),
            ),
            (
                "hashtally_raft_failed",
                "1 when the node stopped for a failure of its log or its state machine: it takes nothing until it is restarted.",
                f64::from(u8::from(failure::cause(&metrics).is_some())),
            ),
        ];
        // A leader that no majority answers does not step down by itself, and
        // says it leads; this is what tells it from a leader that commits.
        // Not said by a node that does not lead, nor by a leader that none has
        // answered yet.
        if metrics.state == ServerState::Leader
            && let Some(acked) = metrics.last_quorum_acked.as_ref()
        {
            use openraft::Instant as _;
            gauges.push((
                "hashtally_raft_quorum_ack_age_seconds",
                "On the leader: seconds since a majority of the voters last answered it. A leader that no majority hears takes no write.",
                acked.elapsed().as_secs_f64(),
            ));
        }
        gauges
    }

    /// The transport's counters, what the node's own tasks have done, and
    /// each follower's place in the leader's log, in the text of `/metrics`.
    pub(crate) fn render_metrics(&self, out: &mut String) {
        self.net.stats.render(out);
        self.net.versions.render(out);
        for (name, help, value) in [
            (
                "hashtally_raft_leader_changes_total",
                "Times this node found it had another leader than before.",
                &self.counters.leaders,
            ),
            (
                "hashtally_raft_snapshots_triggered_total",
                "Checkpoints asked for because the checkpoint interval passed.",
                &self.counters.triggered,
            ),
            (
                "hashtally_raft_purges_total",
                "Purges of the log asked for: past the checkpoint and the time the log is kept.",
                &self.counters.purges,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}",
                value.load(Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# HELP hashtally_raft_membership_changes_total Membership changes this node made as the leader and saw committed.\n# TYPE hashtally_raft_membership_changes_total counter\nhashtally_raft_membership_changes_total {}",
            self.admin.changes()
        );
        let _ = writeln!(
            out,
            "# HELP hashtally_raft_leader_transfers_total Hand-offs of leadership this node made as the leader and saw taken: the transfer-leader route, the removal of the leader, and its stop.\n# TYPE hashtally_raft_leader_transfers_total counter\nhashtally_raft_leader_transfers_total {}",
            self.admin.transfers()
        );
        // On the leader: how far each peer has matched its log, learners
        // among them. A node that does not lead has no peers to report.
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let Some(replicas) = admin::replicas(&metrics) else {
            return;
        };
        out.push_str(
            "# HELP hashtally_raft_replication_matched_index The last log position the peer is known to have, as the leader sees it.\n# TYPE hashtally_raft_replication_matched_index gauge\n",
        );
        for Replica {
            node,
            role,
            matched,
            ..
        } in &replicas
        {
            let _ = writeln!(
                out,
                "hashtally_raft_replication_matched_index{{node=\"{node}\",role=\"{role}\"}} {}",
                matched.unwrap_or(0)
            );
        }
        out.push_str(
            "# HELP hashtally_raft_replication_lag Log entries the peer is behind the leader's last.\n# TYPE hashtally_raft_replication_lag gauge\n",
        );
        for Replica {
            node, role, lag, ..
        } in &replicas
        {
            let _ = writeln!(
                out,
                "hashtally_raft_replication_lag{{node=\"{node}\",role=\"{role}\"}} {lag}"
            );
        }
        out.push_str(
            "# HELP hashtally_raft_replication_lag_seconds How long the peer has been behind the leader's log: since the leader's log first went past what the peer has; 0 for a peer that has it all.\n# TYPE hashtally_raft_replication_lag_seconds gauge\n",
        );
        let now = Instant::now();
        for Replica {
            node,
            role,
            matched,
            ..
        } in &replicas
        {
            let seconds = self.behind.seconds(now, *matched);
            let _ = writeln!(
                out,
                "hashtally_raft_replication_lag_seconds{{node=\"{node}\",role=\"{role}\"}} {seconds}"
            );
        }
    }

    /// Stop: close the peer port, shut openraft down, and stop the state
    /// machine, which makes a last checkpoint. Blocks for that: call it where
    /// blocking is allowed (a blocking task). Safe to call twice.
    pub(crate) async fn stop(&self) {
        let upkeep = self
            .upkeep
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(upkeep) = upkeep {
            upkeep.abort();
        }
        self.connections.abort();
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
