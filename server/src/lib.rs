//! A node for hashtally catalogs: searches, and writes to its own catalog.
//!
//! One process serves one catalog over HTTP:
//!
//! - `POST /v1/search`: the body is a clip's `(hash, time)` rows as
//!   little-endian `u32` pairs; the answer is the candidates, named by key,
//!   as JSON. `?preset=` picks a named set of search options from the
//!   configuration, and single options in the query string override it.
//! - `GET /v1/refs/{key}`: whether a key is live, its version and its rows.
//! - `GET /v1/admin/digests`: the reference digests of the catalog served,
//!   one line per live reference, sorted by key, streamed.
//! - `PUT /v1/refs/{key}`, `DELETE /v1/refs/{key}?version=N` and
//!   `POST /v1/refs:batch`: write references, on a node that owns its store.
//!   Each operation is answered `{status, lsn}`: what it did, and its
//!   position in the node's log.
//! - `GET /healthz`, `GET /readyz`, `GET /status`, `GET /metrics`.
//!
//! `openapi.json` describes them, and `tests/openapi.rs` holds it to what
//! the server does; [`routes`] lists them.
//!
//! Where the catalog comes from decides what the node does (see [`Source`]).
//! A snapshot or a directory that another process writes is served read-only
//! and swapped in when it changes. A **store** is the node's own: it opens
//! the directory as a [`hashtally::CatalogStore`], takes writes, and is the
//! only thing that changes the catalog it serves.
//!
//! `hashtally-server import` is a command of the same program, not a mode of
//! the server: it builds a catalog directory offline from an export of
//! bvrm's ClickHouse table (see [`import`]), which a store can then open.
//!
//! The write path (Unix only): the [`ops`] module defines the operations and
//! their bytes, which are the same in a batch body, in a log record and, later,
//! in openraft's log. A write goes to the node's write-ahead log ([`wal`]) and
//! is made durable there; then the apply path, which owns the store, applies it
//! in log order, publishes the catalog to searches and answers the request.
//! The store is checkpointed every few minutes on a thread of its own, and
//! the log a checkpoint covers is dropped; opening a store replays the log
//! after its last checkpoint (see the `checkpoint` and `recover` modules).
//!
//! Searches run on a fixed set of threads, each with its own
//! [`hashtally::Scratch`], behind a bounded queue; the async runtime only
//! reads requests and writes answers, and a write waits on two threads of
//! its own, one that appends to the log and one that applies. A new catalog is
//! loaded beside the one served and swapped in, so a search never waits for a
//! reload, and the apply path publishes a new one after each batch the same
//! way.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;

use arc_swap::ArcSwap;
use axum::Router;
use tokio::sync::watch;

#[cfg(unix)]
mod abort;
#[cfg(unix)]
mod admin_api;
#[cfg(unix)]
mod apply;
pub mod archive;
mod archive_config;
#[cfg(unix)]
mod archiver;
mod auth;
#[cfg(unix)]
mod checkpoint;
#[cfg(unix)]
mod checkpoint_archive;
#[cfg(unix)]
mod collector;
pub mod compact;
mod config;
mod digests;
#[cfg(unix)]
mod disk;
#[cfg(unix)]
pub mod drill;
#[cfg(unix)]
#[doc(hidden)]
pub mod fuzzing;
mod http;
pub mod import;
mod limits;
mod log;
mod metrics;
pub mod ops;
mod pool;
mod preset;
mod priority;
#[cfg(unix)]
pub mod raft;
#[cfg(unix)]
mod recover;
mod refs;
pub mod release;
#[cfg(unix)]
pub mod restore;
#[cfg(unix)]
mod room;
mod sentry;
mod serve;
mod source;
mod tls;
mod uuid;
#[cfg(unix)]
pub mod wal;
#[cfg(unix)]
mod warm;
#[cfg(unix)]
mod write;
mod write_api;
mod x509;

pub use archive_config::{ArchiveBackend, ArchiveConfig};
pub use auth::{MAX_PER_ROLE, MAX_TOKEN, MIN_TOKEN, Role, Tokens};
pub use config::{Config, GroupConfig, Source, TokenSource, USAGE};
pub use http::routes;
pub use log::Log;
pub use preset::{DEFAULT_PRESET, Floor, Preset, Presets};
pub use sentry::SentryConfig;
pub use tls::ClientTls;

use auth::Auth;
use metrics::Metrics;
use pool::Pool;
use source::{Loaded, Reloader};

/// What the routes share.
#[derive(Debug)]
pub(crate) struct App {
    pub(crate) config: Config,
    pub(crate) current: Arc<ArcSwap<Loaded>>,
    /// The log position of that catalog, told as it moves; `None` for a node
    /// that has no log (it serves a directory or an archive's snapshot). What
    /// a search that carries `x-min-lsn` waits on.
    pub(crate) progress: Option<watch::Receiver<u64>>,
    pub(crate) pool: Pool,
    pub(crate) metrics: Arc<Metrics>,
    /// Who may call what: the tokens in force, and the counts of refusals.
    pub(crate) auth: Arc<Auth>,
    /// A catalog is loaded and the server is not draining. Shared with the
    /// write path, which clears it when it fails.
    pub(crate) ready: Arc<AtomicBool>,
    /// A reference-digest pass is running: there is one at a time.
    pub(crate) digesting: AtomicBool,
    /// Where writes queue; `None` for a node that only reads.
    #[cfg(unix)]
    pub(crate) writes: Option<write::Writes>,
    /// The group the node is a member of; its writes go through it, not
    /// through `writes`. `None` for a node that leads its own log.
    #[cfg(unix)]
    pub(crate) group: Option<raft::Group>,
    /// What the log archiver tells the node and the node tells it; `None` for
    /// a node with no archive.
    #[cfg(unix)]
    pub(crate) archived: Option<Arc<archiver::Archived>>,
    /// The bytes of writes a node of a group has in flight, bounded by
    /// `--write-queue` as a node that leads its own log bounds its queue: the
    /// group has no queue of its own for a request that waits for its entries
    /// to commit. `None` for a node that is not in a group.
    #[cfg(unix)]
    pub(crate) group_queue: Option<Arc<write::Budget>>,
}

impl App {
    /// Change whether the server is ready, and log it when that is a change.
    pub(crate) fn set_ready(&self, ready: bool) {
        if self.ready.swap(ready, Relaxed) != ready {
            self.config.log.info("ready", &[("ready", ready.into())]);
        }
    }
}

/// A running node: its catalog, search threads and reload task, without
/// the listener, so that a test can drive its router directly.
#[derive(Debug)]
pub struct Node {
    app: Arc<App>,
    stop: watch::Sender<bool>,
    reload: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The thread that uploads the node's checkpoints to the archive, if it has one.
    #[cfg(unix)]
    archiver: Mutex<Option<checkpoint_archive::Archiver>>,
    /// The task that ships the log to the archive.
    #[cfg(unix)]
    log_archiver: Option<archiver::Handle>,
    /// The thread that deletes what falls out of the archive's retention, if
    /// the node has an archive.
    #[cfg(unix)]
    collector: Mutex<Option<collector::Handle>>,
    /// The task that reads the record of the last restore drill from the
    /// archive, if the node has one.
    #[cfg(unix)]
    drill_watch: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Node {
    /// Load the catalog (after a first sync when the directory copies
    /// another), start the search threads and the reload task. Fails when
    /// there is no catalog to serve. Must run inside a Tokio runtime.
    #[allow(clippy::too_many_lines, reason = "one start for each kind of node")]
    pub async fn start(config: Config) -> Result<Self, String> {
        let ready = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(Metrics::new(&config.presets));
        #[cfg(unix)]
        if let Source::Store { path, wal } = &config.source {
            // Process-wide: merges, here or on the merge thread, leave the
            // other cores to the searches.
            hashtally::set_max_threads(config.merge_threads);
            let log_state = config
                .archive
                .as_ref()
                .map(|_| Arc::new(archiver::Archived::new()));
            metrics.room.disk.watch(
                config.disk_full_pct,
                vec![("store", path.clone()), ("wal", wal.clone())],
                config.log.clone(),
            );
            if let Some(group) = &config.group {
                let started = raft::Group::start(
                    &config,
                    group,
                    ready.clone(),
                    metrics.clone(),
                    log_state.clone(),
                )
                .await?;
                let current = started.current();
                metrics.room.ids.watch(
                    current.clone(),
                    started.wal().extent(),
                    room::IDS_LINE,
                    config.log.clone(),
                );
                let log_archive = start_log_archiver(
                    &config,
                    log_state,
                    (started.wal(), started.applied(), started.lead()),
                    None,
                )?;
                let archiver = checkpoint_archive::start_for_group(&config, &started, &metrics)?;
                let collecting = collector::start_for(&config, started.lead(), &metrics)?;
                let watching = drill::watch::start_for(&config, &metrics)?;
                warm::run(path.clone(), config.log.clone()).await;
                let node = Self::serving(
                    config,
                    (current, Some(started.progress())),
                    ready,
                    metrics,
                    None,
                    Some(started),
                    log_archive,
                    None,
                )?;
                node.set_archiver(archiver);
                node.set_collector(collecting);
                node.set_drill_watch(watching);
                return Ok(node);
            }
            let (store, path, wal, opening) =
                (path.clone(), path.clone(), wal.clone(), config.clone());
            let counting = metrics.clone();
            let opened = tokio::task::spawn_blocking(move || {
                recover::open(&opening, &path, &wal, &counting)
            })
            .await
            .map_err(|e| e.to_string())??;
            recover::log_opened(&config.log, &opened);
            let current = opened.applier.current().clone();
            let progress = opened.applier.progress();
            metrics.room.ids.watch(
                current.clone(),
                opened.wal.extent(),
                room::IDS_LINE,
                config.log.clone(),
            );
            // A node that leads its own log ships it, and purges what a
            // checkpoint covers once the archive holds it too.
            let purging = log_state.as_ref().map(|state| {
                state.cover(opened.replayed.checkpoint);
                let (state, wal) = (state.clone(), opened.wal.clone());
                let after: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                    let _ = state.purge_covered(&wal);
                });
                after
            });
            let applied = progress.clone();
            let log_archive = start_log_archiver(
                &config,
                log_state.clone(),
                (
                    opened.wal.clone(),
                    Arc::new(move || *applied.borrow()),
                    Arc::new(|| true),
                ),
                purging,
            )?;
            let settings = write::Settings {
                queue: config.write_queue,
                schedule: checkpoint::Schedule::new(
                    config.checkpoint_every,
                    config.checkpoint_entries,
                    opened.replayed.checkpoint,
                ),
                cpus: config.write_cpus.clone(),
                archived: log_state,
            };
            let writes = write::Writes::start(
                opened.wal,
                opened.applier,
                settings,
                ready.clone(),
                config.log.clone(),
                metrics.clone(),
            )
            .map_err(|e| format!("write threads: {e}"))?;
            let archiver = checkpoint_archive::start_for_store(&config, &store, &metrics)?;
            let collecting = collector::start_for(&config, Arc::new(|| true), &metrics)?;
            let watching = drill::watch::start_for(&config, &metrics)?;
            warm::run(store.clone(), config.log.clone()).await;
            let node = Self::serving(
                config,
                (current, Some(progress)),
                ready,
                metrics,
                Some(writes),
                None,
                log_archive,
                None,
            )?;
            node.set_archiver(archiver);
            node.set_collector(collecting);
            node.set_drill_watch(watching);
            return Ok(node);
        }
        #[cfg(not(unix))]
        if matches!(config.source, Source::Store { .. }) {
            return Err("a node that writes its store needs a Unix host".into());
        }
        let (source, verify, keyless) =
            (config.source.clone(), config.verify, config.allow_keyless);
        let loaded = tokio::task::spawn_blocking(move || source::first(&source, verify, keyless))
            .await
            .map_err(|e| e.to_string())??;
        source::log_loaded(&config.log, &loaded);
        let current = Arc::new(ArcSwap::from_pointee(loaded));
        let reloading = Some(current.clone());
        #[cfg(unix)]
        return Self::serving(
            config,
            (current, None),
            ready,
            metrics,
            None,
            None,
            None,
            reloading,
        );
        #[cfg(not(unix))]
        Self::serving(config, (current, None), ready, metrics, reloading)
    }

    /// Start the search threads over `current` and, for a catalog another
    /// process writes (`reload`), the task that reloads it.
    #[allow(
        clippy::too_many_arguments,
        reason = "the node's parts, some only on Unix"
    )]
    fn serving(
        config: Config,
        (current, progress): (Arc<ArcSwap<Loaded>>, Option<watch::Receiver<u64>>),
        ready: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
        #[cfg(unix)] writes: Option<write::Writes>,
        #[cfg(unix)] group: Option<raft::Group>,
        #[cfg(unix)] log_archive: Option<(Arc<archiver::Archived>, archiver::Handle)>,
        reload: Option<Arc<ArcSwap<Loaded>>>,
    ) -> Result<Self, String> {
        let auth = Arc::new(Auth::new(&config)?);
        #[cfg(unix)]
        let write_queue = config.write_queue;
        let pool = Pool::start(
            config.search_threads,
            config.queue,
            config.search_memory,
            config.scratch_limit,
            &current,
            &metrics,
        )
        .map_err(|e| format!("search threads: {e}"))?;
        let (stop, mut stopped) = watch::channel(false);
        let reload = reload.map(|watched| {
            let reloader = Arc::new(Reloader {
                source: config.source.clone(),
                verify: config.verify,
                allow_keyless: config.allow_keyless,
                current: watched,
                metrics: metrics.clone(),
                log: config.log.clone(),
                failed: Mutex::new(None),
                sync_failing: AtomicBool::new(false),
            });
            let every = config.poll;
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        () = tokio::time::sleep(every) => {}
                        _ = stopped.changed() => return,
                    }
                    let reloader = reloader.clone();
                    let _ = tokio::task::spawn_blocking(move || reloader.check()).await;
                }
            })
        });
        let app = Arc::new(App {
            config,
            current,
            progress,
            pool,
            metrics,
            auth,
            ready,
            digesting: AtomicBool::new(false),
            #[cfg(unix)]
            group_queue: group.is_some().then(|| write::Budget::new(write_queue)),
            #[cfg(unix)]
            writes,
            #[cfg(unix)]
            group,
            #[cfg(unix)]
            archived: log_archive.as_ref().map(|(archived, _)| archived.clone()),
        });
        app.set_ready(true);
        Ok(Self {
            app,
            stop,
            reload: Mutex::new(reload),
            #[cfg(unix)]
            log_archiver: log_archive.map(|(_, handle)| handle),
            archiver: Mutex::new(None),
            #[cfg(unix)]
            collector: Mutex::new(None),
            #[cfg(unix)]
            drill_watch: Mutex::new(None),
        })
    }

    /// Give the node the task that reads the record of the last drill.
    #[cfg(unix)]
    fn set_drill_watch(&self, watch: Option<tokio::task::JoinHandle<()>>) {
        *self
            .drill_watch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = watch;
    }

    /// Give the node the thread that archives its checkpoints.
    #[cfg(unix)]
    fn set_archiver(&self, archiver: Option<checkpoint_archive::Archiver>) {
        *self
            .archiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = archiver;
    }

    /// Give the node the thread that collects its archive.
    #[cfg(unix)]
    fn set_collector(&self, collector: Option<collector::Handle>) {
        *self
            .collector
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = collector;
    }

    /// The routes, to drive in a process (a test): the clock on the bodies of
    /// requests is a layer of the router. A connection of the node serves
    /// [`Node::routes`] and puts the clock on itself.
    pub fn router(&self) -> Router {
        http::router(self.app.clone())
    }

    /// The routes, without the clock on the bodies of requests.
    pub(crate) fn routes(&self) -> Router {
        http::app_routes(self.app.clone())
    }

    /// Look at the tokens file again and put what it holds in force if it
    /// changed, as the node does by itself every `credentials_poll` and on
    /// `SIGHUP`: `Ok(true)` if the tokens are new. A file that cannot be read
    /// or does not parse changes nothing. `Ok(false)` for tokens that were
    /// given in the configuration, which never change.
    ///
    /// # Errors
    ///
    /// The message of what is wrong with the file.
    pub fn reload_tokens(&self) -> Result<bool, String> {
        self.app.auth.reload()
    }

    /// Whether `/readyz` answers ready and searches are taken.
    pub fn is_ready(&self) -> bool {
        self.app.ready.load(Relaxed)
    }

    /// Report not ready and refuse new searches, as a drain does.
    pub fn set_ready(&self, ready: bool) {
        self.app.set_ready(ready);
    }

    /// Stop the reload task and the search threads, after the searches
    /// queued are answered.
    pub async fn stop(self) {
        self.set_ready(false);
        let _ = self.stop.send(true);
        let reload = self.reload.lock().map(|mut r| r.take()).unwrap_or_default();
        if let Some(reload) = reload {
            let _ = reload.await;
        }
        #[cfg(unix)]
        {
            let watch = self
                .drill_watch
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(watch) = watch {
                watch.abort();
            }
        }
        // The log is shipped while the node still leads and every answered write
        // is applied: what a restart would find in its log is in the archive too.
        #[cfg(unix)]
        if let Some(archiver) = &self.log_archiver {
            archiver.stop().await;
        }
        // Only then: the next leader ships what is written from here on.
        #[cfg(unix)]
        if let Some(group) = &self.app.group {
            group.step_down().await;
        }
        // A pass of the collector is dropped: what it deleted is deleted, and the
        // next pass, here or on another node, finishes.
        #[cfg(unix)]
        {
            let collector = self
                .collector
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(collector) = collector {
                let _ = tokio::task::spawn_blocking(move || collector.stop()).await;
            }
        }
        // The upload of a checkpoint is dropped: its objects are whole or
        // absent, and the next start sends the rest.
        #[cfg(unix)]
        {
            let archiver = self
                .archiver
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(archiver) = archiver {
                let _ = tokio::task::spawn_blocking(move || archiver.stop()).await;
            }
        }
        // A node of a group leaves it as it stops: the peer port closes,
        // openraft shuts down and the state machine makes a last checkpoint.
        #[cfg(unix)]
        if let Some(group) = &self.app.group {
            group.stop().await;
        }
        let app = self.app.clone();
        let _ = tokio::task::spawn_blocking(move || {
            // Writes first: the batches queued are logged, applied and
            // answered before the searches stop.
            #[cfg(unix)]
            if let Some(writes) = &app.writes {
                writes.stop();
            }
            app.pool.stop();
        })
        .await;
        self.app.config.log.info("stopped", &[]);
    }
}

/// Start the log archiver of a node that has an archive in its configuration:
/// `parts` are its log, the position it has applied and whether it leads;
/// `advanced` is told when the archive has moved.
#[cfg(unix)]
fn start_log_archiver(
    config: &Config,
    archived: Option<Arc<archiver::Archived>>,
    parts: (wal::Wal, archiver::Applied, archiver::Lead),
    advanced: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<Option<(Arc<archiver::Archived>, archiver::Handle)>, String> {
    let (Some(archive), Some(archived), Source::Store { wal: dir, .. }) =
        (&config.archive, archived, &config.source)
    else {
        return Ok(None);
    };
    let (wal, applied, lead) = parts;
    let handle = archiver::start(archiver::Parts {
        archive: archive
            .backend
            .open(0)
            .map_err(|e| format!("the archive: {e}"))?,
        wal,
        applied,
        lead,
        state: archived.clone(),
        settings: archiver::Settings::new(archive.log_every, archive.log_bytes),
        stage: dir.join("archive-stage"),
        log: config.log.clone(),
        advanced,
    })
    .map_err(|e| format!("the archive's staging directory: {e}"))?;
    Ok(Some((archived, handle)))
}

/// Serve `config` until SIGINT or SIGTERM: load, listen, then on a signal
/// report not ready, keep answering for the drain period, finish the
/// requests in flight and stop. A failure is logged as an `error` event
/// named `failed` as well as returned.
/// Keep the calling thread, and every thread it starts from then on, off
/// the CPUs `config.write_cpus` gives the threads that write, which keep to
/// them: call it before the runtime and the node start, on the thread that
/// starts them, so that the threads that answer requests and run searches
/// never share a CPU with a write. Nothing when no CPU is given.
///
/// # Errors
///
/// The CPUs given are not all ones this process may run on, or they leave
/// it none.
pub fn split_cpus(config: &Config) -> Result<(), String> {
    priority::keep_off(&config.write_cpus)
}

/// Serve `config` until SIGINT or SIGTERM: load, listen, then on a signal
/// report not ready, keep answering for the drain period, finish the
/// requests in flight and stop. The client port speaks TLS and nothing else,
/// and every route but the health ones takes a token: without
/// `config.tls_cert`, `config.tls_key` and `config.tokens` the node does not
/// start, and nothing a command line or a file says gives it a plaintext port.
/// A failure is logged as an `error` event named `failed` as well as
/// returned.
///
/// # Errors
///
/// What the node could not start or keep serving for, as a message.
pub async fn run(mut config: Config) -> Result<(), String> {
    let log = config.log.clone();
    // Errors go to Sentry too, when the node is told where (see `sentry`).
    let reporter = match &config.sentry {
        None => None,
        Some(sentry) => {
            let node = config.group.as_ref().map(|group| group.node_id);
            match sentry::Reporter::start(sentry, node) {
                Ok(reporter) => Some(reporter),
                Err(e) => {
                    log.error("failed", &[("error", e.as_str().into())]);
                    return Err(e);
                }
            }
        }
    };
    if let Some(reporter) = &reporter {
        config.log = config.log.with_errors(reporter.clone());
    }
    let reporting = config.log.clone();
    let served = serve(config).await;
    if let Err(e) = &served {
        reporting.error("failed", &[("error", e.as_str().into())]);
    }
    if let Some(reporter) = reporter {
        // What is queued, for a second at most, and only if something is.
        reporter.flush(sentry::FLUSH).await;
    }
    served
}

async fn serve(config: Config) -> Result<(), String> {
    let listen = config.listen;
    let drain = config.drain;
    let poll = config.credentials_poll;
    let log = config.log.clone();
    // Before anything slow. Until a signal has a handler, SIGHUP ends the
    // process, and a node that is its container's first process does not
    // hear SIGTERM.
    let (mut stop, reload) = signals();
    // Before the store is opened and the log replayed: a node that cannot
    // serve for want of its credentials says so at once.
    let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) else {
        return Err(
            "the client port is TLS only: --tls-cert and --tls-key are needed (there is no \
             plaintext port to fall back to)"
                .into(),
        );
    };
    let tls = Arc::new(ClientTls::load(cert, key)?);
    Auth::new(&config)?;
    let open_files = limits::raise_open_files();
    let node = tokio::select! {
        biased;
        // What recovery has done so far is what a crash at this point
        // leaves, which the next start recovers from.
        () = stop.wait() => {
            log.info("stopped_while_starting", &[]);
            return Ok(());
        }
        node = Node::start(config) => node?,
    };
    node.app
        .metrics
        .certificates
        .client
        .store(tls.not_after(), Relaxed);
    let tcp = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| format!("listen on {listen}: {e}"))?;
    // Not `listen`: the address asked for may have port 0.
    let bound = tcp
        .local_addr()
        .map_or_else(|_| listen.to_string(), |addr| addr.to_string());
    let credentials = watch_credentials(node.app.clone(), tls.clone(), poll, reload);
    log.info(
        "listening",
        &[
            ("addr", bound.as_str().into()),
            ("server_version", env!("CARGO_PKG_VERSION").into()),
            ("open_files", open_files.unwrap_or(u64::MAX).into()),
        ],
    );
    let app = node.app.clone();
    let draining = async move {
        stop.wait().await;
        app.set_ready(false);
        app.config.log.info(
            "draining",
            &[(
                "drain_ms",
                u64::try_from(drain.as_millis()).unwrap_or(u64::MAX).into(),
            )],
        );
        tokio::time::sleep(drain).await;
    };
    let served = serve_on(&node, tcp, &tls, draining).await;
    credentials.abort();
    served?;
    node.stop().await;
    Ok(())
}

/// Serve the routes of `node` on `listener`, over TLS with the certificate of
/// `tls`, until `shutdown` completes and the requests in flight are answered.
/// This is the one way the library puts a router on a port: there is no
/// plaintext one. A test or a benchmark that wants to drive the routes
/// without a port uses [`Node::router`].
///
/// # Errors
///
/// The server's I/O failed.
pub async fn serve_on(
    node: &Node,
    listener: tokio::net::TcpListener,
    tls: &ClientTls,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), String> {
    let config = &node.app.config;
    let listener = tls.listen(listener, node.app.auth.clone(), config.max_connections);
    let limits = serve::Limits {
        header: config.header_timeout,
        body: config.body_timeout,
        write: config.write_timeout,
    };
    serve::run(listener, node.routes(), limits, shutdown).await
}

/// The task that takes new tokens and a new certificate into use: it looks at
/// their files every `every` (never, if that is zero) and at once on `SIGHUP`.
/// What it finds wrong is logged and counted, and changes nothing.
fn watch_credentials(
    app: Arc<App>,
    tls: Arc<ClientTls>,
    every: std::time::Duration,
    mut hangup: Reload,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let tick = async {
                if every.is_zero() {
                    std::future::pending::<()>().await;
                } else {
                    tokio::time::sleep(every).await;
                }
            };
            tokio::select! {
                () = tick => {}
                () = hangup.wait() => {}
            }
            let (app, tls) = (app.clone(), tls.clone());
            // Small files, read on a thread that may block.
            let _ = tokio::task::spawn_blocking(move || {
                // A failure is logged and counted where it happens.
                let _ = app.auth.reload();
                if tls.reload(&app.auth) == Ok(true) {
                    app.metrics
                        .certificates
                        .client
                        .store(tls.not_after(), Relaxed);
                }
            })
            .await;
        }
    })
}

/// SIGINT and SIGTERM, which stop a node.
struct Stop {
    #[cfg(unix)]
    interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    terminate: Option<tokio::signal::unix::Signal>,
}

/// SIGHUP, which has a node look at its credentials again.
struct Reload {
    #[cfg(unix)]
    hangup: Option<tokio::signal::unix::Signal>,
}

/// Take the node's signals. One that arrives from here on is kept until it is
/// waited for.
#[cfg(unix)]
fn signals() -> (Stop, Reload) {
    use tokio::signal::unix::{SignalKind, signal};
    (
        Stop {
            interrupt: signal(SignalKind::interrupt()).ok(),
            terminate: signal(SignalKind::terminate()).ok(),
        },
        Reload {
            hangup: signal(SignalKind::hangup()).ok(),
        },
    )
}

#[cfg(not(unix))]
fn signals() -> (Stop, Reload) {
    (Stop {}, Reload {})
}

/// The next of `signal`, or never if it could not be taken.
#[cfg(unix)]
async fn next(signal: &mut Option<tokio::signal::unix::Signal>) {
    match signal {
        Some(signal) => {
            signal.recv().await;
        }
        None => std::future::pending().await,
    }
}

impl Stop {
    async fn wait(&mut self) {
        #[cfg(unix)]
        tokio::select! {
            () = next(&mut self.interrupt) => {}
            () = next(&mut self.terminate) => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    }
}

impl Reload {
    async fn wait(&mut self) {
        #[cfg(unix)]
        next(&mut self.hangup).await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    }
}
