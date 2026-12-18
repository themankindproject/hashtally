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
mod admin_api;
#[cfg(unix)]
mod apply;
pub mod archive;
mod archive_config;
#[cfg(unix)]
mod checkpoint;
#[cfg(unix)]
mod checkpoint_archive;
mod config;
mod digests;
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
mod source;
mod uuid;
#[cfg(unix)]
pub mod wal;
#[cfg(unix)]
mod write;
mod write_api;

pub use archive_config::{ArchiveBackend, ArchiveConfig};
pub use config::{Config, GroupConfig, Source, USAGE};
pub use http::routes;
pub use log::Log;
pub use preset::{DEFAULT_PRESET, Floor, Preset, Presets};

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
}

impl Node {
    /// Load the catalog (after a first sync when the directory copies
    /// another), start the search threads and the reload task. Fails when
    /// there is no catalog to serve. Must run inside a Tokio runtime.
    pub async fn start(config: Config) -> Result<Self, String> {
        let ready = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(Metrics::default());
        #[cfg(unix)]
        if let Source::Store { path, wal } = &config.source {
            // Process-wide: merges, here or on the merge thread, leave the
            // other cores to the searches.
            hashtally::set_max_threads(config.merge_threads);
            if let Some(group) = &config.group {
                let started =
                    raft::Group::start(&config, group, ready.clone(), metrics.clone()).await?;
                let current = started.current();
                let progress = Some(started.progress());
                let archiver = checkpoint_archive::start_for_group(&config, &started, &metrics)?;
                let node = Self::serving(
                    config,
                    (current, progress),
                    ready,
                    metrics,
                    None,
                    Some(started),
                    None,
                )?;
                node.set_archiver(archiver);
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
            let progress = Some(opened.applier.progress());
            let settings = write::Settings {
                queue: config.write_queue,
                schedule: checkpoint::Schedule::new(
                    config.checkpoint_every,
                    config.checkpoint_entries,
                    opened.replayed.checkpoint,
                ),
                cpus: config.write_cpus.clone(),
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
            let node = Self::serving(
                config,
                (current, progress),
                ready,
                metrics,
                Some(writes),
                None,
                None,
            )?;
            node.set_archiver(archiver);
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
            reloading,
        );
        #[cfg(not(unix))]
        Self::serving(config, (current, None), ready, metrics, reloading)
    }

    /// Start the search threads over `current` and, for a catalog another
    /// process writes (`reload`), the task that reloads it.
    fn serving(
        config: Config,
        (current, progress): (Arc<ArcSwap<Loaded>>, Option<watch::Receiver<u64>>),
        ready: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
        #[cfg(unix)] writes: Option<write::Writes>,
        #[cfg(unix)] group: Option<raft::Group>,
        reload: Option<Arc<ArcSwap<Loaded>>>,
    ) -> Result<Self, String> {
        let pool = Pool::start(
            config.search_threads,
            config.queue,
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
            ready,
            digesting: AtomicBool::new(false),
            #[cfg(unix)]
            writes,
            #[cfg(unix)]
            group,
        });
        app.set_ready(true);
        Ok(Self {
            app,
            stop,
            reload: Mutex::new(reload),
            #[cfg(unix)]
            archiver: Mutex::new(None),
        })
    }

    /// Give the node the thread that archives its checkpoints.
    #[cfg(unix)]
    fn set_archiver(&self, archiver: Option<checkpoint_archive::Archiver>) {
        *self
            .archiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = archiver;
    }

    /// The routes, for `axum::serve` or a test.
    pub fn router(&self) -> Router {
        http::router(self.app.clone())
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

pub async fn run(config: Config) -> Result<(), String> {
    let log = config.log.clone();
    let served = serve(config).await;
    if let Err(e) = &served {
        log.error("failed", &[("error", e.as_str().into())]);
    }
    served
}

async fn serve(config: Config) -> Result<(), String> {
    use axum::serve::{Listener, ListenerExt};

    let listen = config.listen;
    let drain = config.drain;
    let log = config.log.clone();
    let open_files = limits::raise_open_files();
    let node = Node::start(config).await?;
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| format!("listen on {listen}: {e}"))?
        .tap_io(|tcp| {
            // Answers are small; Nagle's delay would only hold them back.
            let _ = tcp.set_nodelay(true);
        });
    // Not `listen`: the address asked for may have port 0.
    let bound = listener
        .local_addr()
        .map_or_else(|_| listen.to_string(), |addr| addr.to_string());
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
        shutdown_signal().await;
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
    axum::serve(listener, node.router())
        .with_graceful_shutdown(draining)
        .await
        .map_err(|e| e.to_string())?;
    node.stop().await;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
