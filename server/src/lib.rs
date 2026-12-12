//! A search node for hashtally catalogs.
//!
//! One process serves one catalog, a directory or a snapshot, over HTTP:
//!
//! - `POST /v1/search`: the body is a clip's `(hash, time)` rows as
//!   little-endian `u32` pairs; the answer is the candidates, named by key,
//!   as JSON. `?preset=` picks a named set of search options from the
//!   configuration, and single options in the query string override it.
//! - `GET /v1/refs/{key}`: whether a key is live, its version and its rows.
//! - `GET /v1/admin/digests`: the reference digests of the catalog served,
//!   one line per live reference, sorted by key, streamed.
//! - `GET /healthz`, `GET /readyz`, `GET /status`, `GET /metrics`.
//!
//! `openapi.json` describes them, and `tests/openapi.rs` holds it to what
//! the server does; [`routes`] lists them.
//!
//! `hashtally-server import` is a command of the same program, not a mode of
//! the server: it builds a catalog directory offline from an export of
//! bvrm's ClickHouse table (see [`import`]).
//!
//! The [`wal`] module is the write-ahead log that writes will go through
//! and that openraft's log store will be built on; the node does not use it
//! yet.
//!
//! Searches run on a fixed set of threads, each with its own
//! [`hashtally::Scratch`], behind a bounded queue; the async runtime only
//! reads requests and writes answers. A new catalog is loaded beside the
//! one served and swapped in, so a search never waits for a reload.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;

use arc_swap::ArcSwap;
use axum::Router;
use tokio::sync::watch;

pub mod archive;
mod config;
mod digests;
mod http;
pub mod import;
mod log;
mod metrics;
mod pool;
mod preset;
mod source;
mod uuid;
#[cfg(unix)]
pub mod wal;

pub use config::{Config, Source, USAGE};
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
    pub(crate) pool: Pool,
    pub(crate) metrics: Arc<Metrics>,
    /// A catalog is loaded and the server is not draining.
    pub(crate) ready: AtomicBool,
    /// A reference-digest pass is running: there is one at a time.
    pub(crate) digesting: AtomicBool,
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
}

impl Node {
    /// Load the catalog (after a first sync when the directory copies
    /// another), start the search threads and the reload task. Fails when
    /// there is no catalog to serve. Must run inside a Tokio runtime.
    pub async fn start(config: Config) -> Result<Self, String> {
        let (source, verify, keyless) =
            (config.source.clone(), config.verify, config.allow_keyless);
        let loaded = tokio::task::spawn_blocking(move || source::first(&source, verify, keyless))
            .await
            .map_err(|e| e.to_string())??;
        source::log_loaded(&config.log, &loaded);
        let current = Arc::new(ArcSwap::from_pointee(loaded));
        let metrics = Arc::new(Metrics::default());
        let pool = Pool::start(
            config.search_threads,
            config.queue,
            config.scratch_limit,
            &current,
            &metrics,
        )
        .map_err(|e| format!("search threads: {e}"))?;
        let reloader = Arc::new(Reloader {
            source: config.source.clone(),
            verify: config.verify,
            allow_keyless: config.allow_keyless,
            current: current.clone(),
            metrics: metrics.clone(),
            log: config.log.clone(),
            failed: Mutex::new(None),
            sync_failing: AtomicBool::new(false),
        });
        let (stop, mut stopped) = watch::channel(false);
        let every = config.poll;
        let reload = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tokio::time::sleep(every) => {}
                    _ = stopped.changed() => return,
                }
                let reloader = reloader.clone();
                let _ = tokio::task::spawn_blocking(move || reloader.check()).await;
            }
        });
        let app = Arc::new(App {
            config,
            current,
            pool,
            metrics,
            ready: AtomicBool::new(false),
            digesting: AtomicBool::new(false),
        });
        app.set_ready(true);
        Ok(Self {
            app,
            stop,
            reload: Mutex::new(Some(reload)),
        })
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
        let app = self.app.clone();
        let _ = tokio::task::spawn_blocking(move || app.pool.stop()).await;
        self.app.config.log.info("stopped", &[]);
    }
}

/// Serve `config` until SIGINT or SIGTERM: load, listen, then on a signal
/// report not ready, keep answering for the drain period, finish the
/// requests in flight and stop. A failure is logged as an `error` event
/// named `failed` as well as returned.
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
