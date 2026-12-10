//! The routes.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, UNIX_EPOCH};

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{DefaultBodyLimit, Query as UrlQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use hashtally::{Candidate, SearchOptions, vote_floor};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::App;
use crate::metrics::Outcome;
use crate::pool::{Answer, Job};

pub(crate) fn router(app: Arc<App>) -> Router {
    let max_body = app.config.max_body;
    Router::new()
        .route("/search", post(search))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/status", get(status))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(app)
}

/// Search parameters, all optional, in the query string.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    /// `min_total_votes`; raised to the server's minimum floor. Without
    /// it, `vote_floor` of the body's rows with the server's base and
    /// density.
    floor: Option<u32>,
    /// Times kept per query hash; 0 keeps all.
    max_times: Option<usize>,
    /// Postings per `(hash, reference)` that vote; 0 lets all vote.
    fanout: Option<usize>,
    offset_tolerance: Option<u32>,
    min_noise_bins: Option<usize>,
}

#[derive(Serialize)]
struct Found {
    /// The manifest generation of the catalog searched (`null` for a
    /// snapshot).
    generation: Option<u64>,
    /// Loads since the server started: which catalog answered.
    version: u64,
    candidates: Vec<Hit>,
}

#[derive(Serialize)]
struct Hit {
    reference: u32,
    total_votes: u32,
    delta: i64,
    votes: u32,
    first_time: u32,
    last_time: u32,
    noise_bins: usize,
    noise_mean: f64,
    noise_std_dev: f64,
    noise_max: u32,
}

impl From<&Candidate> for Hit {
    fn from(c: &Candidate) -> Self {
        Self {
            reference: c.reference,
            total_votes: c.total_votes,
            delta: c.delta,
            votes: c.votes,
            first_time: c.first_time,
            last_time: c.last_time,
            noise_bins: c.noise.bins,
            noise_mean: c.noise.mean,
            noise_std_dev: c.noise.std_dev,
            noise_max: c.noise.max,
        }
    }
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
    #[derive(Serialize)]
    struct Error {
        error: String,
    }
    (
        status,
        Json(Error {
            error: message.into(),
        }),
    )
        .into_response()
}

/// `POST /search`: the body is the clip's `(hash, time)` rows, each two
/// little-endian `u32`s; the answer is the candidates as JSON.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
async fn search(
    State(app): State<Arc<App>>,
    params: Result<UrlQuery<Params>, QueryRejection>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let arrived = Instant::now();
    let bad = |message: String| {
        app.metrics.count(Outcome::BadRequest);
        error(StatusCode::BAD_REQUEST, message)
    };
    let params = match params {
        Ok(UrlQuery(params)) => params,
        Err(e) => return bad(e.body_text()),
    };
    if !body.len().is_multiple_of(8) {
        return bad(format!(
            "the body is (hash, time) pairs of little-endian u32s, 8 bytes each, not {} bytes",
            body.len()
        ));
    }
    let budget = match headers.get("x-deadline-ms") {
        None => app.config.deadline,
        Some(value) => match value.to_str().ok().and_then(|v| v.parse().ok()) {
            Some(ms) => Duration::from_millis(ms).min(app.config.deadline),
            None => return bad("x-deadline-ms is a count of milliseconds".into()),
        },
    };
    if !app.ready.load(Relaxed) {
        app.metrics.count(Outcome::Rejected);
        return error(StatusCode::SERVICE_UNAVAILABLE, "not ready");
    }
    let config = &app.config;
    let mut options = SearchOptions::default();
    options.max_votes = config.max_votes;
    let rows = body.len() / 8;
    options.min_total_votes = params
        .floor
        .unwrap_or_else(|| vote_floor(rows, config.floor_base, config.floor_density))
        .max(config.min_floor);
    if let Some(fanout) = params.fanout {
        options.fanout = (fanout > 0).then_some(fanout);
    }
    if let Some(tolerance) = params.offset_tolerance {
        options.offset_tolerance = tolerance;
    }
    if let Some(bins) = params.min_noise_bins {
        options.min_noise_bins = bins;
    }
    let max_times = match params.max_times {
        Some(0) => None,
        Some(n) => Some(n),
        None => config.max_times,
    };
    let deadline = arrived + budget;
    let (reply, answer) = oneshot::channel();
    let job = Job {
        body,
        max_times,
        options,
        deadline,
        reply,
    };
    if !app.pool.submit(job) {
        app.metrics.count(Outcome::Rejected);
        let mut response = error(
            StatusCode::SERVICE_UNAVAILABLE,
            "every search thread is busy",
        );
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        return response;
    }
    let answer = tokio::time::timeout_at(deadline.into(), answer).await;
    let (outcome, response) = match answer {
        Ok(Ok(Answer::Done {
            candidates,
            generation,
            version,
        })) => {
            let found = Found {
                generation,
                version,
                candidates: candidates.iter().map(Hit::from).collect(),
            };
            (Outcome::Ok, Json(found).into_response())
        }
        Ok(Ok(Answer::Failed(e))) => (
            Outcome::Failed,
            error(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
        ),
        Ok(Ok(Answer::Expired)) | Err(_) => (
            Outcome::Expired,
            error(StatusCode::GATEWAY_TIMEOUT, "the deadline passed"),
        ),
        Ok(Ok(Answer::Panicked) | Err(_)) => (
            Outcome::Panicked,
            error(StatusCode::INTERNAL_SERVER_ERROR, "the search failed"),
        ),
    };
    app.metrics.count(outcome);
    app.metrics.request.observe(arrived.elapsed());
    response
}

/// `GET /healthz`: the process answers.
async fn healthz() -> &'static str {
    "ok"
}

/// `GET /readyz`: a catalog is loaded and the server is not draining.
async fn readyz(State(app): State<Arc<App>>) -> Response {
    if app.ready.load(Relaxed) {
        "ready".into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready").into_response()
    }
}

#[derive(Serialize)]
struct Status {
    ready: bool,
    version: u64,
    generation: Option<u64>,
    loaded_at_unix_ms: u128,
    references: usize,
    live_references: usize,
    postings: usize,
    segments: usize,
    heap_bytes: usize,
    search_threads: usize,
    queued: usize,
}

/// `GET /status`: the catalog served, as JSON.
async fn status(State(app): State<Arc<App>>) -> Json<Status> {
    let loaded = app.current.load();
    let catalog = &loaded.catalog;
    Json(Status {
        ready: app.ready.load(Relaxed),
        version: loaded.version,
        generation: loaded.generation,
        loaded_at_unix_ms: loaded
            .at
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis()),
        references: catalog.reference_count(),
        live_references: catalog.live_count(),
        postings: catalog.posting_count(),
        segments: catalog.segment_count(),
        heap_bytes: catalog.heap_bytes(),
        search_threads: app.config.search_threads,
        queued: app.metrics.queued.load(Relaxed),
    })
}

/// `GET /metrics`: Prometheus text.
async fn metrics(State(app): State<Arc<App>>) -> Response {
    let loaded = app.current.load();
    let catalog = &loaded.catalog;
    let loaded_at = loaded
        .at
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());
    let gauges = [
        (
            "hashtally_ready",
            "1 when a catalog is loaded and the server is not draining.",
            f64::from(u8::from(app.ready.load(Relaxed))),
        ),
        (
            "hashtally_catalog_version",
            "Loads since the server started.",
            loaded.version as f64,
        ),
        (
            "hashtally_catalog_generation",
            "Manifest generation served, -1 for a snapshot.",
            loaded.generation.map_or(-1.0, |g| g as f64),
        ),
        (
            "hashtally_catalog_loaded_timestamp_seconds",
            "When the catalog served was loaded.",
            loaded_at,
        ),
        (
            "hashtally_catalog_references",
            "Reference ids assigned, live or not.",
            catalog.reference_count() as f64,
        ),
        (
            "hashtally_catalog_live_references",
            "References not removed.",
            catalog.live_count() as f64,
        ),
        (
            "hashtally_catalog_postings",
            "Postings across all segments.",
            catalog.posting_count() as f64,
        ),
        (
            "hashtally_catalog_segments",
            "Segments of the catalog.",
            catalog.segment_count() as f64,
        ),
        (
            "hashtally_catalog_heap_bytes",
            "Heap bytes of the catalog; mapped postings are not counted.",
            catalog.heap_bytes() as f64,
        ),
    ];
    let text = app.metrics.render(&gauges);
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}
