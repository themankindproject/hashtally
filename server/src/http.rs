//! The routes.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, UNIX_EPOCH};

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path, Query as UrlQuery, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, delete, get, post, put};
use hashtally::Candidate;
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::oneshot::{self, error::RecvError};
use tokio::time::error::Elapsed;

use crate::App;
#[cfg(unix)]
use crate::admin_api;
use crate::auth::{Guard, Role, guard};
use crate::config::Config;
use crate::digests;
use crate::metrics::Outcome;
use crate::pool::{Answer, Job, Reply};
use crate::preset::{Preset, Settings};
use crate::refs::{KeyReader, KeyTable};
use crate::serve::{BodyClock, Inflight, admit, is_body_timeout};
use crate::source::Loaded;
use crate::uuid::Uuid;
use crate::write_api;

/// A route: its method and path as `openapi.json` spells them (a path
/// parameter in braces, as `{key}`), and what serves it.
struct Route {
    /// In capitals. It must be the method `mount` makes: `tests/openapi.rs`
    /// sends every other method to the path and expects a 405.
    method: &'static str,
    path: &'static str,
    /// The role of the token the route takes (see `crate::auth`); `None` for
    /// a route that takes none: `/healthz`, `/readyz` and `/status`.
    role: Option<Role>,
    mount: fn(&Config) -> MethodRouter<Arc<App>>,
}

/// Every route of the server, and the only place one is added: the router is
/// built from this list, and `tests/openapi.rs` holds it to `openapi.json`. A
/// path that takes several methods has a row for each.
const ROUTES: &[Route] = &[
    Route {
        method: "POST",
        path: "/v1/search",
        role: Some(Role::Search),
        mount: |_| post(search),
    },
    Route {
        method: "GET",
        path: "/v1/refs/{key}",
        role: Some(Role::Search),
        mount: |_| get(reference),
    },
    Route {
        method: "PUT",
        path: "/v1/refs/{key}",
        role: Some(Role::Write),
        mount: |config| put(write_api::put).layer(DefaultBodyLimit::max(config.max_write_body)),
    },
    Route {
        method: "DELETE",
        path: "/v1/refs/{key}",
        role: Some(Role::Write),
        mount: |_| delete(write_api::delete),
    },
    Route {
        method: "POST",
        path: "/v1/refs:batch",
        role: Some(Role::Write),
        mount: |config| post(write_api::batch).layer(DefaultBodyLimit::max(config.max_write_body)),
    },
    Route {
        method: "GET",
        path: "/v1/admin/digests",
        role: Some(Role::Admin),
        mount: |_| get(digests),
    },
    #[cfg(unix)]
    Route {
        method: "GET",
        path: "/v1/admin/members",
        role: Some(Role::Admin),
        mount: |_| get(admin_api::members),
    },
    #[cfg(unix)]
    Route {
        method: "PUT",
        path: "/v1/admin/members/{id}",
        role: Some(Role::Admin),
        mount: |_| put(admin_api::put_member).layer(DefaultBodyLimit::max(admin_api::MAX_BODY)),
    },
    #[cfg(unix)]
    Route {
        method: "DELETE",
        path: "/v1/admin/members/{id}",
        role: Some(Role::Admin),
        mount: |_| delete(admin_api::remove_member),
    },
    #[cfg(unix)]
    Route {
        method: "POST",
        path: "/v1/admin/members/{id}/promote",
        role: Some(Role::Admin),
        mount: |_| post(admin_api::promote),
    },
    #[cfg(unix)]
    Route {
        method: "POST",
        path: "/v1/admin/transfer-leader",
        role: Some(Role::Admin),
        mount: |_| post(admin_api::transfer_leader),
    },
    #[cfg(unix)]
    Route {
        method: "POST",
        path: "/v1/admin/checkpoint",
        role: Some(Role::Admin),
        mount: |_| post(admin_api::checkpoint),
    },
    #[cfg(unix)]
    Route {
        method: "POST",
        path: "/v1/admin/finalize",
        role: Some(Role::Admin),
        mount: |_| post(admin_api::finalize),
    },
    Route {
        method: "GET",
        path: "/healthz",
        role: None,
        mount: |_| get(healthz),
    },
    Route {
        method: "GET",
        path: "/readyz",
        role: None,
        mount: |_| get(readyz),
    },
    Route {
        method: "GET",
        path: "/status",
        role: None,
        mount: |_| get(status),
    },
    Route {
        method: "GET",
        path: "/metrics",
        role: Some(Role::Metrics),
        mount: |_| get(metrics),
    },
];

/// The method and path of every route the server serves, as
/// `("POST", "/v1/search")`. A path parameter is written `{key}`.
pub fn routes() -> impl Iterator<Item = (&'static str, &'static str)> {
    ROUTES.iter().map(|route| (route.method, route.path))
}

/// The prefix of the paths that are for the admin role, and nothing else.
const ADMIN: &str = "/v1/admin";

/// Whether `path` is `/v1/admin` or under it.
pub(crate) fn is_admin_path(path: &str) -> bool {
    path.strip_prefix(ADMIN)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// The role a route takes. Whatever its row says, a route under `/v1/admin`
/// takes the admin role: the default of that namespace is closed, and a row
/// that forgot its role does not open it (`tests/auth.rs` and the tests below
/// hold the rows to it as well).
fn role_of(route: &Route) -> Option<Role> {
    if is_admin_path(route.path) {
        Some(Role::Admin)
    } else {
        route.role
    }
}

/// What to answer a request for a path or a method the routes do not have,
/// when it is for `/v1/admin`: nothing is said of that namespace, not even that
/// a path is not in it, to a caller that has no admin token.
fn admin_refusal(app: &App, uri: &Uri, headers: &HeaderMap) -> Option<Response> {
    if is_admin_path(uri.path()) {
        app.auth.authorize(Role::Admin, headers).err()
    } else {
        None
    }
}

/// The routes, to be driven in a process: the whole of [`app_routes`], with the clock
/// on the bodies of its requests that a connection of the node puts on them
/// itself (see [`crate::serve`]).
pub(crate) fn router(app: Arc<App>) -> Router {
    let clock = BodyClock(app.config.body_timeout);
    app_routes(app).layer(clock)
}

/// The routes: every path of the client port, with the role each takes and the
/// room each takes of the bodies in flight.
pub(crate) fn app_routes(app: Arc<App>) -> Router {
    let max_body = app.config.max_body;
    let inflight = Inflight::new(app.config.max_inflight_bytes, max_body, app.metrics.clone());
    // Rows of one path merge into one method router. The layer of a role is
    // `route_layer`: it runs for a method the route takes, so that a method it
    // does not take is still a 405, whoever asks. The last layer added runs
    // first: the role is checked, then the room for the body is taken.
    ROUTES
        .iter()
        .fold(Router::new(), |router, route| {
            let mut mounted = (route.mount)(&app.config);
            if let Some(role) = role_of(route) {
                let each = match role {
                    Role::Search => Some(max_body),
                    Role::Write => Some(app.config.max_write_body),
                    // A few hundred bytes of JSON, which `admin_api` limits.
                    Role::Admin | Role::Metrics => None,
                };
                if let Some(each) = each {
                    mounted =
                        mounted.route_layer(from_fn_with_state(inflight.for_route(each), admit));
                }
                let guarded = Guard {
                    auth: app.auth.clone(),
                    role,
                };
                mounted = mounted.route_layer(from_fn_with_state(guarded, guard));
            }
            router.route(route.path, mounted)
        })
        .fallback(no_such_path)
        .method_not_allowed_fallback(wrong_method)
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(app)
}

/// Search parameters, all optional, in the query string: a preset, and
/// options that replace the preset's.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Params {
    /// The preset to start from; the default preset without it.
    preset: Option<String>,
    /// `min_total_votes`: a fixed floor on total votes, raised to the
    /// server's minimum floor. The preset's floor is used without it.
    min_total_votes: Option<u32>,
    /// `min_best_votes`: the floor on the best bin.
    min_best_votes: Option<u32>,
    /// Postings per `(hash, reference)` that vote; 0 lets all vote.
    fanout: Option<usize>,
    offset_tolerance: Option<u32>,
    min_noise_bins: Option<usize>,
    /// Times kept per query hash; 0 keeps all.
    max_times: Option<usize>,
    /// Report each candidate's votes within this many bins of its best Δ.
    near_bins: Option<u32>,
    /// Report each candidate's second peak.
    second_peak: Option<bool>,
}

impl Params {
    /// The options the request sets itself.
    fn settings(&self) -> Settings {
        Settings {
            min_total_votes: self.min_total_votes,
            min_best_votes: self.min_best_votes,
            fanout: self.fanout,
            offset_tolerance: self.offset_tolerance,
            min_noise_bins: self.min_noise_bins,
            max_times: self.max_times,
            near_bins: self.near_bins,
            second_peak: self.second_peak,
            ..Settings::default()
        }
    }
}

#[derive(Serialize)]
struct Found<'a> {
    /// The log position the node had applied: `null` until there is a log.
    lsn: Option<u64>,
    /// The manifest generation of the catalog searched (`null` for a
    /// snapshot).
    generation: Option<u64>,
    /// Loads since the server started: which catalog answered.
    version: u64,
    candidates: Candidates<'a>,
}

/// The candidates of a search, named by key as they are written.
struct Candidates<'a> {
    list: &'a [Candidate],
    keys: KeyReader<'a>,
    /// The search was asked for second peaks: each candidate says whether
    /// it has one.
    second_peak: bool,
}

impl Serialize for Candidates<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            self.list
                .iter()
                .map(|c| Hit::new(c, &self.keys, self.second_peak)),
        )
    }
}

#[derive(Serialize)]
struct Hit {
    /// The key of the reference; `null` for one added without a key, which
    /// a server serves only with `--allow-keyless`.
    key: Option<Uuid>,
    /// The catalog's own id for the reference.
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
    /// Votes within `near_bins` of the best Δ; absent unless asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    near_votes: Option<u32>,
    /// The second peak; absent unless asked for, `null` when no bin lies
    /// more than `offset_tolerance` from the best.
    #[serde(skip_serializing_if = "Option::is_none")]
    second_peak: Option<SecondPeak>,
}

/// A candidate's second peak, when asked for.
#[derive(Serialize)]
#[serde(untagged)]
enum SecondPeak {
    /// No bin lies more than `offset_tolerance` from the best: `null`.
    Nothing,
    Bin(Peak),
}

/// A bin other than the best: its Δ, votes and the span of its query times.
#[derive(Serialize)]
struct Peak {
    delta: i64,
    votes: u32,
    first_time: u32,
    last_time: u32,
}

impl Hit {
    fn new(c: &Candidate, keys: &KeyReader<'_>, second_peak: bool) -> Self {
        Self {
            key: keys.key(c.reference).map(Uuid),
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
            near_votes: c.near_votes,
            second_peak: second_peak.then_some(match c.second_peak {
                Some(bin) => SecondPeak::Bin(Peak {
                    delta: bin.delta,
                    votes: bin.votes,
                    first_time: bin.first_time,
                    last_time: bin.last_time,
                }),
                None => SecondPeak::Nothing,
            }),
        }
    }
}

pub(crate) fn error(status: StatusCode, message: impl Into<String>) -> Response {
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

/// A 503 that tells the caller to try again, here or on another node.
pub(crate) fn unavailable(message: &'static str) -> Response {
    let mut response = error(StatusCode::SERVICE_UNAVAILABLE, message);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    response
}

/// [`unavailable`] with a message made at run time.
#[cfg(unix)]
pub(crate) fn unavailable_with(message: String) -> Response {
    let mut response = error(StatusCode::SERVICE_UNAVAILABLE, message);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    response
}

/// Any path that is not a route, the unversioned ones of earlier releases
/// among them. Under `/v1/admin` it is a 401 or a 403 to a caller without an
/// admin token, as a route there would be.
async fn no_such_path(State(app): State<Arc<App>>, uri: Uri, headers: HeaderMap) -> Response {
    admin_refusal(&app, &uri, &headers)
        .unwrap_or_else(|| error(StatusCode::NOT_FOUND, "no such path"))
}

async fn wrong_method(State(app): State<Arc<App>>, uri: Uri, headers: HeaderMap) -> Response {
    admin_refusal(&app, &uri, &headers).unwrap_or_else(|| {
        error(
            StatusCode::METHOD_NOT_ALLOWED,
            "the path does not take this method",
        )
    })
}

/// A search request that passed every check made before the queue.
pub(crate) struct Accepted<'a> {
    pub(crate) body: Bytes,
    /// How long it may take from its arrival.
    pub(crate) budget: Duration,
    /// The preset it names, or the default, with the options the request
    /// sets itself.
    pub(crate) preset: Preset,
    /// The name of that preset as the configuration has it.
    pub(crate) name: &'a str,
    /// Its place among the configuration's presets, which is its place in
    /// the metrics.
    pub(crate) index: usize,
    /// The log position the request waits for the node to have applied
    /// (`x-min-lsn`), if it names one.
    pub(crate) min_lsn: Option<u64>,
}

/// The status and message of a body that could not be read: 413 for one over
/// `max` bytes, 408 for one that did not arrive in time, and what the
/// extractor says for the rest.
pub(crate) fn unread_body(e: &BytesRejection, max: usize) -> (StatusCode, String) {
    match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("the body is over {max} bytes"),
        ),
        _ if is_body_timeout(e) => (StatusCode::REQUEST_TIMEOUT, e.body_text()),
        status => (status, e.body_text()),
    }
}

/// Check what a search request says. The error is the status and message
/// of the first thing wrong with it.
pub(crate) fn accept<'a>(
    config: &'a Config,
    params: Result<UrlQuery<Params>, QueryRejection>,
    headers: &HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Accepted<'a>, (StatusCode, String)> {
    let UrlQuery(params) = params.map_err(|e| (StatusCode::BAD_REQUEST, e.body_text()))?;
    let body = body.map_err(|e| unread_body(&e, config.max_body))?;
    if !body.len().is_multiple_of(8) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "the body is (hash, time) pairs of little-endian u32s, 8 bytes each, not {} bytes",
                body.len()
            ),
        ));
    }
    let budget = match headers.get("x-deadline-ms") {
        None => config.deadline,
        Some(value) => match value.to_str().ok().and_then(|v| v.parse().ok()) {
            Some(ms) => Duration::from_millis(ms).min(config.deadline),
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "x-deadline-ms is a count of milliseconds".into(),
                ));
            }
        },
    };
    let min_lsn = match headers.get("x-min-lsn") {
        None => None,
        Some(value) => match value.to_str().ok().and_then(|v| v.parse().ok()) {
            Some(lsn) => Some(lsn),
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "x-min-lsn is a log position, a whole number".into(),
                ));
            }
        },
    };
    let presets = &config.presets;
    let (index, (name, preset)) = match params.preset.as_deref() {
        None => (presets.default_index(), presets.default_preset()),
        Some(name) => match presets.index_of(name).zip(presets.get(name)) {
            Some(found) => found,
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "unknown preset {name:?} (the presets are {})",
                        presets.names().collect::<Vec<_>>().join(", ")
                    ),
                ));
            }
        },
    };
    let mut preset = *preset;
    preset.apply(&params.settings());
    Ok(Accepted {
        body,
        budget,
        preset,
        name,
        index,
        min_lsn,
    })
}

/// Wait, until `deadline`, for the catalog searches read to have applied log
/// position `min` (`x-min-lsn`). `Ok` when it has; otherwise the outcome and
/// the answer to give. A node that is there already answers without waiting,
/// and a search that does not name a position never comes here.
async fn applied_to(app: &App, min: u64, deadline: Instant) -> Result<(), (Outcome, Response)> {
    // The mutant of the network fault tests: a search that does not wait for the
    // position it carries. Never build a node that serves with it.
    if cfg!(feature = "mutant-ignore-min-lsn") {
        return Ok(());
    }
    // The start of every log, which every node has reached: this is also
    // what a node that has no log can say.
    if min == 0 {
        return Ok(());
    }
    let Some(progress) = &app.progress else {
        return Err((
            Outcome::BadRequest,
            error(
                StatusCode::BAD_REQUEST,
                "this node has no log position to wait for: x-min-lsn is for a node that writes",
            ),
        ));
    };
    if *progress.borrow() >= min {
        return Ok(());
    }
    app.metrics.lsn_waits.fetch_add(1, Relaxed);
    let mut progress = progress.clone();
    let waited = Instant::now();
    let reached = tokio::time::timeout_at(
        deadline.into(),
        progress.wait_for(|applied| *applied >= min),
    )
    .await
    .map(|reached| reached.map(|_| ()));
    app.metrics.lsn_wait.observe(waited.elapsed());
    match reached {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err((Outcome::Rejected, unavailable("the node is stopping"))),
        Err(_) => {
            app.metrics.lsn_timeouts.fetch_add(1, Relaxed);
            let applied = *progress.borrow();
            Err((
                Outcome::Expired,
                error(
                    StatusCode::GATEWAY_TIMEOUT,
                    format!(
                        "the deadline passed before the node applied log position {min} \
                         (it had applied {applied})"
                    ),
                ),
            ))
        }
    }
}

/// How a search that was queued ended, and the answer to give.
struct Answered {
    outcome: Outcome,
    response: Response,
    /// The search on its thread; zero if it never ran.
    search: Duration,
    candidates: usize,
}

fn answered(answer: Result<Result<Reply, RecvError>, Elapsed>, second_peak: bool) -> Answered {
    let ended = |outcome, response| Answered {
        outcome,
        response,
        search: Duration::ZERO,
        candidates: 0,
    };
    match answer {
        Ok(Ok(Reply {
            answer: Answer::Done { candidates, loaded },
            took,
        })) => {
            let found = Found {
                lsn: loaded.lsn,
                generation: loaded.generation,
                version: loaded.version,
                candidates: Candidates {
                    list: &candidates,
                    keys: loaded.keys.reader(),
                    second_peak,
                },
            };
            Answered {
                search: took,
                candidates: candidates.len(),
                ..ended(Outcome::Ok, Json(found).into_response())
            }
        }
        Ok(Ok(Reply {
            answer: Answer::Failed(e),
            took,
        })) => Answered {
            search: took,
            ..ended(
                Outcome::Failed,
                error(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
            )
        },
        Ok(Ok(Reply {
            answer: Answer::Busy,
            took,
        })) => Answered {
            search: took,
            ..ended(
                Outcome::Rejected,
                unavailable("the memory for searches is in use"),
            )
        },
        Ok(Ok(Reply {
            answer: Answer::TooLarge { bytes, most },
            took,
        })) => Answered {
            search: took,
            ..ended(
                Outcome::Failed,
                error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!(
                        "the search needs {bytes} bytes of memory, more than the {most} that one \
                         search may have: raise its vote floor or send fewer rows"
                    ),
                ),
            )
        },
        Ok(Ok(Reply {
            answer: Answer::Expired,
            ..
        }))
        | Err(_) => ended(
            Outcome::Expired,
            error(StatusCode::GATEWAY_TIMEOUT, "the deadline passed"),
        ),
        Ok(Ok(Reply {
            answer: Answer::Panicked,
            took,
        })) => Answered {
            search: took,
            ..ended(
                Outcome::Panicked,
                error(StatusCode::INTERNAL_SERVER_ERROR, "the search failed"),
            )
        },
        Ok(Err(_)) => ended(
            Outcome::Panicked,
            error(StatusCode::INTERNAL_SERVER_ERROR, "the search failed"),
        ),
    }
}

/// Log a search that panicked, or took `--slow-search-ms` or longer from
/// its arrival: its preset by the name the configuration gives it, its size,
/// how it ended and where the time went. What the request carried is never
/// logged. For any other search this is a comparison.
fn note(app: &App, name: &str, rows: usize, done: &Answered, took: Duration) {
    let panicked = matches!(done.outcome, Outcome::Panicked);
    let slow = app.config.slow_search;
    if !panicked && (slow.is_zero() || took < slow) {
        return;
    }
    let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    let fields = [
        ("role", Role::Search.name().into()),
        ("preset", name.into()),
        ("rows", rows.into()),
        ("outcome", done.outcome.label().into()),
        ("status", done.response.status().as_u16().into()),
        ("request_us", micros(took).into()),
        ("search_us", micros(done.search).into()),
        ("candidates", done.candidates.into()),
    ];
    if panicked {
        app.config.log.error("search_panicked", &fields);
    } else {
        app.config.log.warn("slow_search", &fields);
    }
}

/// `POST /v1/search`: the body is the clip's `(hash, time)` rows, each two
/// little-endian `u32`s; the answer is the candidates as JSON.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
async fn search(
    State(app): State<Arc<App>>,
    params: Result<UrlQuery<Params>, QueryRejection>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let arrived = Instant::now();
    let Accepted {
        body,
        budget,
        preset,
        name,
        index,
        min_lsn,
    } = match accept(&app.config, params, &headers, body) {
        Ok(accepted) => accepted,
        Err((status, message)) => {
            app.metrics.count(Outcome::BadRequest);
            return error(status, message);
        }
    };
    if !app.ready.load(Relaxed) {
        app.metrics.count(Outcome::Rejected);
        return unavailable("not ready");
    }
    let config = &app.config;
    let rows = body.len() / 8;
    let options = preset.options(rows, config.min_floor, config.max_votes);
    let deadline = arrived + budget;
    if let Some(min) = min_lsn
        && let Err((outcome, response)) = applied_to(&app, min, deadline).await
    {
        app.metrics.count(outcome);
        if matches!(outcome, Outcome::Expired) {
            app.metrics.preset(index).answered(arrived.elapsed());
        }
        return response;
    }
    let (reply, answer) = oneshot::channel();
    let job = Job {
        body,
        max_times: preset.max_times,
        options,
        deadline,
        preset: index,
        reply,
    };
    if !app.pool.submit(job) {
        app.metrics.count(Outcome::Rejected);
        return unavailable("every search thread is busy");
    }
    let done = answered(
        tokio::time::timeout_at(deadline.into(), answer).await,
        preset.second_peak,
    );
    let took = arrived.elapsed();
    app.metrics.count(done.outcome);
    app.metrics.preset(index).answered(took);
    note(&app, name, rows, &done, took);
    done.response
}

#[derive(Serialize)]
struct Reference {
    key: Uuid,
    /// The key has a live reference. A removed key is still known, at the
    /// version of its removal.
    live: bool,
    /// The latest version of the key: of its reference, or of its removal.
    version: u64,
    /// Rows the catalog holds for it; `null` unless it is live.
    rows: Option<u32>,
    /// The log position the node had applied: `null` until there is a log.
    lsn: Option<u64>,
}

/// `GET /v1/refs/{key}`: whether the key has a live reference in the
/// catalog served, its version and its rows.
async fn reference(State(app): State<Arc<App>>, Path(key): Path<String>) -> Response {
    let key = match key.parse::<Uuid>() {
        Ok(key) => key,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.to_string()),
    };
    if !app.ready.load(Relaxed) {
        return unavailable("not ready");
    }
    let loaded = app.current.load_full();
    let Some(known) = loaded.keys.find(&key.0) else {
        let message = if loaded.keys.known() == 0 {
            "the catalog served has no keys"
        } else {
            "no such key"
        };
        return error(StatusCode::NOT_FOUND, message);
    };
    let version = known.version;
    let rows = match known.live {
        None => None,
        Some(id) => match rows_of(&loaded, id).await {
            Some(rows) => Some(rows),
            None => return error(StatusCode::INTERNAL_SERVER_ERROR, "the count failed"),
        },
    };
    Json(Reference {
        key,
        live: rows.is_some(),
        version,
        rows,
        lsn: loaded.lsn,
    })
    .into_response()
}

/// The rows of reference `id`. The first call after a load counts every
/// reference's, which takes a pass over the catalog: that runs on a thread
/// of its own, not an async one.
async fn rows_of(loaded: &Arc<Loaded>, id: u32) -> Option<u32> {
    if loaded.rows_counted() {
        return Some(loaded.rows_of(id));
    }
    let counting = loaded.clone();
    tokio::task::spawn_blocking(move || counting.rows_of(id))
        .await
        .ok()
}

/// The parameters of `GET /v1/admin/digests`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DigestParams {
    /// Threads the pass may take, 1 to [`digests::MAX_THREADS`]; 1 without it.
    threads: Option<usize>,
}

/// `GET /v1/admin/digests`: the reference digests of the catalog as loaded,
/// one JSON line per live keyed reference, sorted by key, streamed. The
/// pass over the postings runs on a thread of its own, one at a time.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
async fn digests(
    State(app): State<Arc<App>>,
    params: Result<UrlQuery<DigestParams>, QueryRejection>,
) -> Response {
    let UrlQuery(params) = match params {
        Ok(params) => params,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.body_text()),
    };
    let threads = params.threads.unwrap_or(1);
    if !(1..=digests::MAX_THREADS).contains(&threads) {
        return error(
            StatusCode::BAD_REQUEST,
            format!("threads is 1 to {}", digests::MAX_THREADS),
        );
    }
    if !app.ready.load(Relaxed) {
        return unavailable("not ready");
    }
    let Some(running) = digests::Running::start(&app) else {
        return unavailable("a digest pass is already running");
    };
    let loaded = app.current.load_full();
    let subject = match &loaded.keys {
        KeyTable::Saved(_) => digests::Subject::Loaded(loaded.clone()),
        // A node that writes: the store's catalog and keys, between batches.
        KeyTable::Live(_) => {
            #[cfg(unix)]
            let snapshot = match (&app.writes, &app.group) {
                (Some(writes), _) => writes.snapshot().await,
                (None, Some(group)) => group.snapshot().await,
                (None, None) => None,
            };
            #[cfg(not(unix))]
            let snapshot = None;
            match snapshot {
                Some(store) => digests::Subject::Store(Box::new(store)),
                None => return unavailable("the write path has stopped"),
            }
        }
    };
    let mut response = Response::new(digests::stream(&app, subject, threads, running));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-ndjson"),
    );
    headers.insert("x-catalog-version", loaded.version.into());
    if let Some(generation) = loaded.generation {
        headers.insert("x-catalog-generation", generation.into());
    }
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
    /// What the node knows of its group, on a node of one.
    #[serde(skip_serializing_if = "Option::is_none")]
    group: Option<GroupStatus>,
    /// The release this node is, and the formats it writes and reads: what an
    /// upgrade reads off every node (see `crate::release`).
    release: ReleaseStatus,
}

/// What `/status` says of releases and formats.
#[derive(Serialize)]
struct ReleaseStatus {
    /// This build's release number: what its peer hello says.
    release: u16,
    /// This build's version.
    version: &'static str,
    /// The oldest release this build runs beside and reads the formats of.
    oldest: u16,
    /// The release whose formats the node writes: `oldest` until the group is
    /// finalized, then `release`.
    level: u16,
    /// The group has been finalized at this build's release.
    finalized: bool,
    /// The versions of the files the node writes now, and the range it reads.
    formats: FormatsStatus,
    /// On a node of a group: the release each peer last said, from the hellos
    /// to and from this node.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    peers: Vec<crate::release::PeerRelease>,
}

#[derive(Serialize)]
struct FormatsStatus {
    /// The format of the WAL segments made now.
    wal_segment: u16,
    /// The format of the metadata of the checkpoints made now: 1 for a node that
    /// leads its own log.
    checkpoint: u16,
    /// The WAL segment formats read, lowest and highest.
    reads_wal_segment: [u16; 2],
    /// The formats of a group's checkpoint metadata read, lowest and highest.
    reads_checkpoint: [u16; 2],
}

fn release_status(app: &App) -> ReleaseStatus {
    use crate::release::{CHECKPOINT_READS, OLDEST, RELEASE, WAL_SEGMENT_READS};
    let formats = app.config.level.formats();
    ReleaseStatus {
        release: RELEASE,
        version: env!("CARGO_PKG_VERSION"),
        oldest: OLDEST,
        level: app.config.level.get(),
        finalized: app.config.level.finalized(),
        formats: FormatsStatus {
            wal_segment: formats.wal_segment,
            checkpoint: if app.config.group.is_some() {
                formats.checkpoint
            } else {
                1
            },
            reads_wal_segment: [*WAL_SEGMENT_READS.start(), *WAL_SEGMENT_READS.end()],
            reads_checkpoint: [*CHECKPOINT_READS.start(), *CHECKPOINT_READS.end()],
        },
        peers: release_peers(app),
    }
}

#[cfg(unix)]
fn release_peers(app: &App) -> Vec<crate::release::PeerRelease> {
    app.group
        .as_ref()
        .map_or_else(Vec::new, crate::raft::Group::peer_releases)
}

#[cfg(not(unix))]
fn release_peers(_app: &App) -> Vec<crate::release::PeerRelease> {
    Vec::new()
}

#[cfg(unix)]
use crate::raft::GroupStatus;
/// Without a group to ask: nothing that is serialized.
#[cfg(not(unix))]
#[derive(Serialize)]
struct GroupStatus {}

#[cfg(unix)]
fn group_status(app: &App) -> Option<GroupStatus> {
    app.group.as_ref().map(crate::raft::Group::status)
}

#[cfg(not(unix))]
fn group_status(_app: &App) -> Option<GroupStatus> {
    None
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
        group: group_status(&app),
        release: release_status(&app),
    })
}

/// A gauge of `/metrics`: its name, its help, and its value.
type Gauge = (&'static str, &'static str, f64);

/// The gauges of a node that writes, none for one that only reads: the log
/// position it has applied and where its log stands, whose differences are
/// the lags (appended and applied, durable and appended) and whose first
/// position shows how much log is kept. Read from atomics: a scrape waits for
/// no write.
fn write_gauges(app: &App, applied: Option<u64>) -> Vec<Gauge> {
    #[cfg(unix)]
    if let (Some(writes), Some(applied)) = (&app.writes, applied) {
        let extent = writes.extent();
        return vec![
            (
                "hashtally_applied_lsn",
                "The log position of the last operation applied and served.",
                applied as f64,
            ),
            (
                "hashtally_wal_appended_lsn",
                "The log position of the last record appended.",
                extent.last() as f64,
            ),
            (
                "hashtally_wal_durable_lsn",
                "The log position of the last record a sync has made durable.",
                extent.durable() as f64,
            ),
            (
                "hashtally_wal_first_lsn",
                "The first log position the log still holds; one past the last when it holds none.",
                extent.first() as f64,
            ),
            (
                "hashtally_wal_bytes",
                "Bytes of the log's segment files.",
                extent.bytes() as f64,
            ),
        ];
    }
    #[cfg(unix)]
    if let (Some(group), Some(applied)) = (&app.group, applied) {
        let mut gauges = group.gauges();
        gauges.push((
            "hashtally_applied_lsn",
            "The log position of the last operation applied and served.",
            applied as f64,
        ));
        return gauges;
    }
    #[cfg(not(unix))]
    let _ = (app, applied);
    Vec::new()
}

/// `GET /metrics`: Prometheus text.
async fn metrics(State(app): State<Arc<App>>) -> Response {
    let loaded = app.current.load();
    let catalog = &loaded.catalog;
    let loaded_at = loaded
        .at
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());
    let mut gauges = vec![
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
            "hashtally_catalog_keys",
            "Keys known: with a live reference, or a record of their removal.",
            loaded.keys.known() as f64,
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
        (
            "hashtally_release",
            "The release number of this build: what its peer hello says (see the upgrade rules).",
            f64::from(crate::release::RELEASE),
        ),
        (
            "hashtally_format_level",
            "The release whose file formats this node writes: the previous release's until the group is finalized.",
            f64::from(app.config.level.get()),
        ),
        (
            "hashtally_finalized",
            "1 when the group has been finalized at this build's release, 0 before.",
            f64::from(u8::from(app.config.level.finalized())),
        ),
    ];
    gauges.extend(write_gauges(&app, loaded.lsn));
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut text = app.metrics.render(&gauges);
    #[cfg(unix)]
    if let Some(group) = &app.group {
        group.render_metrics(&mut text);
    }
    #[cfg(unix)]
    app.metrics.room.render(&mut text);
    app.auth.render_metrics(&mut text);
    app.config.log.render_metrics(&mut text);
    #[cfg(unix)]
    if let Some(archived) = &app.archived {
        archived.render(&mut text);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A search refused for the memory others hold is one to send again; one
    /// that needs more than a search may have is not.
    #[test]
    fn a_search_without_memory_is_a_503_or_a_422_by_whether_to_try_again() {
        let answer = |answer| {
            let took = Duration::ZERO;
            answered(Ok(Ok(Reply { answer, took })), false)
        };
        let busy = answer(Answer::Busy);
        assert!(matches!(busy.outcome, Outcome::Rejected));
        assert_eq!(busy.response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.response.headers()[header::RETRY_AFTER], "1");
        let large = answer(Answer::TooLarge { bytes: 9, most: 8 });
        assert!(matches!(large.outcome, Outcome::Failed));
        assert_eq!(large.response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!large.response.headers().contains_key(header::RETRY_AFTER));
    }

    /// Every route under `/v1/admin` takes the admin role, in its row as well
    /// as in the router (`role_of`): a new row that forgets its role is found
    /// here, and would not have been open anyway.
    #[test]
    fn everything_under_admin_is_for_the_admin_role() {
        let mut under = 0;
        for route in ROUTES {
            if is_admin_path(route.path) {
                under += 1;
                assert_eq!(
                    route.role,
                    Some(Role::Admin),
                    "{} {} is under /v1/admin: its row takes the admin role",
                    route.method,
                    route.path
                );
                assert_eq!(role_of(route), Some(Role::Admin));
            }
        }
        assert!(under >= 1, "the digests, at least");
    }

    /// A row with no role is a route open to anyone who can reach the port:
    /// there are three, the probes, and a fourth is a decision to be made here.
    #[test]
    fn the_routes_that_take_no_token_are_the_three_probes() {
        let open: Vec<&str> = ROUTES
            .iter()
            .filter(|route| role_of(route).is_none())
            .map(|route| route.path)
            .collect();
        assert_eq!(open, ["/healthz", "/readyz", "/status"]);
        for route in ROUTES {
            if route.path.starts_with("/v1/") {
                assert!(role_of(route).is_some(), "{} {}", route.method, route.path);
            }
        }
    }

    /// A row that says a role the route's namespace does not take is a mistake
    /// that is not made silently: the router takes the namespace's role, and
    /// this is how a row that disagrees is found.
    #[test]
    fn a_row_under_admin_that_says_another_role_is_overruled() {
        let row = Route {
            method: "GET",
            path: "/v1/admin/forgotten",
            role: None,
            mount: |_| get(healthz),
        };
        assert_eq!(role_of(&row), Some(Role::Admin));
        let row = Route {
            role: Some(Role::Search),
            ..row
        };
        assert_eq!(role_of(&row), Some(Role::Admin));
    }

    #[test]
    fn a_path_is_under_admin_at_a_slash_and_nowhere_else() {
        for yes in [
            "/v1/admin",
            "/v1/admin/",
            "/v1/admin/x",
            "/v1/admin/members/7/promote",
        ] {
            assert!(is_admin_path(yes), "{yes}");
        }
        for no in [
            "/v1/administrator",
            "/v1/adminx/",
            "/v1/admi",
            "/v2/admin",
            "/V1/admin",
            "/v1/refs/admin",
            "/v1",
            "/",
            "",
        ] {
            assert!(!is_admin_path(no), "{no}");
        }
    }
}
