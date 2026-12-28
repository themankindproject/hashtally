//! The write routes: `PUT` and `DELETE /v1/refs/{key}` and
//! `POST /v1/refs:batch`.
//!
//! A request is checked whole before anything is queued: the key, the
//! version, the rows and their limits, or every operation of a batch. Then
//! it is one [`Batch`] handed to the write path, which logs it, makes it
//! durable, applies it, publishes the catalog and answers; the handler only
//! waits. The body is read once and never parsed into rows: a `PUT`'s rows
//! are copied once behind their head, and a batch body is logged and applied
//! from the bytes it arrived in.
//!
//! Every write is safe to send again. Its version decides: one the key
//! already has, or older, is answered `ignored`.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{Path, Query as UrlQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize, Serializer};

use crate::App;
use crate::config::Config;
#[cfg(unix)]
use crate::http::unavailable_with;
use crate::http::{error, unavailable, unread_body};
use crate::ops::{Batch, ROW_LEN};
use crate::uuid::Uuid;

/// The header that carries the version of a `PUT`.
pub(crate) const VERSION_HEADER: &str = "x-version";

/// How long a write may wait to reach the log. One that has not by then is
/// dropped unapplied and answered 504.
const LOG_DEADLINE: Duration = Duration::from_secs(10);

/// How long a request waits for the answer of a write that reached the log.
/// The write is applied whether or not anyone still waits.
const ANSWER_WAIT: Duration = Duration::from_secs(60);

/// What one operation did and the log position it took.
#[derive(Serialize)]
struct Done {
    status: &'static str,
    lsn: u64,
}

/// The answer to a batch: each operation's, in the order sent.
#[derive(Serialize)]
struct BatchDone {
    results: Results,
}

#[cfg(unix)]
struct Results(Vec<crate::write::Outcome>);
#[cfg(not(unix))]
struct Results(Vec<()>);

impl Serialize for Results {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[cfg(unix)]
        return serializer.collect_seq(self.0.iter().map(|o| Done {
            status: o.status.word(),
            lsn: o.lsn,
        }));
        #[cfg(not(unix))]
        serializer.collect_seq(self.0.iter())
    }
}

/// The parameters of `DELETE /v1/refs/{key}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RemoveParams {
    /// The version the removal is made at.
    version: u64,
}

/// One operation or many: how the answer is shaped.
#[derive(Clone, Copy)]
enum Shape {
    One,
    Many,
}

/// A write body: the bytes, or the answer to a body that could not be read.
fn body_of(config: &Config, body: Result<Bytes, BytesRejection>) -> Result<Bytes, Response> {
    body.map_err(|e| {
        let (status, message) = unread_body(&e, config.max_write_body);
        error(status, message)
    })
}

fn key_of(key: &str) -> Result<Uuid, Response> {
    key.parse::<Uuid>()
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))
}

/// `PUT /v1/refs/{key}`: add the reference of the key, or replace the one it
/// has, with the rows of the body at the version of the `x-version` header.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn put(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let arrived = Instant::now();
    let response = match parse_put(&app.config, &key, &headers, body) {
        Ok(batch) => submit(&app, batch, Shape::One, arrived).await,
        Err(answer) => answer,
    };
    counted(&app, response)
}

/// Check a `PUT` whole before anything is queued: its key, its version, its
/// body and the rows of it. The batch is the one upsert, or the answer to give.
pub(crate) fn parse_put(
    config: &Config,
    key: &str,
    headers: &HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Batch, Response> {
    let key = key_of(key)?;
    let version = match headers
        .get(VERSION_HEADER)
        .map(|v| v.to_str().map(str::parse::<u64>))
    {
        Some(Ok(Ok(version))) => version,
        Some(_) => {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "x-version is the reference's version: an unsigned 64-bit integer",
            ));
        }
        None => {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "x-version, the reference's version, is required",
            ));
        }
    };
    let body = body_of(config, body)?;
    if body.is_empty() || !body.len().is_multiple_of(ROW_LEN) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "the body is the reference's (hash, time) rows, at least one: little-endian u32 \
             pairs, 8 bytes a row (a removal empties a key)",
        ));
    }
    let rows = body.len() / ROW_LEN;
    if rows > config.max_rows {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "{rows} rows are over the limit of {} for one reference",
                config.max_rows
            ),
        ));
    }
    Ok(Batch::upsert(&key.0, version, &body))
}

/// Count `response` by the class of its status.
fn counted(app: &App, response: Response) -> Response {
    let class = match response.status().as_u16() {
        200..=299 => 0,
        400..=499 => 1,
        _ => 2,
    };
    app.metrics.writes.answered[class].fetch_add(1, Relaxed);
    response
}

/// `DELETE /v1/refs/{key}?version=N`: remove the reference of the key at
/// version `N`, leaving a removal record.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn delete(
    State(app): State<Arc<App>>,
    Path(key): Path<String>,
    params: Result<UrlQuery<RemoveParams>, QueryRejection>,
) -> Response {
    let arrived = Instant::now();
    let response = match parse_delete(&key, params) {
        Ok(batch) => submit(&app, batch, Shape::One, arrived).await,
        Err(answer) => answer,
    };
    counted(&app, response)
}

/// `POST /v1/refs:batch`: many upserts and removals in one body, each an
/// operation's tag byte and its payload, back to back (see [`crate::ops`]).
/// Applied in order, each with its own status and log position.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn batch(
    State(app): State<Arc<App>>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let arrived = Instant::now();
    let response = match parse_batch(&app.config, body) {
        Ok(batch) => submit(&app, batch, Shape::Many, arrived).await,
        Err(answer) => answer,
    };
    counted(&app, response)
}

/// Check the body of a `POST /v1/refs:batch` whole: every operation of it.
pub(crate) fn parse_batch(
    config: &Config,
    body: Result<Bytes, BytesRejection>,
) -> Result<Batch, Response> {
    body_of(config, body).and_then(|body| {
        Batch::parse(body, config.max_rows).map_err(|e| {
            let status = if e.is_too_large() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            error(status, e.to_string())
        })
    })
}

/// Check the parameters of a `DELETE`, and make its batch: the key and the
/// version the removal is made at.
pub(crate) fn parse_delete(
    key: &str,
    params: Result<UrlQuery<RemoveParams>, QueryRejection>,
) -> Result<Batch, Response> {
    match (key_of(key), params) {
        (Err(answer), _) => Err(answer),
        (Ok(_), Err(e)) => Err(error(StatusCode::BAD_REQUEST, e.body_text())),
        (Ok(key), Ok(UrlQuery(params))) => Ok(Batch::removal(&key.0, params.version)),
    }
}

/// Queue `batch` on the write path and answer once it is durable and
/// applied.
async fn submit(app: &Arc<App>, batch: Batch, shape: Shape, arrived: Instant) -> Response {
    #[cfg(not(unix))]
    {
        let _ = (app, batch, shape, arrived);
        error(
            StatusCode::CONFLICT,
            "this node does not take writes: a node that writes needs a Unix host",
        )
    }
    #[cfg(unix)]
    {
        use crate::write::{Failure, Refused};

        if let Some(group) = app.group.as_ref() {
            return submit_to_group(app, group, &batch, shape, arrived).await;
        }
        let Some(writes) = app.writes.as_ref() else {
            return error(
                StatusCode::CONFLICT,
                "this node serves a catalog another process writes: \
                 send writes to a node started with --store",
            );
        };
        if !app.ready.load(Relaxed) {
            return unavailable("not ready");
        }
        if let Some(why) = app.metrics.room.refusal() {
            return no_room(&why);
        }
        let answer = match writes.submit(batch, Instant::now() + LOG_DEADLINE) {
            Ok(answer) => answer,
            Err(Refused::Full) => return unavailable("the write queue is full"),
            Err(Refused::Stopped) => return unavailable("the node is stopping"),
        };
        let answered = tokio::time::timeout(ANSWER_WAIT, answer).await;
        app.metrics.writes.request.observe(arrived.elapsed());
        match answered {
            Ok(Ok(Ok(outcomes))) => answer_of(outcomes, shape),
            Ok(Ok(Err(Failure::Expired))) => error(
                StatusCode::GATEWAY_TIMEOUT,
                "the write waited too long to reach the log, and nothing of it was applied",
            ),
            Ok(Ok(Err(Failure::Stopped)) | Err(_)) => unavailable("the write path has stopped"),
            // What failed is in the log (the write path says it once, as it
            // stops): not in an answer, which a caller with a write token reads
            // and which would name the node's files.
            Ok(Ok(Err(Failure::Log(_) | Failure::Apply(_)))) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the write failed, and the node takes no more writes (see its log)",
            ),
            Err(_) => error(
                StatusCode::GATEWAY_TIMEOUT,
                "the write is logged and not yet applied: sending it again is safe, \
                 its version decides",
            ),
        }
    }
}

/// The answer to a write refused because the node has no room for it, on a disk
/// (`--disk-full-pct`) or among the reference ids: a 503, the status of every
/// refusal that is the node's state and not the request's, with a `Retry-After`,
/// for room is made by a person or a purge, not at once.
#[cfg(unix)]
fn no_room(why: &str) -> Response {
    let mut response = error(StatusCode::SERVICE_UNAVAILABLE, why.to_owned());
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static(crate::disk::RETRY_AFTER),
    );
    response
}

/// The answer to a write that was made: one operation's, or each of a
/// batch's.
#[cfg(unix)]
fn answer_of(outcomes: Vec<crate::write::Outcome>, shape: Shape) -> Response {
    match shape {
        Shape::One => {
            let outcome = outcomes[0];
            Json(Done {
                status: outcome.status.word(),
                lsn: outcome.lsn,
            })
            .into_response()
        }
        Shape::Many => Json(BatchDone {
            results: Results(outcomes),
        })
        .into_response(),
    }
}

/// Write `batch` through the group the node is a member of: on the leader it
/// is appended to the log, replicated, committed and applied before the answer;
/// on a follower it is sent to the leader and the leader's answer is given. A
/// write that cannot be made for want of a leader (an election is under way,
/// the leader cannot be reached, or leadership moved under it) is refused with
/// a 503 and a `Retry-After`, and is safe to send again: its version decides.
#[cfg(unix)]
async fn submit_to_group(
    app: &Arc<App>,
    group: &crate::raft::Group,
    batch: &Batch,
    shape: Shape,
    arrived: Instant,
) -> Response {
    use crate::raft::Refusal;
    use crate::write::Outcome;

    if !app.ready.load(Relaxed) {
        return unavailable("not ready");
    }
    // The room in the queue is held until the write is answered, as the queue
    // of a node that leads its own log holds it: past it the caller is told to
    // try again at once, and not left to wait with its body in memory.
    let _queued = match app
        .group_queue
        .as_ref()
        .map(|queue| queue.take(batch.as_bytes().len()))
    {
        Some(None) => return unavailable("the write queue is full"),
        Some(Some(admission)) => Some(admission),
        None => None,
    };
    let answered = tokio::time::timeout(ANSWER_WAIT, group.write(batch)).await;
    app.metrics.writes.request.observe(arrived.elapsed());
    match answered {
        Ok(Ok(done)) => {
            let outcomes: Option<Vec<Outcome>> = done
                .iter()
                .map(|d| {
                    d.applied
                        .status()
                        .map(|status| Outcome { status, lsn: d.lsn })
                })
                .collect();
            match outcomes {
                Some(outcomes) => answer_of(outcomes, shape),
                None => error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "an operation was answered as no operation",
                ),
            }
        }
        Ok(Err(Refusal::NotLeader(Some(leader)))) => unavailable_with(format!(
            "leadership moved to node {leader} as the write was made: send it again"
        )),
        Ok(Err(Refusal::NoLeader)) => unavailable("no leader is known: an election is under way"),
        Ok(Err(Refusal::NotLeader(None))) => unavailable(
            "the leader cannot take the write now (no quorum has answered it lately): \
             send it again",
        ),
        Ok(Err(Refusal::Discarded(_))) => unavailable(
            "leadership moved as the write was made, and whether it landed is not known: \
             sending it again is safe, its version decides",
        ),
        // Why, which can name an address of the group's, is for the log and
        // the counters of the peer port, not for a caller of this one.
        Ok(Err(Refusal::Unreachable(_))) => unavailable("the leader could not be reached"),
        Ok(Err(Refusal::Stopped(_))) => unavailable("the node is stopping"),
        Ok(Err(Refusal::Invalid { too_large, message })) => error(
            if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            },
            message,
        ),
        Ok(Err(Refusal::NoRoom(why))) => no_room(&why),
        Ok(Err(Refusal::Failed(why))) => {
            app.config.log.error(
                "write_failed",
                &[("stage", "group".into()), ("error", why.as_str().into())],
            );
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the write failed (see the log)",
            )
        }
        Err(_) => error(
            StatusCode::GATEWAY_TIMEOUT,
            "the write is not yet applied: sending it again is safe, its version decides",
        ),
    }
}

#[cfg(test)]
mod tests {
    /// A node that leads its own log refuses a write it may have no id for, and
    /// takes it once it has.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_without_ids_to_give_refuses_a_write_before_its_log() {
        use std::time::Instant;

        use axum::http::{StatusCode, header::RETRY_AFTER};

        use crate::ops::Batch;
        use crate::{Config, Node, Source, TokenSource, Tokens};

        let dir = std::env::temp_dir().join(format!("hashtally-no-ids-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut config = Config::new(Source::Store {
            path: dir.join("store"),
            wal: dir.join("wal"),
        });
        config.search_threads = 1;
        config.log = crate::Log::off();
        let tokens = ["search", "write", "admin", "metrics"]
            .map(|role| format!("{role} {role}-Zc7YrTn4XwVqLk2oMs9PbJhUfAe3dG5i\n"));
        config.tokens = Some(TokenSource::Fixed(
            Tokens::parse(&tokens.concat()).expect("tokens"),
        ));
        let node = Node::start(config).await.expect("a node");
        let app = &node.app;
        let write = || {
            super::submit(
                app,
                Batch::removal(&[7; 16], 1),
                super::Shape::One,
                Instant::now(),
            )
        };

        // As if the log held as many records to apply as there are ids.
        let extent = app.writes.as_ref().expect("a node that writes").extent();
        extent.set_last(crate::room::IDS_LINE);
        let refused = write().await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers()[RETRY_AFTER], crate::disk::RETRY_AFTER);
        assert_eq!(app.metrics.room.ids.refused(), 1);

        extent.set_last(0);
        assert_eq!(write().await.status(), StatusCode::OK);
        assert_eq!(extent.last(), 1, "the first record: the other left none");
        node.stop().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_answer_is_status_and_position() {
        let done = super::Done {
            status: "added",
            lsn: 7,
        };
        assert_eq!(
            serde_json::to_string(&done).unwrap(),
            r#"{"status":"added","lsn":7}"#
        );
    }
}
