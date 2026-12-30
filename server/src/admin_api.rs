//! The membership routes: `GET /v1/admin/members`, `PUT` and `DELETE
//! /v1/admin/members/{id}` and `POST /v1/admin/members/{id}/promote`; and the
//! three operations that go with them, `POST /v1/admin/transfer-leader`, `POST
//! /v1/admin/checkpoint` and `POST /v1/admin/finalize`.
//!
//! What they do is [`raft::Admin`](crate::raft)'s: a node is added as a
//! learner, promoted to a voter once it has caught up, and removed, one change
//! at a time and only through the leader. This module is the HTTP of it: the
//! parameters, the status each refusal gets, and the body each answer has.
//!
//! They are **admin** routes (the token roles come with their own change:
//! until then, as `/v1/admin/digests`, they are open to whoever reaches the
//! client port). Every change is idempotent: the answer says `changed: false`
//! when the membership was as asked already, so a request that timed out is sent
//! again as it was.
//!
//! A node that is not the leader answers **421** and names the leader it knows
//! of, rather than forwarding: the leader's client address is not something
//! the membership holds, and an operator can ask any node who leads (`/status`).
//! The node that has no leader to name answers 503 with a `Retry-After`. (A
//! forwarded admin call would also need a message of its own on the peer port,
//! and a wait of its own: a change waits up to 30 s for a quorum, and the peer
//! port gives up on a silent peer after 3 s.)
//!
//! **Transfer-leader** is a membership route in its conventions: 421 on a node
//! that does not lead (naming the leader), `changed: false` when the node asked
//! for leads already (so that a request sent again after it timed out, to the old
//! leader or the new, is an answer and not an error), 409 `change_in_progress`
//! while another change is under way, and the answer comes once the node leads.
//! **Checkpoint** is the node's own: any node may be asked, and it is made
//! where the request lands.
//! **Finalize** is the group's, so the leader's: 421 on a node that does not lead
//! (naming the leader), 409 `not_all_current` (with the members that do not
//! run the release, and the release each said) until every member does, and
//! `changed: false` when the group is finalized already. It is the upgrade's
//! last step (see `release`).

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{Path, Query as UrlQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::App;
use crate::http::{error, unavailable};
use crate::raft::{Behind, Group, MembershipRefusal as Refused, Roster};

/// The longest body a `PUT` takes: an address in a JSON object.
pub(crate) const MAX_BODY: usize = 4096;

/// The longest address accepted.
const MAX_ADDR: usize = 255;

/// The body of `PUT /v1/admin/members/{id}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Put {
    /// The peer address the other members reach the node at: `host:port`.
    addr: String,
}

/// The parameters of `POST /v1/admin/members/{id}/promote`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PromoteParams {
    /// The most log entries the learner may be behind the leader's last and
    /// still be promoted.
    max_lag: Option<u64>,
}

/// The answer to a change: whether anything changed, and the membership after.
#[derive(Serialize)]
struct Changed {
    changed: bool,
    #[serde(flatten)]
    members: Roster,
}

/// The body of a refusal: the `error` every error has, and a `reason` a
/// program can tell apart.
#[derive(Serialize)]
struct Refusal {
    error: String,
    reason: &'static str,
    /// For `not_leader`: the node that leads.
    #[serde(skip_serializing_if = "Option::is_none")]
    leader: Option<u64>,
    /// For `not_caught_up`: how far behind the learner is, if the leader has
    /// heard of it, and how far it may be.
    #[serde(skip_serializing_if = "Option::is_none")]
    lag: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_lag: Option<u64>,
    /// For `quorum_unreachable`: the voters that would remain and answer, and
    /// the number a quorum of them needs.
    #[serde(skip_serializing_if = "Option::is_none")]
    reachable: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    needed: Option<usize>,
    /// For `not_all_current`: the members that do not run this release, and the
    /// release each said (none for one that did not answer).
    #[serde(skip_serializing_if = "Option::is_none")]
    nodes: Option<Vec<Behind>>,
}

fn refusal(status: StatusCode, reason: &'static str, error: impl Into<String>) -> Response {
    (
        status,
        Json(Refusal {
            error: error.into(),
            reason,
            leader: None,
            lag: None,
            max_lag: None,
            reachable: None,
            needed: None,
            nodes: None,
        }),
    )
        .into_response()
}

/// The `Retry-After` of a 503, added to the refusal's body.
fn retry(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}

/// The response a refused change gets.
#[allow(
    clippy::too_many_lines,
    reason = "one arm for each refusal, each with its status and its words"
)]
fn answer(app: &App, refused: Refused, id: u64) -> Response {
    match refused {
        Refused::NotLeader(Some(leader)) => (
            StatusCode::MISDIRECTED_REQUEST,
            Json(Refusal {
                error: format!(
                    "this node is not the leader: node {leader} is; send the change there"
                ),
                reason: "not_leader",
                leader: Some(leader),
                lag: None,
                max_lag: None,
                reachable: None,
                needed: None,
                nodes: None,
            }),
        )
            .into_response(),
        Refused::NotLeader(None) => retry(refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "no_leader",
            "no leader is known: an election is under way",
        )),
        Refused::InProgress => refusal(
            StatusCode::CONFLICT,
            "change_in_progress",
            "a membership change is under way: wait until it is committed (GET /v1/admin/members \
             says `settled`) and send this one again",
        ),
        Refused::Joint => refusal(
            StatusCode::CONFLICT,
            "joint",
            "the group is in a joint membership, which these calls never make: a change made by \
             other means was cut short, and none is added to it until it is settled",
        ),
        Refused::LeaderNotReady => retry(refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "leader_not_ready",
            "the leader was elected a moment ago and has committed nothing of its own yet: \
             send the change again",
        )),
        Refused::NotAMember => refusal(
            StatusCode::NOT_FOUND,
            "not_a_member",
            format!("node {id} is not a member: add it as a learner first"),
        ),
        Refused::NotCaughtUp { lag, max_lag } => (
            StatusCode::CONFLICT,
            Json(Refusal {
                error: match lag {
                    Some(lag) => format!(
                        "node {id} is {lag} entries behind the leader's log, more than the {max_lag} \
                         allowed: wait for it to catch up"
                    ),
                    None => format!(
                        "the leader has not heard that node {id} has any of its log: wait for it to \
                         catch up (is it running, and at the address given?)"
                    ),
                },
                reason: "not_caught_up",
                leader: None,
                lag,
                max_lag: Some(max_lag),
                reachable: None,
                needed: None,
                nodes: None,
            }),
        )
            .into_response(),
        Refused::LastVoter => refusal(
            StatusCode::CONFLICT,
            "last_voter",
            format!("node {id} is the group's last voter: promote another first"),
        ),
        Refused::AddressTaken(other) => refusal(
            StatusCode::CONFLICT,
            "address_taken",
            format!("node {other} is a member at that address"),
        ),
        Refused::Discarded => retry(refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "leader_changed",
            "leadership moved as the change was made, and whether it landed is not known: \
             look at GET /v1/admin/members and send it again",
        )),
        Refused::Timeout => refusal(
            StatusCode::GATEWAY_TIMEOUT,
            "not_committed",
            "the change is in the log and a quorum has not answered it yet: it takes effect \
             when one does (GET /v1/admin/members says `settled`), and until then no other \
             change is made",
        ),
        // What went wrong inside, which can name an address or a path, is for
        // the log; a caller is told the sentence that is always the same.
        Refused::Stopped(why) => {
            app.config
                .log
                .warn("admin_stopping", &[("error", why.as_str().into())]);
            retry(refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "stopping",
                "the node is stopping",
            ))
        }
        Refused::Failed(why) => {
            app.config
                .log
                .error("admin_failed", &[("error", why.as_str().into())]);
            refusal(
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed",
                "the change could not be made (see the log)",
            )
        }
        Refused::NotAVoter => refusal(
            StatusCode::CONFLICT,
            "not_a_voter",
            format!("node {id} is a learner: only a voter can lead, promote it first"),
        ),
        Refused::Silent { silent } => refusal(
            StatusCode::CONFLICT,
            "unreachable",
            match silent {
                Some(silent) => format!(
                    "node {id} has not answered the leader for {} ms: it is not asked to lead",
                    silent.as_millis()
                ),
                None => format!(
                    "node {id} has not answered the leader since the leader was elected: it is \
                     not asked to lead (is it running, and at the address given?)"
                ),
            },
        ),
        Refused::NoSuccessor => refusal(
            StatusCode::CONFLICT,
            "no_successor",
            "no other voter answers the leader and is near enough to its log to take over: \
             nothing was changed",
        ),
        Refused::NotTransferred(leader) => refusal(
            StatusCode::GATEWAY_TIMEOUT,
            "not_transferred",
            match leader {
                Some(leader) => format!(
                    "leadership did not move to the node asked within the wait: node {leader} \
                     leads (GET /status says)"
                ),
                None => "leadership did not move to the node asked within the wait, and no \
                         leader is known: an election is under way (GET /status says)"
                    .to_owned(),
            },
        ),
        Refused::QuorumUnreachable { reachable, needed } => (
            StatusCode::CONFLICT,
            Json(Refusal {
                error: format!(
                    "{reachable} of the voters that would remain answer the leader and a quorum \
                     of them is {needed}: removing node {id} would leave the group without one"
                ),
                reason: "quorum_unreachable",
                leader: None,
                lag: None,
                max_lag: None,
                reachable: Some(reachable),
                needed: Some(needed),
                nodes: None,
            }),
        )
            .into_response(),
        Refused::HandedOff(leader) => (
            StatusCode::MISDIRECTED_REQUEST,
            Json(Refusal {
                error: format!(
                    "node {id} led and has handed leadership to node {leader}, which leads now: \
                     send the removal there"
                ),
                reason: "leadership_handed_off",
                leader: Some(leader),
                lag: None,
                max_lag: None,
                reachable: None,
                needed: None,
                nodes: None,
            }),
        )
            .into_response(),
        Refused::CheckpointPending => refusal(
            StatusCode::GATEWAY_TIMEOUT,
            "checkpoint_pending",
            "the checkpoint is not finished: it goes on, and the node's \
             hashtally_raft_snapshot_index says when it is",
        ),
        Refused::Releases(behind) => (
            StatusCode::CONFLICT,
            Json(Refusal {
                error: format!(
                    "the group is finalized when every member runs release {}: {}",
                    crate::release::RELEASE,
                    behind
                        .iter()
                        .map(|b| match b.release {
                            Some(release) => format!("node {} runs release {release}", b.node),
                            None => format!("node {} did not answer", b.node),
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                reason: "not_all_current",
                leader: None,
                lag: None,
                max_lag: None,
                reachable: None,
                needed: None,
                nodes: Some(behind),
            }),
        )
            .into_response(),
        Refused::NoTransport => refusal(
            StatusCode::CONFLICT,
            "no_group",
            "this node is not a member of a group: start it with --node-id and the group's \
             other options",
        ),
    }
}

/// The answer to a hand-off of leadership: whether it moved, who leads, and the
/// membership as the node now has it.
#[derive(Serialize)]
struct Moved {
    changed: bool,
    /// The node that leads.
    to: u64,
    #[serde(flatten)]
    members: Roster,
}

/// The parameters of `POST /v1/admin/transfer-leader`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TransferParams {
    /// The voter to hand leadership to; without it, the voter that answers the
    /// leader and is nearest its log.
    to: Option<u64>,
}

/// The group, or the answer of a node that has none.
fn group(app: &App) -> Result<&Group, Response> {
    app.group.as_ref().ok_or_else(|| {
        refusal(
            StatusCode::CONFLICT,
            "no_group",
            "this node is not a member of a group: start it with --node-id and the group's \
             other options",
        )
    })
}

fn id_of(id: &str) -> Result<u64, Response> {
    id.parse().map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            "the node id is a whole number, an unsigned 64-bit integer",
        )
    })
}

/// Whether `addr` is `host:port`: a host without spaces and a port from 1 to
/// 65535. It is not looked up: a name that does not resolve yet is the
/// operator's to see in the learner's lag.
fn is_address(addr: &str) -> bool {
    let Some((host, port)) = addr.rsplit_once(':') else {
        return false;
    };
    addr.len() <= MAX_ADDR
        && !host.is_empty()
        && !host.chars().any(|c| c.is_whitespace() || c.is_control())
        && port.parse::<u16>().is_ok_and(|port| port > 0)
}

/// The group, if the node has one and can answer: it is not draining, and its
/// state machine is whole.
fn usable(app: &App) -> Result<&Group, Response> {
    let group = group(app)?;
    if app.ready.load(Relaxed) {
        Ok(group)
    } else {
        Err(unavailable("not ready"))
    }
}

/// `GET /v1/admin/members`: the membership as this node knows it.
pub(crate) async fn members(State(app): State<Arc<App>>) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    Json(group.members()).into_response()
}

/// `PUT /v1/admin/members/{id}`: make the node a member at the address in the
/// body: a learner if it is none, at that address if it is one.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn put_member(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    let id = match id_of(&id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let body = match body {
        Ok(body) => body,
        Err(e) if e.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("the body is over {MAX_BODY} bytes"),
            );
        }
        Err(e) => return error(e.status(), e.body_text()),
    };
    let put: Put = match serde_json::from_slice(&body) {
        Ok(put) => put,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("the body is {{\"addr\": \"host:port\"}}: {e}"),
            );
        }
    };
    if !is_address(&put.addr) {
        return error(
            StatusCode::BAD_REQUEST,
            "addr is the node's peer address: host:port, a port from 1 to 65535",
        );
    }
    changed(&app, group, group.put_member(id, &put.addr).await, id)
}

/// `POST /v1/admin/members/{id}/promote`: make the learner a voter.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn promote(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    params: Result<UrlQuery<PromoteParams>, QueryRejection>,
) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    let id = match id_of(&id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let UrlQuery(params) = match params {
        Ok(params) => params,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.body_text()),
    };
    let max_lag = params.max_lag.unwrap_or(crate::raft::MAX_PROMOTE_LAG);
    changed(&app, group, group.promote(id, max_lag).await, id)
}

/// `DELETE /v1/admin/members/{id}`: take the node out of the membership.
pub(crate) async fn remove_member(State(app): State<Arc<App>>, Path(id): Path<String>) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    let id = match id_of(&id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    changed(&app, group, group.remove_member(id).await, id)
}

/// `POST /v1/admin/transfer-leader`: hand leadership to a voter, the one in
/// `to` or else the one nearest the leader's log that answers it.
#[allow(
    clippy::needless_pass_by_value,
    reason = "extractors are taken by value"
)]
pub(crate) async fn transfer_leader(
    State(app): State<Arc<App>>,
    params: Result<UrlQuery<TransferParams>, QueryRejection>,
) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    let UrlQuery(params) = match params {
        Ok(params) => params,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.body_text()),
    };
    match group.transfer_leader(params.to).await {
        Ok(handoff) => Json(Moved {
            changed: handoff.moved,
            to: handoff.to,
            members: group.members(),
        })
        .into_response(),
        Err(refused) => answer(&app, refused, params.to.unwrap_or(0)),
    }
}

/// `POST /v1/admin/checkpoint`: checkpoint this node now, if none covers what
/// it has applied. Answered when the checkpoint is made.
pub(crate) async fn checkpoint(State(app): State<Arc<App>>) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    match group.checkpoint().await {
        Ok(done) => Json(done).into_response(),
        Err(refused) => answer(&app, refused, 0),
    }
}

/// `POST /v1/admin/finalize`: write the finalize entry, if every member runs
/// this release and the group is not finalized at it already. Answered when the
/// entry is applied on this node, which leads.
pub(crate) async fn finalize(State(app): State<Arc<App>>) -> Response {
    let group = match usable(&app) {
        Ok(group) => group,
        Err(response) => return response,
    };
    match group.finalize().await {
        Ok(done) => Json(done).into_response(),
        Err(refused) => answer(&app, refused, 0),
    }
}

/// The answer to a change: the membership as the node now has it.
fn changed(app: &App, group: &Group, made: Result<bool, Refused>, id: u64) -> Response {
    match made {
        Ok(changed) => Json(Changed {
            changed,
            members: group.members(),
        })
        .into_response(),
        Err(refused) => answer(app, refused, id),
    }
}
