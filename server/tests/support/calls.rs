//! Requests to a node's router in this process.

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

use super::credentials::authorized;
use super::refs::reference;

pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

impl Answer {
    /// The message of an error, which is JSON.
    pub fn error(&self) -> String {
        let body: Value = serde_json::from_slice(&self.body).unwrap_or_else(|_| {
            let text = String::from_utf8_lossy(&self.body);
            panic!("an error is JSON: {text:?}")
        });
        body["error"].as_str().expect("an error message").to_owned()
    }
}

/// `request` as it is: a test of the tokens says itself which it carries.
pub async fn send_bare(router: &Router, request: Request<Body>) -> Answer {
    let response = router.clone().oneshot(request).await.expect("an answer");
    let (status, headers) = (response.status(), response.headers().clone());
    let body = response.into_body().collect().await.expect("the body");
    Answer {
        status,
        headers,
        body: body.to_bytes().to_vec(),
    }
}

/// `request` with the token its route takes.
pub async fn send(router: &Router, request: Request<Body>) -> Answer {
    send_bare(router, authorized(request)).await
}

pub async fn get(router: &Router, uri: &str) -> Answer {
    send(router, Request::get(uri).body(Body::empty()).unwrap()).await
}

/// `PUT` the [`reference`] `n` at version 1.
pub async fn put_reference(router: &Router, n: u32) {
    let (uuid, body) = reference(n);
    let request = Request::put(format!("/v1/refs/{uuid}"))
        .header("x-version", "1")
        .body(Body::from(body))
        .unwrap();
    assert_eq!(send(router, request).await.status, StatusCode::OK);
}

/// The value of the metric `name` (without labels) in the text of `/metrics`.
pub fn sample(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
}

/// The value of the metric `name` (without labels) the node reports.
pub async fn metric_of(router: &Router, name: &str) -> u64 {
    let answer = get(router, "/metrics").await;
    sample(std::str::from_utf8(&answer.body).unwrap(), name)
        .unwrap_or_else(|| panic!("no metric {name}"))
}
