//! The entry points of the fuzz targets in `server/fuzz`: every parser of bytes
//! that a caller, a peer or the archive sends, reachable without a socket.
//!
//! Not an interface: the module is `doc(hidden)` and exists so that a fuzz
//! target, which is a crate of its own, can reach the server's private
//! parsers. Each function takes the bytes the way the server gets them and
//! does what the server does with them, and each states what must hold of what
//! the parser accepts; a panic, or one of those assertions failing, is a
//! finding. None of them changes anything but what it is given.

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use axum::body::Bytes;
use axum::extract::Query;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Uri, header};
use hashtally::{Catalog, Manifest, Scratch};
use openraft::raft::{TransferLeaderRequest, VoteRequest, VoteResponse};

use crate::archive::checkpoints::{Description, point_key};
use crate::auth::{Auth, Role, Tokens};
use crate::config::{Config, Source, TokenSource};
use crate::http::{Params, accept};
use crate::log::Log;
use crate::ops::{Batch, Operation};
use crate::raft::TypeConfig;
use crate::raft::net::copy::decode_offer;
use crate::raft::net::wire::{self, Role as PeerRole, kind};
use crate::write_api::{self, RemoveParams};

/// Run a future that never waits, one on memory, to its end.
fn done<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("a future that reads and writes memory waited"),
    }
}

/// A header map of the headers whose bytes can be a header's value; `None` if
/// one cannot (a caller cannot send it).
fn headers(list: &[(&str, Option<&[u8]>)]) -> Option<HeaderMap> {
    let mut map = HeaderMap::new();
    for (name, value) in list {
        if let Some(value) = value {
            map.append(
                HeaderName::from_bytes(name.as_bytes()).ok()?,
                HeaderValue::from_bytes(value).ok()?,
            );
        }
    }
    Some(map)
}

/// The operations of a batch must decode as the log decodes them, whatever the
/// body that made them was: the write path appends what this accepted and the
/// apply path stops for good on a record it cannot decode.
fn walk(batch: &Batch, max_rows: usize) -> usize {
    let mut rows = 0;
    let mut count = 0;
    for (tag, payload) in batch {
        let operation = Operation::decode(tag, payload).expect("a batch's operation decodes");
        assert!(operation.row_count() <= max_rows);
        rows += operation.row_count();
        count += 1;
    }
    assert_eq!(count, batch.len());
    assert!(count >= 1);
    rows
}

/// The body of `POST /v1/refs:batch`: `Ok` with its operations, or the message
/// that is a 400 or a 413.
///
/// # Errors
///
/// What is wrong with the body, which is a message and never a panic.
pub fn batch(body: &[u8], max_rows: usize) -> Result<usize, String> {
    let batch = Batch::parse(Bytes::copy_from_slice(body), max_rows).map_err(|e| e.to_string())?;
    let rows = walk(&batch, max_rows);
    // The body goes on unchanged to the log, to the followers and back.
    assert_eq!(batch.as_bytes(), body);
    assert!(rows <= body.len() / 8);
    Ok(batch.len())
}

/// A `PUT /v1/refs/{key}`: its key as the path gives it, its `x-version`
/// header, if it has one, and its body. The status it is answered, 200 for
/// one that is queued; never a 5xx.
#[must_use]
pub fn write_request(config: &Config, key: &str, version: Option<&[u8]>, body: &[u8]) -> u16 {
    let Some(map) = headers(&[(write_api::VERSION_HEADER, version)]) else {
        return 0;
    };
    match write_api::parse_put(config, key, &map, Ok(Bytes::copy_from_slice(body))) {
        Ok(batch) => {
            let rows = walk(&batch, config.max_rows);
            assert_eq!(rows, body.len() / 8);
            200
        }
        Err(answer) => {
            let status = answer.status();
            assert!(status.is_client_error(), "{status}");
            status.as_u16()
        }
    }
}

/// A `DELETE /v1/refs/{key}`: its key and its query string.
#[must_use]
pub fn delete_request(key: &str, query: &str) -> u16 {
    let Ok(uri) = format!("/v1/refs/{key}?{query}").parse::<Uri>() else {
        return 0;
    };
    match write_api::parse_delete(key, Query::<RemoveParams>::try_from_uri(&uri)) {
        Ok(batch) => {
            assert_eq!(walk(&batch, 0), 0);
            200
        }
        Err(answer) => {
            let status = answer.status();
            assert!(status.is_client_error(), "{status}");
            status.as_u16()
        }
    }
}

/// A `POST /v1/search`: its query string, its two headers and its body, run as
/// the node runs a search that passes its checks: on `catalog` with `scratch`.
/// The status the node answers, 200 for a search that ran; never a 5xx (the
/// node answers a search that panicked with a 500, and logs it).
#[must_use]
pub fn search_request(
    config: &Config,
    catalog: &Catalog,
    scratch: &mut Scratch,
    query: &str,
    deadline: Option<&[u8]>,
    min_lsn: Option<&[u8]>,
    body: &[u8],
) -> u16 {
    let Ok(uri) = format!("/v1/search?{query}").parse::<Uri>() else {
        return 0;
    };
    let Some(map) = headers(&[("x-deadline-ms", deadline), ("x-min-lsn", min_lsn)]) else {
        return 0;
    };
    let params = Query::<Params>::try_from_uri(&uri);
    match accept(config, params, &map, Ok(Bytes::copy_from_slice(body))) {
        Ok(accepted) => {
            assert!(accepted.budget <= config.deadline);
            let rows = accepted.body.len() / 8;
            let options = accepted
                .preset
                .options(rows, config.min_floor, config.max_votes);
            match crate::pool::run_query(
                catalog,
                &accepted.body,
                accepted.preset.max_times,
                &options,
                scratch,
                |_| true,
            ) {
                Ok(_) => 200,
                Err(_) => 422,
            }
        }
        Err((status, _)) => {
            assert!(status.is_client_error(), "{status}");
            status.as_u16()
        }
    }
}

/// A tokens file as the node reads it, and an `authorization` header, which
/// `role` (taken modulo the four) is to pass. What the file lets through is
/// a token of the role the file lists for it, in the form `Bearer TOKEN`, once.
/// Whether the header was taken.
///
/// # Panics
///
/// When the header is taken though it names no token of the file, or one
/// of another role: that is the finding.
#[must_use]
pub fn tokens(file: &[u8], role: u8, authorization: &[&[u8]]) -> bool {
    let Ok(text) = std::str::from_utf8(file) else {
        return false;
    };
    let Ok(parsed) = Tokens::parse(text) else {
        return false;
    };
    // Every word the file lists as a token is the one it names, and nothing
    // else of the file is.
    let mut listed: Vec<(Role, &str)> = Vec::new();
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut words = line.split_whitespace();
        let (Some(name), Some(token)) = (words.next(), words.next()) else {
            panic!("a file that parsed has a line of fewer than two words: {line:?}");
        };
        let role = Role::from_name(name).expect("a role the file parsed");
        assert_eq!(parsed.role_of(token.as_bytes()), Some(role));
        listed.push((role, token));
    }
    let mut config = Config::new(Source::Snapshot(std::path::PathBuf::new()));
    config.tokens = Some(TokenSource::Fixed(parsed));
    config.log = Log::off();
    let auth = Auth::new(&config).expect("tokens that parsed");
    let mut map = HeaderMap::new();
    for value in authorization {
        let Ok(value) = HeaderValue::from_bytes(value) else {
            return false;
        };
        map.append(header::AUTHORIZATION, value);
    }
    let needed = Role::ALL[usize::from(role) % Role::ALL.len()];
    if auth.authorize(needed, &map).is_err() {
        return false;
    }
    // Taken: one header, `Bearer` in any case, a space and a listed token of
    // this role.
    let mut values = map.get_all(header::AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        panic!(
            "a request with {} authorization headers was taken",
            map.len()
        );
    };
    let value = value.as_bytes();
    assert!(value.len() > 7 && value[..6].eq_ignore_ascii_case(b"bearer") && value[6] == b' ');
    assert!(
        listed
            .iter()
            .any(|&(role, token)| role == needed && token.as_bytes() == &value[7..]),
        "a token the file does not list for {needed:?} was taken"
    );
    true
}

/// What a peer's frames are made of: the frames that are in `data`, one after
/// the other, each read as its kind says it is, and what a frame holds that
/// is JSON of openraft's. What the decoders accept must be what the encoders
/// make again.
pub fn peer_frames(data: &[u8]) {
    let mut reader = data;
    while let Ok(Some(frame)) = done(wire::read_frame(&mut reader)) {
        read_frame(&frame);
    }
    // The same bytes as one body, whatever their frame says.
    read_body(kind::APPEND, Bytes::copy_from_slice(data));
}

fn read_frame(frame: &wire::Frame) {
    read_body(frame.kind, frame.body.clone());
}

fn read_body(frame_kind: u8, body: Bytes) {
    match frame_kind {
        k if k == kind::HELLO || k == kind::HELLO | kind::REPLY => {
            hello(body);
        }
        kind::APPEND => {
            if let Ok(request) = wire::decode_append(body.clone()) {
                // What was read is what is written, and read again.
                let out = wire::encode_append(&request).expect("an append request that was read");
                let back = frame_of(out);
                let again = wire::decode_append(back).expect("an append request that was written");
                assert_eq!(format!("{request:?}"), format!("{again:?}"));
            }
            let _ = wire::decode_append_result(body.clone());
            let _ = decode_offer(body);
        }
        k if k == kind::APPEND | kind::REPLY => {
            if let Ok(result) = wire::decode_append_result(body) {
                let back = frame_of(wire::encode_append_result(&result));
                let again =
                    wire::decode_append_result(back).expect("an append answer that was written");
                assert_eq!(format!("{result:?}"), format!("{again:?}"));
            }
        }
        kind::VOTE | kind::PRE_VOTE => {
            let _ = serde_json::from_slice::<VoteRequest<TypeConfig>>(&body);
        }
        k if k == kind::VOTE | kind::REPLY || k == kind::PRE_VOTE | kind::REPLY => {
            let _ = serde_json::from_slice::<VoteResponse<TypeConfig>>(&body);
        }
        kind::TRANSFER_LEADER => {
            let _ = serde_json::from_slice::<TransferLeaderRequest<TypeConfig>>(&body);
        }
        kind::SNAPSHOT_OFFER => {
            let _ = decode_offer(body);
        }
        kind::FORWARD => {
            if let Ok((id, batch)) = wire::decode_forward(body) {
                // The leader checks the batch before it appends anything.
                if let Ok(batch) = Batch::parse(batch, 1_000_000) {
                    walk(&batch, 1_000_000);
                }
                let _ = id;
            }
        }
        k if k == kind::FORWARD | kind::REPLY => {
            if let Ok((id, answer)) = wire::decode_forward_reply(body) {
                let back = frame_of(wire::encode_forward_reply(id, &answer));
                let again =
                    wire::decode_forward_reply(back).expect("a forward answer that was written");
                assert_eq!(format!("{:?}", (id, &answer)), format!("{again:?}"));
            }
        }
        _ => {}
    }
}

/// The body of a frame, as it is on the wire after its header.
fn frame_of(mut out: wire::Out) -> Bytes {
    let mut bytes: Vec<u8> = Vec::new();
    done(out.write(&mut bytes)).expect("a frame written to memory");
    let mut reader = bytes.as_slice();
    let frame = done(wire::read_frame(&mut reader))
        .expect("a frame that was written")
        .expect("a frame");
    assert_eq!(frame.kind, out.kind());
    frame.body
}

/// A peer's hello: the first frame of every connection, on which a node
/// decides whether it talks to the peer at all.
pub fn peer_hello(data: &[u8]) {
    let mut reader = data;
    if let Ok(Some(frame)) = done(wire::read_frame(&mut reader))
        && frame.kind == kind::HELLO
    {
        hello(frame.body);
    }
    hello(Bytes::copy_from_slice(data));
}

fn hello(body: Bytes) {
    if let Ok((protocol, node, role)) = wire::decode_hello(body) {
        // Both ends say what they are in the same bytes.
        let said = frame_of(wire::encode_hello(node, role));
        let (version, same, again) = wire::decode_hello(said).expect("a hello that was written");
        assert_eq!((version, same, again), (wire::PROTOCOL, node, role));
        // The check a node makes of the version cannot overflow.
        let _ = protocol.abs_diff(wire::PROTOCOL) > 1;
        assert_eq!(PeerRole::from_byte(role as u8), Some(role));
    }
}

/// An archived checkpoint's description, and the manifest the checkpoint it
/// describes holds: the description as it is read from the archive, whose
/// key is made from the position it says it is of, and then held to the
/// manifest as a restore holds it.
pub fn checkpoint_description(description: &[u8], manifest: &[u8]) {
    let Ok(parsed) = serde_json::from_slice::<Description>(description) else {
        // Not JSON of that shape; the key it would be read under is no matter.
        let _ = Description::from_bytes("checkpoints/points/x", description);
        return;
    };
    let key = point_key(parsed.position);
    if let Ok(read) = Description::from_bytes(&key, description) {
        let _ = (read.total_bytes(), read.keys().count());
        if let Ok(manifest) = Manifest::from_bytes(manifest) {
            let _ = read.check(&manifest);
        }
    }
    // A key that is not the position's is never taken.
    assert!(Description::from_bytes("checkpoints/points/not-its-key", description).is_err());
}

/// The bytes the metadata of a store's manifest holds, which say what log
/// position a checkpoint is as of.
pub fn checkpoint_metadata(metadata: &[u8]) {
    let _ = crate::checkpoint::read(metadata);
}
