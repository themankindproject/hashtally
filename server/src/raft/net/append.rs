//! Pipelined append requests: the feeder that writes them and the stream that
//! reads the answers.
//!
//! openraft hands the network a stream of requests and wants a stream of
//! answers in the order of the requests. A **feeder** task reads the requests
//! as long as the [window](Window) has room and queues each as a frame for the
//! connection's writing task; the **answers** come back in order and are given
//! out one for each request. Nothing is read from openraft's stream while the
//! window is full, so what a slow follower costs the leader is bounded by the
//! window, not by how far behind it is.
//!
//! The connection goes back to its link only when the stream ended whole: the
//! requests were all answered and none was a rejection. A stream that is
//! dropped with requests unanswered, or part written, takes its connection
//! with it: the next requests would be answered with the answers to these.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use openraft::errors::{NetworkError, RPCError, Unreachable};
use openraft::raft::AppendResult;
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::Net;
use super::client::Conn;
use super::wire::{self, Out, kind};
use crate::raft::TypeConfig;

/// The requests in flight to a peer, bounded in number and in bytes.
#[derive(Debug)]
pub(super) struct Window {
    requests: usize,
    bytes: usize,
    state: Mutex<State>,
    /// Woken when a request is answered or queued, when the feeder ends and
    /// when it fails.
    wake: Notify,
}

#[derive(Debug, Default)]
struct State {
    /// The size of each request in flight, oldest first.
    sizes: VecDeque<usize>,
    bytes: usize,
    /// The feeder will queue no more requests.
    finished: bool,
    failed: Option<String>,
}

impl Window {
    pub(super) fn new(requests: usize, bytes: usize) -> Self {
        Self {
            requests,
            bytes,
            state: Mutex::new(State::default()),
            wake: Notify::new(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until another request may be sent: fewer than the most in
    /// flight, and, unless none is, fewer bytes than the most. The request
    /// that takes it over the bytes is allowed, so that one larger than the
    /// window still goes.
    pub(super) async fn room(&self) {
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            // Registered before the state is read, so that an answer that
            // comes in between is not missed.
            notified.as_mut().enable();
            {
                let state = self.state();
                if state.sizes.len() < self.requests
                    && (state.sizes.is_empty() || state.bytes < self.bytes)
                {
                    return;
                }
            }
            notified.await;
        }
    }

    pub(super) fn push(&self, size: usize) {
        let mut state = self.state();
        state.sizes.push_back(size);
        state.bytes += size;
        drop(state);
        self.wake.notify_waiters();
    }

    pub(super) fn pop(&self) -> Option<usize> {
        let mut state = self.state();
        let size = state.sizes.pop_front()?;
        state.bytes -= size;
        drop(state);
        self.wake.notify_waiters();
        Some(size)
    }

    fn finish(&self, failed: Option<String>) {
        let mut state = self.state();
        state.finished = true;
        if state.failed.is_none() {
            state.failed = failed;
        }
        drop(state);
        self.wake.notify_waiters();
    }

    fn in_flight(&self) -> usize {
        self.state().sizes.len()
    }

    /// Whether the feeder is done and every request it sent is answered.
    fn done(&self) -> bool {
        let state = self.state();
        state.finished && state.sizes.is_empty()
    }

    fn failure(&self) -> Option<String> {
        self.state().failed.clone()
    }
}

/// Read requests from `input` while the window has room, and queue each as a
/// frame on `out`.
pub(super) async fn feed<S>(
    mut input: S,
    out: mpsc::Sender<Out>,
    window: Arc<Window>,
    net: Arc<Net>,
) where
    S: Stream<Item = openraft::raft::AppendEntriesRequest<TypeConfig>> + Unpin,
{
    let mut failed = None;
    loop {
        window.room().await;
        let Some(request) = input.next().await else {
            break;
        };
        let frame = match wire::encode_append(&request) {
            Ok(frame) => frame,
            Err(e) => {
                failed = Some(e.to_string());
                break;
            }
        };
        // The entries' bytes are in the frame (or shared with it): the request
        // need not be held while the frame waits for the writing task.
        drop(request);
        net.stats.appends_sent.fetch_add(1, Relaxed);
        net.stats
            .append_bytes_sent
            .fetch_add(frame.len() as u64, Relaxed);
        window.push(frame.len());
        if out.send(frame).await.is_err() {
            break;
        }
    }
    window.finish(failed);
}

/// What one wait of [`Responses::next`] ended with.
enum Step {
    Frame(Option<io::Result<wire::Frame>>),
    Woken,
    TimedOut,
}

fn unreachable(e: &io::Error) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

/// The answers to the requests of one stream, as openraft's output stream.
/// Holds the connection while the stream lives and gives it back to its link
/// when the stream ended whole.
pub(super) struct Responses<'s> {
    slot: &'s mut Option<Conn>,
    conn: Option<Conn>,
    window: Arc<Window>,
    feeder: AbortHandle,
    /// How long the peer may be silent while a request waits.
    timeout: Duration,
    /// Since when a request has been waiting, or the last answer.
    since: Instant,
    waiting: bool,
    over: bool,
    clean: bool,
}

impl<'s> Responses<'s> {
    pub(super) fn new(
        slot: &'s mut Option<Conn>,
        conn: Conn,
        window: Arc<Window>,
        feeder: AbortHandle,
        timeout: Duration,
    ) -> Self {
        Self {
            slot,
            conn: Some(conn),
            window,
            feeder,
            timeout,
            since: Instant::now(),
            waiting: false,
            over: false,
            clean: false,
        }
    }

    /// The stream of answers.
    pub(super) fn into_stream(
        self,
    ) -> impl Stream<Item = Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>> + Send + 's
    {
        futures_util::stream::unfold(self, |mut responses| async move {
            let item = responses.next().await?;
            Some((item, responses))
        })
    }

    /// The connection is of no more use: close it.
    fn fail(&mut self) {
        self.over = true;
        self.clean = false;
        self.conn = None;
    }

    async fn next(&mut self) -> Option<Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>> {
        loop {
            if self.over {
                return None;
            }
            if let Some(why) = self.window.failure() {
                self.fail();
                let e = io::Error::new(io::ErrorKind::InvalidData, why);
                return Some(Err(RPCError::Network(NetworkError::new(&e))));
            }
            if self.window.done() {
                self.over = true;
                self.clean = true;
                return None;
            }
            let conn = self.conn.as_mut()?;
            let window = self.window.clone();
            let notified = window.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if window.done() {
                continue;
            }
            let waiting = window.in_flight() > 0;
            if waiting && !self.waiting {
                self.since = Instant::now();
            }
            self.waiting = waiting;
            let wait = async {
                tokio::select! {
                    frame = conn.frames().recv() => Step::Frame(frame),
                    () = notified.as_mut() => Step::Woken,
                }
            };
            let step = if waiting {
                tokio::time::timeout_at(self.since + self.timeout, wait)
                    .await
                    .unwrap_or(Step::TimedOut)
            } else {
                wait.await
            };
            match step {
                Step::Woken => {}
                Step::TimedOut => {
                    self.fail();
                    let e = io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("the peer did not answer within {:?}", self.timeout),
                    );
                    return Some(Err(unreachable(&e)));
                }
                Step::Frame(None) => {
                    self.fail();
                    return Some(Err(unreachable(&io::ErrorKind::UnexpectedEof.into())));
                }
                Step::Frame(Some(Err(e))) => {
                    self.fail();
                    return Some(Err(unreachable(&e)));
                }
                Step::Frame(Some(Ok(frame))) => {
                    self.since = Instant::now();
                    match frame.kind {
                        k if k == kind::APPEND | kind::REPLY => {
                            if self.window.pop().is_none() {
                                self.fail();
                                let e = wire::invalid("an answer to a request nobody sent");
                                return Some(Err(RPCError::Network(NetworkError::new(&e))));
                            }
                            return match wire::decode_append_result(frame.body) {
                                Ok(result) => {
                                    if result.is_err() {
                                        // The follower closes the connection after a
                                        // rejection, with the requests behind it unanswered.
                                        self.fail();
                                    }
                                    Some(Ok(result))
                                }
                                Err(e) => {
                                    self.fail();
                                    Some(Err(RPCError::Network(NetworkError::new(&e))))
                                }
                            };
                        }
                        kind::ERROR => {
                            self.fail();
                            let e =
                                io::Error::other(String::from_utf8_lossy(&frame.body).into_owned());
                            return Some(Err(RPCError::Network(NetworkError::new(&e))));
                        }
                        other => {
                            self.fail();
                            let e = wire::invalid(format!(
                                "a frame of kind {other} in an append stream"
                            ));
                            return Some(Err(RPCError::Network(NetworkError::new(&e))));
                        }
                    }
                }
            }
        }
    }
}

impl Drop for Responses<'_> {
    fn drop(&mut self) {
        self.feeder.abort();
        // Whole: every request answered, nothing rejected, nothing failed.
        if self.clean
            && self.window.done()
            && let Some(conn) = self.conn.take()
            && !conn.is_broken()
        {
            let mut conn = conn;
            conn.touch();
            *self.slot = Some(conn);
        }
    }
}
