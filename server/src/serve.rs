//! What holds a connection of the client port, and for how long.
//!
//! `axum::serve`, which this replaces, puts no clock on a connection that has
//! finished its TLS handshake: a caller that sends the head of a request a
//! byte a minute, or a body slower than that, or reads an answer never, holds
//! a connection and what the request holds in memory for as long as it likes.
//! The loop here puts a bound on each of those, and on how many connections
//! there are, so that the memory and the connections a node can be made to
//! hold are numbers of its configuration and not of whoever connects:
//!
//! - **the handshake**: 5 s, 512 at a time (see [`crate::tls`]);
//! - **the head** of a request, the request line and the headers together:
//!   `--header-timeout-ms` (30 s) from when the connection starts to wait for
//!   it, which is also how long an idle connection is kept between requests,
//!   and at most 64 KiB of it (hyper's own 400 KiB is for browsers);
//! - **the body**: `--body-timeout-ms` (30 s) from the arrival of the head to
//!   the last byte, as one clock and not one per read, so that a caller that
//!   sends a byte every few seconds is no better off than one that sends none
//!   (a request that is cut off is answered 408 and its connection closed);
//! - **an answer** that the caller does not read: `--write-timeout-ms` (60 s)
//!   without a byte of it taking (a reader of the reference digests that
//!   stops is ended by the digest pass itself in the same time);
//! - **connections** in all, handshakes under way included:
//!   `--max-connections` (1024); one more is closed unanswered and counted;
//! - **request bodies in flight**, by the bytes they say they have, across all
//!   connections: `--max-inflight-bytes` (256 MiB); a request that would pass
//!   it is answered 503 with `retry-after` before its body is read.
//!
//! All of it runs before anything of a request is looked at but its head, so
//! a caller without a token is refused by the role check (see [`crate::auth`])
//! before it is given any of a body's memory.
//!
//! None of it may cost what a search costs. The clocks on the head and on the
//! body of a connection's requests share one timer of the runtime's (see
//! `clock`), the room for bodies is one atomic, and the layers make no future
//! of their own: a node that answers tens of thousands of small searches a
//! second took a tenth fewer of them with a timer of the runtime's for each
//! clock, and with a semaphore for the room (whose permit is given back under a
//! lock that every connection meets).

use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use http_body::{Frame, SizeHint};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, Sleep};
use tower::{Layer, Service};

mod clock;
use clock::{Alarm, ConnTimer, Shared};

use crate::http::{error, unavailable};
use crate::metrics::Metrics;
use crate::tls::{Accepted, Listener};

/// The most a request's head may take: its request line and every header.
const MAX_HEAD: usize = 64 << 10;

/// How long the clocks are, from the configuration.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// The head of a request, and an idle connection.
    pub(crate) header: Duration,
    /// The body of a request.
    pub(crate) body: Duration,
    /// An answer the caller does not take.
    pub(crate) write: Duration,
}

/// A body that did not arrive in time. It is the source of the error a handler
/// gets when it reads the body, and is answered 408.
#[derive(Debug)]
pub(crate) struct BodyTimeout(Duration);

impl fmt::Display for BodyTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the request body did not arrive within {} ms",
            self.0.as_millis()
        )
    }
}

impl StdError for BodyTimeout {}

/// Whether `error`, or anything it was caused by, is a body that took too long.
pub(crate) fn is_body_timeout(error: &(dyn StdError + 'static)) -> bool {
    let mut at = Some(error);
    while let Some(e) = at {
        if e.is::<BodyTimeout>() {
            return true;
        }
        at = e.source();
    }
    false
}

/// A request body with a clock on it: it ends in a [`BodyTimeout`] once `limit`
/// has passed since the request's head arrived, if it has not ended.
///
/// The clock is only made when the body has to wait: a body that is there when
/// it is asked for (a small one that came with its head) costs a reading of the
/// time and nothing else.
struct Timed<B> {
    inner: B,
    deadline: Instant,
    limit: Duration,
    /// The connection's timer, for a request that comes by a connection of the
    /// node's; a request that does not (the routes driven in a process) makes
    /// its own.
    timer: Option<Arc<Shared>>,
    clock: Option<Clock>,
}

enum Clock {
    Own(Pin<Box<Sleep>>),
    Shared(Alarm),
}

impl<B> http_body::Body for Timed<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = &mut *self;
        if let Poll::Ready(frame) = Pin::new(&mut this.inner).poll_frame(cx) {
            return Poll::Ready(frame.map(|read| read.map_err(Into::into)));
        }
        let deadline = this.deadline;
        let timer = &this.timer;
        let over = match this.clock.get_or_insert_with(|| match timer {
            Some(shared) => Clock::Shared(shared.alarm(deadline)),
            None => Clock::Own(Box::pin(tokio::time::sleep_until(deadline))),
        }) {
            Clock::Own(sleep) => sleep.as_mut().poll(cx).is_ready(),
            Clock::Shared(alarm) => Pin::new(alarm).poll(cx).is_ready(),
        };
        if over {
            return Poll::Ready(Some(Err(Box::new(BodyTimeout(this.limit)))));
        }
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// `request` with a clock of `limit` on its body, made from the connection's timer
/// if there is one. A request without a body is left as it is, and costs
/// nothing.
fn clock<B>(request: Request<B>, limit: Duration, timer: Option<&Arc<Shared>>) -> Request
where
    B: http_body::Body<Data = Bytes> + Unpin + Send + 'static,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    if request.body().is_end_stream() {
        return request.map(|_| Body::empty());
    }
    request.map(|inner| {
        Body::new(Timed {
            inner,
            deadline: Instant::now() + limit,
            limit,
            timer: timer.cloned(),
            clock: None,
        })
    })
}

/// The layer that puts the clock on the body of every request that has one,
/// for routes that are driven in a process. It makes no future of its own, so a
/// request goes through it with no allocation but the body's.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BodyClock(pub(crate) Duration);

impl<S> Layer<S> for BodyClock {
    type Service = Clocked<S>;

    fn layer(&self, inner: S) -> Clocked<S> {
        Clocked {
            inner,
            limit: self.0,
        }
    }
}

/// The service of [`BodyClock`].
#[derive(Clone, Debug)]
pub(crate) struct Clocked<S> {
    inner: S,
    limit: Duration,
}

impl<S: Service<Request>> Service<Request> for Clocked<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request) -> S::Future {
        self.inner.call(clock(request, self.limit, None))
    }
}

/// What a connection of the node serves: the routes, with the clock of its
/// timer on the bodies of its requests.
#[derive(Clone, Debug)]
struct Served {
    routes: Router,
    limit: Duration,
    timer: Arc<Shared>,
}

impl Service<hyper::Request<Incoming>> for Served {
    type Response = Response;
    type Error = Infallible;
    type Future = <Router as Service<Request>>::Future;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: hyper::Request<Incoming>) -> Self::Future {
        self.routes
            .call(clock(request, self.limit, Some(&self.timer)))
    }
}

/// The bytes of request bodies that may be in flight at once, and what a
/// request takes of them.
///
/// The count is one atomic, not a semaphore: a semaphore takes a lock to give
/// a permit back, and every request of every connection gives one back, so the
/// lock was the one place the connections met (it showed as a tenth of the
/// searches a second of a node that answers tens of thousands).
#[derive(Clone, Debug)]
pub(crate) struct Inflight {
    shared: Arc<Room>,
    /// The most a body of the route may be: a request that says it is more is
    /// refused as it is.
    limit: usize,
}

#[derive(Debug)]
struct Room {
    used: AtomicUsize,
    total: usize,
    metrics: Arc<Metrics>,
}

/// What a request has taken of the room, given back when it is dropped.
struct Held<'a> {
    room: &'a Room,
    bytes: usize,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.room.used.fetch_sub(self.bytes, Release);
    }
}

impl Inflight {
    /// `total` bytes in all, for the bodies of a route that takes at most
    /// `limit` bytes of one.
    pub(crate) fn new(total: usize, limit: usize, metrics: Arc<Metrics>) -> Self {
        Self {
            shared: Arc::new(Room {
                used: AtomicUsize::new(0),
                total: total.max(1),
                metrics,
            }),
            limit,
        }
    }

    /// The same room, for a route whose limit on a body is `limit`.
    pub(crate) fn for_route(&self, limit: usize) -> Self {
        Self {
            limit,
            ..self.clone()
        }
    }

    /// What a request that says it is `declared` bytes, or does not say, is
    /// counted for: the route's limit at most, and the room there is at most,
    /// so that a request is always one that can be taken when nothing else is.
    fn count(&self, declared: Option<usize>) -> usize {
        declared
            .unwrap_or(self.limit)
            .min(self.limit)
            .min(self.shared.total)
    }

    /// Take `bytes` of the room, if there are so many.
    fn take(&self, bytes: usize) -> Option<Held<'_>> {
        let room = &*self.shared;
        let mut used = room.used.load(Relaxed);
        loop {
            let next = used.checked_add(bytes).filter(|next| *next <= room.total)?;
            match room
                .used
                .compare_exchange_weak(used, next, Acquire, Relaxed)
            {
                Ok(_) => return Some(Held { room, bytes }),
                Err(now) => used = now,
            }
        }
    }

    /// The bytes still free.
    #[cfg(test)]
    pub(crate) fn free(&self) -> usize {
        self.shared.total - self.shared.used.load(Relaxed)
    }
}

/// The layer of a route that takes a body. A request that says it is longer
/// than the route's limit is answered 413 at once, with none of the body read.
/// Otherwise it is counted by the length it declares (the route's limit for one
/// that does not, a chunked body) against the room for all of them, and is
/// answered 503 at once, before its body is read, when there is none. The room
/// is given back when the answer is made, or when the request is dropped.
pub(crate) async fn admit(
    State(inflight): State<Inflight>,
    request: Request,
    next: Next,
) -> Response {
    let takes_body = matches!(*request.method(), Method::POST | Method::PUT);
    let _held = if takes_body {
        // The length it says, in its head or, for a body that knows its own
        // length and has no head (routes driven in a process), by the body.
        let declared = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok())
            .or_else(|| {
                http_body::Body::size_hint(request.body())
                    .exact()
                    .and_then(|n| usize::try_from(n).ok())
            });
        if declared.is_some_and(|length| length > inflight.limit) {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("the body is over {} bytes", inflight.limit),
            );
        }
        let Some(held) = inflight.take(inflight.count(declared)) else {
            inflight.shared.metrics.busy.fetch_add(1, Relaxed);
            return unavailable("too many requests are being read: try again");
        };
        Some(held)
    } else {
        None
    };
    next.run(request).await
}

/// A connection whose writes are watched: one that cannot take a byte for
/// `stall` is an error, so that a caller that never reads its answer does not
/// hold the connection, and what the answer holds, for ever.
struct Watched<S> {
    inner: S,
    stall: Duration,
    /// Armed when a write has to wait, disarmed when one goes through.
    clock: Option<Pin<Box<Sleep>>>,
}

impl<S> Watched<S> {
    fn new(inner: S, stall: Duration) -> Self {
        Self {
            inner,
            stall,
            clock: None,
        }
    }

    /// What a write that returned `polled` comes to: its result, or a timeout
    /// if it has been waiting for `stall`.
    fn watch<T>(
        &mut self,
        polled: Poll<io::Result<T>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            self.clock = None;
            return polled;
        }
        let stall = self.stall;
        let clock = self
            .clock
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(stall)));
        if clock.as_mut().poll(cx).is_ready() {
            self.clock = None;
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the caller did not read its answer",
            )));
        }
        Poll::Pending
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.watch(polled, cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.watch(polled, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_flush(cx);
        self.watch(polled, cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.watch(polled, cx)
    }
}

/// Serve `router` to the connections `listener` hands over, until `shutdown`
/// completes; then stop taking connections, let each finish the request it is
/// in and close, and return once they have.
///
/// # Errors
///
/// The listener stopped, which only a failure of its task does.
pub(crate) async fn run(
    mut listener: Listener,
    router: Router,
    limits: Limits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), String> {
    let (close, closing) = watch::channel(false);
    let mut connections = JoinSet::new();
    let mut shutdown = pin!(shutdown);
    let ended = loop {
        tokio::select! {
            () = &mut shutdown => break Ok(()),
            accepted = listener.accept() => {
                let Some(Accepted { io, permit }) = accepted else {
                    break Err("the listener stopped".to_owned());
                };
                connections.spawn(connection(
                    io,
                    permit,
                    router.clone(),
                    limits,
                    closing.clone(),
                ));
            }
            // Reaped as they end, so that the set does not grow with every
            // connection there ever was.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    };
    // No more connections; those there are finish what they are in.
    drop(listener);
    let _ = close.send(true);
    while connections.join_next().await.is_some() {}
    ended
}

/// One connection, until it ends or the node is told to shut down, which lets
/// the request it is in finish.
async fn connection<Io>(
    io: Io,
    permit: OwnedSemaphorePermit,
    routes: Router,
    limits: Limits,
    mut closing: watch::Receiver<bool>,
) where
    Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // The connection's timer, for the clock on its heads and on its bodies.
    let timer = Shared::new();
    let mut http = http1::Builder::new();
    http.timer(ConnTimer(timer.clone()))
        .header_read_timeout(limits.header)
        .max_buf_size(MAX_HEAD)
        .keep_alive(true);
    let service = Served {
        routes,
        limit: limits.body,
        timer,
    };
    let io = TokioIo::new(Watched::new(io, limits.write));
    let mut served = pin!(http.serve_connection(io, TowerToHyperService::new(service)));
    let mut told = false;
    loop {
        tokio::select! {
            // An error is a caller that went, or one that was too slow.
            _ = served.as_mut() => break,
            changed = closing.changed(), if !told => {
                told = true;
                // The sender dropped, or said stop.
                if changed.is_err() || *closing.borrow() {
                    served.as_mut().graceful_shutdown();
                }
            }
        }
    }
    drop(permit);
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use axum::middleware::from_fn_with_state;
    use axum::routing::{get, post};
    use http_body::Body as _;
    use http_body_util::BodyExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::Notify;
    use tower::ServiceExt;

    use super::*;

    /// A body that gives its bytes and then never ends.
    struct Stuck(Option<Bytes>);

    impl http_body::Body for Stuck {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            match self.0.take() {
                Some(bytes) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
                None => Poll::Pending,
            }
        }
    }

    #[tokio::test]
    async fn a_body_that_stops_is_cut_off_by_the_clock_and_says_so() {
        let stuck = Request::new(Body::new(Stuck(Some(Bytes::from_static(b"abc")))));
        let timed = clock(stuck, Duration::from_millis(100), None);
        let started = Instant::now();
        let error = timed
            .into_body()
            .collect()
            .await
            .expect_err("it never ends");
        assert!(is_body_timeout(&error), "{error}");
        assert!(error.to_string().len() < 200 || is_body_timeout(&error));
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(90) && took < Duration::from_secs(3),
            "{took:?}"
        );
        // Any other error is not that.
        let other = std::io::Error::other("not a clock");
        assert!(!is_body_timeout(&other));
    }

    #[tokio::test]
    async fn a_body_that_comes_in_time_is_the_body_and_one_that_is_empty_is_left_alone() {
        let whole = Request::new(Body::from("some rows"));
        let timed = clock(whole, Duration::from_millis(100), None);
        let bytes = timed
            .into_body()
            .collect()
            .await
            .expect("it comes")
            .to_bytes();
        assert_eq!(&bytes[..], b"some rows");
        // Slower than the clock after the body is whole: nothing more is read.
        tokio::time::sleep(Duration::from_millis(150)).await;

        let empty = Request::new(Body::empty());
        let timed = clock(empty, Duration::from_millis(1), None);
        assert!(timed.body().is_end_stream());
    }

    fn app(inflight: Inflight, gate: Arc<Notify>) -> Router {
        Router::new()
            .route(
                "/",
                post(move || {
                    let gate = gate.clone();
                    async move {
                        gate.notified().await;
                        "done"
                    }
                }),
            )
            .route("/lookup", get(|| async { "found" }))
            .layer(from_fn_with_state(inflight, admit))
    }

    /// A request that says it is `length` bytes, or one whose body does not know
    /// how long it is (a chunked one).
    fn post_of(length: Option<usize>) -> Request<Body> {
        match length {
            Some(length) => Request::post("/")
                .header(header::CONTENT_LENGTH, length)
                .body(Body::empty()),
            None => Request::post("/").body(Body::from_stream(futures_util::stream::pending::<
                Result<Bytes, io::Error>,
            >())),
        }
        .unwrap()
    }

    #[tokio::test]
    async fn the_room_for_bodies_is_taken_by_what_they_say_and_given_back() {
        let metrics = Arc::new(Metrics::default());
        let inflight = Inflight::new(1000, 600, metrics.clone());
        let gate = Arc::new(Notify::new());
        let router = app(inflight.clone(), gate.clone());
        let free = || inflight.free();
        let held = |length| {
            let router = router.clone();
            tokio::spawn(async move { router.oneshot(post_of(Some(length))).await.unwrap() })
        };
        let wait = || tokio::time::sleep(Duration::from_millis(50));

        let holders = [held(600), held(300)];
        wait().await;
        assert_eq!(free(), 100);
        // 500 does not fit: told so at once, to come again.
        let refused = router.clone().oneshot(post_of(Some(500))).await.unwrap();
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers()[header::RETRY_AFTER], "1");
        // A length that is more than the route takes is no one's to hold.
        let over = router.clone().oneshot(post_of(Some(601))).await.unwrap();
        assert_eq!(over.status(), StatusCode::PAYLOAD_TOO_LARGE);
        // One that does not say is counted at the route's limit.
        let unsaid = router.clone().oneshot(post_of(None)).await.unwrap();
        assert_eq!(unsaid.status(), StatusCode::SERVICE_UNAVAILABLE);
        // A body that knows its length is counted by it where there is no head
        // to say so (routes driven in a process).
        let known = Request::post("/").body(Body::from(vec![0u8; 80])).unwrap();
        let known = tokio::spawn(router.clone().oneshot(known));
        wait().await;
        assert_eq!(free(), 20);
        known.abort();
        let _ = known.await;
        // A request that takes no body takes none of the room.
        let lookup = Request::get("/lookup").body(Body::empty()).unwrap();
        assert_eq!(
            router.clone().oneshot(lookup).await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(free(), 100);
        assert_eq!(metrics.busy.load(std::sync::atomic::Ordering::Relaxed), 2);

        gate.notify_waiters();
        for holder in holders {
            assert_eq!(holder.await.unwrap().status(), StatusCode::OK);
        }
        assert_eq!(free(), 1000);
        // A request is taken when nothing else is, whatever it says, up to the
        // route's limit: the room is a bound on the bodies together.
        let alone = Inflight::new(100, 600, Arc::new(Metrics::default()));
        assert_eq!(alone.count(Some(600)), 100);
        assert_eq!(alone.count(None), 100);
        assert_eq!(alone.count(Some(7)), 7);
    }

    #[tokio::test]
    async fn a_caller_that_does_not_read_its_answer_is_cut_off_and_one_that_reads_slowly_is_not() {
        let (near, _far) = tokio::io::duplex(64);
        let mut watched = Watched::new(near, Duration::from_millis(100));
        let started = Instant::now();
        let error = watched
            .write_all(&vec![0u8; 1 << 20])
            .await
            .expect_err("no one reads");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(90) && took < Duration::from_secs(3),
            "{took:?}"
        );

        // 1 KiB through 64 bytes of room, a reader taking 64 bytes every 30 ms:
        // 480 ms in all, four times the clock, and never a stall of it.
        let (near, mut far) = tokio::io::duplex(64);
        let reader = tokio::spawn(async move {
            let mut all = Vec::new();
            let mut buf = [0u8; 64];
            while all.len() < 1024 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let n = far.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                all.extend_from_slice(&buf[..n]);
            }
            all.len()
        });
        let mut watched = Watched::new(near, Duration::from_millis(120));
        watched
            .write_all(&[1u8; 1024])
            .await
            .expect("a reader that reads");
        watched.flush().await.expect("flushed");
        assert_eq!(reader.await.unwrap(), 1024);
    }
}
