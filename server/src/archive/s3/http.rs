//! The HTTP client the S3 backend sends with, and the body that streams a
//! file into a request.

use std::io::{self, SeekFrom};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http_body_util::{BodyExt, Limited};
use hyper::Response;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;

use crate::archive::Pace;

/// How long to wait for a connection: a host that does not answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an idle connection stays in the pool. S3 closes one after about
/// twenty seconds, and a request sent on a connection it has closed fails.
const POOL_IDLE: Duration = Duration::from_secs(15);
/// The bytes of a file read at a time into a request. Large enough that the
/// reads are few (4,096 to the GB), small enough that a request in flight
/// holds only [`CHUNKS_AHEAD`] of them.
const CHUNK: usize = 256 * 1024;
/// The chunks a request's reader may be ahead of the socket. A request
/// holds at most `CHUNK * CHUNKS_AHEAD`, a megabyte, of a file in memory.
const CHUNKS_AHEAD: usize = 4;

/// What every request carries as its body.
pub(super) type Client = HyperClient<HttpsConnector<HttpConnector>, ReqBody>;

/// A client for HTTPS (with the bundled root certificates; no system
/// libraries) and for plain HTTP, which a local server and the instance
/// metadata service speak.
pub(super) fn client() -> Client {
    let mut http = HttpConnector::new();
    // The TLS connector wraps this one, and needs it to take `https` URLs.
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_connect_timeout(Some(CONNECT_TIMEOUT));
    let https = HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE)
        .build(https)
}

/// A request body: nothing, some bytes, or a range of a file read as the
/// socket takes it.
#[derive(Debug)]
pub(super) enum ReqBody {
    Empty,
    Whole(Bytes),
    File {
        chunks: mpsc::Receiver<io::Result<Bytes>>,
        len: u64,
    },
}

impl ReqBody {
    /// The `len` bytes of `path` from `offset`, read by a task that stays at
    /// most [`CHUNKS_AHEAD`] chunks ahead of the request and, with a `pace`,
    /// reads each chunk only when its turn at the rate comes. A file that turns
    /// out shorter fails the request, and a request that ends stops the
    /// task. Must run inside a Tokio runtime.
    pub(super) fn file(path: &Path, offset: u64, len: u64, pace: Option<Arc<Pace>>) -> Self {
        if len == 0 {
            return Self::Empty;
        }
        let (tx, chunks) = mpsc::channel(CHUNKS_AHEAD);
        let path = path.to_owned();
        tokio::spawn(async move {
            if let Err(e) = read_range(&path, offset, len, &tx, pace.as_deref()).await {
                let _ = tx.send(Err(e)).await;
            }
        });
        Self::File { chunks, len }
    }
}

async fn read_range(
    path: &Path,
    offset: u64,
    len: u64,
    tx: &mpsc::Sender<io::Result<Bytes>>,
    pace: Option<&Pace>,
) -> io::Result<()> {
    let mut file = File::open(path).await?;
    if offset > 0 {
        file.seek(SeekFrom::Start(offset)).await?;
    }
    let mut left = len;
    while left > 0 {
        let n = usize::try_from(left).map_or(CHUNK, |l| l.min(CHUNK));
        if let Some(pace) = pace {
            tokio::time::sleep(pace.take(n as u64)).await;
        }
        let mut chunk = vec![0; n];
        file.read_exact(&mut chunk).await?;
        left -= n as u64;
        if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
            return Ok(()); // the request is over
        }
    }
    Ok(())
}

impl Body for ReqBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        match &mut *self {
            Self::Empty => Poll::Ready(None),
            Self::Whole(bytes) if bytes.is_empty() => Poll::Ready(None),
            Self::Whole(bytes) => Poll::Ready(Some(Ok(Frame::data(std::mem::take(bytes))))),
            Self::File { chunks, .. } => chunks
                .poll_recv(cx)
                .map(|chunk| chunk.map(|chunk| chunk.map(Frame::data))),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Whole(bytes) => bytes.is_empty(),
            Self::File { .. } => false,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Empty => SizeHint::with_exact(0),
            Self::Whole(bytes) => SizeHint::with_exact(bytes.len() as u64),
            Self::File { len, .. } => SizeHint::with_exact(*len),
        }
    }
}

/// The body of a small response (a listing, an error), read whole, or what
/// went wrong reading it. `limit` is a ceiling on its size.
pub(super) async fn read_small(
    response: Response<Incoming>,
    limit: usize,
    wait: Duration,
) -> Result<Bytes, String> {
    let body = Limited::new(response.into_body(), limit);
    match tokio::time::timeout(wait, body.collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out reading the response".to_owned()),
    }
}
