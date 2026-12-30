//! The dialing side: connections to peers, and openraft's network over them.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::Acquire, Ordering::Relaxed, Ordering::Release};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures_util::Stream;
use openraft::OptionalSend;
use openraft::base::{BoxFuture, BoxStream};
use openraft::errors::{NetworkError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::impls::BasicNode;
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use tokio::io::{AsyncWriteExt, split};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::append::{self, Window};
use super::wire::{self, Frame, Out, Role, kind};
use super::{IDLE, Net, Tasks, copy, keep_alive};
use crate::raft::{Pinned, TypeConfig, Vote};

/// The idle connections one peer keeps for the links that come next.
const POOL: usize = 4;

/// How long a request for a vote waits for its answer before the peer is asked
/// again on another connection. On a network that loses packets TCP sends a lost
/// one again only after a round trip and more, and holds back what follows it on
/// that connection; a vote is asked for once an election, and an election that
/// fails for want of an answer costs up to `--election-max-ms`.
const ASK_AGAIN: Duration = Duration::from_millis(250);

/// How often a peer is asked for one vote.
const ASKS: usize = 3;

/// A connection to a peer, open and past its hello: a writing task and a
/// reading task, and the two ends of the channels to them.
#[derive(Debug)]
pub(crate) struct Conn {
    /// Frames to write, in order.
    out: mpsc::Sender<Out>,
    /// Frames read, in order, and the error that ended the reading.
    frames: mpsc::Receiver<io::Result<Frame>>,
    /// Set by either task when the connection failed.
    broken: Arc<AtomicBool>,
    /// When it was last used, for [`IDLE`].
    used: Instant,
    /// The node that answered the hello and the release it said it is of.
    peer: (u64, u16),
    _tasks: Tasks,
}

/// Ask the peer at `addr` which node it is and which release: a connection
/// of a kind every release takes, opened and closed, so that the answer is the
/// peer's now and not what an earlier connection said (a node restarted as
/// another release has no connection of the one before). A peer whose release
/// this node does not take is an error, and is noted all the same.
///
/// # Errors
///
/// The peer cannot be reached within the connect timeout, or is refused.
pub(crate) async fn probe(net: &Net, addr: &str) -> io::Result<(u64, u16)> {
    let conn = Conn::open(net, addr, Role::Heartbeat).await?;
    Ok(conn.peer())
}

impl Conn {
    /// Dial `addr` for `role`: connect, handshake with mutual TLS, and
    /// exchange hellos, all within the connect timeout.
    pub(crate) async fn open(net: &Net, addr: &str, role: Role) -> io::Result<Self> {
        let opened = timeout(net.options.connect_timeout, Self::dial(net, addr, role)).await;
        match opened {
            Ok(Ok(conn)) => {
                net.stats.dialed.fetch_add(1, Relaxed);
                Ok(conn)
            }
            Ok(Err(e)) => {
                net.stats.dial_failures.fetch_add(1, Relaxed);
                Err(e)
            }
            Err(_) => {
                net.stats.dial_failures.fetch_add(1, Relaxed);
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("dialing {addr} took over {:?}", net.options.connect_timeout),
                ))
            }
        }
    }

    async fn dial(net: &Net, addr: &str, role: Role) -> io::Result<Self> {
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;
        keep_alive(&tcp);
        let tls = net.tls.connector.connect(net.tls.name.clone(), tcp).await?;
        let (mut reader, mut writer) = split(tls);
        wire::encode_hello_as(net.versions.release, net.node, role)
            .write(&mut writer)
            .await?;
        writer.flush().await?;
        // A server that refuses this node's certificate says so after the
        // handshake has finished on this end: the first read shows it.
        let reply = wire::read_frame(&mut reader)
            .await?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        let peer = match reply.kind {
            k if k == kind::HELLO | kind::REPLY => {
                let (protocol, node, _) = wire::decode_hello(reply.body)?;
                if let Err(refusal) = net.versions.admit(node, protocol) {
                    let said = refusal.describe(net.versions.release, protocol);
                    net.log.warn(
                        "peer_release_refused",
                        &[
                            ("node", node.into()),
                            ("peer_release", protocol.into()),
                            ("release", net.versions.release.into()),
                            ("level", net.versions.level.get().into()),
                            ("dialed", true.into()),
                        ],
                    );
                    return Err(wire::invalid(format!("node {node}: {said}")));
                }
                (node, protocol)
            }
            kind::ERROR => {
                return Err(io::Error::other(
                    String::from_utf8_lossy(&reply.body).into_owned(),
                ));
            }
            other => return Err(wire::invalid(format!("a hello answered with kind {other}"))),
        };

        let broken = Arc::new(AtomicBool::new(false));
        let (out, mut queue) = mpsc::channel::<Out>(4);
        let (sender, frames) = mpsc::channel::<io::Result<Frame>>(64);
        let mut tasks = Tasks::default();
        let writer = tokio::spawn({
            let (broken, sender) = (broken.clone(), sender.clone());
            async move {
                if let Err(e) = wire::write_queue(&mut writer, &mut queue).await {
                    broken.store(true, Release);
                    let _ = sender.send(Err(e)).await;
                    return;
                }
                let _ = writer.shutdown().await;
            }
        });
        tasks.add(writer.abort_handle());
        let reader = tokio::spawn({
            let broken = broken.clone();
            async move {
                loop {
                    let item = match wire::read_frame(&mut reader).await {
                        Ok(Some(frame)) => Ok(frame),
                        Ok(None) => Err(io::ErrorKind::UnexpectedEof.into()),
                        Err(e) => Err(e),
                    };
                    let failed = item.is_err();
                    if failed {
                        broken.store(true, Release);
                    }
                    if sender.send(item).await.is_err() || failed {
                        return;
                    }
                }
            }
        });
        tasks.add(reader.abort_handle());
        Ok(Self {
            out,
            frames,
            broken,
            used: Instant::now(),
            peer,
            _tasks: tasks,
        })
    }

    /// The node on the other end and the release it said it is of: what its
    /// hello answered.
    pub(crate) fn peer(&self) -> (u64, u16) {
        self.peer
    }

    /// Whether the connection can be trusted with a request: it has not
    /// failed, and it was used within [`IDLE`].
    fn fresh(&self) -> bool {
        !self.broken.load(Acquire) && !self.out.is_closed() && self.used.elapsed() < IDLE
    }

    pub(crate) fn fail(&self) {
        self.broken.store(true, Release);
    }

    /// Queue a frame to be written: waits while the writing task is behind.
    pub(crate) async fn send(&self, frame: Out) -> io::Result<()> {
        self.out
            .send(frame)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))
    }

    /// The next frame read, within `wait`; an error frame is an error. A
    /// connection that returns an error is of no more use.
    pub(crate) async fn recv(&mut self, wait: Duration) -> io::Result<Frame> {
        let Ok(next) = timeout(wait, self.frames.recv()).await else {
            self.fail();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("the peer was silent for {wait:?}"),
            ));
        };
        let frame = match next {
            Some(Ok(frame)) => frame,
            Some(Err(e)) => return Err(e),
            None => {
                self.fail();
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        };
        if frame.kind == kind::ERROR {
            self.fail();
            return Err(io::Error::other(
                String::from_utf8_lossy(&frame.body).into_owned(),
            ));
        }
        Ok(frame)
    }

    /// Send a request and wait for its answer, which must be of `reply`.
    pub(crate) async fn call(
        &mut self,
        request: Out,
        reply: u8,
        wait: Duration,
    ) -> io::Result<Frame> {
        self.send(request).await?;
        let frame = self.recv(wait).await?;
        if frame.kind != reply {
            self.fail();
            return Err(wire::invalid(format!(
                "an answer of kind {}, not {reply}",
                frame.kind
            )));
        }
        Ok(frame)
    }

    /// The channel to the writing task, for a task that writes many frames.
    pub(super) fn out(&self) -> mpsc::Sender<Out> {
        self.out.clone()
    }

    pub(super) fn frames(&mut self) -> &mut mpsc::Receiver<io::Result<Frame>> {
        &mut self.frames
    }

    pub(super) fn is_broken(&self) -> bool {
        self.broken.load(Acquire)
    }

    pub(super) fn touch(&mut self) {
        self.used = Instant::now();
    }
}

/// A peer: where it is, and the connections it has idle.
#[derive(Debug)]
pub(crate) struct Peer {
    addr: String,
    idle: Mutex<Vec<Conn>>,
}

impl Peer {
    /// An idle connection that can be trusted, the one used last first.
    fn take(&self) -> Option<Conn> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        while let Some(conn) = idle.pop() {
            if conn.fresh() {
                return Some(conn);
            }
        }
        None
    }

    /// An idle connection that nobody used for `quiet`, broken or not.
    fn take_quiet(&self, quiet: Duration) -> Option<Conn> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        let at = idle.iter().position(|conn| conn.used.elapsed() >= quiet)?;
        Some(idle.remove(at))
    }

    /// How many connections are idle, after the ones that failed are let go.
    fn idle(&self) -> usize {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        idle.retain(Conn::fresh);
        idle.len()
    }

    /// See that `count` connections to the peer are idle, each of which has had
    /// an answer within `quiet`: ask on those that have not, one at a time so
    /// that an election finds the others, and dial what is missing.
    pub(super) async fn keep_ready(
        &self,
        net: &Net,
        count: usize,
        quiet: Duration,
    ) -> io::Result<()> {
        for _ in 0..POOL {
            let Some(mut conn) = self.take_quiet(quiet) else {
                break;
            };
            // A pre-vote for no term changes nothing at the peer, whoever leads,
            // and every node that votes answers one.
            let nothing = VoteRequest::<TypeConfig> {
                vote: Vote::new(0, 0),
                last_log_id: None,
                leadership_transfer_from: None,
            };
            let request = Out::json(kind::PRE_VOTE, &nothing)?;
            let reply = kind::PRE_VOTE | kind::REPLY;
            if conn.call(request, reply, net.options.timeout).await.is_ok() {
                conn.touch();
                self.put(conn);
            }
        }
        while self.idle() < count {
            self.put(Conn::open(net, &self.addr, Role::Replication).await?);
        }
        Ok(())
    }

    /// Ask the peer for its vote once, on an idle connection or a new one, which
    /// is idle again after the answer.
    async fn ask(
        &self,
        net: &Net,
        request: Out,
        reply: u8,
        wait: Duration,
    ) -> io::Result<VoteResponse<TypeConfig>> {
        let mut conn = match self.take() {
            Some(conn) => conn,
            None => Conn::open(net, &self.addr, Role::Replication).await?,
        };
        let frame = conn.call(request, reply, wait).await?;
        conn.touch();
        self.put(conn);
        serde_json::from_slice(&frame.body).map_err(wire::invalid)
    }

    fn put(&self, conn: Conn) {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.len() < POOL {
            idle.push(conn);
        }
    }
}

/// The peers of a node by id, which openraft's links and the task that keeps
/// connections [`ready`](super::ready) share.
#[derive(Debug, Default)]
pub(crate) struct Peers(Mutex<HashMap<u64, Arc<Peer>>>);

impl Peers {
    /// Node `id`, which is at `addr`. One that moved starts with no
    /// connections: the old ones go with the old peer when the last link on it
    /// does.
    pub(super) fn at(&self, id: u64, addr: &str) -> Arc<Peer> {
        let mut peers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match peers.get(&id) {
            Some(peer) if peer.addr == addr => peer.clone(),
            _ => {
                let peer = Arc::new(Peer {
                    addr: addr.to_owned(),
                    idle: Mutex::new(Vec::new()),
                });
                peers.insert(id, peer.clone());
                peer
            }
        }
    }

    /// The idle connections to node `id`.
    #[cfg(test)]
    pub(super) fn idle(&self, id: u64) -> usize {
        let peers = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        peers.get(&id).map_or(0, |peer| peer.idle())
    }
}

/// openraft's network factory: a link for each client it asks for, over the
/// peers' shared connections.
#[derive(Clone, Debug)]
pub(crate) struct Factory {
    net: Arc<Net>,
    peers: Arc<Peers>,
}

impl Factory {
    pub(crate) fn new(net: Arc<Net>) -> Self {
        Self {
            net,
            peers: Arc::default(),
        }
    }

    /// The peers the links are to.
    pub(crate) fn peers(&self) -> Arc<Peers> {
        self.peers.clone()
    }

    fn link(&self, target: u64, node: &BasicNode, role: Role) -> Link {
        Link {
            net: self.net.clone(),
            peer: self.peers.at(target, &node.addr),
            role,
            conn: None,
        }
    }
}

// The trait's methods are asynchronous; making a link waits for nothing.
#[allow(clippy::unused_async_trait_impl)]
impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Link;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Link {
        self.link(target, node, Role::Replication)
    }

    async fn new_heartbeat_client(&mut self, target: u64, node: &BasicNode) -> Link {
        self.link(target, node, Role::Heartbeat)
    }

    async fn new_snapshot_client(&mut self, target: u64, node: &BasicNode) -> Link {
        self.link(target, node, Role::Snapshot)
    }
}

/// openraft's network to one peer: `RaftNetworkV2`.
#[derive(Debug)]
pub(crate) struct Link {
    net: Arc<Net>,
    peer: Arc<Peer>,
    role: Role,
    /// The connection this link holds between its calls.
    conn: Option<Conn>,
}

/// An I/O error as openraft's: a peer that cannot be reached is told apart from
/// one that answered badly.
fn rpc_error(e: &io::Error) -> RPCError<TypeConfig> {
    match e.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::Other => {
            RPCError::Network(NetworkError::new(e))
        }
        _ => RPCError::Unreachable(Unreachable::new(e)),
    }
}

fn streaming_error(e: &io::Error) -> StreamingError<TypeConfig> {
    match rpc_error(e) {
        RPCError::Network(e) => StreamingError::Network(e),
        _ => StreamingError::Unreachable(Unreachable::new(e)),
    }
}

impl Link {
    /// A connection to use: the one this link holds, or one of the peer's
    /// idle ones, or a new one.
    pub(super) async fn checkout(&mut self) -> io::Result<Conn> {
        if let Some(conn) = self.conn.take()
            && conn.fresh()
        {
            return Ok(conn);
        }
        if self.role != Role::Snapshot
            && let Some(conn) = self.peer.take()
        {
            return Ok(conn);
        }
        Conn::open(&self.net, &self.peer.addr, self.role).await
    }

    /// Keep `conn`, whole and idle, for the next call.
    pub(super) fn keep(&mut self, mut conn: Conn) {
        conn.touch();
        self.conn = Some(conn);
    }

    pub(super) fn slot(&mut self) -> &mut Option<Conn> {
        &mut self.conn
    }

    /// One request and its answer, within `wait` (the dialing too).
    async fn rpc(&mut self, request: Out, reply: u8, wait: Duration) -> io::Result<Frame> {
        let mut conn = self.checkout().await?;
        let frame = conn.call(request, reply, wait).await?;
        self.keep(conn);
        Ok(frame)
    }

    /// Ask the peer for its vote: again, on another connection, each time
    /// [`ASK_AGAIN`] passes without an answer, [`ASKS`] times at most. The first
    /// answer counts. A node that is asked twice for one vote says the same
    /// twice, or grants it once the lease of the last leader has run out.
    ///
    /// A question that is overtaken goes on until it is answered or `wait` has
    /// passed: its connection is then idle again, and not lost with it.
    async fn ask(
        &self,
        request: u8,
        rpc: &VoteRequest<TypeConfig>,
        wait: Duration,
    ) -> io::Result<VoteResponse<TypeConfig>> {
        let (answered, mut answers) = mpsc::channel(ASKS);
        let mut waiting = 0;
        let mut failed = io::Error::from(io::ErrorKind::NotConnected);
        for asked in 1..=ASKS {
            let frame = Out::json(request, rpc)?;
            let (net, peer, answered) = (self.net.clone(), self.peer.clone(), answered.clone());
            tokio::spawn(async move {
                let answer = peer.ask(&net, frame, request | kind::REPLY, wait).await;
                let _ = answered.send(answer).await;
            });
            waiting += 1;
            let again = tokio::time::sleep(ASK_AGAIN);
            tokio::pin!(again);
            while waiting > 0 {
                tokio::select! {
                    Some(answer) = answers.recv() => match answer {
                        Ok(answer) => return Ok(answer),
                        Err(e) => {
                            failed = e;
                            waiting -= 1;
                        }
                    },
                    () = &mut again, if asked < ASKS => break,
                }
            }
        }
        Err(failed)
    }

    /// A request that is JSON, answered with JSON.
    async fn json<Q, A>(&mut self, request: u8, body: &Q, wait: Duration) -> io::Result<A>
    where
        Q: serde::Serialize,
        A: serde::de::DeserializeOwned,
    {
        let reply = self
            .rpc(Out::json(request, body)?, request | kind::REPLY, wait)
            .await?;
        serde_json::from_slice(&reply.body).map_err(wire::invalid)
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take()
            && self.role != Role::Snapshot
            && conn.fresh()
        {
            self.peer.put(conn);
        }
    }
}

/// The shortest a request waits for its answer: openraft's budgets are
/// shorter than a disk sync on a busy machine.
const AT_LEAST: Duration = Duration::from_millis(250);

impl RaftNetworkV2<TypeConfig> for Link {
    type SnapshotData = Arc<Pinned>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // One request, as a stream of one: the same path, window and all.
        let wait = option.soft_ttl().max(self.net.options.timeout);
        let request = wire::encode_append(&rpc).map_err(|e| rpc_error(&e))?;
        self.net.stats.appends_sent.fetch_add(1, Relaxed);
        self.net
            .stats
            .append_bytes_sent
            .fetch_add(request.len() as u64, Relaxed);
        let reply = self
            .rpc(request, kind::APPEND | kind::REPLY, wait)
            .await
            .map_err(|e| rpc_error(&e))?;
        wire::decode_append_result(reply.body).map_err(|e| rpc_error(&e))
    }

    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<
        's,
        Result<
            BoxStream<'s, Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>>,
            RPCError<TypeConfig>,
        >,
    >
    where
        S: Stream<Item = AppendEntriesRequest<TypeConfig>> + OptionalSend + Unpin + 'static,
    {
        Box::pin(async move {
            let conn = self.checkout().await.map_err(|e| rpc_error(&e))?;
            let wait = option.soft_ttl().max(self.net.options.timeout);
            let window = Arc::new(Window::new(
                self.net.options.window,
                self.net.options.window_bytes,
            ));
            let net = self.net.clone();
            let feeder = tokio::spawn(append::feed(input, conn.out(), window.clone(), net));
            let responses =
                append::Responses::new(self.slot(), conn, window, feeder.abort_handle(), wait);
            let stream: BoxStream<'s, _> = Box::pin(responses.into_stream());
            Ok(stream)
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let wait = option.soft_ttl().max(AT_LEAST);
        self.ask(kind::VOTE, &rpc, wait)
            .await
            .map_err(|e| rpc_error(&e))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let wait = option.soft_ttl().max(AT_LEAST);
        self.ask(kind::PRE_VOTE, &rpc, wait)
            .await
            .map_err(|e| rpc_error(&e))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Arc<Pinned>>,
        cancel: impl std::future::Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let conn = self.checkout().await.map_err(|e| streaming_error(&e))?;
        let net = self.net.clone();
        tokio::select! {
            sent = copy::send(&net, conn, vote, snapshot) => sent.map_err(|e| streaming_error(&e)),
            closed = cancel => Err(StreamingError::Closed(closed)),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let wait = option.soft_ttl().max(AT_LEAST);
        self.json(kind::TRANSFER_LEADER, &req, wait)
            .await
            .map_err(|e| rpc_error(&e))
    }
}
