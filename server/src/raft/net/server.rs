//! The accepting side: the peer port.

use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use bytes::Bytes;
use futures_util::StreamExt;
use openraft::raft::{AppendEntriesRequest, TransferLeaderRequest, VoteRequest};
use tokio::io::{AsyncWriteExt, ReadHalf, WriteHalf, split};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

use super::wire::{self, Out, Role, kind};
use super::{HANDSHAKE, Net, SERVER_IDLE, copy, forward, keep_alive};
use crate::raft::{Raft, StateMachine, TypeConfig};

/// The most connections a node takes at once: a group has a few nodes and
/// each holds a few connections to this one.
const MAX_CONNECTIONS: usize = 64;

/// The most forwarded writes a node takes in flight at once, from every
/// follower: past it a connection is not read until a write is answered, and
/// the follower waits (a write holds its body in memory while it waits).
pub(crate) const MAX_FORWARDS: usize = 1024;

/// What the connections of the peer port share.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) net: Arc<Net>,
    pub(crate) raft: Raft,
    pub(crate) machine: StateMachine,
    /// The most rows of one reference a forwarded write may carry: the
    /// node's own limit, which the batch is checked against again here.
    pub(crate) max_rows: usize,
    /// Forwarded writes in flight: [`MAX_FORWARDS`] permits.
    pub(crate) forwards: Arc<Semaphore>,
    /// One checkpoint is received at a time.
    pub(crate) receiving: Semaphore,
    /// The node's room for writes: a leader without refuses forwarded ones too.
    pub(crate) room: crate::room::Room,
}

/// The peer port, running: stop it with [`Server::stop`].
#[derive(Debug)]
pub(crate) struct Server {
    task: JoinHandle<()>,
    stop: watch::Sender<bool>,
}

impl Server {
    /// Serve the peers that connect to `listener`.
    pub(crate) fn start(listener: TcpListener, shared: Arc<Shared>) -> Self {
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(accept(listener, shared, stopped));
        Self { task, stop }
    }

    /// Stop accepting and close every connection.
    pub(crate) async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}

async fn accept(listener: TcpListener, shared: Arc<Shared>, mut stopped: watch::Receiver<bool>) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((tcp, _)) => {
                    let Ok(permit) = permits.clone().try_acquire_owned() else {
                        shared.net.log.warn(
                            "peer_connection_refused",
                            &[("reason", "too many connections".into())],
                        );
                        continue;
                    };
                    shared.net.stats.accepted.fetch_add(1, Relaxed);
                    let (shared, stopped) = (shared.clone(), stopped.clone());
                    connections.spawn(async move {
                        let _permit = permit;
                        if let Err(e) = connection(&shared, tcp, stopped).await {
                            // Not where it came from: no line names an address,
                            // and the error names the node that said it was one.
                            shared.net.log.warn(
                                "peer_connection_failed",
                                &[("error", e.to_string().as_str().into())],
                            );
                        }
                    });
                }
                Err(e) => {
                    shared.net.log.warn("peer_accept_failed", &[("error", e.to_string().as_str().into())]);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            },
            // Reaped as they end, so that the set does not grow with every
            // connection that ever was.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            _ = stopped.changed() => break,
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
}

/// An append session: openraft's pipeline for the requests of one
/// connection, fed by the reading loop and answered by a task.
struct Session {
    requests: mpsc::Sender<AppendEntriesRequest<TypeConfig>>,
}

impl Session {
    fn start(raft: &Raft, out: mpsc::Sender<Out>, ended: mpsc::Sender<()>) -> Self {
        let (requests, mut queue) = mpsc::channel::<AppendEntriesRequest<TypeConfig>>(2);
        let input = futures_util::stream::poll_fn(move |cx| queue.poll_recv(cx));
        let answers = raft.stream_append(input);
        tokio::spawn(async move {
            let mut answers = pin!(answers);
            while let Some(answer) = answers.next().await {
                match answer {
                    Ok(result) => {
                        let rejected = result.is_err();
                        if out.send(wire::encode_append_result(&result)).await.is_err() || rejected
                        {
                            break;
                        }
                    }
                    Err(fatal) => {
                        let _ = out.send(Out::error(&fatal.to_string())).await;
                        break;
                    }
                }
            }
            // After a rejection, or when openraft stopped, the requests behind
            // are not to be answered: the connection ends, once what was
            // queued for it is written.
            let _ = ended.send(()).await;
        });
        Self { requests }
    }
}

type Tls = tokio_rustls::server::TlsStream<TcpStream>;

/// What a handshake and a hello made of a connection: its two halves, the
/// peer and what the connection is for.
struct Accepted {
    reader: ReadHalf<Tls>,
    writer: WriteHalf<Tls>,
    peer: u64,
    role: Role,
}

/// The TLS handshake and the hello of a connection, which end the connection
/// of anything that is not a peer of a version this node speaks to.
async fn accepted(net: &Net, tcp: TcpStream) -> io::Result<Accepted> {
    tcp.set_nodelay(true)?;
    keep_alive(&tcp);
    let tls = timeout(HANDSHAKE, net.tls.acceptor.accept(tcp))
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "the TLS handshake took too long")
        })??;
    let (mut reader, mut writer) = split(tls);

    let first = timeout(HANDSHAKE, wire::read_frame(&mut reader))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no hello"))??
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    if first.kind != kind::HELLO {
        return Err(wire::invalid(format!(
            "a first frame of kind {}, not a hello",
            first.kind
        )));
    }
    let (protocol, peer, role) = wire::decode_hello(first.body)?;
    if let Err(refusal) = net.versions.admit(peer, protocol) {
        let message = refusal.describe(net.versions.release, protocol);
        net.log.warn(
            "peer_release_refused",
            &[
                ("node", peer.into()),
                ("peer_release", protocol.into()),
                ("release", net.versions.release.into()),
                ("level", net.versions.level.get().into()),
                ("dialed", false.into()),
            ],
        );
        Out::error(&message).write(&mut writer).await?;
        return Err(wire::invalid(format!("node {peer}: {message}")));
    }
    wire::encode_hello_reply_as(net.versions.release, net.node, role)
        .write(&mut writer)
        .await?;
    writer.flush().await?;
    Ok(Accepted {
        reader,
        writer,
        peer,
        role,
    })
}

/// Write the frames queued, in order, until the queue ends or an error frame
/// has gone out, then close.
async fn write_frames(mut writer: WriteHalf<Tls>, mut queue: mpsc::Receiver<Out>) {
    let _ = wire::write_queue(&mut writer, &mut queue).await;
    let _ = writer.shutdown().await;
}

/// Start a forwarded write, to be answered on `out` whenever it is applied,
/// in whatever order, by the id it came with. False when the node is stopping.
async fn take_forward(shared: &Arc<Shared>, out: &mpsc::Sender<Out>, body: Bytes) -> bool {
    // Not read past the limit: the connection waits for an answer to go out,
    // and so does the follower.
    let Ok(permit) = shared.forwards.clone().acquire_owned().await else {
        return false;
    };
    let (shared, out) = (shared.clone(), out.clone());
    tokio::spawn(async move {
        let _permit = permit;
        let reply = match forward::serve(&shared, body).await {
            Ok(reply) => reply,
            Err(e) => Out::error(&e.to_string()),
        };
        let _ = out.send(reply).await;
    });
    true
}

/// Serve one peer's connection until it ends.
async fn connection(
    shared: &Arc<Shared>,
    tcp: TcpStream,
    mut stopped: watch::Receiver<bool>,
) -> io::Result<()> {
    let net = &shared.net;
    let Accepted {
        mut reader,
        writer,
        peer,
        role,
    } = accepted(net, tcp).await?;

    let (out, queue) = mpsc::channel::<Out>(16);
    let writing = tokio::spawn(write_frames(writer, queue));
    let (ended, mut session_ended) = mpsc::channel::<()>(1);
    let mut session: Option<Session> = None;

    let served = async {
        loop {
            let frame = tokio::select! {
                read = timeout(SERVER_IDLE, wire::read_frame(&mut reader)) => match read {
                    Ok(Ok(Some(frame))) => frame,
                    Ok(Ok(None)) | Err(_) => return Ok(()),
                    Ok(Err(e)) => return Err(e),
                },
                _ = session_ended.recv() => return Ok(()),
                _ = stopped.changed() => return Ok(()),
            };
            match frame.kind {
                kind::APPEND => {
                    net.stats.appends_received.fetch_add(1, Relaxed);
                    net.stats
                        .append_bytes_received
                        .fetch_add((wire::HEADER + frame.body.len()) as u64, Relaxed);
                    let request = wire::decode_append(frame.body)?;
                    let session = session.get_or_insert_with(|| {
                        Session::start(&shared.raft, out.clone(), ended.clone())
                    });
                    if session.requests.send(request).await.is_err() {
                        return Ok(());
                    }
                }
                kind::VOTE | kind::PRE_VOTE => {
                    let request: VoteRequest<TypeConfig> =
                        serde_json::from_slice(&frame.body).map_err(wire::invalid)?;
                    let answer = if frame.kind == kind::VOTE {
                        shared.raft.vote(request).await
                    } else {
                        shared.raft.pre_vote(request).await
                    };
                    let reply = match answer {
                        Ok(response) => Out::json(frame.kind | kind::REPLY, &response)?,
                        Err(e) => Out::error(&e.to_string()),
                    };
                    if out.send(reply).await.is_err() {
                        return Ok(());
                    }
                }
                kind::TRANSFER_LEADER => {
                    let request: TransferLeaderRequest<TypeConfig> =
                        serde_json::from_slice(&frame.body).map_err(wire::invalid)?;
                    let reply = match shared.raft.handle_transfer_leader(request).await {
                        Ok(response) => Out::json(kind::TRANSFER_LEADER | kind::REPLY, &response)?,
                        Err(e) => Out::error(&e.to_string()),
                    };
                    if out.send(reply).await.is_err() {
                        return Ok(());
                    }
                }
                kind::FORWARD => {
                    if role != Role::Forward {
                        return Err(wire::invalid(
                            "a forwarded write on a connection that is not for one",
                        ));
                    }
                    if !take_forward(shared, &out, frame.body).await {
                        return Ok(());
                    }
                }
                kind::SNAPSHOT_OFFER => {
                    if role != Role::Snapshot {
                        return Err(wire::invalid(
                            "a checkpoint offered on a connection that is not for one",
                        ));
                    }
                    // The connection is the checkpoint's until it is done.
                    return copy::receive(shared, &mut reader, &out, frame).await;
                }
                other => {
                    let message = format!("a frame of kind {other} where a request belongs");
                    let _ = out.send(Out::error(&message)).await;
                    return Err(wire::invalid(message));
                }
            }
        }
    };
    let result: io::Result<()> = served.await;
    // Everything queued is written, then the connection closes.
    drop(session);
    drop(out);
    let _ = timeout(HANDSHAKE, writing).await;
    result.map_err(|e| io::Error::new(e.kind(), format!("node {peer}, {}: {e}", role.name())))
}
