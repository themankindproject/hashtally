//! Forwarded writes: a follower's to the leader, and the leader's answers.
//!
//! A write that reaches a node that does not lead is sent to the leader over
//! the peer port, on a **forward** connection (mutual TLS, like every
//! other), and the leader's answer is the node's own. Unlike the other
//! connections of the transport this one carries many requests at a time, each
//! with an id that its answer repeats, so that the writes of every client of
//! the follower share one connection and are in the leader's log together
//! when they arrive together: a connection for each write would dial, and a
//! connection with one request at a time would wait for the sync of each.
//!
//! # The follower
//!
//! [`Forwarder`] holds the connection to the leader, made when the first write
//! needs it (several that arrive meanwhile wait for the one dial) and let go
//! of when it breaks, when the node learns another node leads, or when the
//! membership puts the leader at another address (a connection is to an
//! address: the ids alone would keep a write going to the place the leader
//! left). A reader task
//! hands each answer to the request that waits for it. A request ends in
//! one of three ways: the leader answers it (whatever the answer is), the
//! connection breaks (every request waiting on it ends as unreachable), or
//! nothing at all is heard on the connection for `--peer-timeout-ms` while it
//! waits (the leader is gone without a close: the connection is dropped).
//! After a dial that failed, writes to that leader are refused for a moment
//! without dialing again, so that an outage does not cost every write a dial.
//!
//! The body of the frame is the write's batch as it was read, set in
//! shared and uncopied behind the id; the answer is each operation's status
//! and log position (see [`wire`](super::wire)), so a client of a follower gets
//! what a client of the leader gets.
//!
//! # The leader
//!
//! The leader reads a forward frame into one buffer, checks the batch in it
//! ([`Batch::parse`], with its own limits: **an entry that cannot be applied
//! stops every node's state machine, so nothing the leader has not decoded is
//! appended**) and writes it to its log as a write of its own
//! ([`append`](crate::raft::append)), on a task of its own, and sends the answer
//! when the entries are applied. It never forwards: a node that is not the
//! leader answers that it is not, and says who it thinks is.

use std::collections::HashMap;
use std::io;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout};

use super::client::Conn;
use super::server::Shared;
use super::wire::{self, Out, Role, kind};
use super::{Net, Tasks};
use crate::ops::Batch;
use crate::raft::{Answer, Refusal, append};

/// How long writes to a leader that could not be dialed are refused without
/// another try.
const DOWN: Duration = Duration::from_millis(250);

type Delivered = Result<Answer, String>;

/// What the requests that wait share with the task that reads the answers.
#[derive(Debug)]
struct State {
    pending: Mutex<Pending>,
    /// The time of the start, which `heard` counts from.
    epoch: Instant,
    /// Microseconds from `epoch` to the last frame read.
    heard: AtomicU64,
    broken: AtomicBool,
}

#[derive(Debug, Default)]
struct Pending {
    waiting: HashMap<u64, oneshot::Sender<Delivered>>,
    /// Why the connection is of no more use.
    failed: Option<String>,
}

impl State {
    fn new() -> Self {
        Self {
            pending: Mutex::new(Pending::default()),
            epoch: Instant::now(),
            heard: AtomicU64::new(0),
            broken: AtomicBool::new(false),
        }
    }

    fn pending(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn touch(&self) {
        let micros = u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.heard.store(micros, Relaxed);
    }

    /// How long since a frame was last read.
    fn silence(&self) -> Duration {
        self.epoch
            .elapsed()
            .saturating_sub(Duration::from_micros(self.heard.load(Relaxed)))
    }

    /// Make the place in `waiting` that the answer to request `id` is handed
    /// to; `Err` if the connection has failed already.
    fn register(&self, id: u64) -> Result<oneshot::Receiver<Delivered>, String> {
        let (tx, rx) = oneshot::channel();
        let mut pending = self.pending();
        if let Some(why) = &pending.failed {
            return Err(why.clone());
        }
        pending.waiting.insert(id, tx);
        Ok(rx)
    }

    fn deliver(&self, id: u64, answer: Answer) {
        if let Some(tx) = self.pending().waiting.remove(&id) {
            let _ = tx.send(Ok(answer));
        }
    }

    /// The connection is of no more use: every request that waits on it ends
    /// with `why`, and so does every one that comes.
    fn fail(&self, why: &str) {
        self.broken.store(true, Relaxed);
        let mut pending = self.pending();
        if pending.failed.is_none() {
            pending.failed = Some(why.to_owned());
        }
        for (_, tx) in pending.waiting.drain() {
            let _ = tx.send(Err(why.to_owned()));
        }
    }
}

/// A request's place in `waiting`, freed when it is dropped whatever way the
/// request ended: a client that hung up leaves no entry behind.
struct Waiting<'a> {
    state: &'a State,
    id: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.state.pending().waiting.remove(&self.id);
    }
}

/// One connection to the leader and the task that reads it.
#[derive(Debug)]
struct Mux {
    out: mpsc::Sender<Out>,
    state: Arc<State>,
    next: AtomicU64,
    _tasks: Tasks,
}

impl Mux {
    async fn connect(net: &Net, addr: &str) -> io::Result<Self> {
        let conn = Conn::open(net, addr, Role::Forward).await?;
        let out = conn.out();
        let state = Arc::new(State::new());
        let reader = tokio::spawn(read_answers(conn, state.clone()));
        let mut tasks = Tasks::default();
        tasks.add(reader.abort_handle());
        Ok(Self {
            out,
            state,
            next: AtomicU64::new(1),
            _tasks: tasks,
        })
    }

    fn broken(&self) -> bool {
        self.state.broken.load(Relaxed)
    }

    /// Send `batch` and wait for the leader's answer to it: `Err` if the
    /// connection failed or fell silent first.
    async fn call(&self, batch: &Bytes, wait: Duration) -> Delivered {
        let id = self.next.fetch_add(1, Relaxed);
        let mut answer = self.state.register(id)?;
        let _waiting = Waiting {
            state: &self.state,
            id,
        };
        if self
            .out
            .send(wire::encode_forward(id, batch))
            .await
            .is_err()
        {
            self.state.fail("the connection to the leader closed");
            return Err("the connection to the leader closed".into());
        }
        loop {
            match timeout(wait, &mut answer).await {
                Ok(Ok(delivered)) => return delivered,
                Ok(Err(_)) => return Err("the connection to the leader failed".into()),
                // Other answers coming in say the leader is there, and slow
                // for this write.
                Err(_) if self.state.silence() < wait => {}
                Err(_) => {
                    let why = format!("the leader said nothing for {wait:?}");
                    self.state.fail(&why);
                    return Err(why);
                }
            }
        }
    }
}

/// The task that reads the answers of a connection and hands each to its
/// request. Ends, and fails what waits, when the connection does.
async fn read_answers(mut conn: Conn, state: Arc<State>) {
    let why = loop {
        match conn.frames().recv().await {
            Some(Ok(frame)) => {
                state.touch();
                match frame.kind {
                    k if k == kind::FORWARD | kind::REPLY => {
                        match wire::decode_forward_reply(frame.body) {
                            Ok((id, answer)) => state.deliver(id, answer),
                            Err(e) => {
                                break format!("the leader sent an answer that is not one: {e}");
                            }
                        }
                    }
                    kind::ERROR => break String::from_utf8_lossy(&frame.body).into_owned(),
                    other => break format!("a frame of kind {other} where an answer belongs"),
                }
            }
            Some(Err(e)) => break e.to_string(),
            None => break "the connection to the leader ended".to_owned(),
        }
    };
    state.fail(&why);
}

/// Where the members of the group are, as the node's membership says.
pub(crate) trait Members {
    /// Whether the membership puts `node` at `addr`.
    fn is_at(&self, node: u64, addr: &str) -> bool;

    /// The address the membership gives `node`.
    fn address(&self, node: u64) -> Option<String>;
}

impl<F: Fn(u64) -> Option<String>> Members for F {
    fn is_at(&self, node: u64, addr: &str) -> bool {
        self(node).is_some_and(|at| at == addr)
    }

    fn address(&self, node: u64) -> Option<String> {
        self(node)
    }
}

/// A connection to a leader, and who that is and where.
#[derive(Debug)]
struct Link {
    leader: u64,
    /// The address it was dialed at.
    addr: String,
    mux: Mux,
}

/// A node's way to send writes to the leader: see the [module](self).
#[derive(Debug)]
pub(crate) struct Forwarder {
    net: Arc<Net>,
    current: ArcSwapOption<Link>,
    /// One dial at a time: the writes that come meanwhile wait for it.
    dialing: tokio::sync::Mutex<()>,
    /// The leader that could not be dialed, the address that was tried, and
    /// until when not to try it again.
    down: Mutex<Option<(u64, String, Instant)>>,
}

impl Forwarder {
    pub(crate) fn new(net: Arc<Net>) -> Self {
        Self {
            net,
            current: ArcSwapOption::empty(),
            dialing: tokio::sync::Mutex::new(()),
            down: Mutex::new(None),
        }
    }

    /// Let go of the connection when `leader`, which the node now takes to
    /// lead, is not the one it goes to, or the membership puts that node
    /// somewhere else than where the connection goes: what waits on it ends at
    /// once instead of when its silence is noticed.
    pub(crate) fn follow(&self, leader: Option<u64>, members: &impl Members) {
        let Some(link) = self.current.load_full() else {
            return;
        };
        let why = if Some(link.leader) != leader {
            "the leader changed"
        } else if !members.is_at(link.leader, &link.addr) {
            "the leader's address changed"
        } else {
            return;
        };
        // Not a link that has been made since: it is the one that was seen.
        self.current
            .compare_and_swap(&Some(link.clone()), None::<Arc<Link>>);
        link.mux.state.fail(why);
    }

    /// The connection to `leader`, dialed at the address `members` gives if
    /// none is held that goes there.
    async fn link(&self, leader: u64, members: &impl Members) -> Result<Arc<Link>, String> {
        let held = |this: &Self| {
            this.current.load_full().filter(|link| {
                link.leader == leader && !link.mux.broken() && members.is_at(leader, &link.addr)
            })
        };
        if let Some(link) = held(self) {
            return Ok(link);
        }
        if let Some((down, addr, until)) =
            &*self.down.lock().unwrap_or_else(PoisonError::into_inner)
            && *down == leader
            && Instant::now() < *until
            && members.is_at(leader, addr)
        {
            return Err(format!("node {leader} could not be reached a moment ago"));
        }
        let _dialing = self.dialing.lock().await;
        if let Some(link) = held(self) {
            return Ok(link);
        }
        let addr = members
            .address(leader)
            .ok_or_else(|| format!("node {leader} is not a member"))?;
        match Mux::connect(&self.net, &addr).await {
            Ok(mux) => {
                let link = Arc::new(Link { leader, addr, mux });
                self.current.store(Some(link.clone()));
                Ok(link)
            }
            Err(e) => {
                *self.down.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some((leader, addr.clone(), Instant::now() + DOWN));
                Err(format!("node {leader} at {addr}: {e}"))
            }
        }
    }

    /// Send the batch whose body is `batch` to `leader` and answer what it
    /// answers.
    pub(crate) async fn forward(
        &self,
        leader: u64,
        members: &impl Members,
        batch: &Bytes,
    ) -> Answer {
        let stats = &self.net.stats;
        stats.forwards_sent.fetch_add(1, Relaxed);
        let started = Instant::now();
        let unreachable = |why: String| {
            stats.forward_failures.fetch_add(1, Relaxed);
            Err(Refusal::Unreachable(why))
        };
        let link = match self.link(leader, members).await {
            Ok(link) => link,
            Err(why) => return unreachable(why),
        };
        let delivered = link.mux.call(batch, self.net.options.timeout).await;
        stats.forward.observe(started.elapsed());
        match delivered {
            // The leader's own node is stopping, not this one.
            Ok(Err(Refusal::Stopped(why))) => {
                stats.forward_failures.fetch_add(1, Relaxed);
                Err(Refusal::Unreachable(format!(
                    "the leader is stopping: {why}"
                )))
            }
            Ok(answer) => answer,
            Err(why) => {
                // Not this connection again.
                self.current
                    .compare_and_swap(&Some(link), None::<Arc<Link>>);
                unreachable(why)
            }
        }
    }
}

/// Take a forwarded write on the leader: decode it, write it, and make the
/// frame that answers it. `Err` only for a frame that is not one, which ends
/// the connection.
pub(super) async fn serve(shared: &Shared, body: Bytes) -> io::Result<Out> {
    let (id, batch) = wire::decode_forward(body)?;
    shared.net.stats.forwards_received.fetch_add(1, Relaxed);
    let answer = match Batch::parse(batch, shared.max_rows) {
        // A leader without room takes nothing more; a node that does not lead
        // says so, whatever its room.
        Ok(batch) => {
            let refusal = if shared.raft.is_leader() {
                shared.room.refusal()
            } else {
                None
            };
            match refusal {
                Some(why) => Err(Refusal::NoRoom(why)),
                None => append(&shared.raft, &batch).await,
            }
        }
        Err(e) => Err(Refusal::Invalid {
            too_large: e.is_too_large(),
            message: e.to_string(),
        }),
    };
    if answer.is_err() {
        shared.net.stats.forwards_refused.fetch_add(1, Relaxed);
    }
    Ok(wire::encode_forward_reply(id, &answer))
}
