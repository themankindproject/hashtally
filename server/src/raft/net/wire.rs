//! The peer protocol's bytes: frames, and the messages that are not JSON.
//!
//! A connection carries **frames** in both directions, each
//!
//! ```text
//! kind u8 | reserved u8 (0) | reserved u16 (0) | length u32 | body
//! ```
//!
//! little-endian, the length being the body's. A frame over [`MAX_FRAME`] is a
//! protocol error, so that a corrupt length cannot have a node allocate what
//! it does not have. A request has the [`kind`] of what it asks; the answer to
//! it has the same kind with the high bit set ([`kind::REPLY`]), or is an
//! [`kind::ERROR`] with a text for a body, after which the connection is
//! closed.
//!
//! Everything that is rare (votes, a leadership transfer, the metadata of a
//! snapshot) is JSON of the types openraft derives serde for. What is sent all
//! the time is binary:
//!
//! ```text
//! vote        term u64 | node u64 | committed u8
//! log id      present u8 | term u64 | node u64 | index u64        (the last three only when present)
//! append      vote | prev log id | leader commit | entries u32 | entry...
//! entry       index u64 | term u64 | node u64 | kind u8 | length u32 | payload
//! append ok   0 | log id                                          (acknowledged up to it, or nothing)
//! conflict    1 | log id | hint u8 | ids u32 | log id...          (the request's prev log id; the hint's ids)
//! higher vote 2 | vote
//! hello       protocol u16 | node u64 | role u8                    (frozen: see `PROTOCOL`)
//! forward     id u64 | batch                                      (the body of `POST /v1/refs:batch`)
//! forwarded   id u64 | 0 | count u32 | (status u8 | lsn u64)...   (every operation's answer)
//!             id u64 | 1 or 2 | known u8 | node u64               (not the leader; the entry was dropped)
//!             id u64 | 3 or 4 | text                              (stopped; failed)
//!             id u64 | 5 | too large u8 | text                    (the leader refuses the batch)
//! ```
//!
//! A finalize entry (kind 5, release 2) is an entry whose payload is the release
//! finalized at, a `u16`.
//!
//! An entry's `kind` and payload are those of its log record (see the
//! [module](crate::raft) documentation), so a leader sends the bytes it reads
//! from its log, and a follower hands them to its log as they arrived: a
//! payload on the way in is a slice of the buffer its frame was read into,
//! shared and not copied, and on the way out it is written from the buffer the
//! log read it into, past the TLS layer's own copy and no other.

use std::io::{self, IoSlice};

use bytes::{Bytes, BytesMut};
use openraft::entry::RaftEntry;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::{AppendEntriesRequest, AppendError, AppendResult, ConflictHint};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::raft::{
    Answer, Applied, BLANK, Done, Entry, FINALIZE, LogId, MEMBERSHIP, Operation, Refusal,
    TypeConfig, Vote, finalize_level, is_operation_tag,
};

/// The version of this protocol, which is the release's number (see
/// [`crate::release`]): a release that changes what a peer sends or reads
/// is one higher. A node refuses a peer whose version is more than one away from
/// its own, and, once its group is finalized, one below the group's level: the
/// upgrade rules of the specification.
///
/// Release 2 added the finalize entry to the append frame (below). It is sent
/// only after the group is finalized, when no node of release 1 is a member, so
/// no release 1 node is ever sent what it cannot read. What the release before
/// sends, this one reads (reply kind 6 of a forwarded write, the disk's refusal,
/// is release 1's: no build that lacked it ever ran outside a test). A new
/// frame or reply kind, from here on, is a new release and is sent only to a peer
/// that said it is that release.
pub(crate) const PROTOCOL: u16 = crate::release::RELEASE;

/// The largest frame, header excluded: 64 MiB. The most a request carries is
/// a log read of a megabyte or so, or one entry of 8 MB.
pub(crate) const MAX_FRAME: usize = 64 << 20;

/// Bytes of a frame's header.
pub(crate) const HEADER: usize = 8;

/// The kinds of frame.
pub(crate) mod kind {
    /// Both ways, once, first on a connection: the version of the protocol,
    /// who the node is and what the connection is for.
    pub(crate) const HELLO: u8 = 1;
    /// openraft's append entries (also its heartbeat): a request each, answered
    /// in order.
    pub(crate) const APPEND: u8 = 2;
    pub(crate) const VOTE: u8 = 3;
    pub(crate) const PRE_VOTE: u8 = 4;
    pub(crate) const TRANSFER_LEADER: u8 = 5;
    /// What a checkpoint is, and what the sender holds of it.
    pub(crate) const SNAPSHOT_OFFER: u8 = 6;
    /// A piece of a file of the checkpoint.
    pub(crate) const SNAPSHOT_DATA: u8 = 7;
    /// Every file is sent: verify, and install.
    pub(crate) const SNAPSHOT_COMMIT: u8 = 8;
    /// A write a follower sends the leader, to be answered with the leader's
    /// answer to it.
    pub(crate) const FORWARD: u8 = 9;
    /// Set on the kind of the answer to a request.
    pub(crate) const REPLY: u8 = 0x80;
    /// A request that cannot be answered, with the reason as text. The
    /// connection is closed after it.
    pub(crate) const ERROR: u8 = 0xFF;
}

/// What a connection is for, which the hello says, so that the other end can
/// count and log it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// Replication of the log, and votes.
    Replication = 1,
    /// Heartbeats.
    Heartbeat = 2,
    /// A checkpoint.
    Snapshot = 3,
    /// Writes a follower forwards to the leader, many at a time, each
    /// answered by its id.
    Forward = 4,
}

impl Role {
    pub(crate) fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Replication),
            2 => Some(Self::Heartbeat),
            3 => Some(Self::Snapshot),
            4 => Some(Self::Forward),
            _ => None,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Replication => "replication",
            Self::Heartbeat => "heartbeat",
            Self::Snapshot => "snapshot",
            Self::Forward => "forward",
        }
    }
}

/// A frame read: its kind and its body, which is its own buffer.
#[derive(Debug)]
pub(crate) struct Frame {
    pub(crate) kind: u8,
    pub(crate) body: Bytes,
}

/// A frame to write: the bytes of its body, with shared buffers set in at
/// offsets, so that an entry's payload is written from the buffer it was read
/// into and never copied into the frame.
#[derive(Debug, Default)]
pub(crate) struct Out {
    kind: u8,
    /// The header, then the body's own bytes.
    head: Vec<u8>,
    /// The shared buffers and the offset into `head` each goes at.
    parts: Vec<(usize, Bytes)>,
}

/// Payloads of at most this many bytes are copied into the frame's own buffer:
/// an io slice of its own costs more than the bytes.
const SHARE_FROM: usize = 1024;

impl Out {
    /// A frame of `kind` whose body is built by the `put_` methods;
    /// `capacity` is what the body is expected to need.
    pub(crate) fn new(kind: u8, capacity: usize) -> Self {
        let mut head = Vec::with_capacity(HEADER + capacity);
        head.extend_from_slice(&[0; HEADER]);
        Self {
            kind,
            head,
            parts: Vec::new(),
        }
    }

    /// A frame of `kind` with exactly the bytes `body`.
    pub(crate) fn with_body(kind: u8, body: &[u8]) -> Self {
        let mut out = Self::new(kind, body.len());
        out.head.extend_from_slice(body);
        out
    }

    /// A frame of `kind` whose body is `value` as JSON.
    pub(crate) fn json<T: serde::Serialize>(kind: u8, value: &T) -> io::Result<Self> {
        let mut out = Self::new(kind, 128);
        serde_json::to_writer(&mut out.head, value).map_err(invalid)?;
        Ok(out)
    }

    /// An error frame.
    pub(crate) fn error(message: &str) -> Self {
        Self::with_body(kind::ERROR, message.as_bytes())
    }

    pub(crate) fn put_u8(&mut self, value: u8) {
        self.head.push(value);
    }

    pub(crate) fn put_u32(&mut self, value: u32) {
        self.head.extend_from_slice(&value.to_le_bytes());
    }

    pub(crate) fn put_u64(&mut self, value: u64) {
        self.head.extend_from_slice(&value.to_le_bytes());
    }

    pub(crate) fn put_slice(&mut self, bytes: &[u8]) {
        self.head.extend_from_slice(bytes);
    }

    /// Set `bytes` in at this point of the body: shared, not copied (a small
    /// one is copied, which is cheaper).
    pub(crate) fn put_shared(&mut self, bytes: &Bytes) {
        if bytes.len() <= SHARE_FROM {
            self.head.extend_from_slice(bytes);
        } else {
            self.parts.push((self.head.len(), bytes.clone()));
        }
    }

    /// The length of the body so far.
    pub(crate) fn body_len(&self) -> usize {
        self.head.len() - HEADER + self.parts.iter().map(|(_, b)| b.len()).sum::<usize>()
    }

    /// Everything the frame writes: header and body.
    pub(crate) fn len(&self) -> usize {
        HEADER + self.body_len()
    }

    /// The kind.
    pub(crate) fn kind(&self) -> u8 {
        self.kind
    }

    /// Write the frame as one vectored write, header included. A TLS stream may
    /// still hold the end of it: flush once no other frame follows, or have
    /// [`write_queue`] do both.
    pub(crate) async fn write<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> io::Result<()> {
        let len = self.body_len();
        if len > MAX_FRAME {
            return Err(invalid(format!("a frame of {len} bytes is over the limit")));
        }
        self.head[0] = self.kind;
        self.head[4..HEADER].copy_from_slice(&(len as u32).to_le_bytes());
        let mut slices = Vec::with_capacity(2 * self.parts.len() + 1);
        let mut at = 0;
        for (offset, part) in &self.parts {
            slices.push(IoSlice::new(&self.head[at..*offset]));
            slices.push(IoSlice::new(part));
            at = *offset;
        }
        slices.push(IoSlice::new(&self.head[at..]));
        write_all_vectored(writer, &mut slices).await
    }
}

/// Write the frames of `queue`, in order, until it ends or an error frame has
/// gone out.
///
/// A TLS stream whose connection is full keeps what it was given and says it is
/// written; the next write sends it. So the stream is flushed whenever no frame
/// waits: the end of one that nothing follows, as the last of a checkpoint,
/// would stay there otherwise, and both ends would wait for each other.
pub(crate) async fn write_queue<W: AsyncWrite + Unpin>(
    writer: &mut W,
    queue: &mut mpsc::Receiver<Out>,
) -> io::Result<()> {
    while let Some(mut frame) = queue.recv().await {
        loop {
            frame.write(writer).await?;
            if frame.kind() == kind::ERROR {
                return writer.flush().await;
            }
            match queue.try_recv() {
                Ok(next) => frame = next,
                Err(_) => break,
            }
        }
        writer.flush().await?;
    }
    Ok(())
}

async fn write_all_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut bufs: &mut [IoSlice<'_>],
) -> io::Result<()> {
    IoSlice::advance_slices(&mut bufs, 0);
    while !bufs.is_empty() {
        let n = writer.write_vectored(bufs).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut bufs, n);
    }
    Ok(())
}

/// Read the next frame; `None` when the other end closed the connection
/// between two frames.
pub(crate) async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Option<Frame>> {
    let mut header = [0u8; HEADER];
    let mut filled = 0;
    while filled < HEADER {
        let n = reader.read(&mut header[filled..]).await?;
        if n == 0 {
            return if filled == 0 {
                Ok(None)
            } else {
                Err(io::ErrorKind::UnexpectedEof.into())
            };
        }
        filled += n;
    }
    if header[1] != 0 || header[2..4] != [0, 0] {
        return Err(invalid("a frame header with reserved bytes set"));
    }
    let len = u32::from_le_bytes(header[4..].try_into().expect("4 bytes")) as usize;
    if len > MAX_FRAME {
        return Err(invalid(format!("a frame of {len} bytes is over the limit")));
    }
    // One allocation, the size the frame says: the entries of a request are
    // slices of it.
    let mut body = BytesMut::with_capacity(len);
    while body.len() < len {
        if reader.read_buf(&mut body).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(Some(Frame {
        kind: header[0],
        body: body.freeze(),
    }))
}

pub(crate) fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

/// A reader of a frame's body: every method fails with `InvalidData` when the
/// body is shorter than it says.
#[derive(Debug)]
pub(crate) struct Reader {
    body: Bytes,
    at: usize,
}

impl Reader {
    pub(crate) fn new(body: Bytes) -> Self {
        Self { body, at: 0 }
    }

    fn take(&mut self, n: usize) -> io::Result<&[u8]> {
        let end = self.at.checked_add(n).filter(|&end| end <= self.body.len());
        let end = end.ok_or_else(|| invalid("a message is shorter than it says"))?;
        let bytes = &self.body[self.at..end];
        self.at = end;
        Ok(bytes)
    }

    pub(crate) fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().expect("2 bytes"),
        ))
    }

    pub(crate) fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("4 bytes"),
        ))
    }

    pub(crate) fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }

    /// The next `n` bytes, shared.
    pub(crate) fn bytes(&mut self, n: usize) -> io::Result<Bytes> {
        let start = self.at;
        self.take(n)?;
        Ok(self.body.slice(start..self.at))
    }

    /// The next `n` bytes, borrowed.
    pub(crate) fn slice(&mut self, n: usize) -> io::Result<&[u8]> {
        self.take(n)
    }

    /// What has not been read.
    pub(crate) fn rest(&self) -> &[u8] {
        &self.body[self.at..]
    }

    /// An error unless the whole body was read.
    pub(crate) fn finish(&self) -> io::Result<()> {
        if self.at == self.body.len() {
            Ok(())
        } else {
            Err(invalid("a message is longer than it says"))
        }
    }
}

fn put_vote(out: &mut Out, vote: &Vote) {
    out.put_u64(vote.leader_id.term);
    out.put_u64(vote.leader_id.node_id);
    out.put_u8(u8::from(vote.committed));
}

fn get_vote(reader: &mut Reader) -> io::Result<Vote> {
    let (term, node_id) = (reader.u64()?, reader.u64()?);
    let committed = match reader.u8()? {
        0 => false,
        1 => true,
        other => return Err(invalid(format!("a vote with flag {other}"))),
    };
    Ok(Vote {
        leader_id: LeaderId { term, node_id },
        committed,
    })
}

fn put_log_id(out: &mut Out, id: Option<&LogId>) {
    match id {
        None => out.put_u8(0),
        Some(id) => {
            out.put_u8(1);
            out.put_u64(id.leader_id.term);
            out.put_u64(id.leader_id.node_id);
            out.put_u64(id.index);
        }
    }
}

fn get_log_id(reader: &mut Reader) -> io::Result<Option<LogId>> {
    match reader.u8()? {
        0 => Ok(None),
        1 => {
            let (term, node_id, index) = (reader.u64()?, reader.u64()?, reader.u64()?);
            Ok(Some(LogId::new(LeaderId { term, node_id }, index)))
        }
        other => Err(invalid(format!("a log id with flag {other}"))),
    }
}

/// An append request as a frame.
pub(crate) fn encode_append(request: &AppendEntriesRequest<TypeConfig>) -> io::Result<Out> {
    let mut out = Out::new(kind::APPEND, 96 + 40 * request.entries.len());
    put_vote(&mut out, &request.vote);
    put_log_id(&mut out, request.prev_log_id.as_ref());
    put_log_id(&mut out, request.leader_commit.as_ref());
    out.put_u32(u32::try_from(request.entries.len()).map_err(invalid)?);
    for entry in &request.entries {
        out.put_u64(entry.log_id.index);
        out.put_u64(entry.log_id.leader_id.term);
        out.put_u64(entry.log_id.leader_id.node_id);
        match &entry.payload {
            EntryPayload::Blank => {
                out.put_u8(BLANK);
                out.put_u32(0);
            }
            EntryPayload::Normal(operation) => {
                out.put_u8(operation.tag());
                out.put_u32(u32::try_from(operation.payload().len()).map_err(invalid)?);
                out.put_shared(operation.shared_payload());
            }
            EntryPayload::Membership(membership) => {
                let json = serde_json::to_vec(membership).map_err(invalid)?;
                out.put_u8(MEMBERSHIP);
                out.put_u32(u32::try_from(json.len()).map_err(invalid)?);
                out.put_slice(&json);
            }
        }
    }
    Ok(out)
}

/// The smallest entry on the wire: its log id, kind and length.
const ENTRY_HEAD: usize = 29;

/// The request an append frame holds. The payloads of its entries are slices
/// of `body`.
pub(crate) fn decode_append(body: Bytes) -> io::Result<AppendEntriesRequest<TypeConfig>> {
    let mut reader = Reader::new(body);
    let vote = get_vote(&mut reader)?;
    let prev_log_id = get_log_id(&mut reader)?;
    let leader_commit = get_log_id(&mut reader)?;
    let count = reader.u32()? as usize;
    // A count the body cannot hold is refused before anything is reserved
    // for it.
    if count > reader.rest().len() / ENTRY_HEAD {
        return Err(invalid("an append request with more entries than it holds"));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (index, term, node_id) = (reader.u64()?, reader.u64()?, reader.u64()?);
        let tag = reader.u8()?;
        let len = reader.u32()? as usize;
        let payload = reader.bytes(len)?;
        let payload = match tag {
            BLANK if payload.is_empty() => EntryPayload::Blank,
            BLANK => return Err(invalid("a blank entry with a payload")),
            MEMBERSHIP => {
                EntryPayload::Membership(serde_json::from_slice(&payload).map_err(invalid)?)
            }
            FINALIZE => {
                finalize_level(&payload).map_err(invalid)?;
                EntryPayload::Normal(Operation::new(FINALIZE, payload))
            }
            tag if is_operation_tag(tag) => EntryPayload::Normal(Operation::new(tag, payload)),
            tag => return Err(invalid(format!("an entry of kind {tag}"))),
        };
        entries.push(Entry::new(
            LogId::new(LeaderId { term, node_id }, index),
            payload,
        ));
    }
    reader.finish()?;
    Ok(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    })
}

/// The answer to an append request, as a frame.
pub(crate) fn encode_append_result(result: &AppendResult<TypeConfig>) -> Out {
    let mut out = Out::new(kind::APPEND | kind::REPLY, 64);
    match result {
        Ok(matching) => {
            out.put_u8(0);
            put_log_id(&mut out, matching.as_ref());
        }
        Err(AppendError::Conflict { log_id, hint }) => {
            out.put_u8(1);
            put_log_id(&mut out, Some(log_id));
            match hint {
                None => out.put_u8(0),
                Some(hint) => {
                    out.put_u8(1);
                    out.put_u32(hint.log_ids.len() as u32);
                    for id in &hint.log_ids {
                        put_log_id(&mut out, Some(id));
                    }
                }
            }
        }
        Err(AppendError::HigherVote(vote)) => {
            out.put_u8(2);
            put_vote(&mut out, vote);
        }
    }
    out
}

/// The answer an append reply frame holds.
pub(crate) fn decode_append_result(body: Bytes) -> io::Result<AppendResult<TypeConfig>> {
    let mut reader = Reader::new(body);
    let result = match reader.u8()? {
        0 => Ok(get_log_id(&mut reader)?),
        1 => {
            let log_id =
                get_log_id(&mut reader)?.ok_or_else(|| invalid("a conflict with no log id"))?;
            let hint = match reader.u8()? {
                0 => None,
                1 => {
                    let count = reader.u32()? as usize;
                    if count > reader.rest().len() / 25 {
                        return Err(invalid("a hint with more log ids than it holds"));
                    }
                    let mut ids = Vec::with_capacity(count);
                    for _ in 0..count {
                        ids.push(
                            get_log_id(&mut reader)?
                                .ok_or_else(|| invalid("a hint with an empty log id"))?,
                        );
                    }
                    Some(ConflictHint::new(ids))
                }
                other => return Err(invalid(format!("a hint with flag {other}"))),
            };
            Err(AppendError::Conflict { log_id, hint })
        }
        2 => Err(AppendError::HigherVote(get_vote(&mut reader)?)),
        other => return Err(invalid(format!("an append answer of kind {other}"))),
    };
    reader.finish()?;
    Ok(result)
}

/// The hello: the protocol version, the node and what the connection is for.
///
/// The hello is the first frame both ways on a connection, before either end
/// knows the other's release, so its layout is the same in every release: a
/// longer one would be refused by the release before.
pub(crate) fn encode_hello(node: u64, role: Role) -> Out {
    hello(kind::HELLO, PROTOCOL, node, role)
}

/// The hello of a node that says it is of release `protocol`.
pub(crate) fn encode_hello_as(protocol: u16, node: u64, role: Role) -> Out {
    hello(kind::HELLO, protocol, node, role)
}

/// The answer to a hello: the same, from the other end, which says it is of
/// release `protocol`.
pub(crate) fn encode_hello_reply_as(protocol: u16, node: u64, role: Role) -> Out {
    hello(kind::HELLO | kind::REPLY, protocol, node, role)
}

fn hello(kind: u8, protocol: u16, node: u64, role: Role) -> Out {
    let mut out = Out::new(kind, 11);
    out.put_slice(&protocol.to_le_bytes());
    out.put_u64(node);
    out.put_u8(role as u8);
    out
}

/// What a hello says: version, node and role.
pub(crate) fn decode_hello(body: Bytes) -> io::Result<(u16, u64, Role)> {
    let mut reader = Reader::new(body);
    let protocol = reader.u16()?;
    let node = reader.u64()?;
    let role =
        Role::from_byte(reader.u8()?).ok_or_else(|| invalid("a hello with an unknown role"))?;
    reader.finish()?;
    Ok((protocol, node, role))
}

/// A write a follower forwards, as a frame: its id, which the answer carries
/// back, and the batch's body, set in shared and not copied.
pub(crate) fn encode_forward(id: u64, batch: &Bytes) -> Out {
    let mut out = Out::new(kind::FORWARD, 8);
    out.put_u64(id);
    out.put_shared(batch);
    out
}

/// The id and the batch body of a forward frame; the body is a slice of the
/// frame's buffer.
pub(crate) fn decode_forward(body: Bytes) -> io::Result<(u64, Bytes)> {
    let mut reader = Reader::new(body);
    let id = reader.u64()?;
    let rest = reader.rest().len();
    Ok((id, reader.bytes(rest)?))
}

fn status_byte(applied: Applied) -> u8 {
    match applied {
        Applied::NoOperation => 0,
        Applied::Added => 1,
        Applied::Replaced => 2,
        Applied::Removed => 3,
        Applied::Ignored => 4,
    }
}

fn status_of(byte: u8) -> io::Result<Applied> {
    match byte {
        1 => Ok(Applied::Added),
        2 => Ok(Applied::Replaced),
        3 => Ok(Applied::Removed),
        4 => Ok(Applied::Ignored),
        other => Err(invalid(format!("an answer with status {other}"))),
    }
}

/// The leader's answer to forward `id`, as a frame. A refusal only the
/// forwarding node can make (no leader known, a connection that broke) is not
/// the leader's to send: it is a failure if it is ever sent.
pub(crate) fn encode_forward_reply(id: u64, answer: &Answer) -> Out {
    let mut out = Out::new(kind::FORWARD | kind::REPLY, 16);
    out.put_u64(id);
    let known = |out: &mut Out, leader: Option<u64>| {
        out.put_u8(u8::from(leader.is_some()));
        out.put_u64(leader.unwrap_or(0));
    };
    match answer {
        Ok(done) => {
            out.put_u8(0);
            out.put_u32(done.len() as u32);
            for d in done {
                out.put_u8(status_byte(d.applied));
                out.put_u64(d.lsn);
            }
        }
        Err(Refusal::NotLeader(leader)) => {
            out.put_u8(1);
            known(&mut out, *leader);
        }
        Err(Refusal::Discarded(leader)) => {
            out.put_u8(2);
            known(&mut out, *leader);
        }
        Err(Refusal::Stopped(text)) => {
            out.put_u8(3);
            out.put_slice(text.as_bytes());
        }
        Err(Refusal::Failed(text) | Refusal::Unreachable(text)) => {
            out.put_u8(4);
            out.put_slice(text.as_bytes());
        }
        Err(Refusal::NoLeader) => {
            out.put_u8(4);
            out.put_slice(b"the leader knows no leader");
        }
        Err(Refusal::Invalid { too_large, message }) => {
            out.put_u8(5);
            out.put_u8(u8::from(*too_large));
            out.put_slice(message.as_bytes());
        }
        Err(Refusal::NoRoom(text)) => {
            out.put_u8(6);
            out.put_slice(text.as_bytes());
        }
    }
    out
}

/// The id and the answer a forward reply frame holds.
pub(crate) fn decode_forward_reply(body: Bytes) -> io::Result<(u64, Answer)> {
    let mut reader = Reader::new(body);
    let id = reader.u64()?;
    let known = |reader: &mut Reader| -> io::Result<Option<u64>> {
        let present = reader.u8()?;
        let node = reader.u64()?;
        match present {
            0 => Ok(None),
            1 => Ok(Some(node)),
            other => Err(invalid(format!("a leader flag of {other}"))),
        }
    };
    let text = |reader: &Reader| String::from_utf8_lossy(reader.rest()).into_owned();
    let answer = match reader.u8()? {
        0 => {
            let count = reader.u32()? as usize;
            if count > reader.rest().len() / 9 {
                return Err(invalid("an answer with more operations than it holds"));
            }
            let mut done = Vec::with_capacity(count);
            for _ in 0..count {
                let applied = status_of(reader.u8()?)?;
                done.push(Done {
                    applied,
                    lsn: reader.u64()?,
                });
            }
            reader.finish()?;
            Ok(done)
        }
        1 => {
            let leader = known(&mut reader)?;
            reader.finish()?;
            Err(Refusal::NotLeader(leader))
        }
        2 => {
            let leader = known(&mut reader)?;
            reader.finish()?;
            Err(Refusal::Discarded(leader))
        }
        3 => Err(Refusal::Stopped(text(&reader))),
        4 => Err(Refusal::Failed(text(&reader))),
        5 => {
            let too_large = reader.u8()? != 0;
            Err(Refusal::Invalid {
                too_large,
                message: text(&reader),
            })
        }
        6 => Err(Refusal::NoRoom(text(&reader))),
        other => return Err(invalid(format!("a forward answer of kind {other}"))),
    };
    Ok((id, answer))
}
