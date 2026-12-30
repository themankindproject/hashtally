//! The operations a write is made of, and the bytes they travel as.
//!
//! One encoding serves the write-ahead log, the body of
//! `POST /v1/refs:batch` and openraft's log (an entry of it is one operation):
//! an operation is a **tag** and a **payload**. In the log the tag is the
//! record's `kind` byte and the payload is the record's payload; in a batch
//! body each operation is its tag byte followed by its payload, back to back.
//! Integers are little-endian.
//!
//! ```text
//! operation   tag u8 | payload
//! payload     key 16 | version u64 | row count u32 | rows           28 bytes + 8 a row
//! row         hash u32 | time u32                                    8 bytes
//! ```
//!
//! | Tag | | Rows |
//! |---|---|---|
//! | [`UPSERT`] = 1 | add or replace the reference of the key | the whole reference |
//! | [`REMOVE`] = 2 | remove it, leaving a removal record | none: the count is 0 |
//!
//! Tag 0 is never an operation, so a record of zeros is not one; the tags
//! from 3 to 15 are left for the entries of the replication layer that are
//! not operations: `raft::BLANK` = 3, `raft::MEMBERSHIP` = 4 and `raft::FINALIZE` = 5
//! are in use.
//! The count of a payload says how long it is, so a payload that is shorter
//! or longer than its count is refused, in a batch and when a record of the
//! log is applied.
//!
//! A reference of more than [`MAX_ROWS`] rows, and a request of more than
//! [`MAX_BODY`] bytes, are refused when a request is read, not here: a log
//! that took an operation is applied whatever limit the node is configured
//! with now.

use std::fmt;

use bytes::Bytes;
use hashtally::Key;

/// The tag of an upsert: the whole reference of the key, replacing any
/// older version.
pub const UPSERT: u8 = 1;

/// The tag of a removal. Its row count is 0.
pub const REMOVE: u8 = 2;

/// Bytes of a payload before its rows: the key, the version and the row
/// count.
pub const HEAD_LEN: usize = 28;

/// Bytes of one row.
pub const ROW_LEN: usize = 8;

/// The most rows of one reference a write may carry: 1,000,000, which is
/// 8 MB. The import's limit is the same.
pub const MAX_ROWS: usize = 1_000_000;

/// The largest request body a write is read from: 16 MiB.
pub const MAX_BODY: usize = 16 << 20;

/// What an operation does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Add the reference of the key, or replace the one it has.
    Upsert,
    /// Remove the reference of the key.
    Remove,
}

impl Kind {
    /// The kind a tag stands for, or `None` for a byte that is no operation.
    #[must_use]
    pub fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            UPSERT => Some(Self::Upsert),
            REMOVE => Some(Self::Remove),
            _ => None,
        }
    }

    /// The tag the kind is written with.
    #[must_use]
    pub fn tag(self) -> u8 {
        match self {
            Self::Upsert => UPSERT,
            Self::Remove => REMOVE,
        }
    }
}

/// One operation, read in place from its payload: nothing is copied out of
/// the bytes it is decoded from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Operation<'a> {
    /// What it does.
    pub kind: Kind,
    /// The reference's key.
    pub key: Key,
    /// The version the change is made at.
    pub version: u64,
    /// The rows as they are written, 8 bytes each.
    rows: &'a [u8],
}

impl<'a> Operation<'a> {
    /// Read the operation of a log record's `tag` and `payload`.
    ///
    /// # Errors
    ///
    /// [`DecodeError`] for a tag that is no operation, a payload shorter than
    /// its head or whose length is not the one its row count gives, and a
    /// removal that has rows.
    pub fn decode(tag: u8, payload: &'a [u8]) -> Result<Self, DecodeError> {
        let kind = Kind::from_tag(tag).ok_or(DecodeError::UnknownTag(tag))?;
        let Some((head, rows)) = payload.split_at_checked(HEAD_LEN) else {
            return Err(DecodeError::Short { len: payload.len() });
        };
        let (key, rest) = head.split_at(16);
        let (version, count) = rest.split_at(8);
        let count = u32::from_le_bytes(count.try_into().expect("4 bytes"));
        if rows.len() as u64 != u64::from(count) * ROW_LEN as u64 {
            return Err(DecodeError::Length {
                rows: count,
                len: payload.len(),
            });
        }
        if kind == Kind::Remove && count != 0 {
            return Err(DecodeError::RemovalWithRows(count));
        }
        Ok(Self {
            kind,
            key: key.try_into().expect("16 bytes"),
            version: u64::from_le_bytes(version.try_into().expect("8 bytes")),
            rows,
        })
    }

    /// How many rows it carries, duplicates included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.rows.len() / ROW_LEN
    }

    /// The rows as they are written: `(hash, time)` pairs of little-endian
    /// `u32`s, 8 bytes each.
    #[must_use]
    pub fn rows_bytes(&self) -> &'a [u8] {
        self.rows
    }

    /// The rows as `(hash, time)`, in the order they were sent.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = (u32, u32)> + 'a {
        let (rows, _) = self.rows.as_chunks::<ROW_LEN>();
        rows.iter().map(|&[a, b, c, d, e, f, g, h]| {
            (
                u32::from_le_bytes([a, b, c, d]),
                u32::from_le_bytes([e, f, g, h]),
            )
        })
    }
}

/// Why a record is not an operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The tag is neither [`UPSERT`] nor [`REMOVE`].
    UnknownTag(u8),
    /// The payload is shorter than the [`HEAD_LEN`] bytes of key, version
    /// and row count.
    Short {
        /// The payload's length.
        len: usize,
    },
    /// The payload's length is not [`HEAD_LEN`] plus 8 bytes for each row
    /// its count names.
    Length {
        /// The row count in the payload.
        rows: u32,
        /// The payload's length.
        len: usize,
    },
    /// A removal that carries rows.
    RemovalWithRows(u32),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownTag(tag) => {
                write!(f, "operation tag {tag} is neither an upsert nor a removal")
            }
            Self::Short { len } => write!(
                f,
                "a payload of {len} bytes is shorter than the {HEAD_LEN} of an operation's head"
            ),
            Self::Length { rows, len } => write!(
                f,
                "a payload of {len} bytes does not hold the {rows} rows its count names"
            ),
            Self::RemovalWithRows(rows) => write!(f, "a removal carries no rows, not {rows}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// The body of `POST /v1/refs:batch` checked whole: a run of operations,
/// each its tag byte and its payload, with nothing before, between or after
/// them.
///
/// The body is validated once, when the batch is made, so that walking it
/// again, as the log and the apply path both do, cannot fail and allocates
/// nothing.
#[derive(Clone, Debug)]
pub struct Batch {
    body: Bytes,
    count: usize,
}

impl Batch {
    /// Check `body` as a batch whose references have at most `max_rows` rows.
    ///
    /// # Errors
    ///
    /// [`BatchError`] naming the first operation that is wrong, or for a body
    /// with no operation.
    pub fn parse(body: Bytes, max_rows: usize) -> Result<Self, BatchError> {
        let mut at = 0;
        let mut count = 0;
        while at < body.len() {
            let fail = |kind| BatchError {
                operation: count,
                offset: at,
                kind,
            };
            let tag = body[at];
            let Some(head) = body.get(at + 1..at + 1 + HEAD_LEN) else {
                return Err(fail(BatchErrorKind::Truncated));
            };
            let rows = u32::from_le_bytes(head[24..].try_into().expect("4 bytes"));
            match Kind::from_tag(tag) {
                None => return Err(fail(BatchErrorKind::UnknownTag(tag))),
                Some(Kind::Remove) if rows != 0 => {
                    return Err(fail(BatchErrorKind::RemovalWithRows(rows)));
                }
                Some(Kind::Upsert) if rows == 0 => return Err(fail(BatchErrorKind::NoRows)),
                Some(_) => {}
            }
            if rows as usize > max_rows {
                return Err(fail(BatchErrorKind::TooManyRows {
                    rows,
                    max: max_rows,
                }));
            }
            let end = at + 1 + HEAD_LEN + rows as usize * ROW_LEN;
            if end > body.len() {
                return Err(fail(BatchErrorKind::Truncated));
            }
            at = end;
            count += 1;
        }
        if count == 0 {
            return Err(BatchError {
                operation: 0,
                offset: 0,
                kind: BatchErrorKind::Empty,
            });
        }
        Ok(Self { body, count })
    }

    /// The batch of one upsert of `rows`, which are `(hash, time)` pairs as
    /// they are written: the body of a `PUT`, behind a head.
    ///
    /// Costs one copy of the rows, a pass over 8 bytes a row.
    ///
    /// # Panics
    ///
    /// When `rows` is not whole rows or holds more than `u32::MAX` of them:
    /// the caller has checked it against its limit.
    #[must_use]
    pub fn upsert(key: &Key, version: u64, rows: &[u8]) -> Self {
        assert!(rows.len().is_multiple_of(ROW_LEN), "rows are 8 bytes each");
        let count = u32::try_from(rows.len() / ROW_LEN).expect("a row count that fits in 32 bits");
        let mut body = Vec::with_capacity(1 + HEAD_LEN + rows.len());
        push_head(&mut body, UPSERT, key, version, count);
        body.extend_from_slice(rows);
        Self {
            body: Bytes::from(body),
            count: 1,
        }
    }

    /// The batch of one removal.
    #[must_use]
    pub fn removal(key: &Key, version: u64) -> Self {
        let mut body = Vec::with_capacity(1 + HEAD_LEN);
        push_head(&mut body, REMOVE, key, version, 0);
        Self {
            body: Bytes::from(body),
            count: 1,
        }
    }

    /// How many operations it holds; at least one.
    #[must_use]
    pub fn len(&self) -> usize {
        self.count
    }

    /// Never: a batch holds an operation at least.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        false
    }

    /// The bytes of the body.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.body
    }

    /// The body, shared: a handle on the buffer the operations are slices
    /// of, so that each can be handed on as shared bytes (`Bytes::slice_ref`)
    /// without a copy.
    #[must_use]
    pub fn shared_body(&self) -> Bytes {
        self.body.clone()
    }

    /// The operations in order, each as its tag and its payload.
    #[must_use]
    pub fn iter(&self) -> Operations<'_> {
        Operations { rest: &self.body }
    }
}

impl<'a> IntoIterator for &'a Batch {
    type Item = (u8, &'a [u8]);
    type IntoIter = Operations<'a>;

    fn into_iter(self) -> Operations<'a> {
        self.iter()
    }
}

/// The operations of a [`Batch`], each as its tag and its payload: the
/// `kind` and the payload of its log record.
#[derive(Clone, Debug)]
pub struct Operations<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for Operations<'a> {
    type Item = (u8, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (&tag, rest) = self.rest.split_first()?;
        let count = u32::from_le_bytes(rest[24..HEAD_LEN].try_into().expect("a validated batch"));
        let (payload, rest) = rest.split_at(HEAD_LEN + count as usize * ROW_LEN);
        self.rest = rest;
        Some((tag, payload))
    }
}

/// A batch under construction, for a caller that writes in Rust: the tests,
/// the benchmarks and the programs that load a node.
#[derive(Clone, Debug, Default)]
pub struct BatchBuilder {
    body: Vec<u8>,
}

impl BatchBuilder {
    /// An empty batch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an upsert of `rows`.
    ///
    /// # Panics
    ///
    /// When `rows` holds more than `u32::MAX` rows.
    pub fn upsert(
        &mut self,
        key: &Key,
        version: u64,
        rows: impl IntoIterator<Item = (u32, u32)>,
    ) -> &mut Self {
        let head = self.body.len();
        push_head(&mut self.body, UPSERT, key, version, 0);
        let mut count = 0u32;
        for (hash, time) in rows {
            self.body.extend_from_slice(&hash.to_le_bytes());
            self.body.extend_from_slice(&time.to_le_bytes());
            count = count
                .checked_add(1)
                .expect("a row count that fits in 32 bits");
        }
        let at = head + 1 + HEAD_LEN - 4;
        self.body[at..at + 4].copy_from_slice(&count.to_le_bytes());
        self
    }

    /// Add a removal.
    pub fn remove(&mut self, key: &Key, version: u64) -> &mut Self {
        push_head(&mut self.body, REMOVE, key, version, 0);
        self
    }

    /// The body: what a client sends to `POST /v1/refs:batch`.
    #[must_use]
    pub fn finish(self) -> Vec<u8> {
        self.body
    }
}

/// The payload of an upsert of `rows`, as a log record carries it.
#[must_use]
pub fn upsert_payload(key: &Key, version: u64, rows: &[(u32, u32)]) -> Vec<u8> {
    let mut batch = BatchBuilder::new();
    batch.upsert(key, version, rows.iter().copied());
    batch.finish().split_off(1)
}

/// The payload of a removal, as a log record carries it.
#[must_use]
pub fn removal_payload(key: &Key, version: u64) -> Vec<u8> {
    let mut batch = BatchBuilder::new();
    batch.remove(key, version);
    batch.finish().split_off(1)
}

/// Write an operation's tag and head: what comes before its rows.
fn push_head(out: &mut Vec<u8>, tag: u8, key: &Key, version: u64, rows: u32) {
    out.push(tag);
    out.extend_from_slice(key);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&rows.to_le_bytes());
}

/// What is wrong with a batch body, and where.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchError {
    /// The place of the operation in the batch, counting from 0.
    pub operation: usize,
    /// The byte of the body where the operation starts.
    pub offset: usize,
    /// What is wrong with it.
    pub kind: BatchErrorKind,
}

/// What is wrong with an operation of a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BatchErrorKind {
    /// The body holds no operation.
    Empty,
    /// The body ends before the operation does.
    Truncated,
    /// The tag is neither [`UPSERT`] nor [`REMOVE`].
    UnknownTag(u8),
    /// A removal that carries rows.
    RemovalWithRows(u32),
    /// An upsert without rows: a reference has rows, and a key is emptied
    /// by its removal.
    NoRows,
    /// A reference of more rows than the limit.
    TooManyRows {
        /// The rows the operation says it has.
        rows: u32,
        /// The limit.
        max: usize,
    },
}

impl BatchError {
    /// The fault is a size over a limit, which a request answers with 413
    /// rather than 400.
    #[must_use]
    pub fn is_too_large(&self) -> bool {
        matches!(self.kind, BatchErrorKind::TooManyRows { .. })
    }
}

impl fmt::Display for BatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            operation, offset, ..
        } = self;
        match self.kind {
            BatchErrorKind::Empty => f.write_str("the batch holds no operation"),
            BatchErrorKind::Truncated => write!(
                f,
                "operation {operation} (at byte {offset}) is cut short: an operation is a tag, \
                 a 16-byte key, a u64 version, a u32 row count and that many rows of 8 bytes"
            ),
            BatchErrorKind::UnknownTag(tag) => write!(
                f,
                "operation {operation} (at byte {offset}) has tag {tag}: \
                 {UPSERT} is an upsert and {REMOVE} a removal"
            ),
            BatchErrorKind::RemovalWithRows(rows) => write!(
                f,
                "operation {operation} (at byte {offset}) is a removal with {rows} rows: \
                 a removal has none"
            ),
            BatchErrorKind::NoRows => write!(
                f,
                "operation {operation} (at byte {offset}) is an upsert without rows: \
                 a reference has rows, and a removal empties a key"
            ),
            BatchErrorKind::TooManyRows { rows, max } => write!(
                f,
                "operation {operation} (at byte {offset}) has {rows} rows, over the limit of {max}"
            ),
        }
    }
}

impl std::error::Error for BatchError {}
