//! The log's records: what a caller hands in, what a read hands out, and the
//! bytes a record is stored as.

use bytes::Bytes;

/// The longest payload one record holds, 256 MiB.
///
/// Far above the service's own limit (16 MiB a request). It exists so that a
/// damaged length field never looks plausible, and so that every offset in a
/// segment fits in 32 bits: a segment is closed once it passes its size, so
/// it is never longer than that size plus one batch, and a batch is one
/// record at most this long.
pub const MAX_PAYLOAD: usize = 1 << 28;

/// Bytes before a record's payload.
pub(crate) const HEAD_LEN: usize = 33;

/// The first bytes of a record, as stored.
pub(crate) type Head = [u8; HEAD_LEN];

/// The place of a record in the log and the node that led when it was
/// written: openraft's log id, with the leader's node id beside its term.
///
/// The `index` is the record's log position, what the service answers as
/// `lsn`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LogId {
    /// The leader's term.
    pub term: u64,
    /// The leader's node id.
    pub node: u64,
    /// Where the record sits in the log.
    pub index: u64,
}

/// A record to append: its term and leader, a tag of the caller's, and an
/// opaque payload. The index is the log's to give (see `Wal::append`).
///
/// The log never looks inside `payload` or interprets `kind`; the byte is
/// there so that the layer above can tell its record types apart (openraft's
/// blank, normal and membership entries, say) without parsing the payload.
#[derive(Clone, Copy, Debug)]
pub struct Record<'a> {
    /// The leader's term.
    pub term: u64,
    /// The leader's node id.
    pub node: u64,
    /// The caller's own tag.
    pub kind: u8,
    /// What the record carries.
    pub payload: &'a [u8],
}

/// A record read back.
///
/// The payload is a slice of the buffer its whole read filled: cloning it
/// copies nothing, and the buffer is freed with the last entry that points
/// into it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Where the record sat, and who wrote it.
    pub id: LogId,
    /// The caller's tag.
    pub kind: u8,
    /// What the record carried.
    pub payload: Bytes,
}

/// A parsed record head. Nothing in it is trusted until the checksum has
/// covered the payload.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ParsedHead {
    pub(crate) crc: u32,
    pub(crate) len: usize,
    pub(crate) id: LogId,
    pub(crate) kind: u8,
}

/// The head of `record` at `index`: payload length, log id and kind, behind
/// the CRC-32C of those fields and the payload.
pub(crate) fn encode_head(index: u64, record: &Record<'_>) -> Head {
    let mut head = [0u8; HEAD_LEN];
    head[4..8].copy_from_slice(&(record.payload.len() as u32).to_le_bytes());
    head[8..16].copy_from_slice(&record.term.to_le_bytes());
    head[16..24].copy_from_slice(&record.node.to_le_bytes());
    head[24..32].copy_from_slice(&index.to_le_bytes());
    head[32] = record.kind;
    let crc = crc32c::crc32c_append(crc32c::crc32c(&head[4..]), record.payload);
    head[0..4].copy_from_slice(&crc.to_le_bytes());
    head
}

pub(crate) fn parse_head(head: &Head) -> ParsedHead {
    let u32_at = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().expect("4 bytes"));
    let u64_at = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().expect("8 bytes"));
    ParsedHead {
        crc: u32_at(0),
        len: u32_at(4) as usize,
        id: LogId {
            term: u64_at(8),
            node: u64_at(16),
            index: u64_at(24),
        },
        kind: head[32],
    }
}

/// The checksum a record with this head and payload must carry.
pub(crate) fn checksum(head: &Head, payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&head[4..]), payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_head_parses_to_what_was_encoded() {
        let record = Record {
            term: 7,
            node: 3,
            kind: 9,
            payload: b"hello",
        };
        let head = encode_head(42, &record);
        let parsed = parse_head(&head);
        assert_eq!(parsed.len, 5);
        assert_eq!(
            parsed.id,
            LogId {
                term: 7,
                node: 3,
                index: 42
            }
        );
        assert_eq!(parsed.kind, 9);
        assert_eq!(parsed.crc, checksum(&head, b"hello"));
        assert_ne!(parsed.crc, checksum(&head, b"hellp"));
    }

    #[test]
    fn every_field_of_the_head_is_under_the_checksum() {
        let record = Record {
            term: 7,
            node: 3,
            kind: 9,
            payload: b"hello",
        };
        let head = encode_head(42, &record);
        let crc = parse_head(&head).crc;
        for byte in 4..HEAD_LEN {
            let mut damaged = head;
            damaged[byte] ^= 1;
            assert_ne!(checksum(&damaged, b"hello"), crc, "byte {byte}");
        }
    }

    #[test]
    fn a_head_of_zeros_never_checks() {
        // A file extended by a crash but never written reads as zeros; the
        // zero record must not pass for an empty one.
        let head = [0u8; HEAD_LEN];
        assert_ne!(checksum(&head, b""), parse_head(&head).crc);
    }
}
