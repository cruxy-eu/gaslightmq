//! The header of a record batch of the current format, as a broker reads and stamps it before it appends.

use bytes::{Bytes, BytesMut};
use gaslightmq_kernel::prelude::*;

/// The base offset (8 bytes) and the length of the rest (4 bytes), in front of every batch.
const PREFIX: usize = 12;
/// The whole header of a batch of the current format: 61 bytes, before its first record.
const HEADER: usize = 61;
/// The shortest length that Kafka reads as a batch: that of a record of the oldest format.
const SHORTEST_LENGTH: usize = 14;
/// The magic byte of the current format.
const CURRENT_MAGIC: i8 = 2;

const BASE_OFFSET: std::ops::Range<usize> = 0..8;
const LENGTH: std::ops::Range<usize> = 8..12;
const LEADER_EPOCH: std::ops::Range<usize> = 12..16;
const MAGIC: usize = 16;
const CHECKSUM: std::ops::Range<usize> = 17..21;
const ATTRIBUTES: std::ops::Range<usize> = 21..23;
const LAST_OFFSET_DELTA: std::ops::Range<usize> = 23..27;
const MAX_TIMESTAMP: std::ops::Range<usize> = 35..43;
const PRODUCER_ID: std::ops::Range<usize> = 43..51;
const PRODUCER_EPOCH: std::ops::Range<usize> = 51..53;
const BASE_SEQUENCE: std::ops::Range<usize> = 53..57;
const RECORDS: std::ops::Range<usize> = 57..61;

const COMPRESSION: i16 = 0b111;
const ZSTD: i16 = 4;
const LOG_APPEND_TIME: i16 = 1 << 3;
const TRANSACTIONAL: i16 = 1 << 4;
const CONTROL: i16 = 1 << 5;

/// Why the `records` of a partition in a Produce are no batch that a broker reads, before it looks at its content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoBatch {
    /// No whole batch, more than one, or a batch of an older format: `INVALID_RECORD`.
    NotOneBatch,
    /// A length that no batch has: `CORRUPT_MESSAGE`.
    Corrupt,
}

/// The one batch of a partition in a Produce.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProducedBatch {
    bytes: Bytes,
}

impl ProducedBatch {
    /// The batch in `records`, as Kafka reads the records of a partition in a Produce of version 3 or later:
    /// exactly one whole batch of the current format. Bytes after it that make no whole batch are left out.
    pub(crate) fn read(records: Option<&Bytes>) -> Result<ProducedBatch, NoBatch> {
        let records = records.ok_or(NoBatch::NotOneBatch)?;
        let first = whole_batch(records)?.ok_or(NoBatch::NotOneBatch)?;
        if whole_batch(&records.slice(first..))?.is_some() {
            return Err(NoBatch::NotOneBatch);
        }
        let bytes = records.slice(..first);
        if bytes.len() <= MAGIC || i8::from_be_bytes([bytes[MAGIC]]) != CURRENT_MAGIC {
            return Err(NoBatch::NotOneBatch);
        }
        Ok(ProducedBatch { bytes })
    }

    /// The size of the batch in bytes, as `max.message.bytes` counts it.
    pub(crate) fn size(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the batch has its whole header and the checksum that its content has.
    pub(crate) fn is_intact(&self) -> bool {
        self.bytes.len() >= HEADER && read_u32(&self.bytes, CHECKSUM) == crc32c::crc32c(&self.bytes[ATTRIBUTES.start..])
    }

    /// Whether the batch is compressed with zstd, which a Produce before version 7 cannot carry.
    pub(crate) fn is_zstd(&self) -> bool {
        self.attributes() & COMPRESSION == ZSTD
    }

    /// Whether the batch is at base offset 0, where Kafka has a client write one.
    pub(crate) fn starts_at_zero(&self) -> bool {
        read_i64(&self.bytes, BASE_OFFSET) == 0
    }

    /// Whether a client wrote the records of the batch as Kafka lets a client write them: as many records as its
    /// offsets span, no control records, and a sequence number when it has a producer.
    pub(crate) fn is_valid(&self) -> bool {
        let spans = i64::from(read_i32(&self.bytes, LAST_OFFSET_DELTA)) + 1;
        let records = i64::from(read_i32(&self.bytes, RECORDS));
        records > 0
            && spans == records
            && self.attributes() & CONTROL == 0
            && (self.producer_id().is_none() || self.first_sequence() >= 0)
    }

    /// Whether the batch belongs to a transaction.
    pub(crate) fn is_transactional(&self) -> bool {
        self.attributes() & TRANSACTIONAL != 0
    }

    /// How many offsets the batch spans. A valid batch spans at least one.
    pub(crate) fn offsets(&self) -> u32 {
        u32::try_from(read_i32(&self.bytes, LAST_OFFSET_DELTA)).map_or(0, |delta| delta.saturating_add(1))
    }

    /// The ID of the idempotent producer that wrote the batch, or `None` for a batch without one.
    ///
    /// A batch with a producer ID is the batch of an idempotent producer, whatever its epoch says: Kafka checks the
    /// epoch of such a batch, and does not ask whether it is one.
    pub(crate) fn producer_id(&self) -> Option<ProducerId> {
        ProducerId::from_wire(read_i64(&self.bytes, PRODUCER_ID)).ok()?
    }

    /// The epoch of the producer as the batch writes it, also when it is no epoch that a producer has.
    pub(crate) fn producer_epoch(&self) -> i16 {
        read_i16(&self.bytes, PRODUCER_EPOCH)
    }

    /// The idempotent producer that wrote the batch, with its epoch, or `None` for a batch without one, or with an
    /// epoch that no producer has.
    pub(crate) fn producer(&self) -> Option<(ProducerId, ProducerEpoch)> {
        let epoch = ProducerEpoch::from_wire(self.producer_epoch()).ok()??;
        Some((self.producer_id()?, epoch))
    }

    /// The highest timestamp of the records, as the header of the batch says it, in milliseconds since 1970.
    pub(crate) fn max_timestamp(&self) -> i64 {
        read_i64(&self.bytes, MAX_TIMESTAMP)
    }

    /// The sequence number of the first record.
    pub(crate) fn first_sequence(&self) -> i32 {
        read_i32(&self.bytes, BASE_SEQUENCE)
    }

    /// The sequence number of the last record, which wraps after the highest one to 0, as Kafka counts.
    pub(crate) fn last_sequence(&self) -> i32 {
        let first = self.first_sequence();
        let delta = read_i32(&self.bytes, LAST_OFFSET_DELTA);
        if first > i32::MAX - delta {
            delta - (i32::MAX - first) - 1
        } else {
            first + delta
        }
    }

    /// The batch as the log keeps it: at `base_offset`, written under `leader_epoch`,
    /// and with `log_append_time` as the time of every record when the topic keeps the time of the append.
    ///
    /// The base offset and the leader epoch lie outside the checksum. The time of the append changes the attributes
    /// and the highest timestamp, so the checksum is written again.
    pub(crate) fn stamped(
        &self,
        base_offset: Offset,
        leader_epoch: LeaderEpoch,
        log_append_time: Option<i64>,
    ) -> Bytes {
        let mut bytes = BytesMut::from(&self.bytes[..]);
        bytes[BASE_OFFSET].copy_from_slice(&i64::from(base_offset).to_be_bytes());
        bytes[LEADER_EPOCH].copy_from_slice(&i32::from(leader_epoch).to_be_bytes());
        if let Some(time) = log_append_time {
            let attributes = self.attributes() | LOG_APPEND_TIME;
            bytes[ATTRIBUTES].copy_from_slice(&attributes.to_be_bytes());
            bytes[MAX_TIMESTAMP].copy_from_slice(&time.to_be_bytes());
            let checksum = crc32c::crc32c(&bytes[ATTRIBUTES.start..]);
            bytes[CHECKSUM].copy_from_slice(&checksum.to_be_bytes());
        }
        bytes.freeze()
    }

    fn attributes(&self) -> i16 {
        read_i16(&self.bytes, ATTRIBUTES)
    }
}

/// The header of a batch that the log stores, as a lookup by time reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StoredHeader {
    /// The highest timestamp of its records.
    pub(crate) max_timestamp: i64,
    /// Whether every record has the time of the append, which is the highest timestamp.
    pub(crate) log_append_time: bool,
    /// The leader epoch that the batch was written under, or `-1`.
    pub(crate) leader_epoch: i32,
}

impl StoredHeader {
    /// The header of a stored batch, or `None` when its bytes are too short for one.
    pub(crate) fn read(bytes: &Bytes) -> Option<StoredHeader> {
        (bytes.len() >= HEADER).then(|| StoredHeader {
            max_timestamp: read_i64(bytes, MAX_TIMESTAMP),
            log_append_time: read_i16(bytes, ATTRIBUTES) & LOG_APPEND_TIME != 0,
            leader_epoch: read_i32(bytes, LEADER_EPOCH),
        })
    }
}

/// The length of the whole batch at the start of `bytes`, or `None` when no whole batch is there.
fn whole_batch(bytes: &Bytes) -> Result<Option<usize>, NoBatch> {
    if bytes.len() < PREFIX {
        return Ok(None);
    }
    let length = usize::try_from(read_i32(bytes, LENGTH)).map_err(|_| NoBatch::Corrupt)?;
    if length < SHORTEST_LENGTH {
        return Err(NoBatch::Corrupt);
    }
    Ok((bytes.len() >= PREFIX + length).then_some(PREFIX + length))
}

fn read_i16(bytes: &[u8], at: std::ops::Range<usize>) -> i16 {
    bytes
        .get(at)
        .and_then(|b| b.try_into().ok())
        .map_or(-1, i16::from_be_bytes)
}

fn read_i32(bytes: &[u8], at: std::ops::Range<usize>) -> i32 {
    bytes
        .get(at)
        .and_then(|b| b.try_into().ok())
        .map_or(-1, i32::from_be_bytes)
}

fn read_u32(bytes: &[u8], at: std::ops::Range<usize>) -> u32 {
    bytes
        .get(at)
        .and_then(|b| b.try_into().ok())
        .map_or(0, u32::from_be_bytes)
}

fn read_i64(bytes: &[u8], at: std::ops::Range<usize>) -> i64 {
    bytes
        .get(at)
        .and_then(|b| b.try_into().ok())
        .map_or(-1, i64::from_be_bytes)
}
