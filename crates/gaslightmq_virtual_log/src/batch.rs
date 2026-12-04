//! A virtual record, and a batch of them as a Fetch answers with it.

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::{Record, RecordBatch};

/// One virtual record: its offset, its timestamp, its key and its value, as the bytes that a consumer reads.
///
/// A virtual record has no headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualRecord {
    offset: Offset,
    timestamp: i64,
    key: Option<String>,
    value: Vec<u8>,
}

impl VirtualRecord {
    pub(crate) fn new(offset: Offset, timestamp: i64, key: Option<String>, value: Vec<u8>) -> Self {
        Self {
            offset,
            timestamp,
            key,
            value,
        }
    }

    /// The offset of the record.
    pub fn offset(&self) -> Offset {
        self.offset
    }

    /// The timestamp of the record, in milliseconds since 1970, which a batch writes as its create time.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// The key, as text, or `None` for a topic without a template of the key.
    pub fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }

    /// The value: the JSON text, or the frame and the encoding of the schema.
    pub fn value(&self) -> &[u8] {
        &self.value
    }
}

/// The virtual records of one batch, one at each next offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualBatch {
    records: Vec<VirtualRecord>,
}

impl VirtualBatch {
    pub(crate) fn new(records: Vec<VirtualRecord>) -> Self {
        Self { records }
    }

    /// The offset of its first record, or `None` for a batch of no records.
    pub fn first_offset(&self) -> Option<Offset> {
        self.records.first().map(VirtualRecord::offset)
    }

    /// The offset of its first record.
    ///
    /// A batch that a topic gives has at least one record; an empty one has the offset zero.
    pub fn base_offset(&self) -> Offset {
        self.first_offset().unwrap_or(Offset::ZERO)
    }

    /// Its records, in the order of their offsets.
    pub fn records(&self) -> &[VirtualRecord] {
        &self.records
    }

    /// The batch as Kafka writes one: the current format of a record batch, no compression, the timestamps of its
    /// records as create times, no producer and no sequence, and the leader epoch that the partition had at its
    /// first offset.
    ///
    /// # Errors
    ///
    /// An [`UnwritableBatch`] when a record is too large for the format of a record batch.
    pub fn encode(&self, leader_epoch: LeaderEpoch) -> Result<Bytes, UnwritableBatch> {
        let records: Vec<Record> = self
            .records
            .iter()
            .map(|record| {
                let written = Record::new(record.value.clone())
                    .with_offset(record.offset.value())
                    .with_timestamp(record.timestamp);
                match &record.key {
                    Some(key) => written.with_key(key.clone().into_bytes()),
                    None => written,
                }
            })
            .collect();
        RecordBatch::new(records)
            .encode_as_leader(LeaderEpoch::to_wire(Some(leader_epoch)))
            .map_err(|error| UnwritableBatch {
                reason: error.to_string(),
            })
    }
}

/// A batch that the format of a record batch cannot hold.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the batch cannot be written: {reason}")]
pub struct UnwritableBatch {
    /// What stood in the way.
    pub reason: String,
}
