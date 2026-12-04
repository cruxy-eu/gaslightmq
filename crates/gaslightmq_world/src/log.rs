//! The log of a partition: where its records lie, from its start to its end.

use std::num::NonZeroU32;

use bytes::Bytes;
use gaslightmq_clock::UtcInstant;
use gaslightmq_kernel::prelude::*;

/// A record batch that the World stores, as a client sent it or as a file or a recording gave it.
///
/// The World keeps the bytes as they are, compressed or not, and knows where the batch lies:
/// its first offset, and how many offsets it spans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredBatch {
    base_offset: Offset,
    offsets: NonZeroU32,
    bytes: Bytes,
}

impl StoredBatch {
    /// A batch that starts at `base_offset` and spans `offsets` offsets: its last offset delta and one.
    pub fn new(base_offset: Offset, offsets: NonZeroU32, bytes: Bytes) -> Self {
        Self {
            base_offset,
            offsets,
            bytes,
        }
    }

    /// The offset of its first record.
    pub fn base_offset(&self) -> Offset {
        self.base_offset
    }

    /// How many offsets it spans.
    pub fn offsets(&self) -> NonZeroU32 {
        self.offsets
    }

    /// The offset after its last record, or `None` when no offset is that high.
    pub fn next_offset(&self) -> Option<Offset> {
        self.base_offset.checked_add(u64::from(self.offsets.get()))
    }

    /// The bytes of the batch.
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

/// A stretch of a log: offsets whose records come from one place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stretch {
    /// The existing virtual records of the partition, which are there when the World starts:
    /// the offsets from 0 up to `records`.
    Existing { records: u64 },
    /// Arriving virtual records, at the offsets from `base_offset` on.
    Arriving {
        base_offset: Offset,
        /// The number of the first of them among the arriving records of the partition, counted from zero.
        first: u64,
        records: u64,
        /// The time at which they all arrived, when an incident made them arrive at once.
        /// `None` gives each record the time of its own arrival.
        at: Option<UtcInstant>,
    },
    /// A record batch that the World stores.
    Stored(StoredBatch),
}

impl Stretch {
    /// The first offset of the stretch.
    pub fn base_offset(&self) -> Offset {
        match self {
            Self::Existing { .. } => Offset::ZERO,
            Self::Arriving { base_offset, .. } => *base_offset,
            Self::Stored(batch) => batch.base_offset,
        }
    }

    /// How many offsets the stretch spans.
    fn offsets(&self) -> u64 {
        match self {
            Self::Existing { records } | Self::Arriving { records, .. } => *records,
            Self::Stored(batch) => u64::from(batch.offsets.get()),
        }
    }

    /// The offset after the stretch. A log never holds a stretch that ends beyond the highest offset.
    fn next_offset(&self) -> u64 {
        self.base_offset().value().saturating_add(self.offsets())
    }
}

/// The epoch of a leader, and the first offset that was written under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpochStart {
    pub epoch: LeaderEpoch,
    pub start_offset: Offset,
}

/// The log of a partition: its start, its end, and the stretches in between.
///
/// The high watermark is the end of the log, because every in-sync replica of a World has every record.
/// The stretches lie in the order of their offsets.
/// Between them, a log may have offsets that hold no record, as in a topic that Kafka compacted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Log {
    start: Offset,
    high_watermark: Offset,
    stretches: Vec<Stretch>,
    /// How many arriving virtual records are in the log, for a partition with virtual records.
    arrived: Option<u64>,
}

impl Log {
    /// An empty log of a partition without virtual records.
    pub(crate) fn empty() -> Self {
        Self {
            start: Offset::ZERO,
            high_watermark: Offset::ZERO,
            stretches: Vec::new(),
            arrived: None,
        }
    }

    /// The log of a partition with virtual records, with its existing ones.
    pub(crate) fn virtual_records(existing: Offset) -> Self {
        let stretches = if existing == Offset::ZERO {
            Vec::new()
        } else {
            vec![Stretch::Existing {
                records: existing.value(),
            }]
        };
        Self {
            start: Offset::ZERO,
            high_watermark: existing,
            stretches,
            arrived: Some(0),
        }
    }

    /// The log of stored batches, which the caller checked: in order, without overlap, and inside the log.
    pub(crate) fn stored(log_start: Offset, high_watermark: Offset, batches: Vec<StoredBatch>) -> Self {
        Self {
            start: log_start,
            high_watermark,
            stretches: batches.into_iter().map(Stretch::Stored).collect(),
            arrived: None,
        }
    }

    /// The log start offset: the first offset that a consumer can read.
    pub fn log_start(&self) -> Offset {
        self.start
    }

    /// The high watermark: the offset after the last record, which is also the end of the log.
    pub fn high_watermark(&self) -> Offset {
        self.high_watermark
    }

    /// Where the records of the log lie, in the order of their offsets.
    ///
    /// A stretch may begin before the log start, when records expired in its middle.
    pub fn stretches(&self) -> &[Stretch] {
        &self.stretches
    }

    /// Whether the partition has virtual records.
    pub fn has_virtual_records(&self) -> bool {
        self.arrived.is_some()
    }

    /// How many arriving virtual records are in the log, or `None` for a partition without virtual records.
    pub fn arrived(&self) -> Option<u64> {
        self.arrived
    }

    /// Append a stored batch that spans `offsets` offsets, at the end of the log.
    ///
    /// Returns the offset of its first record, or `None`, with the log as it was, when the batch would end
    /// beyond the highest offset.
    pub fn append_stored(&mut self, offsets: NonZeroU32, bytes: Bytes) -> Option<Offset> {
        let base_offset = self.high_watermark;
        let batch = StoredBatch::new(base_offset, offsets, bytes);
        self.high_watermark = batch.next_offset()?;
        self.stretches.push(Stretch::Stored(batch));
        Some(base_offset)
    }

    /// Append the next `records` arriving virtual records at the end of the log.
    /// `at` is the time at which they all arrive, or `None` when each arrives at its own time.
    ///
    /// Returns the offset of the first of them, or `None`, with the log as it was,
    /// when the partition has no virtual records or the log would end beyond the highest offset.
    pub fn append_arriving(&mut self, records: u64, at: Option<UtcInstant>) -> Option<Offset> {
        let first = self.arrived?;
        let base_offset = self.high_watermark;
        let high_watermark = base_offset.checked_add(records)?;
        let arrived = first.checked_add(records)?;
        if records > 0 {
            self.stretches.push(Stretch::Arriving {
                base_offset,
                first,
                records,
                at,
            });
        }
        self.high_watermark = high_watermark;
        self.arrived = Some(arrived);
        Some(base_offset)
    }

    /// Let the log start at `offset`, as a `DeleteRecords` call asks: the records before it are gone.
    ///
    /// The log start only moves forward: an offset at or before it leaves the log as it was.
    /// Returns the log start afterwards, or `None`, with the log as it was, when `offset` lies beyond the end.
    pub fn delete_records_before(&mut self, offset: Offset) -> Option<Offset> {
        if offset > self.high_watermark {
            return None;
        }
        if offset > self.start {
            self.start_at(offset);
        }
        Some(self.start)
    }

    /// Whether `offset` lies between the log start and the end, both included.
    pub(crate) fn holds_position(&self, offset: Offset) -> bool {
        self.start <= offset && offset <= self.high_watermark
    }

    /// Let the log start at `offset`, which lies between its start and its end.
    /// The stretches that end before it are gone.
    pub(crate) fn start_at(&mut self, offset: Offset) {
        self.start = offset;
        self.stretches.retain(|stretch| stretch.next_offset() > offset.value());
    }

    /// Let the log end at `offset`, which lies between its start and its end.
    ///
    /// Virtual records from `offset` on are gone, and a stored batch that holds an offset from `offset` on is gone whole.
    /// The arriving records that come next take the offsets from `offset` on.
    pub(crate) fn end_at(&mut self, offset: Offset) {
        let end = offset.value();
        self.stretches.retain_mut(|stretch| {
            if stretch.base_offset().value() >= end {
                return false;
            }
            match stretch {
                Stretch::Existing { records } => *records = (*records).min(end),
                Stretch::Arriving {
                    base_offset, records, ..
                } => *records = (*records).min(end - base_offset.value()),
                Stretch::Stored(batch) => return batch.next_offset().is_some_and(|next| next <= offset),
            }
            true
        });
        self.high_watermark = offset;
    }
}
