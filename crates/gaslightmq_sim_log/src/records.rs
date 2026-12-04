//! The records of a partition, wherever they lie: the batches that the World stores, and virtual records.
//!
//! The World knows where each stretch of a log lies, and a [`VirtualTopic`] knows what its virtual records are:
//! their values follow from their offsets, and their timestamps and their batches from the order in which they arrive.
//! Here the two meet: a Fetch reads whole batches across the stretches, and a lookup by time finds the first record at
//! a time in them.

use std::collections::BTreeMap;

use bytes::{Bytes, BytesMut};
use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::VirtualTopic;
use gaslightmq_wire::RecordBatch;
use gaslightmq_world::{Partition, StoredBatch, Stretch, World};

use crate::batch::StoredHeader;
use crate::partition::epoch_for_offset;

/// The virtual topics of a World, by name.
#[derive(Debug, Clone, Default)]
pub(crate) struct VirtualTopics(BTreeMap<TopicName, VirtualTopic>);

impl VirtualTopics {
    pub(crate) fn insert(&mut self, topic: VirtualTopic) {
        self.0.insert(topic.topic().clone(), topic);
    }

    /// The records of a partition of the World, with the virtual topic that makes its virtual records.
    pub(crate) fn records<'w>(&'w self, world: &'w World, partition: &TopicPartition) -> Option<PartitionRecords<'w>> {
        Some(PartitionRecords {
            partition: world.partition(partition)?,
            number: partition.partition(),
            topic: self.0.get(partition.topic()),
        })
    }

    /// Bring the arriving records of every partition into its log, up to `at`: the records whose batch is there.
    ///
    /// The records of a batch arrive together, at a tick of the clock of the World, after every batch that a client
    /// produced before that tick. A partition that an incident made the next records arrive in at once
    /// takes no more until the clock passes them.
    pub(crate) fn arrive(&self, world: &mut World, at: Instant) {
        for (name, topic) in &self.0 {
            let count = world.topic(name).map_or(0, |found| found.partitions().len());
            for number in (0..count).filter_map(|number| {
                u32::try_from(number)
                    .ok()
                    .and_then(|number| PartitionNumber::new(number).ok())
            }) {
                let partition = name.partition(number);
                let due = topic.arrived(partition.partition(), at);
                let Some(log) = world.partition_mut(&partition).map(Partition::log_mut) else {
                    continue;
                };
                if let Some(arrived) = log.arrived()
                    && due > arrived
                {
                    log.append_arriving(due - arrived, None);
                }
            }
        }
    }

    /// The next tick after `now` at which arriving records reach the log of the partition, or `None` for a partition
    /// to which none arrive.
    pub(crate) fn next_arrival(&self, world: &World, partition: &TopicPartition, now: Instant) -> Option<Instant> {
        let topic = self.0.get(partition.topic())?;
        let next = world.partition(partition)?.log().arrived()?;
        let there = topic.arriving_batch(partition.partition(), next)?.there;
        Some(if there > now { there } else { topic.next_tick(now) })
    }
}

/// The virtual records of a partition could not be made: a value does not fit its schema, or a batch its format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Unreadable;

/// A record that a lookup by time finds: its offset, its timestamp, and the leader epoch of its batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimedRecord {
    pub(crate) offset: Offset,
    pub(crate) timestamp: i64,
    pub(crate) leader_epoch: i32,
}

/// One batch of a log.
enum Piece<'a> {
    /// A batch that the World stores.
    Stored(&'a StoredBatch),
    /// A batch of virtual records from `base` on, one for each timestamp.
    Virtual { base: Offset, timestamps: Vec<i64> },
}

impl Piece<'_> {
    fn base(&self) -> Offset {
        match self {
            Self::Stored(batch) => batch.base_offset(),
            Self::Virtual { base, .. } => *base,
        }
    }

    fn next(&self) -> Option<Offset> {
        match self {
            Self::Stored(batch) => batch.next_offset(),
            Self::Virtual { base, timestamps } => base.checked_add(u64::try_from(timestamps.len()).ok()?),
        }
    }
}

/// The records of one partition.
pub(crate) struct PartitionRecords<'w> {
    partition: &'w Partition,
    number: PartitionNumber,
    topic: Option<&'w VirtualTopic>,
}

impl<'w> PartitionRecords<'w> {
    /// The whole batches from the one that holds `offset` on, up to `limit` bytes.
    /// The first batch of a response comes whatever its size, so that a consumer always moves on.
    ///
    /// It stops at virtual records that no virtual topic makes.
    pub(crate) fn read(&self, offset: Offset, limit: usize, first: bool) -> Result<Bytes, Unreadable> {
        let mut records = BytesMut::new();
        let stretches = self.partition.log().stretches();
        let from = stretches.partition_point(|stretch| next_offset(stretch).is_some_and(|next| next <= offset));
        let mut at = offset;
        'stretches: for stretch in &stretches[from..] {
            let Some(end) = next_offset(stretch) else { break };
            at = at.max(stretch.base_offset());
            while at < end {
                let Some(piece) = self.piece(stretch, at) else {
                    break 'stretches;
                };
                let bytes = self.bytes(&piece)?;
                let fits = records.len() + bytes.len() <= limit;
                if !(fits || first && records.is_empty()) {
                    break 'stretches;
                }
                records.extend_from_slice(&bytes);
                match piece.next() {
                    Some(next) if next > at => at = next,
                    _ => break 'stretches,
                }
            }
        }
        Ok(records.freeze())
    }

    /// The first record at or after `timestamp`, from the log start on, as Kafka finds it:
    /// the first batch whose highest timestamp reaches it, and the first record in it that does.
    pub(crate) fn first_at(&self, timestamp: i64) -> Option<TimedRecord> {
        let log_start = self.partition.log().log_start();
        self.stretches().find_map(|stretch| {
            if let Stretch::Stored(batch) = stretch {
                let header = StoredHeader::read(batch.bytes()).filter(|header| header.max_timestamp >= timestamp)?;
                stored_records(batch.bytes(), header)
                    .find(|(offset, time)| *time >= timestamp && *offset >= log_start)
                    .map(|(offset, time)| TimedRecord {
                        offset,
                        timestamp: time,
                        leader_epoch: header.leader_epoch,
                    })
            } else {
                let (from, to) = self.span(stretch)?;
                let offset = first_from(from.max(log_start.value()), to, |offset| {
                    self.virtual_timestamp(stretch, offset)
                        .is_some_and(|time| time >= timestamp)
                })?;
                self.virtual_record(stretch, offset)
            }
        })
    }

    /// The record with the highest timestamp, as Kafka finds it: the first batch with the highest timestamp of all,
    /// and the first record in it with that timestamp.
    pub(crate) fn highest_timestamp(&self) -> Option<TimedRecord> {
        let log_start = self.partition.log().log_start();
        let mut highest: Option<TimedRecord> = None;
        for stretch in self.stretches() {
            let candidate = match stretch {
                Stretch::Stored(batch) => StoredHeader::read(batch.bytes()).and_then(|header| {
                    stored_records(batch.bytes(), header)
                        .find(|(_, time)| *time == header.max_timestamp)
                        .map(|(offset, time)| TimedRecord {
                            offset,
                            timestamp: time,
                            leader_epoch: header.leader_epoch,
                        })
                }),
                virtual_records => self.highest_virtual(virtual_records, log_start),
            };
            if let Some(candidate) = candidate
                && highest.is_none_or(|highest| candidate.timestamp > highest.timestamp)
            {
                highest = Some(candidate);
            }
        }
        highest
    }

    /// The virtual record with the highest timestamp in a virtual stretch. Virtual records grow older towards the
    /// start of a stretch: the highest timestamp is in its last batch, at the first record of that batch that has it.
    fn highest_virtual(&self, stretch: &'w Stretch, log_start: Offset) -> Option<TimedRecord> {
        let (from, to) = self.span(stretch)?;
        let last = to.checked_sub(1).filter(|last| *last >= from.max(log_start.value()))?;
        let piece = self.piece(stretch, Offset::new(last).ok()?)?;
        let max = self.virtual_timestamp(stretch, last)?;
        let start = piece.base().value().max(from).max(log_start.value());
        let offset = first_from(start, to, |offset| {
            self.virtual_timestamp(stretch, offset).is_some_and(|time| time >= max)
        })?;
        self.virtual_record(stretch, offset)
    }

    /// The stretches that hold a record at or after the log start.
    fn stretches(&self) -> impl Iterator<Item = &'w Stretch> {
        let log = self.partition.log();
        log.stretches()
            .iter()
            .filter(move |stretch| next_offset(stretch).is_none_or(|next| next > log.log_start()))
    }

    /// The batch of `stretch` that holds `offset`, or `None` for virtual records that no virtual topic makes.
    fn piece(&self, stretch: &'w Stretch, offset: Offset) -> Option<Piece<'w>> {
        let topic = self.topic;
        let number = self.number;
        match stretch {
            Stretch::Stored(batch) => Some(Piece::Stored(batch)),
            Stretch::Existing { records } => {
                let topic = topic?;
                let batch = topic.existing_batch(number, offset)?;
                let end = batch.end.value().min(*records);
                let timestamps = (batch.start.value()..end)
                    .map(|offset| topic.existing_timestamp(number, Offset::new(offset).ok()?))
                    .collect::<Option<Vec<i64>>>()?;
                Some(Piece::Virtual {
                    base: batch.start,
                    timestamps,
                })
            }
            Stretch::Arriving {
                base_offset,
                records,
                at: Some(at),
                ..
            } => {
                let time = i64::try_from(at.unix_millis()).ok()?;
                Some(Piece::Virtual {
                    base: *base_offset,
                    timestamps: vec![time; usize::try_from(*records).ok()?],
                })
            }
            Stretch::Arriving {
                base_offset,
                first,
                records,
                at: None,
            } => {
                let topic = topic?;
                let k = first.checked_add(offset.value().checked_sub(base_offset.value())?)?;
                let batch = topic.arriving_batch(number, k)?;
                let start = batch.records.start.max(*first);
                let end = batch.records.end.min(first.checked_add(*records)?);
                let timestamps = (start..end)
                    .map(|k| topic.arriving_timestamp(number, k))
                    .collect::<Option<Vec<i64>>>()?;
                Some(Piece::Virtual {
                    base: base_offset.checked_add(start - first)?,
                    timestamps,
                })
            }
        }
    }

    /// The bytes of a batch, as a Fetch answers with them.
    fn bytes(&self, piece: &Piece<'_>) -> Result<Bytes, Unreadable> {
        match piece {
            Piece::Stored(batch) => Ok(batch.bytes().clone()),
            Piece::Virtual { base, timestamps } => {
                let topic = self.topic.ok_or(Unreadable)?;
                let epoch = epoch_for_offset(self.partition, *base).unwrap_or(LeaderEpoch::from(0));
                topic
                    .batch_of(self.number, *base, timestamps.iter().copied())
                    .map_err(|_| Unreadable)?
                    .encode(epoch)
                    .map_err(|_| Unreadable)
            }
        }
    }

    /// The offsets of a virtual stretch, from its first up to the one after its last.
    fn span(&self, stretch: &Stretch) -> Option<(u64, u64)> {
        self.topic?;
        Some((stretch.base_offset().value(), next_offset(stretch)?.value()))
    }

    /// The timestamp of the virtual record at `offset` of a virtual stretch: an existing record gets its time from its
    /// offset, and an arriving record from its arrival.
    fn virtual_timestamp(&self, stretch: &Stretch, offset: u64) -> Option<i64> {
        let topic = self.topic?;
        let offset = Offset::new(offset).ok()?;
        match stretch {
            Stretch::Existing { .. } => topic.existing_timestamp(self.number, offset),
            Stretch::Arriving { at: Some(at), .. } => i64::try_from(at.unix_millis()).ok(),
            Stretch::Arriving { base_offset, first, .. } => {
                topic.arriving_timestamp(self.number, first + offset.value().checked_sub(base_offset.value())?)
            }
            Stretch::Stored(_) => None,
        }
    }

    /// The virtual record at `offset`, with its timestamp and the leader epoch of its batch.
    fn virtual_record(&self, stretch: &'w Stretch, offset: u64) -> Option<TimedRecord> {
        let timestamp = self.virtual_timestamp(stretch, offset)?;
        let offset = Offset::new(offset).ok()?;
        let base = self.piece(stretch, offset)?.base();
        Some(TimedRecord {
            offset,
            timestamp,
            leader_epoch: LeaderEpoch::to_wire(epoch_for_offset(self.partition, base)),
        })
    }
}

/// The offset and the timestamp of each record of a stored batch.
/// A batch that keeps the time of its append gives every record that time.
fn stored_records(bytes: &Bytes, header: StoredHeader) -> impl Iterator<Item = (Offset, i64)> {
    RecordBatch::decode_all(bytes)
        .unwrap_or_default()
        .into_iter()
        .flat_map(|batch| batch.records)
        .filter_map(move |record| {
            let offset = Offset::new(record.offset?.value()).ok()?;
            let time = if header.log_append_time {
                header.max_timestamp
            } else {
                record.timestamp?
            };
            Some((offset, time))
        })
}

/// The offset after a stretch.
fn next_offset(stretch: &Stretch) -> Option<Offset> {
    match stretch {
        Stretch::Existing { records } => Offset::ZERO.checked_add(*records),
        Stretch::Arriving {
            base_offset, records, ..
        } => base_offset.checked_add(*records),
        Stretch::Stored(batch) => batch.next_offset(),
    }
}

/// The first number from `low` up to `high` for which `reached` holds, which holds for every number after it too,
/// or `None` when it holds for none.
fn first_from(low: u64, high: u64, reached: impl Fn(u64) -> bool) -> Option<u64> {
    let (mut low, mut end) = (low, high);
    while low < end {
        let middle = low + (end - low) / 2;
        if reached(middle) {
            end = middle;
        } else {
            low = middle + 1;
        }
    }
    (low < high).then_some(low)
}
