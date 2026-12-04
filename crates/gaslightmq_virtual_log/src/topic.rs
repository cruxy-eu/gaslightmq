//! The virtual records of one topic: where each one lies, when it arrives, which batch it is in, and what it holds.

use std::num::NonZeroU32;
use std::ops::Range;

use gaslightmq_clock::{Instant, UtcInstant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Draws, Misfit, Schema, SchemaId, Value, ValuePath};

use crate::batch::{VirtualBatch, VirtualRecord};
use crate::deriving::{RecordNumber, Seed, mix};
use crate::lists::{ListName, Lists};
use crate::placeholder::TemplateText;
use crate::records::{BatchSize, Linger, VirtualRecords};
use crate::template::{Filling, Template, text_of};

const NANOS_PER_MILLI: u64 = 1_000_000;

/// The place of the key in a record, which its placeholders draw with.
const KEY: &str = "key";

/// The topic of a World whose records are virtual, as the World knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldTopic {
    /// The seed of the World.
    pub seed: Seed,
    /// The instant at which the clock of the World starts.
    pub start: UtcInstant,
    /// The name of the topic.
    pub topic: TopicName,
    /// `P`: the partitions that the world definition gives the topic.
    /// A partition that an incident adds later has no virtual records.
    pub partitions: NonZeroU32,
}

/// What the value of a virtual record is made from: a template, a schema, or both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordValues {
    /// The template of the value, read from its file when the definition names one.
    /// Without it, the schema makes up every field from its type.
    pub template: Option<Template>,
    /// The schema that encodes every value, with the ID of its subject, which the frame in front of a record names.
    pub schema: Option<(Schema, SchemaId)>,
}

/// The virtual records of one topic, as a pure function of the world definition.
///
/// Every answer follows from the definition, the partition, the offset and the instant that it is asked at.
/// The instants are those of the clock of the World, which starts at [`WorldTopic::start`].
///
/// Two kinds of answer are here. The answers on a stretch of records hold whatever else lies in the log:
/// the [existing records](VirtualTopic::existing) of a partition and their batches, and the arriving records,
/// counted from zero in each partition, with [when they arrive](VirtualTopic::arrival) and
/// [the batch they arrive in](VirtualTopic::arriving_batch). The World places them at their offsets around the
/// batches that clients produce, and [`batch_of`](VirtualTopic::batch_of) makes the records of a batch.
/// The answers on a whole partition hold while no client has produced to it: its [end](VirtualTopic::end_offset),
/// [the batch at an offset](VirtualTopic::batch) and [the offset of a time](VirtualTopic::offset_of_time).
///
/// ```
/// use std::num::NonZeroU32;
///
/// use gaslightmq_clock::Instant;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_virtual_log::{
///     BatchSize, Lists, RecordValues, Seed, Template, VirtualRecords, VirtualTopic, VirtualTopicError, WorldTopic,
/// };
///
/// let topic = VirtualTopic::new(
///     WorldTopic {
///         seed: Seed::new(7),
///         start: "2026-01-01T00:00:00.000Z".parse().expect("an instant"),
///         topic: TopicName::new("orders").expect("a topic name"),
///         partitions: NonZeroU32::new(3).expect("three"),
///     },
///     &VirtualRecords::new(1000, None).expect("existing records"),
///     BatchSize::DEFAULT,
///     RecordValues {
///         template: Some(Template::from_json(r#"{"id": "order-{{seq}}"}"#).expect("a template")),
///         schema: None,
///     },
///     &Lists::default(),
/// )?;
///
/// let partition = PartitionNumber::from(0);
/// assert_eq!(topic.existing(partition), 334);
/// let batch = topic
///     .batch(partition, Offset::from(150), Instant::ZERO)
///     .expect("records that are made")
///     .expect("a batch at an existing offset");
/// assert_eq!(batch.base_offset(), Offset::from(100));
/// assert_eq!(batch.records()[50].value(), br#"{"id":"order-450"}"#);
/// # Ok::<(), VirtualTopicError>(())
/// ```
#[derive(Debug, Clone)]
pub struct VirtualTopic {
    seed: Seed,
    start: u64,
    topic: TopicName,
    partitions: u32,
    existing: u64,
    /// `c` and `u` of the arriving records, or `None` when none arrive.
    arriving: Option<(u64, u64)>,
    batch: u32,
    linger: u64,
    template: Option<Template>,
    schema: Option<(Schema, SchemaId)>,
    key: Option<TemplateText>,
    lists: Lists,
}

impl VirtualTopic {
    /// The virtual records of a topic of the World, as its definition writes them.
    ///
    /// The value of each record comes from `values`: its template, read from its file when `records` names a path,
    /// and its schema.
    ///
    /// # Errors
    ///
    /// A [`VirtualTopicError`] when the topic has nothing to make records from, its template or its key picks from
    /// a list that `lists` does not name, its first record lies before 1970, or a record does not fit its schema.
    pub fn new(
        world: WorldTopic,
        records: &VirtualRecords,
        batch: BatchSize,
        values: RecordValues,
        lists: &Lists,
    ) -> Result<Self, VirtualTopicError> {
        if values.template.is_none() && values.schema.is_none() {
            return Err(VirtualTopicError::NothingToMakeRecordsFrom);
        }
        let key_path = ValuePath::from_pointer(KEY);
        let picks = values
            .template
            .iter()
            .flat_map(Template::lists)
            .map(|(path, list)| (path.clone(), list))
            .chain(records.key().into_iter().flat_map(|key| {
                key.placeholders().filter_map(|placeholder| match placeholder {
                    crate::Placeholder::Pick { list } => Some((key_path.clone(), list)),
                    _ => None,
                })
            }));
        let mut used: Vec<(ListName, crate::List)> = Vec::new();
        for (path, list) in picks {
            let Some(items) = lists.get(list) else {
                return Err(VirtualTopicError::UnknownList {
                    path,
                    list: list.clone(),
                });
            };
            if !used.iter().any(|(name, _)| name == list) {
                used.push((list.clone(), items.clone()));
            }
        }
        let topic = Self {
            seed: world.seed,
            start: world.start.unix_millis(),
            topic: world.topic,
            partitions: world.partitions.get(),
            existing: records.existing(),
            arriving: records.arriving().map(|rate| (rate.count(), rate.per_millis())),
            batch: batch.get(),
            linger: Linger::millis(records.linger()),
            template: values.template,
            schema: values.schema,
            key: records.key().cloned(),
            lists: Lists::new(used).unwrap_or_default(),
        };
        if topic.existing > 0 {
            let (c, u) = topic.arriving.unwrap_or(ONE_A_SECOND);
            let earliest = u128::from(topic.existing - 1) * u128::from(u) / u128::from(c);
            if earliest > u128::from(topic.start) {
                return Err(VirtualTopicError::BeforeTheEpoch {
                    before: u64::try_from(earliest - u128::from(topic.start)).unwrap_or(u64::MAX),
                });
            }
        }
        let first = PartitionNumber::from(0);
        let timestamp = topic
            .existing_timestamp(first, Offset::ZERO)
            .unwrap_or(topic.start_millis());
        if let Err(RecordError::DoesNotFit { error, .. }) = topic.record(first, Offset::ZERO, timestamp) {
            return Err(VirtualTopicError::DoesNotFit { error });
        }
        Ok(topic)
    }

    /// The name of the topic.
    pub fn topic(&self) -> &TopicName {
        &self.topic
    }

    /// How many existing records the partition holds when the World starts, at the offsets from 0 on.
    ///
    /// Existing records fill the partitions in turn, so partition `p` holds `E div P` of them, and one more when
    /// `p < E mod P`. A partition that an incident added holds none.
    pub fn existing(&self, partition: PartitionNumber) -> u64 {
        self.share(partition, self.existing)
    }

    /// The timestamp of the existing record at that offset of the partition, in milliseconds since 1970:
    /// `start − ((E − 1 − m) × u) div c`, with `m = offset × P + partition`.
    ///
    /// `None` for an offset beyond the existing records of the partition.
    pub fn existing_timestamp(&self, partition: PartitionNumber, offset: Offset) -> Option<i64> {
        if offset.value() >= self.existing(partition) {
            return None;
        }
        let m = u128::from(offset.value()) * u128::from(self.partitions) + u128::from(partition.value());
        let (c, u) = self.arriving.unwrap_or(ONE_A_SECOND);
        let before = (u128::from(self.existing) - 1 - m) * u128::from(u) / u128::from(c);
        i64::try_from(u128::from(self.start).saturating_sub(before)).ok()
    }

    /// The batch of existing records that the offset lies in: from `b × batch` up to the next batch, or to the end of
    /// the existing records of the partition.
    ///
    /// `None` for an offset beyond the existing records of the partition.
    pub fn existing_batch(&self, partition: PartitionNumber, offset: Offset) -> Option<Range<Offset>> {
        let existing = self.existing(partition);
        if offset.value() >= existing {
            return None;
        }
        let batch = u64::from(self.batch);
        let first = offset.value() / batch * batch;
        let end = first.saturating_add(batch).min(existing);
        Some(Offset::new(first).ok()?..Offset::new(end).ok()?)
    }

    /// When arriving record `k` of the partition, counted from zero, arrives on the clock of the World.
    ///
    /// It is arriving record `n = k × P + partition` of the topic, which arrives `((n + 1) × u + c − 1) div c`
    /// milliseconds after the start. `None` for a topic without arriving records, and for a partition that an
    /// incident added.
    pub fn arrival(&self, partition: PartitionNumber, k: u64) -> Option<Instant> {
        self.arrival_millis(partition, k).map(instant_of)
    }

    /// The timestamp of arriving record `k` of the partition: the start plus the milliseconds after which it arrives.
    pub fn arriving_timestamp(&self, partition: PartitionNumber, k: u64) -> Option<i64> {
        let millis = self.arrival_millis(partition, k)?;
        i64::try_from(self.start.checked_add(millis)?).ok()
    }

    /// How many arriving records of the partition are in its log at that instant: those whose batch is there.
    ///
    /// A batch is there at the tick after the last of its records arrived, so the count moves at a tick.
    pub fn arrived(&self, partition: PartitionNumber, at: Instant) -> u64 {
        let tick = millis_of(at) / self.linger * self.linger;
        self.arrived_by(partition, tick)
    }

    /// The next instant after `at` at which the clock of the World ticks, and arriving records may form a batch.
    pub fn next_tick(&self, at: Instant) -> Instant {
        instant_of(
            (millis_of(at) / self.linger)
                .saturating_add(1)
                .saturating_mul(self.linger),
        )
    }

    /// The batch that arriving record `k` of the partition arrives in, and the instant at which it is there.
    ///
    /// The records of a partition that arrive after one tick and up to the next form one batch,
    /// which is there at the second tick. `None` as for [`arrival`](VirtualTopic::arrival).
    pub fn arriving_batch(&self, partition: PartitionNumber, k: u64) -> Option<ArrivingBatch> {
        let arrives = self.arrival_millis(partition, k)?;
        let tick = arrives.div_ceil(self.linger);
        let opens = (tick - 1).saturating_mul(self.linger);
        let there = tick.saturating_mul(self.linger);
        Some(ArrivingBatch {
            records: self.arrived_by(partition, opens)..self.arrived_by(partition, there),
            there: instant_of(there),
        })
    }

    /// The record at that offset of the partition, with that timestamp.
    ///
    /// The values of a record follow from its partition and its offset, and its timestamp from its arrival:
    /// `{{timestamp}}` writes the timestamp that it is handed.
    ///
    /// # Errors
    ///
    /// [`RecordError::NoVirtualRecords`] for a partition that an incident added, and
    /// [`RecordError::DoesNotFit`] for a value that does not fit the schema.
    pub fn record(
        &self,
        partition: PartitionNumber,
        offset: Offset,
        timestamp: i64,
    ) -> Result<VirtualRecord, RecordError> {
        if partition.value() >= self.partitions {
            return Err(RecordError::NoVirtualRecords { partition });
        }
        let record = self.seed.record(&self.topic, partition, offset);
        let filling = Filling {
            record,
            offset: offset.value(),
            partition: partition.value(),
            seq: u128::from(offset.value()) * u128::from(self.partitions) + u128::from(partition.value()),
            timestamp,
            lists: &self.lists,
        };
        let key = self
            .key
            .as_ref()
            .map(|key| text_of(key, &filling, &ValuePath::from_pointer(KEY)));
        let value = match &self.template {
            Some(template) => template.fill(&filling),
            None => self
                .made_up(record, timestamp)
                .map_err(|error| RecordError::DoesNotFit {
                    partition,
                    offset,
                    error,
                })?,
        };
        let value = match &self.schema {
            None => value.to_json().into_bytes(),
            Some((schema, id)) => {
                let body = schema.encode(&value).map_err(|error| RecordError::DoesNotFit {
                    partition,
                    offset,
                    error,
                })?;
                let mut framed = Vec::with_capacity(body.len() + 5);
                schema.frame(*id).write(&mut framed);
                framed.extend(body);
                framed
            }
        };
        Ok(VirtualRecord::new(offset, timestamp, key, value))
    }

    /// A batch of the records of the partition from `base_offset` on, one at each next offset, with these
    /// timestamps.
    ///
    /// # Errors
    ///
    /// The [`RecordError`] of the first record that cannot be made.
    pub fn batch_of(
        &self,
        partition: PartitionNumber,
        base_offset: Offset,
        timestamps: impl IntoIterator<Item = i64>,
    ) -> Result<VirtualBatch, RecordError> {
        let mut records = Vec::new();
        for (offset, timestamp) in (base_offset.value()..).zip(timestamps) {
            let Ok(offset) = Offset::new(offset) else { break };
            records.push(self.record(partition, offset, timestamp)?);
        }
        Ok(VirtualBatch::new(records))
    }

    /// The end of the partition at that instant, while no client has produced to it: the offset after its last
    /// record.
    pub fn end_offset(&self, partition: PartitionNumber, at: Instant) -> Offset {
        let end = self.existing(partition).saturating_add(self.arrived(partition, at));
        Offset::new(end.min(i64::MAX.unsigned_abs())).unwrap_or(Offset::ZERO)
    }

    /// The whole batch that the offset lies in at that instant, while no client has produced to the partition.
    ///
    /// `None` for an offset at or beyond the end of the partition at that instant.
    ///
    /// # Errors
    ///
    /// The [`RecordError`] of the first record of the batch that cannot be made.
    pub fn batch(
        &self,
        partition: PartitionNumber,
        offset: Offset,
        at: Instant,
    ) -> Result<Option<VirtualBatch>, RecordError> {
        if let Some(offsets) = self.existing_batch(partition, offset) {
            let timestamps = (offsets.start.value()..offsets.end.value())
                .filter_map(|offset| self.existing_timestamp(partition, Offset::new(offset).ok()?));
            return self.batch_of(partition, offsets.start, timestamps).map(Some);
        }
        let existing = self.existing(partition);
        let k = offset.value() - existing.min(offset.value());
        if offset.value() < existing || k >= self.arrived(partition, at) {
            return Ok(None);
        }
        let Some(batch) = self.arriving_batch(partition, k) else {
            return Ok(None);
        };
        let Some(base_offset) = Offset::new(existing.saturating_add(batch.records.start)).ok() else {
            return Ok(None);
        };
        let timestamps = batch
            .records
            .clone()
            .filter_map(|k| self.arriving_timestamp(partition, k));
        self.batch_of(partition, base_offset, timestamps).map(Some)
    }

    /// The first offset of the partition whose record has the timestamp `timestamp` or a later one, at that instant,
    /// while no client has produced to the partition: what a lookup of an offset by its time answers.
    ///
    /// `None` when every record of the partition is earlier.
    pub fn offset_of_time(&self, partition: PartitionNumber, timestamp: i64, at: Instant) -> Option<Offset> {
        let existing = self.existing(partition);
        let first_existing = first_from(0, existing, |offset| {
            Offset::new(offset)
                .ok()
                .and_then(|offset| self.existing_timestamp(partition, offset))
                .is_some_and(|own| own >= timestamp)
        });
        if first_existing < existing {
            return Offset::new(first_existing).ok();
        }
        let arrived = self.arrived(partition, at);
        let first_arriving = first_from(0, arrived, |k| {
            self.arriving_timestamp(partition, k)
                .is_some_and(|own| own >= timestamp)
        });
        if first_arriving < arrived {
            return Offset::new(existing.saturating_add(first_arriving)).ok();
        }
        None
    }

    fn start_millis(&self) -> i64 {
        i64::try_from(self.start).unwrap_or(i64::MAX)
    }

    /// The share of the partition in `records` that take the partitions in turn.
    fn share(&self, partition: PartitionNumber, records: u64) -> u64 {
        let (partitions, partition) = (u64::from(self.partitions), u64::from(partition.value()));
        if partition >= partitions {
            return 0;
        }
        records / partitions + u64::from(partition < records % partitions)
    }

    /// How many arriving records of the partition arrived in the first `millis` milliseconds: `millis × c div u`
    /// of the topic, which take the partitions in turn.
    fn arrived_by(&self, partition: PartitionNumber, millis: u64) -> u64 {
        let Some((c, u)) = self.arriving else { return 0 };
        let topic = u128::from(millis) * u128::from(c) / u128::from(u);
        self.share(partition, u64::try_from(topic).unwrap_or(u64::MAX))
    }

    fn arrival_millis(&self, partition: PartitionNumber, k: u64) -> Option<u64> {
        let (c, u) = self.arriving?;
        if partition.value() >= self.partitions {
            return None;
        }
        let n = u128::from(k) * u128::from(self.partitions) + u128::from(partition.value());
        let millis = ((n + 1) * u128::from(u) + u128::from(c) - 1) / u128::from(c);
        u64::try_from(millis).ok()
    }

    fn made_up(&self, record: RecordNumber, timestamp: i64) -> Result<Value, Misfit> {
        let draws = RecordDraws { record, timestamp };
        match &self.schema {
            Some((schema, _)) => schema.make_up(&draws),
            None => Ok(Value::Null),
        }
    }
}

/// A topic without arriving records spaces its existing ones one second apart: `c = 1` and `u = 1000`.
const ONE_A_SECOND: (u64, u64) = (1, 1000);

/// The arriving records of a partition that form one batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrivingBatch {
    /// The arriving records of the batch, counted from zero in the partition.
    pub records: Range<u64>,
    /// The tick of the clock of the World at which the batch is there.
    pub there: Instant,
}

/// The draws of one record, from which a schema makes up its value.
struct RecordDraws {
    record: RecordNumber,
    timestamp: i64,
}

impl Draws for RecordDraws {
    fn draw(&self, path: &ValuePath) -> u64 {
        self.record.draw(path, 0)
    }

    fn mix(&self, value: u64) -> u64 {
        mix(value)
    }

    fn timestamp(&self) -> i64 {
        self.timestamp
    }
}

/// The first number from `low` up to `high` for which `reached` holds, which holds for every number after it too,
/// or `high` when it holds for none.
fn first_from(low: u64, high: u64, reached: impl Fn(u64) -> bool) -> u64 {
    let (mut low, mut high) = (low, high);
    while low < high {
        let middle = low + (high - low) / 2;
        if reached(middle) {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    low
}

fn millis_of(at: Instant) -> u64 {
    at.as_nanos() / NANOS_PER_MILLI
}

fn instant_of(millis: u64) -> Instant {
    Instant::from_nanos(millis.saturating_mul(NANOS_PER_MILLI))
}

/// Why the virtual records of a topic cannot be made.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VirtualTopicError {
    /// Neither a template nor a schema.
    #[error("virtual records need a template or a schema to be made from")]
    NothingToMakeRecordsFrom,
    /// A `{{pick}}` names a list that the world does not have.
    #[error("{path}: `{{{{pick {list}}}}}` names a list that the world does not have")]
    UnknownList {
        /// The place of the string of the placeholder in the template, or `key` for the key.
        path: ValuePath,
        /// The list.
        list: ListName,
    },
    /// The first existing record lies before 1970.
    #[error("the first existing record lies {before} milliseconds before 1970: start the world later")]
    BeforeTheEpoch {
        /// How many milliseconds before 1970 it lies.
        before: u64,
    },
    /// A record does not fit the schema of the topic.
    #[error("the first record of the topic: {error}")]
    DoesNotFit {
        /// The field that does not fit, and why.
        error: Misfit,
    },
}

/// Why a virtual record cannot be made.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    /// The partition has no virtual records: an incident added it.
    #[error("partition {partition} has no virtual records")]
    NoVirtualRecords {
        /// The partition.
        partition: PartitionNumber,
    },
    /// The value of the record does not fit the schema of the topic.
    #[error("the record at offset {offset} of partition {partition}: {error}")]
    DoesNotFit {
        /// The partition.
        partition: PartitionNumber,
        /// The offset.
        offset: Offset,
        /// The field that does not fit, and why.
        error: Misfit,
    },
}
