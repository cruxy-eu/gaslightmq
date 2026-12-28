//! Produce: a batch for each partition, appended to its log.

use std::num::NonZeroU32;

use gaslightmq_clock::UtcInstant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::ProduceRequest;
use gaslightmq_wire::messages::produce_request::PartitionProduceData;
use gaslightmq_wire::messages::produce_response::{
    LeaderIdAndEpoch, PartitionProduceResponse, ProduceResponse, TopicProduceResponse,
};
use gaslightmq_world::{Partition, ProducerBatch, TimestampType, TopicConfigs, World};

use crate::Asked;
use crate::batch::{NoBatch, ProducedBatch};
use crate::partition::{NONE, code, current_leader, led_by, partition_of, topic_named, topic_with_id, utc_at};

/// The first version of Produce that names a topic by its ID.
const TOPIC_IDS: i16 = 13;
/// The first version of Produce that names the current leader of a partition that the node does not lead.
const CURRENT_LEADER: i16 = 10;
/// The first version of Produce that can carry a batch compressed with zstd.
const ZSTD: i16 = 7;
/// The `acks` of a Produce for every in-sync replica.
const ALL_IN_SYNC: i16 = -1;

pub(crate) fn produce(world: &mut World, asked: Asked, request: &ProduceRequest) -> ProduceResponse {
    let by_id = asked.version >= TOPIC_IDS;
    let responses = request
        .topic_data
        .iter()
        .map(|topic| {
            let name = if by_id {
                topic_with_id(world, topic.topic_id.as_bytes())
            } else {
                topic_named(world, &topic.name)
            };
            let partitions = topic
                .partition_data
                .iter()
                .map(|data| match &name {
                    Some(name) => append(world, asked, request.acks, name, data),
                    None if by_id => refused(data.index, ErrorCode::UNKNOWN_TOPIC_ID),
                    None => refused(data.index, ErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
                })
                .collect();
            TopicProduceResponse::default()
                .with_name(topic.name.clone())
                .with_topic_id(topic.topic_id)
                .with_partition_responses(partitions)
        })
        .collect();
    ProduceResponse::default().with_responses(responses)
}

/// Why the log did not append the batch of a partition: the error, the current leader when the answer names it, and
/// the start of the log when the answer tells it.
struct Refusal {
    error: ErrorCode,
    leader: Option<LeaderIdAndEpoch>,
    log_start: Option<Offset>,
}

/// A refusal that tells nothing of the log: Kafka answers it before it reaches the log, or with what it knows of no
/// log, as for a batch that is too large or corrupt.
impl From<ErrorCode> for Refusal {
    fn from(error: ErrorCode) -> Self {
        Self {
            error,
            leader: None,
            log_start: None,
        }
    }
}

impl Refusal {
    /// A refusal of the log of the partition `led`, which tells where that log starts: Kafka's `ReplicaManager`
    /// writes the log start beside every error of an append but those that it knows as ordinary.
    fn of_the_log(error: ErrorCode, led: &Partition) -> Self {
        Self {
            error,
            leader: None,
            log_start: Some(led.log().log_start()),
        }
    }
}

/// A batch that passed the checks of the partition and of its format, before those of its producer.
struct Checked {
    partition: TopicPartition,
    batch: ProducedBatch,
    log_append_time: bool,
}

/// Append the batch of one partition, after the checks of a broker of Kafka, in the order in which it makes them.
fn append(
    world: &mut World,
    asked: Asked,
    acks: i16,
    topic: &TopicName,
    data: &PartitionProduceData,
) -> PartitionProduceResponse {
    let written = check(world, asked, acks, topic, data).and_then(|checked| {
        match retried(world, &checked.partition, &checked.batch)? {
            Some(duplicate) => Ok(duplicate),
            None => write(world, asked, checked),
        }
    });
    match written {
        Ok((base_offset, log_append_time, log_start)) => PartitionProduceResponse::default()
            .with_index(data.index)
            .with_base_offset(i64::from(base_offset))
            .with_log_append_time_ms(log_append_time.unwrap_or(NONE))
            .with_log_start_offset(i64::from(log_start)),
        Err(Refusal {
            error,
            leader,
            log_start,
        }) => {
            let refused = refused(data.index, error).with_log_start_offset(log_start.map_or(NONE, i64::from));
            match leader {
                Some(leader) => refused.with_current_leader(leader),
                None => refused,
            }
        }
    }
}

/// Where a batch lies: its base offset, the time of its append as the answer tells it, in milliseconds since 1970,
/// and the log start.
///
/// Kafka tells the time of the append of a batch that it appends to a topic that keeps that time, and of a batch that
/// is a retry: there it tells the highest timestamp of the batch that the log has, whatever the topic keeps.
type Written = (Offset, Option<i64>, Offset);

/// The checks of the partition, of the format of the batch, of the leader and of the topic.
fn check(
    world: &World,
    asked: Asked,
    acks: i16,
    topic: &TopicName,
    data: &PartitionProduceData,
) -> Result<Checked, Refusal> {
    let partition = partition_of(topic, data.index)
        .filter(|partition| world.partition(partition).is_some())
        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)?;
    let batch = ProducedBatch::read(data.records.as_ref()).map_err(|no_batch| match no_batch {
        NoBatch::NotOneBatch => ErrorCode::INVALID_RECORD,
        NoBatch::Corrupt => ErrorCode::CORRUPT_MESSAGE,
    })?;
    if asked.version < ZSTD && batch.is_zstd() {
        return Err(ErrorCode::UNSUPPORTED_COMPRESSION_TYPE.into());
    }
    if !matches!(acks, -1..=1) {
        return Err(ErrorCode::INVALID_REQUIRED_ACKS.into());
    }
    let led = led_by(world, asked.node, &partition, -1).map_err(|error| {
        let names_leader = error == ErrorCode::NOT_LEADER_OR_FOLLOWER && asked.version >= CURRENT_LEADER;
        let leader = names_leader.then(|| {
            let (leader_id, leader_epoch) = current_leader(world, &partition);
            LeaderIdAndEpoch::default()
                .with_leader_id(leader_id.into())
                .with_leader_epoch(leader_epoch)
        });
        Refusal {
            error,
            leader,
            log_start: None,
        }
    })?;
    let configs = world
        .topic(topic)
        .map_or_else(TopicConfigs::default, |found| found.configs().clone());
    let in_sync = led.in_sync_replicas().len();
    // A partition cannot have more replicas in sync than it has replicas, so Kafka asks for no more than those:
    // the effective minimum of its `Partition`.
    let min_in_sync = usize::try_from(configs.min_insync_replicas(world.configs()).get())
        .unwrap_or(usize::MAX)
        .min(led.replicas().len());
    if acks == ALL_IN_SYNC && in_sync < min_in_sync {
        return Err(Refusal::of_the_log(ErrorCode::NOT_ENOUGH_REPLICAS, led));
    }
    // The log of Kafka reads a batch in this order: where it starts, how large it is, whether it has the checksum of
    // its content, and then its records.
    if !batch.starts_at_zero() {
        return Err(Refusal::of_the_log(ErrorCode::INVALID_RECORD, led));
    }
    let max_message_bytes = usize::try_from(configs.max_message_bytes(world.configs())).unwrap_or(usize::MAX);
    if batch.size() > max_message_bytes {
        return Err(ErrorCode::MESSAGE_TOO_LARGE.into());
    }
    if !batch.is_intact() {
        return Err(ErrorCode::CORRUPT_MESSAGE.into());
    }
    if !batch.is_valid() {
        return Err(Refusal::of_the_log(ErrorCode::INVALID_RECORD, led));
    }
    if batch.is_transactional() {
        return Err(ErrorCode::INVALID_TXN_STATE.into());
    }
    Ok(Checked {
        partition,
        batch,
        log_append_time: configs.message_timestamp_type == TimestampType::LogAppendTime,
    })
}

/// The checks of an idempotent producer: where the batch is a retry of one that the log has, that batch.
///
/// The log remembers the last batches of each producer, as Kafka does. Of those, it counts the ones that are still
/// in the log: a truncated log lost the later ones, and a log that starts after all of them has none of them.
/// A producer that has no batch in the log may start at any sequence number, as Kafka's state of the producers of a
/// partition takes it: that is also a producer whose ID the World never gave out.
///
/// The checks are those of Kafka's `ProducerAppendInfo`, in its order: an epoch older than the one of the last batch
/// is `INVALID_PRODUCER_EPOCH`, a newer epoch starts at the sequence number 0, and a batch of the same epoch follows
/// the last one. A batch out of that order is `OUT_OF_ORDER_SEQUENCE_NUMBER`.
fn retried(world: &World, partition: &TopicPartition, batch: &ProducedBatch) -> Result<Option<Written>, Refusal> {
    let Some(producer) = batch.producer_id() else {
        return Ok(None);
    };
    let epoch = batch.producer_epoch();
    let found = world
        .partition(partition)
        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)?;
    let log = found.log();
    // A producer ID that the World never gave out has no batches, as in Kafka, which does not check the ID.
    let known = world.producers().get(producer);
    let mut batches: Vec<&ProducerBatch> = known
        .map_or(&[][..], |known| known.batches(partition))
        .iter()
        .filter(|appended| appended.base_offset < log.high_watermark())
        .collect();
    if batches.last().is_none_or(|last| last.last_offset < log.log_start()) {
        batches.clear();
    }
    let (first, last) = (batch.first_sequence(), batch.last_sequence());
    if let Some(duplicate) = batches.iter().find(|appended| {
        i16::from(appended.epoch) == epoch && appended.first_sequence == first && appended.last_sequence == last
    }) {
        return Ok(Some((
            duplicate.base_offset,
            Some(duplicate.max_timestamp),
            log.log_start(),
        )));
    }
    if let Some(previous) = batches.last() {
        let last_epoch = i16::from(previous.epoch);
        if epoch < last_epoch {
            return Err(Refusal::of_the_log(ErrorCode::INVALID_PRODUCER_EPOCH, found));
        }
        let in_sequence = if epoch > last_epoch {
            first == 0
        } else {
            follows(previous.last_sequence, first)
        };
        if !in_sequence {
            return Err(Refusal::of_the_log(ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER, found));
        }
    }
    Ok(None)
}

/// Append the batch at the end of the log, and remember it as a batch of its producer.
///
/// A batch whose producer has an epoch that is none is appended and not remembered: nothing follows it in sequence.
fn write(world: &mut World, asked: Asked, checked: Checked) -> Result<Written, Refusal> {
    let Checked {
        partition,
        batch,
        log_append_time,
    } = checked;
    let log_append_time = log_append_time.then(|| millis(utc_at(world, asked.at)));
    let offsets = NonZeroU32::new(batch.offsets()).ok_or(ErrorCode::INVALID_RECORD)?;
    let found = world
        .partition_mut(&partition)
        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)?;
    let stamped = batch.stamped(found.log().high_watermark(), found.leader_epoch(), log_append_time);
    let base_offset = found
        .log_mut()
        .append_stored(offsets, stamped)
        .ok_or(ErrorCode::KAFKA_STORAGE_ERROR)?;
    let log_start = found.log().log_start();
    if let Some((producer, epoch)) = batch.producer() {
        let known = world.producers_mut().get_or_insert(producer);
        let last_offset = base_offset
            .checked_add(u64::from(offsets.get()) - 1)
            .unwrap_or(base_offset);
        known.appended(
            partition,
            ProducerBatch {
                epoch,
                first_sequence: batch.first_sequence(),
                last_sequence: batch.last_sequence(),
                base_offset,
                last_offset,
                max_timestamp: log_append_time.unwrap_or_else(|| batch.max_timestamp()),
            },
        );
    }
    Ok((base_offset, log_append_time, log_start))
}

/// An instant in milliseconds since 1970, as a record carries it.
fn millis(instant: UtcInstant) -> i64 {
    i64::try_from(instant.unix_millis()).unwrap_or(i64::MAX)
}

/// Whether `next` is the sequence number after `last`, which wraps after the highest one to 0.
fn follows(last: i32, next: i32) -> bool {
    next == last.wrapping_add(1) || (last == i32::MAX && next == 0)
}

/// The answer for a partition whose batch the log did not append.
fn refused(index: i32, error: ErrorCode) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_index(index)
        .with_error_code(code(error))
        .with_base_offset(NONE)
        .with_log_append_time_ms(NONE)
        .with_log_start_offset(NONE)
}
