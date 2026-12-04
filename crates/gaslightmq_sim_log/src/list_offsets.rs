//! `ListOffsets`: the log start, the end, or the first offset at a time.

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::RecordBatch;
use gaslightmq_wire::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use gaslightmq_wire::messages::{ListOffsetsRequest, ListOffsetsResponse};
use gaslightmq_world::{Log, Partition, Stretch, World};

use crate::Asked;
use crate::batch::StoredHeader;
use crate::partition::{NONE, code, epoch_for_offset, led_by, partition_of, topic_named};

/// The timestamp that asks for the end of the log.
const LATEST: i64 = -1;
/// The timestamp that asks for the log start.
const EARLIEST: i64 = -2;
/// The timestamp that asks for the record with the highest timestamp.
const MAX_TIMESTAMP: i64 = -3;
/// The timestamp that asks for the start of the log on the broker, which is the log start without tiered storage.
const EARLIEST_LOCAL: i64 = -4;
/// The timestamp that asks for the end of the records in tiered storage, which a World does not have.
const LATEST_TIERED: i64 = -5;

/// An offset that a `ListOffsets` finds, with the timestamp and the leader epoch of its record, as far as known.
struct Found {
    timestamp: i64,
    offset: i64,
    leader_epoch: i32,
}

impl Found {
    /// No record answers: Kafka answers with no offset and no timestamp, and no error.
    const NOTHING: Found = Found {
        timestamp: NONE,
        offset: NONE,
        leader_epoch: -1,
    };

    fn at(offset: Offset, leader_epoch: Option<LeaderEpoch>) -> Found {
        Found {
            timestamp: NONE,
            offset: i64::from(offset),
            leader_epoch: LeaderEpoch::to_wire(leader_epoch),
        }
    }
}

pub(crate) fn list_offsets(world: &World, asked: Asked, request: &ListOffsetsRequest) -> ListOffsetsResponse {
    let topics = request
        .topics
        .iter()
        .map(|topic| {
            let name = topic_named(world, &topic.name);
            let partitions = topic
                .partitions
                .iter()
                .map(|asked_for| {
                    let answer =
                        ListOffsetsPartitionResponse::default().with_partition_index(asked_for.partition_index);
                    let partition = name
                        .as_ref()
                        .and_then(|name| partition_of(name, asked_for.partition_index))
                        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)
                        .and_then(|partition| led_by(world, asked.node, &partition, asked_for.current_leader_epoch));
                    let found = match partition {
                        Ok(led) => find(led, asked_for.timestamp),
                        Err(error) => return failed(answer, error),
                    };
                    answer
                        .with_timestamp(found.timestamp)
                        .with_offset(found.offset)
                        .with_leader_epoch(found.leader_epoch)
                })
                .collect();
            ListOffsetsTopicResponse::default()
                .with_name(topic.name.clone())
                .with_partitions(partitions)
        })
        .collect();
    ListOffsetsResponse::default().with_topics(topics)
}

/// The offset that `timestamp` asks for in the log of a partition that the node leads.
fn find(partition: &Partition, timestamp: i64) -> Found {
    let log = partition.log();
    match timestamp {
        LATEST => Found::at(log.high_watermark(), Some(partition.leader_epoch())),
        EARLIEST | EARLIEST_LOCAL => Found::at(log.log_start(), epoch_for_offset(partition, log.log_start())),
        LATEST_TIERED => Found::NOTHING,
        MAX_TIMESTAMP => highest_timestamp(log).unwrap_or(Found::NOTHING),
        _ => first_at(log, timestamp).unwrap_or(Found::NOTHING),
    }
}

/// The first record at or after `timestamp`, from the log start on, as Kafka finds it:
/// the first batch whose highest timestamp reaches it, and the first record in it that does.
fn first_at(log: &Log, timestamp: i64) -> Option<Found> {
    stored(log)
        .filter(|(_, header)| header.max_timestamp >= timestamp)
        .find_map(|(bytes, header)| {
            records(bytes, header)
                .find(|(offset, time)| *time >= timestamp && *offset >= i64::from(log.log_start()))
                .map(|(offset, time)| Found {
                    timestamp: time,
                    offset,
                    leader_epoch: header.leader_epoch,
                })
        })
}

/// The record with the highest timestamp, as Kafka finds it: the first batch with the highest timestamp of all,
/// and the first record in it with that timestamp.
fn highest_timestamp(log: &Log) -> Option<Found> {
    let (bytes, header) = stored(log).fold(None, |highest: Option<(&Bytes, StoredHeader)>, batch| match highest {
        Some(highest) if highest.1.max_timestamp >= batch.1.max_timestamp => Some(highest),
        _ => Some(batch),
    })?;
    records(bytes, header)
        .find(|(_, time)| *time == header.max_timestamp)
        .map(|(offset, time)| Found {
            timestamp: time,
            offset,
            leader_epoch: header.leader_epoch,
        })
}

/// The stored batches of the log that hold a record at or after the log start, with their headers.
fn stored(log: &Log) -> impl Iterator<Item = (&Bytes, StoredHeader)> {
    log.stretches().iter().filter_map(move |stretch| match stretch {
        Stretch::Stored(batch) if batch.next_offset().is_none_or(|next| next > log.log_start()) => {
            StoredHeader::read(batch.bytes()).map(|header| (batch.bytes(), header))
        }
        _ => None,
    })
}

/// The offset and the timestamp of each record of a stored batch.
/// A batch that keeps the time of its append gives every record that time.
fn records(bytes: &Bytes, header: StoredHeader) -> impl Iterator<Item = (i64, i64)> {
    RecordBatch::decode_all(bytes)
        .unwrap_or_default()
        .into_iter()
        .flat_map(|batch| batch.records)
        .filter_map(move |record| {
            let offset = i64::try_from(record.offset?.value()).ok()?;
            let time = if header.log_append_time {
                header.max_timestamp
            } else {
                record.timestamp?
            };
            Some((offset, time))
        })
}

/// The answer for a partition that the node cannot answer for.
fn failed(answer: ListOffsetsPartitionResponse, error: ErrorCode) -> ListOffsetsPartitionResponse {
    answer
        .with_error_code(code(error))
        .with_timestamp(NONE)
        .with_offset(NONE)
        .with_leader_epoch(-1)
}
