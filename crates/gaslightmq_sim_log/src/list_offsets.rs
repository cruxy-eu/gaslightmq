//! `ListOffsets`: the log start, the end, or the first offset at a time.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use gaslightmq_wire::messages::{ListOffsetsRequest, ListOffsetsResponse};
use gaslightmq_world::{Partition, World};

use crate::Asked;
use crate::partition::{NONE, code, epoch_for_offset, led_by, partition_of, topic_named};
use crate::records::{PartitionRecords, TimedRecord, VirtualTopics};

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
/// The timestamp that asks for the first offset that waits for its upload to tiered storage, which a World does not
/// have.
const EARLIEST_PENDING_UPLOAD: i64 = -6;

/// The first version of `ListOffsets` whose answer says the leader epoch of the record that it found. An answer
/// of an older version has no such field, and cannot be written with one.
const LEADER_EPOCH_SINCE: i16 = 4;
/// What an answer says in place of a leader epoch that it does not carry.
const NO_LEADER_EPOCH: i32 = -1;

/// The timestamps that ask for an offset of the log itself, each with the first version of `ListOffsets` that knows
/// it, as Kafka's `ReplicaManager` lists them. Another negative timestamp asks for nothing that a broker knows.
const SPECIAL_TIMESTAMPS: [(i64, i16); 6] = [
    (EARLIEST, 1),
    (LATEST, 1),
    (MAX_TIMESTAMP, 7),
    (EARLIEST_LOCAL, 8),
    (LATEST_TIERED, 9),
    (EARLIEST_PENDING_UPLOAD, 11),
];

/// Whether a broker of Kafka refuses `timestamp` at `version` with `UNSUPPORTED_VERSION`: a negative timestamp that
/// is no special one, or a special one that the version does not know yet.
fn is_unsupported(timestamp: i64, version: i16) -> bool {
    timestamp < 0
        && !SPECIAL_TIMESTAMPS
            .iter()
            .any(|(special, since)| *special == timestamp && version >= *since)
}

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
        leader_epoch: NO_LEADER_EPOCH,
    };

    fn at(offset: Offset, leader_epoch: Option<LeaderEpoch>) -> Found {
        Found {
            timestamp: NONE,
            offset: i64::from(offset),
            leader_epoch: LeaderEpoch::to_wire(leader_epoch),
        }
    }
}

pub(crate) fn list_offsets(
    topics: &VirtualTopics,
    world: &World,
    asked: Asked,
    request: &ListOffsetsRequest,
) -> ListOffsetsResponse {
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
                    let Some(partition) = name
                        .as_ref()
                        .and_then(|name| partition_of(name, asked_for.partition_index))
                    else {
                        return failed(answer, ErrorCode::UNKNOWN_TOPIC_OR_PARTITION);
                    };
                    if is_unsupported(asked_for.timestamp, asked.version) {
                        return failed(answer, ErrorCode::UNSUPPORTED_VERSION);
                    }
                    let found = match led_by(world, asked.node, &partition, asked_for.current_leader_epoch) {
                        Ok(led) => find(led, topics.records(world, &partition), asked_for.timestamp),
                        Err(error) => return failed(answer, error),
                    };
                    let leader_epoch = if asked.version >= LEADER_EPOCH_SINCE {
                        found.leader_epoch
                    } else {
                        NO_LEADER_EPOCH
                    };
                    answer
                        .with_timestamp(found.timestamp)
                        .with_offset(found.offset)
                        .with_leader_epoch(leader_epoch)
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
fn find(partition: &Partition, records: Option<PartitionRecords<'_>>, timestamp: i64) -> Found {
    let log = partition.log();
    let found = |record: Option<TimedRecord>| {
        record.map_or(Found::NOTHING, |record| Found {
            timestamp: record.timestamp,
            offset: i64::from(record.offset),
            leader_epoch: record.leader_epoch,
        })
    };
    match timestamp {
        LATEST => Found::at(log.high_watermark(), Some(partition.leader_epoch())),
        EARLIEST | EARLIEST_LOCAL => Found::at(log.log_start(), epoch_for_offset(partition, log.log_start())),
        LATEST_TIERED | EARLIEST_PENDING_UPLOAD => Found::NOTHING,
        MAX_TIMESTAMP => found(records.and_then(|records| records.highest_timestamp())),
        _ => found(records.and_then(|records| records.first_at(timestamp))),
    }
}

/// The answer for a partition that the node cannot answer for.
fn failed(answer: ListOffsetsPartitionResponse, error: ErrorCode) -> ListOffsetsPartitionResponse {
    answer
        .with_error_code(code(error))
        .with_timestamp(NONE)
        .with_offset(NONE)
        .with_leader_epoch(NO_LEADER_EPOCH)
}
