//! Fetch: the records of each partition from an offset on, at once or after a wait.

use std::collections::BTreeSet;

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::fetch_request::FetchPartition;
use gaslightmq_wire::messages::fetch_response::{
    EpochEndOffset, FetchableTopicResponse, LeaderIdAndEpoch, PartitionData,
};
use gaslightmq_wire::messages::{FetchRequest, FetchResponse};
use gaslightmq_world::World;

use crate::Asked;
use crate::partition::{NONE, code, current_leader, end_of_epoch, partition_of, read_by, topic_named, topic_with_id};
use crate::records::VirtualTopics;

/// The first version of Fetch that names a topic by its ID.
const TOPIC_IDS: i16 = 13;
/// The first version of Fetch that names the current leader of a partition that the node does not lead.
const CURRENT_LEADER: i16 = 16;
/// The first version of Fetch that a replica which follows the leader serves to a consumer.
const FOLLOWERS_SERVE: i16 = 11;
/// The isolation level of a consumer that reads committed records only.
const READ_COMMITTED: i8 = 1;
/// The epochs of a fetch session that ask for no session, or for a new one: a full Fetch.
const FULL_FETCH: [i32; 2] = [-1, 0];

/// What a Fetch gets: its response, or a wait.
#[derive(Debug, Clone, PartialEq)]
pub enum Fetched {
    /// The response, to send now.
    Answer(FetchResponse),
    /// The Fetch waits for records. Ask [again](crate::ClusterLog::fetch_again) when one of its partitions changed,
    /// and at the instant at which it [wakes](FetchWait::wakes_at).
    Waits(FetchWait),
}

/// A Fetch that waits for records: what it waits for, and until when.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchWait {
    asked: Asked,
    request: FetchRequest,
    until: Instant,
    wakes_at: Instant,
    partitions: BTreeSet<TopicPartition>,
}

impl FetchWait {
    /// The instant at which to ask again, whatever else happens: the next tick at which virtual records arrive in a
    /// partition that the Fetch waits for, or the end of the wait, whichever comes first.
    pub fn wakes_at(&self) -> Instant {
        self.wakes_at
    }

    /// The instant at which the wait ends, and the Fetch gets its response whatever it finds.
    pub fn until(&self) -> Instant {
        self.until
    }

    /// The partitions whose records the Fetch waits for.
    pub fn partitions(&self) -> &BTreeSet<TopicPartition> {
        &self.partitions
    }

    /// The request that waits.
    pub fn request(&self) -> &FetchRequest {
        &self.request
    }

    /// Which node the Fetch arrived at, at which version, and when.
    pub fn asked(&self) -> Asked {
        self.asked
    }
}

pub(crate) fn fetch(topics: &VirtualTopics, world: &World, asked: Asked, request: FetchRequest) -> Fetched {
    let wait = Duration::from_millis(u64::try_from(request.max_wait_ms).unwrap_or(0));
    let until = asked.at.checked_add(wait).unwrap_or(Instant::MAX);
    answer_or_wait(topics, world, asked, request, until, asked.at)
}

pub(crate) fn fetch_again(topics: &VirtualTopics, world: &World, wait: FetchWait, now: Instant) -> Fetched {
    answer_or_wait(topics, world, wait.asked, wait.request, wait.until, now)
}

fn answer_or_wait(
    topics: &VirtualTopics,
    world: &World,
    asked: Asked,
    request: FetchRequest,
    until: Instant,
    now: Instant,
) -> Fetched {
    if !FULL_FETCH.contains(&request.session_epoch) {
        return Fetched::Answer(FetchResponse::default().with_error_code(code(ErrorCode::FETCH_SESSION_ID_NOT_FOUND)));
    }
    let read = read(topics, world, Asked { at: now, ..asked }, &request);
    let enough = usize::try_from(request.min_bytes).map_or(true, |min| read.bytes >= min);
    if now >= until || read.partitions.is_empty() || enough || read.answered_now {
        return Fetched::Answer(
            FetchResponse::default()
                .with_session_id(0)
                .with_responses(read.responses),
        );
    }
    let wakes_at = read
        .partitions
        .iter()
        .filter_map(|partition| topics.next_arrival(world, partition, now))
        .fold(until, Instant::min);
    Fetched::Waits(FetchWait {
        asked,
        request,
        until,
        wakes_at,
        partitions: read.partitions,
    })
}

/// What a Fetch found in every partition that it names.
struct Read {
    responses: Vec<FetchableTopicResponse>,
    /// The bytes of the records that it found.
    bytes: usize,
    /// The partitions that it reads.
    partitions: BTreeSet<TopicPartition>,
    /// Whether a partition answers at once: with an error, or with an epoch at which the log of the client diverges.
    answered_now: bool,
}

fn read(topics: &VirtualTopics, world: &World, asked: Asked, request: &FetchRequest) -> Read {
    let by_id = asked.version >= TOPIC_IDS;
    let mut read = Read {
        responses: Vec::new(),
        bytes: 0,
        partitions: BTreeSet::new(),
        answered_now: false,
    };
    let mut room = usize::try_from(request.max_bytes).unwrap_or(0);
    for topic in &request.topics {
        let name = if by_id {
            topic_with_id(world, topic.topic_id.as_bytes())
        } else {
            topic_named(world, &topic.topic)
        };
        let mut partitions = Vec::new();
        for asked_for in &topic.partitions {
            let data = match &name {
                None if by_id => failed(asked_for.partition, ErrorCode::UNKNOWN_TOPIC_ID),
                None => failed(asked_for.partition, ErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
                Some(name) => {
                    let partition = partition_of(name, asked_for.partition);
                    let found = partition.as_ref().map(|partition| {
                        (
                            partition,
                            read_partition(
                                topics,
                                world,
                                asked,
                                request,
                                partition,
                                asked_for,
                                room,
                                read.bytes == 0,
                            ),
                        )
                    });
                    match found {
                        None => failed(asked_for.partition, ErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
                        Some((partition, found)) => {
                            read.partitions.insert(partition.clone());
                            found
                        }
                    }
                }
            };
            let bytes = data.records.as_ref().map_or(0, Bytes::len);
            read.bytes += bytes;
            room = room.saturating_sub(bytes);
            read.answered_now |= data.error_code != 0 || data.diverging_epoch.epoch >= 0;
            partitions.push(data);
        }
        read.responses.push(
            FetchableTopicResponse::default()
                .with_topic(topic.topic.clone())
                .with_topic_id(topic.topic_id)
                .with_partitions(partitions),
        );
    }
    read
}

/// The records of one partition from the offset that the Fetch asks for, after the checks of a broker of Kafka.
#[expect(
    clippy::too_many_arguments,
    reason = "a partition is read with what the whole Fetch knows"
)]
fn read_partition(
    topics: &VirtualTopics,
    world: &World,
    asked: Asked,
    request: &FetchRequest,
    partition: &TopicPartition,
    asked_for: &FetchPartition,
    room: usize,
    first: bool,
) -> PartitionData {
    let followers_serve = asked.version >= FOLLOWERS_SERVE;
    let led = match read_by(
        world,
        asked.node,
        partition,
        asked_for.current_leader_epoch,
        followers_serve,
    ) {
        Ok(led) => led,
        Err(error) => {
            let data = failed(asked_for.partition, error);
            let names_leader = error == ErrorCode::NOT_LEADER_OR_FOLLOWER || error == ErrorCode::FENCED_LEADER_EPOCH;
            if names_leader && asked.version >= CURRENT_LEADER {
                let (leader_id, leader_epoch) = current_leader(world, partition);
                return data.with_current_leader(
                    LeaderIdAndEpoch::default()
                        .with_leader_id(leader_id.into())
                        .with_leader_epoch(leader_epoch),
                );
            }
            return data;
        }
    };
    let log = led.log();
    let fetched = PartitionData::default()
        .with_partition_index(asked_for.partition)
        .with_high_watermark(i64::from(log.high_watermark()))
        .with_last_stable_offset(i64::from(log.high_watermark()))
        .with_log_start_offset(i64::from(log.log_start()))
        .with_aborted_transactions((request.isolation_level == READ_COMMITTED).then(Vec::new))
        .with_records(Some(Bytes::new()));

    if let Ok(Some(last_fetched)) = LeaderEpoch::from_wire(asked_for.last_fetched_epoch) {
        let Some((epoch, end)) = end_of_epoch(led, last_fetched) else {
            return failed(asked_for.partition, ErrorCode::OFFSET_OUT_OF_RANGE);
        };
        if epoch < last_fetched || i64::from(end) < asked_for.fetch_offset {
            return fetched.with_diverging_epoch(
                EpochEndOffset::default()
                    .with_epoch(i32::from(epoch))
                    .with_end_offset(i64::from(end)),
            );
        }
    }
    let Some(offset) = Offset::from_wire(asked_for.fetch_offset)
        .ok()
        .flatten()
        .filter(|offset| log.log_start() <= *offset && *offset <= log.high_watermark())
    else {
        return failed(asked_for.partition, ErrorCode::OFFSET_OUT_OF_RANGE);
    };
    let limit = usize::try_from(asked_for.partition_max_bytes).unwrap_or(0).min(room);
    // Virtual records that cannot be made are a log that the broker cannot read.
    match topics
        .records(world, partition)
        .map(|records| records.read(offset, limit, first))
    {
        Some(Ok(records)) => fetched.with_records(Some(records)),
        Some(Err(_)) | None => failed(asked_for.partition, ErrorCode::KAFKA_STORAGE_ERROR),
    }
}

/// The answer for a partition that the Fetch cannot read.
///
/// A broker of Kafka refuses a partition that it does not know before it reads anything, and that answer holds an
/// empty list of aborted transactions. An error of the read itself holds none.
fn failed(index: i32, error: ErrorCode) -> PartitionData {
    let unknown = [ErrorCode::UNKNOWN_TOPIC_OR_PARTITION, ErrorCode::UNKNOWN_TOPIC_ID].contains(&error);
    PartitionData::default()
        .with_partition_index(index)
        .with_error_code(code(error))
        .with_high_watermark(NONE)
        .with_last_stable_offset(NONE)
        .with_log_start_offset(NONE)
        .with_aborted_transactions(unknown.then(Vec::new))
        .with_records(Some(Bytes::new()))
}
