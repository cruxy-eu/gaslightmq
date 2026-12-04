//! `OffsetForLeaderEpoch`: where a leader epoch ends in the log, for a client that checks what it read.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::offset_for_leader_epoch_response::{EpochEndOffset, OffsetForLeaderTopicResult};
use gaslightmq_wire::messages::{OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse};
use gaslightmq_world::World;

use crate::Asked;
use crate::partition::{NONE, code, end_of_epoch, led_by, partition_of, topic_named};

pub(crate) fn offset_for_leader_epoch(
    world: &World,
    asked: Asked,
    request: &OffsetForLeaderEpochRequest,
) -> OffsetForLeaderEpochResponse {
    let topics = request
        .topics
        .iter()
        .map(|topic| {
            let name = topic_named(world, &topic.topic);
            let partitions = topic
                .partitions
                .iter()
                .map(|asked_for| {
                    let answer = EpochEndOffset::default().with_partition(asked_for.partition);
                    let led = name
                        .as_ref()
                        .and_then(|name| partition_of(name, asked_for.partition))
                        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)
                        .and_then(|partition| led_by(world, asked.node, &partition, asked_for.current_leader_epoch));
                    match led {
                        Err(error) => answer
                            .with_error_code(code(error))
                            .with_leader_epoch(-1)
                            .with_end_offset(NONE),
                        Ok(led) => {
                            let end = LeaderEpoch::from_wire(asked_for.leader_epoch)
                                .ok()
                                .flatten()
                                .and_then(|requested| end_of_epoch(led, requested));
                            match end {
                                Some((epoch, offset)) => answer
                                    .with_leader_epoch(i32::from(epoch))
                                    .with_end_offset(i64::from(offset)),
                                None => answer.with_leader_epoch(-1).with_end_offset(NONE),
                            }
                        }
                    }
                })
                .collect();
            OffsetForLeaderTopicResult::default()
                .with_topic(topic.topic.clone())
                .with_partitions(partitions)
        })
        .collect();
    OffsetForLeaderEpochResponse::default().with_topics(topics)
}
