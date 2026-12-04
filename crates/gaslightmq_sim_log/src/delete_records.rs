//! `DeleteRecords`: the log start moves forward, and the records before it are gone.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::delete_records_response::{DeleteRecordsPartitionResult, DeleteRecordsTopicResult};
use gaslightmq_wire::messages::{DeleteRecordsRequest, DeleteRecordsResponse};
use gaslightmq_world::World;

use crate::Asked;
use crate::partition::{NONE, code, led_by, partition_of, topic_named};

/// The offset that asks to delete every record up to the high watermark.
const HIGH_WATERMARK: i64 = -1;

pub(crate) fn delete_records(world: &mut World, asked: Asked, request: &DeleteRecordsRequest) -> DeleteRecordsResponse {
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
                        DeleteRecordsPartitionResult::default().with_partition_index(asked_for.partition_index);
                    match delete(world, asked, name.as_ref(), asked_for.partition_index, asked_for.offset) {
                        Ok(log_start) => answer.with_low_watermark(i64::from(log_start)),
                        Err(error) => answer.with_error_code(code(error)).with_low_watermark(NONE),
                    }
                })
                .collect();
            DeleteRecordsTopicResult::default()
                .with_name(topic.name.clone())
                .with_partitions(partitions)
        })
        .collect();
    DeleteRecordsResponse::default().with_topics(topics)
}

/// Delete the records before `offset` in one partition, and return its log start afterwards.
fn delete(
    world: &mut World,
    asked: Asked,
    topic: Option<&TopicName>,
    partition: i32,
    offset: i64,
) -> Result<Offset, ErrorCode> {
    let partition = topic
        .and_then(|topic| partition_of(topic, partition))
        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)?;
    let high_watermark = led_by(world, asked.node, &partition, -1)?.log().high_watermark();
    let offset = if offset == HIGH_WATERMARK {
        high_watermark
    } else {
        Offset::try_from(offset).map_err(|_| ErrorCode::OFFSET_OUT_OF_RANGE)?
    };
    world
        .partition_mut(&partition)
        .and_then(|found| found.log_mut().delete_records_before(offset))
        .ok_or(ErrorCode::OFFSET_OUT_OF_RANGE)
}
