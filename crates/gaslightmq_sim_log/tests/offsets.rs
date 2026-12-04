//! Where a consumer may read: the log start, the end, an offset at a time, and offsets outside the log.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{DeleteRecordsRequest, FetchRequest, ListOffsetsRequest, ProduceRequest};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LIST_OFFSETS_V9: i16 = 9;
const DELETE_RECORDS_V2: i16 = 2;
const ALL_IN_SYNC: i16 = -1;
const ONE_MEBIBYTE: i32 = 1 << 20;
const OFFSET_OUT_OF_RANGE: i16 = ErrorCode::OFFSET_OUT_OF_RANGE.value();

const LATEST: i64 = -1;
const EARLIEST: i64 = -2;
const MAX_TIMESTAMP: i64 = -3;
const NO_OFFSET: i64 = -1;
const NO_TIMESTAMP: i64 = -1;

#[test]
fn list_offsets_finds_the_log_start_the_end_and_the_first_offset_at_a_time() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    // Three batches of one record each, at the times 1000, 3000 and 2000.
    for (order, time) in [("order 1", 1_000), ("order 2", 3_000), ("order 3", 2_000)] {
        let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                    RecordBatch::new(vec![Record::new(order).with_timestamp(time)]).encode()?,
                ))]),
        ]);
        log.produce(
            &mut world,
            Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO,
            },
            &produce,
        );
    }

    let asked_for = [EARLIEST, LATEST, MAX_TIMESTAMP, 0, 1_500, 2_000, 3_001];
    let request = ListOffsetsRequest::default().with_topics(vec![
        ListOffsetsTopic::default()
            .with_name(StrBytes::from_string(orders.to_string()).into())
            .with_partitions(
                asked_for
                    .iter()
                    .map(|timestamp| {
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(*timestamp)
                    })
                    .collect(),
            ),
    ]);
    let listed = log.list_offsets(
        &world,
        Asked {
            node: broker,
            version: LIST_OFFSETS_V9,
            at: Instant::ZERO,
        },
        &request,
    );

    let found: Vec<(i16, i64, i64, i32)> = listed.topics[0]
        .partitions
        .iter()
        .map(|partition| {
            (
                partition.error_code,
                partition.offset,
                partition.timestamp,
                partition.leader_epoch,
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (0, 0, NO_TIMESTAMP, 0),
            (0, 3, NO_TIMESTAMP, 0),
            // The record with the highest timestamp is the second one.
            (0, 1, 3_000, 0),
            (0, 0, 1_000, 0),
            // The first record at 1500 or later is the second one, at 3000: offsets follow the log, not the clock.
            (0, 1, 3_000, 0),
            (0, 1, 3_000, 0),
            (0, NO_OFFSET, NO_TIMESTAMP, -1),
        ]
    );
    Ok(())
}

#[test]
fn a_fetch_outside_the_log_is_out_of_range() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    // Three batches of one record each, at the times 1000, 3000 and 2000.
    for (order, time) in [("order 1", 1_000), ("order 2", 3_000), ("order 3", 2_000)] {
        let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                    RecordBatch::new(vec![Record::new(order).with_timestamp(time)]).encode()?,
                ))]),
        ]);
        log.produce(
            &mut world,
            Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO,
            },
            &produce,
        );
    }

    let fetch_at = |offset: i64| {
        FetchRequest::default().with_max_bytes(ONE_MEBIBYTE).with_topics(vec![
            FetchTopic::default()
                .with_topic(StrBytes::from_string(orders.to_string()).into())
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(offset)
                        .with_partition_max_bytes(ONE_MEBIBYTE),
                ]),
        ])
    };
    let mut errors = Vec::new();
    for offset in [0, 3, 4] {
        let Fetched::Answer(fetched) = log.fetch(
            &world,
            Asked {
                node: broker,
                version: FETCH_V12,
                at: Instant::ZERO,
            },
            fetch_at(offset),
        ) else {
            anyhow::bail!("a Fetch that waits for no time does not wait");
        };
        let partition = &fetched.responses[0].partitions[0];
        errors.push((offset, partition.error_code, partition.high_watermark));
    }
    // Offset 3 is the end of the log: a consumer there reads nothing yet, and no error.
    assert_eq!(errors, [(0, 0, 3), (3, 0, 3), (4, OFFSET_OUT_OF_RANGE, NO_OFFSET)]);
    Ok(())
}

#[test]
fn delete_records_moves_the_log_start_forward_and_never_beyond_the_end() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    // Three batches of one record each, at the times 1000, 3000 and 2000.
    for (order, time) in [("order 1", 1_000), ("order 2", 3_000), ("order 3", 2_000)] {
        let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                    RecordBatch::new(vec![Record::new(order).with_timestamp(time)]).encode()?,
                ))]),
        ]);
        log.produce(
            &mut world,
            Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO,
            },
            &produce,
        );
    }
    let asked = Asked {
        node: broker,
        version: DELETE_RECORDS_V2,
        at: Instant::ZERO,
    };

    let mut low_watermarks = Vec::new();
    for offset in [2, 1, 4] {
        let request = DeleteRecordsRequest::default().with_topics(vec![
            DeleteRecordsTopic::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partitions(vec![
                    DeleteRecordsPartition::default()
                        .with_partition_index(0)
                        .with_offset(offset),
                ]),
        ]);
        let deleted = log.delete_records(&mut world, asked, &request);
        let partition = &deleted.topics[0].partitions[0];
        low_watermarks.push((offset, partition.error_code, partition.low_watermark));
    }
    // An offset before the log start leaves it where it is, and one beyond the end is out of range.
    assert_eq!(
        low_watermarks,
        [(2, 0, 2), (1, 0, 2), (4, OFFSET_OUT_OF_RANGE, NO_OFFSET)]
    );
    assert_eq!(
        world.partition(&orders_0).map(|partition| partition.log().log_start()),
        Some(Offset::from(2))
    );

    let fetch = FetchRequest::default().with_max_bytes(ONE_MEBIBYTE).with_topics(vec![
        FetchTopic::default()
            .with_topic(StrBytes::from_string(orders.to_string()).into())
            .with_partitions(vec![
                FetchPartition::default()
                    .with_partition(0)
                    .with_fetch_offset(0)
                    .with_partition_max_bytes(ONE_MEBIBYTE),
            ]),
    ]);
    let Fetched::Answer(fetched) = log.fetch(
        &world,
        Asked {
            node: broker,
            version: FETCH_V12,
            at: Instant::ZERO,
        },
        fetch,
    ) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    assert_eq!(fetched.responses[0].partitions[0].error_code, OFFSET_OUT_OF_RANGE);
    Ok(())
}
