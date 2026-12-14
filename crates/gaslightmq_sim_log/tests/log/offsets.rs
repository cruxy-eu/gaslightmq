//! Where a consumer may read: the log start, the end, an offset at a time, and offsets outside the log.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::ApiKey;
use gaslightmq_wire::{Api, Record, RecordBatch, Response};
use gaslightmq_world::{TopicStart, World, WorldStart};

use crate::support::PartitionRequests;

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LIST_OFFSETS_V9: i16 = 9;
/// The versions of `ListOffsets` whose answer has no leader epoch, and the first one whose answer has it. Clients of
/// librdkafka before 1.9 ask with the first of them.
const LIST_OFFSETS_WITHOUT_A_LEADER_EPOCH: [i16; 3] = [1, 2, 3];
const LIST_OFFSETS_V4: i16 = 4;
const DELETE_RECORDS_V2: i16 = 2;
const OFFSET_OUT_OF_RANGE: i16 = ErrorCode::OFFSET_OUT_OF_RANGE.value();

const LATEST: i64 = -1;
const EARLIEST: i64 = -2;
const MAX_TIMESTAMP: i64 = -3;
const NO_OFFSET: i64 = -1;
const NO_TIMESTAMP: i64 = -1;
const NO_LEADER_EPOCH: i32 = -1;
/// The leader epoch of a partition of a World that just started.
const FIRST_LEADER_EPOCH: i32 = 0;
/// The correlation ID of the response that a test writes.
const CORRELATION_ID: i32 = 7;

#[test]
fn list_offsets_finds_the_log_start_the_end_and_the_first_offset_at_a_time() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    // Three batches of one record each, at the times 1000, 3000 and 2000.
    for (order, time) in [("order 1", 1_000), ("order 2", 3_000), ("order 3", 2_000)] {
        let batch = RecordBatch::new(vec![Record::new(order).with_timestamp(time)]).encode()?;
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        log.produce(&mut world, asked, &orders_0.produce(batch));
    }

    let request = orders_0.list_offsets(&[EARLIEST, LATEST, MAX_TIMESTAMP, 0, 1_500, 2_000, 3_001]);
    let asked = Asked {
        node: broker,
        version: LIST_OFFSETS_V9,
        at: Instant::ZERO,
    };
    let found: Vec<(i16, i64, i64, i32)> = log.list_offsets(&mut world, asked, &request).topics[0]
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
fn an_answer_of_a_version_without_a_leader_epoch_carries_none_and_is_written_at_that_version() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let batch = RecordBatch::new(vec![Record::new("order 1").with_timestamp(1_000)]).encode()?;
    let produced = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    log.produce(&mut world, produced, &orders_0.produce(batch));
    // The log start, the end, and the first record at a time: each has a leader epoch in the log.
    let request = orders_0.list_offsets(&[EARLIEST, LATEST, 0]);
    let mut epochs_at = |version: i16| -> anyhow::Result<Vec<i32>> {
        let asked = Asked {
            node: broker,
            version,
            at: Instant::ZERO,
        };
        let answer = log.list_offsets(&mut world, asked, &request);
        // A response with a field that its version does not have cannot be written, and the client is cut off.
        Response::new(Api::new(ApiKey::ListOffsets, version), CORRELATION_ID, &answer)?;
        Ok(answer.topics[0]
            .partitions
            .iter()
            .map(|partition| partition.leader_epoch)
            .collect())
    };

    for version in LIST_OFFSETS_WITHOUT_A_LEADER_EPOCH {
        assert_eq!(epochs_at(version)?, [NO_LEADER_EPOCH; 3], "v{version}");
    }
    assert_eq!(epochs_at(LIST_OFFSETS_V4)?, [FIRST_LEADER_EPOCH; 3]);
    Ok(())
}

#[test]
fn a_fetch_outside_the_log_is_out_of_range() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let three_orders = RecordBatch::new(vec![
        Record::new("order 1"),
        Record::new("order 2"),
        Record::new("order 3"),
    ]);
    let asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    log.produce(&mut world, asked, &orders_0.produce(three_orders.encode()?));

    let mut answers = Vec::new();
    for offset in [0, 3, 4] {
        let asked = Asked {
            node: broker,
            version: FETCH_V12,
            at: Instant::ZERO,
        };
        let Fetched::Answer(fetched) = log.fetch(&mut world, asked, orders_0.fetch_at(offset)) else {
            anyhow::bail!("a Fetch that waits for no time does not wait");
        };
        let partition = &fetched.responses[0].partitions[0];
        answers.push((offset, partition.error_code, partition.high_watermark));
    }
    // Offset 3 is the end of the log: a consumer there reads nothing yet, and no error.
    assert_eq!(answers, [(0, 0, 3), (3, 0, 3), (4, OFFSET_OUT_OF_RANGE, NO_OFFSET)]);
    Ok(())
}

#[test]
fn delete_records_moves_the_log_start_forward_and_never_beyond_the_end() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let three_orders = RecordBatch::new(vec![
        Record::new("order 1"),
        Record::new("order 2"),
        Record::new("order 3"),
    ]);
    let asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    log.produce(&mut world, asked, &orders_0.produce(three_orders.encode()?));

    let mut low_watermarks = Vec::new();
    for offset in [2, 1, 4] {
        let asked = Asked {
            node: broker,
            version: DELETE_RECORDS_V2,
            at: Instant::ZERO,
        };
        let deleted = log.delete_records(&mut world, asked, &orders_0.delete_records_before(offset));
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

    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, orders_0.fetch_at(0)) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    assert_eq!(fetched.responses[0].partitions[0].error_code, OFFSET_OUT_OF_RANGE);
    Ok(())
}
