//! What a broker checks before it appends a batch, and what it writes into the batch when it does.

use std::num::NonZeroU32;

use bytes::BytesMut;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_incident::Incident;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TimestampType, TopicConfigs, TopicStart, World, WorldStart};

use crate::support::{ALL_IN_SYNC, PartitionRequests};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LEADER_ONLY: i16 = 1;
const NO_OFFSET: i64 = -1;
/// Where the log of a test starts.
const LOG_START: i64 = 0;
/// Where a batch holds its base offset: in its first eight bytes, which its checksum does not cover.
const BASE_OFFSET: std::ops::Range<usize> = 0..8;
/// A base offset that Kafka lets no client write: a client writes 0.
const NOT_THE_BASE_OFFSET_OF_A_CLIENT: i64 = 5;

#[test]
fn a_batch_that_breaks_a_rule_of_the_topic_or_of_the_format_is_refused() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let two = NonZeroU32::new(2).ok_or_else(|| anyhow::anyhow!("two"))?;
    let small = 100;
    let orders_configs = TopicConfigs {
        max_message_bytes: Some(small),
        min_insync_replicas: Some(two),
        ..TopicConfigs::default()
    };
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_nodes([1, 2].map(BrokerId::from))
            .with_topic(
                TopicStart::new(orders, TopicId::new([1; 16])?)
                    .with_replication(two)
                    .with_configs(orders_configs),
            ),
    )?;
    world.apply(
        Incident::BrokerGoesDown {
            broker: BrokerId::from(2),
            failover: false,
        },
        Instant::ZERO,
    )?;
    let log = ClusterLog::new();

    let fits = RecordBatch::new(vec![Record::new("order 1")]).encode()?;
    let too_large = RecordBatch::new(vec![Record::new(vec![b'x'; usize::try_from(small)?])]).encode()?;
    let mut corrupt = BytesMut::from(&fits[..]);
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    let two_batches = [fits.clone(), fits.clone()].concat();
    let unknown_acks = 2;
    let cases = [
        (
            "two batches",
            LEADER_ONLY,
            two_batches.into(),
            ErrorCode::INVALID_RECORD,
            NO_OFFSET,
        ),
        (
            "acks that Kafka does not know",
            unknown_acks,
            fits.clone(),
            ErrorCode::INVALID_REQUIRED_ACKS,
            NO_OFFSET,
        ),
        // The log refuses this one, and Kafka tells where the log starts beside what the log refuses.
        (
            "all in-sync replicas, with one of two in sync",
            ALL_IN_SYNC,
            fits.clone(),
            ErrorCode::NOT_ENOUGH_REPLICAS,
            LOG_START,
        ),
        (
            "a batch over max.message.bytes",
            LEADER_ONLY,
            too_large,
            ErrorCode::MESSAGE_TOO_LARGE,
            NO_OFFSET,
        ),
        (
            "a batch whose checksum does not match",
            LEADER_ONLY,
            corrupt.freeze(),
            ErrorCode::CORRUPT_MESSAGE,
            NO_OFFSET,
        ),
    ];
    for (case, acks, records, expected, expected_log_start) in cases {
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        let produced = log.produce(&mut world, asked, &orders_0.produce_with_acks(acks, records));
        let partition = &produced.responses[0].partition_responses[0];
        assert_eq!(
            (partition.error_code, partition.base_offset, partition.log_start_offset),
            (expected.value(), NO_OFFSET, expected_log_start),
            "{case}"
        );
    }
    assert_eq!(
        world
            .partition(&orders_0)
            .map(|partition| partition.log().high_watermark()),
        Some(Offset::ZERO)
    );
    Ok(())
}

#[test]
fn the_log_reads_where_a_batch_starts_before_its_size_and_its_checksum() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let small = 100;
    let orders_configs = TopicConfigs {
        max_message_bytes: Some(small),
        ..TopicConfigs::default()
    };
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders, TopicId::new([1; 16])?).with_configs(orders_configs)),
    )?;
    let log = ClusterLog::new();

    let fits = RecordBatch::new(vec![Record::new("order 1")]).encode()?;
    let too_large = RecordBatch::new(vec![Record::new(vec![b'x'; usize::try_from(small)?])]).encode()?;
    let mut corrupt = BytesMut::from(&fits[..]);
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    let moved = |batch: &[u8]| {
        let mut moved = BytesMut::from(batch);
        moved[BASE_OFFSET].copy_from_slice(&NOT_THE_BASE_OFFSET_OF_A_CLIENT.to_be_bytes());
        moved.freeze()
    };
    // As in Kafka, a batch that does not start at offset 0 is refused for that, whatever else is wrong with it, and
    // the answer tells where the log starts.
    let cases = [
        ("a batch that fits", moved(&fits)),
        ("a batch over max.message.bytes", moved(&too_large)),
        ("a batch whose checksum does not match", moved(&corrupt)),
    ];
    for (case, records) in cases {
        let asked = Asked {
            node: BrokerId::from(1),
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        let produced = log.produce(&mut world, asked, &orders_0.produce_with_acks(LEADER_ONLY, records));
        let partition = &produced.responses[0].partition_responses[0];
        assert_eq!(
            (partition.error_code, partition.base_offset, partition.log_start_offset),
            (ErrorCode::INVALID_RECORD.value(), NO_OFFSET, LOG_START),
            "{case}"
        );
    }
    Ok(())
}

#[test]
fn a_topic_that_wants_more_replicas_in_sync_than_it_has_replicas_wants_all_that_it_has() -> anyhow::Result<()> {
    let ledger: TopicName = "ledger".parse()?;
    let ledger_0 = ledger.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let two = NonZeroU32::new(2).ok_or_else(|| anyhow::anyhow!("two"))?;
    let wants_two = TopicConfigs {
        min_insync_replicas: Some(two),
        ..TopicConfigs::default()
    };
    // One replica, on the one node of the cluster.
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(ledger, TopicId::new([1; 16])?).with_configs(wants_two)),
    )?;
    let log = ClusterLog::new();
    let entry = RecordBatch::new(vec![Record::new("entry 1")]).encode()?;
    let asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };

    let produced = log.produce(&mut world, asked, &ledger_0.produce_with_acks(ALL_IN_SYNC, entry));

    let partition = &produced.responses[0].partition_responses[0];
    assert_eq!(
        (partition.error_code, partition.base_offset),
        (0, 0),
        "as in Kafka, whose effective minimum is no more than the replicas of the partition"
    );
    Ok(())
}

#[test]
fn the_log_writes_the_offset_and_the_leader_epoch_into_a_batch_and_the_time_of_the_append_when_the_topic_keeps_it()
-> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let append_time = TopicConfigs {
        message_timestamp_type: TimestampType::LogAppendTime,
        ..TopicConfigs::default()
    };
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_topic(TopicStart::new(orders, TopicId::new([1; 16])?).with_configs(append_time));
    let started_at = i64::try_from(start.start.unix_millis())?;
    let mut world = World::new(start)?;
    let log = ClusterLog::new();
    world.apply(
        Incident::LeaderMoves {
            partition: orders_0.clone(),
            to: Some(broker),
        },
        Instant::ZERO,
    )?;

    let produced_at = Instant::ZERO + Duration::from_secs(5);
    let created = 1_000;
    let order = RecordBatch::new(vec![Record::new("order 1").with_timestamp(created)]).encode()?;
    let asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: produced_at,
    };
    let produced = log.produce(&mut world, asked, &orders_0.produce(order));
    assert_eq!(
        produced.responses[0].partition_responses[0].log_append_time_ms,
        started_at + 5_000
    );

    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: produced_at,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, orders_0.fetch_at(0)) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    let records = fetched.responses[0].partitions[0].records.clone().unwrap_or_default();
    // The batch header: the leader epoch at byte 12, after a "leader moves" incident gave the partition epoch 1,
    // and the highest timestamp at byte 35, which is the time of every record of a batch that keeps the time of
    // its append.
    assert_eq!(i32::from_be_bytes(records[12..16].try_into()?), 1);
    assert_eq!(i64::from_be_bytes(records[35..43].try_into()?), started_at + 5_000);
    // The checksum still holds: the batch decodes.
    assert_eq!(RecordBatch::decode_all(&records)?[0].records.len(), 1);
    Ok(())
}
