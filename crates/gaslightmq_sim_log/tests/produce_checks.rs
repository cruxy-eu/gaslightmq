//! What a broker checks before it appends a batch, and what it writes into the batch when it does.

use std::num::NonZeroU32;

use bytes::BytesMut;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_incident::Incident;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{FetchRequest, ProduceRequest};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TimestampType, TopicConfigs, TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const ALL_IN_SYNC: i16 = -1;
const LEADER_ONLY: i16 = 1;
const ONE_MEBIBYTE: i32 = 1 << 20;

#[test]
fn a_batch_that_breaks_a_rule_of_the_topic_or_of_the_format_is_refused() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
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
                TopicStart::new(orders.clone(), TopicId::new([1; 16])?)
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
    let cases = [
        (
            "two batches",
            LEADER_ONLY,
            two_batches.into(),
            ErrorCode::INVALID_RECORD,
        ),
        (
            "acks that Kafka does not know",
            2,
            fits.clone(),
            ErrorCode::INVALID_REQUIRED_ACKS,
        ),
        (
            "all in-sync replicas, with one of two in sync",
            ALL_IN_SYNC,
            fits.clone(),
            ErrorCode::NOT_ENOUGH_REPLICAS,
        ),
        (
            "a batch over max.message.bytes",
            LEADER_ONLY,
            too_large,
            ErrorCode::MESSAGE_TOO_LARGE,
        ),
        (
            "a batch whose checksum does not match",
            LEADER_ONLY,
            corrupt.freeze(),
            ErrorCode::CORRUPT_MESSAGE,
        ),
    ];
    for (case, acks, records, expected) in cases {
        let produce = ProduceRequest::default().with_acks(acks).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(records)),
                ]),
        ]);
        let produced = log.produce(
            &mut world,
            Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO,
            },
            &produce,
        );
        let partition = &produced.responses[0].partition_responses[0];
        assert_eq!(
            (partition.error_code, partition.base_offset),
            (expected.value(), -1),
            "{case}"
        );
    }
    let orders_0 = orders.partition(PartitionNumber::from(0));
    assert_eq!(
        world
            .partition(&orders_0)
            .map(|partition| partition.log().high_watermark()),
        Some(Offset::ZERO)
    );
    Ok(())
}

#[test]
fn the_log_writes_the_offset_and_the_leader_epoch_into_a_batch_and_the_time_of_the_append_when_the_topic_keeps_it()
-> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let broker = BrokerId::from(1);
    let append_time = TopicConfigs {
        message_timestamp_type: TimestampType::LogAppendTime,
        ..TopicConfigs::default()
    };
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?).with_configs(append_time));
    let started_at = i64::try_from(start.start.unix_millis())?;
    let mut world = World::new(start)?;
    let log = ClusterLog::new();
    let orders_0 = orders.partition(PartitionNumber::from(0));
    world.apply(
        Incident::LeaderMoves {
            partition: orders_0,
            to: Some(broker),
        },
        Instant::ZERO,
    )?;

    let produced_at = Instant::ZERO + Duration::from_secs(5);
    let created = 1_000;
    let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(StrBytes::from_string(orders.to_string()).into())
            .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                RecordBatch::new(vec![Record::new("order 1").with_timestamp(created)]).encode()?,
            ))]),
    ]);
    let produced = log.produce(
        &mut world,
        Asked {
            node: broker,
            version: PRODUCE_V11,
            at: produced_at,
        },
        &produce,
    );
    let partition = &produced.responses[0].partition_responses[0];
    assert_eq!(partition.log_append_time_ms, started_at + 5_000);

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
            at: produced_at,
        },
        fetch,
    ) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    let records = fetched.responses[0].partitions[0].records.clone().unwrap_or_default();
    // The batch header: the leader epoch at byte 12, after a "leader moves" incident gave the partition epoch 1,
    // and the highest timestamp at byte 35, which is the time of every record of a batch that keeps the time of its append.
    assert_eq!(i32::from_be_bytes(records[12..16].try_into()?), 1);
    assert_eq!(i64::from_be_bytes(records[35..43].try_into()?), started_at + 5_000);
    // The checksum still holds: the batch decodes.
    assert_eq!(RecordBatch::decode_all(&records)?[0].records.len(), 1);
    Ok(())
}
