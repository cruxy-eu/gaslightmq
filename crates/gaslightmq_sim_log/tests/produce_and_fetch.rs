//! A producer appends, and a consumer reads what it appended, at once or after a wait.

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{FetchRequest, ProduceRequest};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const ALL_IN_SYNC: i16 = -1;
const ONE_MEBIBYTE: i32 = 1 << 20;

#[test]
fn a_consumer_reads_what_a_producer_appended() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let orders_on_the_wire = StrBytes::from_string(orders.to_string());

    let first = RecordBatch::new(vec![
        Record::new("order 1").with_key("eu"),
        Record::new("order 2").with_key("us"),
    ]);
    let second = RecordBatch::new(vec![Record::new("order 3").with_key("eu")]);
    let mut base_offsets = Vec::new();
    for batch in [&first, &second] {
        let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(orders_on_the_wire.clone().into())
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch.encode()?)),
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
        assert_eq!(partition.error_code, 0);
        base_offsets.push(partition.base_offset);
    }
    assert_eq!(base_offsets, [0, 2]);

    let fetch = FetchRequest::default()
        .with_max_wait_ms(500)
        .with_min_bytes(1)
        .with_max_bytes(ONE_MEBIBYTE)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(orders_on_the_wire.into())
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(1)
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
        anyhow::bail!("orders/0 has records, so the Fetch does not wait");
    };

    let partition = &fetched.responses[0].partitions[0];
    assert_eq!(
        (
            partition.error_code,
            partition.high_watermark,
            partition.log_start_offset
        ),
        (0, 3, 0)
    );
    // The Fetch asks for offset 1, and gets the whole batch that holds it, from offset 0 on.
    let read: Vec<(Option<u64>, Option<Bytes>)> =
        RecordBatch::decode_all(&partition.records.clone().unwrap_or_default())?
            .into_iter()
            .flat_map(|batch| batch.records)
            .map(|record| (record.offset.map(|offset| offset.value()), record.value))
            .collect();
    assert_eq!(
        read,
        [
            (Some(0), Some(Bytes::from("order 1"))),
            (Some(1), Some(Bytes::from("order 2"))),
            (Some(2), Some(Bytes::from("order 3"))),
        ]
    );
    Ok(())
}

#[test]
fn a_consumer_at_the_end_waits_until_a_producer_appends_or_its_wait_ends() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let orders_on_the_wire = StrBytes::from_string(orders.to_string());
    let max_wait = Duration::from_millis(500);
    let fetch = FetchRequest::default()
        .with_max_wait_ms(500)
        .with_min_bytes(1)
        .with_max_bytes(ONE_MEBIBYTE)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(orders_on_the_wire.clone().into())
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(ONE_MEBIBYTE),
                ]),
        ]);
    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };

    // Nobody produces: the wait ends after its maximum, with no records.
    let Fetched::Waits(wait) = log.fetch(&world, asked, fetch.clone()) else {
        anyhow::bail!("orders/0 is empty, so the Fetch waits");
    };
    assert_eq!(wait.until(), Instant::ZERO + max_wait);
    assert_eq!(wait.partitions().iter().collect::<Vec<_>>(), [&orders_0]);
    let halfway = Instant::ZERO + max_wait / 2;
    let Fetched::Waits(wait) = log.fetch_again(&world, wait, halfway) else {
        anyhow::bail!("nothing changed, so the Fetch waits on");
    };
    assert_eq!(wait.until(), Instant::ZERO + max_wait);
    let Fetched::Answer(timed_out) = log.fetch_again(&world, wait, Instant::ZERO + max_wait) else {
        anyhow::bail!("the wait is over");
    };
    assert_eq!(timed_out.responses[0].partitions[0].records, Some(Bytes::new()));

    // A producer appends while the consumer waits: the consumer gets the record when it asks again.
    let Fetched::Waits(wait) = log.fetch(&world, asked, fetch) else {
        anyhow::bail!("orders/0 is still empty");
    };
    let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(orders_on_the_wire.into())
            .with_partition_data(vec![
                PartitionProduceData::default()
                    .with_index(0)
                    .with_records(Some(RecordBatch::new(vec![Record::new("order 1")]).encode()?)),
            ]),
    ]);
    log.produce(
        &mut world,
        Asked {
            node: broker,
            version: PRODUCE_V11,
            at: halfway,
        },
        &produce,
    );
    let Fetched::Answer(fetched) = log.fetch_again(&world, wait, halfway) else {
        anyhow::bail!("orders/0 has a record now");
    };
    let records = RecordBatch::decode_all(&fetched.responses[0].partitions[0].records.clone().unwrap_or_default())?;
    assert_eq!(records[0].records[0].value, Some(Bytes::from("order 1")));
    Ok(())
}
