//! A producer appends, and a consumer reads what it appended, at once or after a wait.

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

use crate::support::PartitionRequests;

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;

#[test]
fn a_consumer_reads_what_a_producer_appended() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();

    let first = RecordBatch::new(vec![
        Record::new("order 1").with_key("eu"),
        Record::new("order 2").with_key("us"),
    ]);
    let second = RecordBatch::new(vec![Record::new("order 3").with_key("eu")]);
    let mut base_offsets = Vec::new();
    for batch in [&first, &second] {
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        let produced = log.produce(&mut world, asked, &orders_0.produce(batch.encode()?));
        let partition = &produced.responses[0].partition_responses[0];
        assert_eq!(partition.error_code, 0);
        base_offsets.push(partition.base_offset);
    }
    assert_eq!(base_offsets, [0, 2]);

    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, orders_0.fetch_at(1)) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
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
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let max_wait = Duration::from_millis(500);
    let fetch = orders_0.fetch_at(0).with_max_wait_ms(500).with_min_bytes(1);
    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };

    // Nobody produces: the wait ends after its maximum, with no records.
    let Fetched::Waits(wait) = log.fetch(&mut world, asked, fetch.clone()) else {
        anyhow::bail!("orders/0 is empty, so the Fetch waits");
    };
    assert_eq!(wait.until(), Instant::ZERO + max_wait);
    assert_eq!(wait.partitions().iter().collect::<Vec<_>>(), [&orders_0]);
    let halfway = Instant::ZERO + max_wait / 2;
    let Fetched::Waits(wait) = log.fetch_again(&mut world, wait, halfway) else {
        anyhow::bail!("nothing changed, so the Fetch waits on");
    };
    assert_eq!(wait.until(), Instant::ZERO + max_wait);
    let Fetched::Answer(timed_out) = log.fetch_again(&mut world, wait, Instant::ZERO + max_wait) else {
        anyhow::bail!("the wait is over");
    };
    assert_eq!(timed_out.responses[0].partitions[0].records, Some(Bytes::new()));

    // A producer appends while the consumer waits: the consumer gets the record when it asks again.
    let Fetched::Waits(wait) = log.fetch(&mut world, asked, fetch) else {
        anyhow::bail!("orders/0 is still empty");
    };
    let order = RecordBatch::new(vec![Record::new("order 1")]).encode()?;
    let produce_asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: halfway,
    };
    log.produce(&mut world, produce_asked, &orders_0.produce(order));
    let Fetched::Answer(fetched) = log.fetch_again(&mut world, wait, halfway) else {
        anyhow::bail!("orders/0 has a record now");
    };
    let records = RecordBatch::decode_all(&fetched.responses[0].partitions[0].records.clone().unwrap_or_default())?;
    assert_eq!(records[0].records[0].value, Some(Bytes::from("order 1")));
    Ok(())
}

#[test]
fn a_fetch_takes_whole_batches_up_to_its_limits_and_always_the_first_one() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let batch = RecordBatch::new(vec![Record::new("order")]).encode()?;
    let batch_size = i32::try_from(batch.len())?;
    for _ in 0..3 {
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        log.produce(&mut world, asked, &orders_0.produce(batch.clone()));
    }

    let two_and_a_half = batch_size * 5 / 2;
    let half = batch_size / 2;
    let cases = [
        (
            "a partition limit of two and a half batches",
            orders_0.fetch_at(0).with_max_bytes(two_and_a_half * 2),
            two_and_a_half,
            2,
        ),
        (
            "a response limit of two and a half batches",
            orders_0.fetch_at(0).with_max_bytes(two_and_a_half),
            two_and_a_half * 2,
            2,
        ),
        (
            "limits of half a batch, which still take the first",
            orders_0.fetch_at(0).with_max_bytes(half),
            half,
            1,
        ),
    ];
    for (case, mut fetch, partition_max_bytes, batches) in cases {
        fetch.topics[0].partitions[0].partition_max_bytes = partition_max_bytes;
        let asked = Asked {
            node: broker,
            version: FETCH_V12,
            at: Instant::ZERO,
        };
        let Fetched::Answer(fetched) = log.fetch(&mut world, asked, fetch) else {
            anyhow::bail!("a Fetch that waits for no time does not wait");
        };
        let records = fetched.responses[0].partitions[0].records.clone().unwrap_or_default();
        assert_eq!(records.len(), batch.len() * batches, "{case}");
    }
    Ok(())
}
