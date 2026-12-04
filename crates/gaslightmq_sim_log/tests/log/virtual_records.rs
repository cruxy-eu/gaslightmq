//! Virtual records in the log: existing ones that nobody produced, arriving ones with the clock,
//! and produced records among them.

use std::num::NonZeroU64;

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant, UtcInstant};
use gaslightmq_incident::{Incident, PartitionCount, RecordCount};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_virtual_log::Rate;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicRecords, TopicStart, World, WorldStart};

use crate::support::{ExampleTwo, FetchSteps, PartitionRequests};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LIST_OFFSETS_V9: i16 = 9;

/// A record as a consumer reads it: its offset, its timestamp and its value.
type ReadRecord = (Option<u64>, Option<i64>, Option<Bytes>);

#[test]
fn a_consumer_reads_the_golden_records_of_example_02_at_offset_thirty_million() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let orders_start = TopicStart::new(orders, TopicId::new([1; 16])?)
        .with_partitions(PartitionCount::new(3)?)
        .with_records(TopicRecords::Virtual {
            existing: ExampleTwo::EXISTING,
        });
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .starting_at(UtcInstant::new(ExampleTwo::START)?)
            .with_topic(orders_start),
    )?;
    let log = ClusterLog::new().with_virtual_topic(ExampleTwo::orders());

    // A limit of one byte still takes the first batch: the one that holds offset 30 000 001.
    let fetch = orders_0.fetch_at(30_000_001).at_most(1);
    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, fetch) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    let partition = &fetched.responses[0].partitions[0];
    assert_eq!((partition.error_code, partition.high_watermark), (0, 33_333_334));

    let batches = RecordBatch::decode_all(&partition.records.clone().unwrap_or_default())?;
    assert_eq!(batches.len(), 1);
    let read: Vec<(Option<u64>, Option<Bytes>, Option<Bytes>)> = batches[0].records[..3]
        .iter()
        .map(|record| {
            (
                record.offset.map(|offset| offset.value()),
                record.key.clone(),
                record.value.clone(),
            )
        })
        .collect();
    let golden = |offset: u64, key: &'static str, value: &'static str| {
        (Some(offset), Some(Bytes::from(key)), Some(Bytes::from(value)))
    };
    assert_eq!(
        read,
        [
            golden(
                30_000_000,
                "order-90000000",
                r#"{"id":"order-90000000","customer":"globex","amount":233,"placed_at":1757225601000}"#
            ),
            golden(
                30_000_001,
                "order-90000003",
                r#"{"id":"order-90000003","customer":"initech","amount":204,"placed_at":1757225604000}"#
            ),
            golden(
                30_000_002,
                "order-90000006",
                r#"{"id":"order-90000006","customer":"acme","amount":86,"placed_at":1757225607000}"#
            ),
        ]
    );

    // The record at 30 000 000 has the time 1757225601000, and the next one three seconds later.
    let request = orders_0.list_offsets(&[1_757_225_601_000, 1_757_225_601_001]);
    let asked = Asked {
        node: broker,
        version: LIST_OFFSETS_V9,
        at: Instant::ZERO,
    };
    let found: Vec<(i64, i64)> = log.list_offsets(&mut world, asked, &request).topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.offset, partition.timestamp))
        .collect();
    assert_eq!(
        found,
        [(30_000_000, 1_757_225_601_000), (30_000_001, 1_757_225_604_000)]
    );
    Ok(())
}

#[test]
fn a_consumer_at_the_end_wakes_at_the_tick_at_which_arriving_records_are_there() -> anyhow::Result<()> {
    let clicks: TopicName = "clicks".parse()?;
    let clicks_0 = clicks.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let fifty_a_second = Rate::per_second(NonZeroU64::new(50).ok_or_else(|| anyhow::anyhow!("fifty"))?);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .starting_at(UtcInstant::new(ExampleTwo::START)?)
            .with_topic(
                TopicStart::new(clicks, TopicId::new([2; 16])?).with_records(TopicRecords::Virtual { existing: 0 }),
            ),
    )?;
    let log = ClusterLog::new().with_virtual_topic(ExampleTwo::clicks(fifty_a_second));

    // A record arrives every 20 milliseconds, and the records of each 100 milliseconds form a batch at the next tick.
    let fetch = clicks_0.fetch_at(0).with_max_wait_ms(500).with_min_bytes(1);
    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: Instant::ZERO,
    };
    let Fetched::Waits(wait) = log.fetch(&mut world, asked, fetch) else {
        anyhow::bail!("no record has arrived at the start");
    };
    let first_tick = Instant::ZERO + Duration::from_millis(100);
    assert_eq!(
        (wait.wakes_at(), wait.until()),
        (first_tick, Instant::ZERO + Duration::from_millis(500))
    );

    let Fetched::Answer(fetched) = log.fetch_again(&mut world, wait, first_tick) else {
        anyhow::bail!("five records are there at the first tick");
    };
    let partition = &fetched.responses[0].partitions[0];
    assert_eq!(partition.high_watermark, 5);
    let read: Vec<(Option<u64>, Option<i64>)> =
        RecordBatch::decode_all(&partition.records.clone().unwrap_or_default())?
            .into_iter()
            .flat_map(|batch| batch.records)
            .map(|record| (record.offset.map(|offset| offset.value()), record.timestamp))
            .collect();
    let start = i64::try_from(ExampleTwo::START)?;
    let arrived = |offset: u64, after: i64| (Some(offset), Some(start + after));
    assert_eq!(
        read,
        [
            arrived(0, 20),
            arrived(1, 40),
            arrived(2, 60),
            arrived(3, 80),
            arrived(4, 100)
        ]
    );
    Ok(())
}

/// world.md § Producing to a topic with virtual records: "A produced batch goes to the end of its partition.
/// It takes the offsets after every batch that is there at that moment.
/// The arriving records of the next tick take the offsets after it."
/// And: "A virtual record keeps its values from its offset, and its time from its arrival."
#[test]
fn a_produced_record_lies_between_the_arriving_batches_and_keeps_its_place() -> anyhow::Result<()> {
    let clicks: TopicName = "clicks".parse()?;
    let clicks_0 = clicks.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let fifty_a_second = Rate::per_second(NonZeroU64::new(50).ok_or_else(|| anyhow::anyhow!("fifty"))?);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .starting_at(UtcInstant::new(ExampleTwo::START)?)
            .with_topic(
                TopicStart::new(clicks, TopicId::new([2; 16])?).with_records(TopicRecords::Virtual { existing: 0 }),
            ),
    )?;
    let log = ClusterLog::new().with_virtual_topic(ExampleTwo::clicks(fifty_a_second));
    let start = i64::try_from(ExampleTwo::START)?;

    // At 150 ms, the batch of the first tick is there, at offsets 0 to 4: the produced record takes offset 5.
    let mine = RecordBatch::new(vec![Record::new("my click").with_timestamp(start + 105)]).encode()?;
    let asked = Asked {
        node: broker,
        version: PRODUCE_V11,
        at: Instant::ZERO + Duration::from_millis(150),
    };
    let produced = log.produce(&mut world, asked, &clicks_0.produce(mine));
    assert_eq!(produced.responses[0].partition_responses[0].base_offset, 5);

    // The batch of the second tick takes the offsets after it: 6 to 10, with the values of those offsets.
    let later = Instant::ZERO + Duration::from_millis(250);
    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: later,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, clicks_0.fetch_at(0)) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    let read: Vec<(Option<u64>, Option<Bytes>)> =
        RecordBatch::decode_all(&fetched.responses[0].partitions[0].records.clone().unwrap_or_default())?
            .into_iter()
            .flat_map(|batch| batch.records)
            .map(|record| (record.offset.map(|offset| offset.value()), record.value))
            .collect();
    let click = |offset: u64| (Some(offset), Some(Bytes::from(format!(r#"{{"id":"click-{offset}"}}"#))));
    let mut expected: Vec<(Option<u64>, Option<Bytes>)> = (0..5).map(click).collect();
    expected.push((Some(5), Some(Bytes::from("my click"))));
    expected.extend((6..11).map(click));
    assert_eq!(read, expected);

    // The first record at 110 ms is the sixth arriving record, at 120 ms: the produced record at 105 ms is earlier.
    let asked = Asked {
        node: broker,
        version: LIST_OFFSETS_V9,
        at: later,
    };
    let listed = log.list_offsets(&mut world, asked, &clicks_0.list_offsets(&[start + 110]));
    let partition = &listed.topics[0].partitions[0];
    assert_eq!((partition.offset, partition.timestamp), (6, start + 120));
    Ok(())
}

#[test]
fn records_that_an_incident_appends_form_one_batch_and_a_truncated_log_takes_the_next_arriving_ones()
-> anyhow::Result<()> {
    let clicks: TopicName = "clicks".parse()?;
    let clicks_0 = clicks.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let fifty_a_second = Rate::per_second(NonZeroU64::new(50).ok_or_else(|| anyhow::anyhow!("fifty"))?);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .starting_at(UtcInstant::new(ExampleTwo::START)?)
            .with_topic(
                TopicStart::new(clicks, TopicId::new([2; 16])?).with_records(TopicRecords::Virtual { existing: 0 }),
            ),
    )?;
    let log = ClusterLog::new().with_virtual_topic(ExampleTwo::clicks(fifty_a_second));
    let start = i64::try_from(ExampleTwo::START)?;
    let at = |millis: u64| Instant::ZERO + Duration::from_millis(millis);

    // At 250 ms, ten records are there. Twenty more arrive at once, at offsets 10 to 29, with the time of the incident.
    log.arrive(&mut world, at(250));
    let twenty = Incident::RecordsAppended {
        partition: clicks_0.clone(),
        count: RecordCount::new(20)?,
    };
    world.apply(twenty, at(250))?;
    // At 700 ms, the clock catches up with them: the records after them arrive at offsets 30 to 34.
    // Then the log loses offset 12 on, and the records of the next tick take the offsets from 12 on.
    log.arrive(&mut world, at(700));
    world.apply(
        Incident::LogTruncated {
            partition: clicks_0.clone(),
            to: Offset::from(12),
        },
        at(700),
    )?;

    let asked = Asked {
        node: broker,
        version: FETCH_V12,
        at: at(800),
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, clicks_0.fetch_at(10)) else {
        anyhow::bail!("a Fetch that waits for no time does not wait");
    };
    let batches = RecordBatch::decode_all(&fetched.responses[0].partitions[0].records.clone().unwrap_or_default())?;
    let read: Vec<Vec<ReadRecord>> = batches
        .into_iter()
        .map(|batch| {
            batch
                .records
                .into_iter()
                .map(|record| {
                    (
                        record.offset.map(|offset| offset.value()),
                        record.timestamp,
                        record.value,
                    )
                })
                .collect()
        })
        .collect();
    let click = |offset: u64, after: i64| {
        (
            Some(offset),
            Some(start + after),
            Some(Bytes::from(format!(r#"{{"id":"click-{offset}"}}"#))),
        )
    };
    assert_eq!(
        read,
        [
            // What is left of the batch of the incident.
            vec![click(10, 250), click(11, 250)],
            // Arriving records 35 to 39 of the partition, at the values of offsets 12 to 16 and their own times.
            vec![
                click(12, 720),
                click(13, 740),
                click(14, 760),
                click(15, 780),
                click(16, 800)
            ],
        ]
    );
    Ok(())
}
