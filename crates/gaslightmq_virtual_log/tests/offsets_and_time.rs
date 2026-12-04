//! Offsets and time, and batches, of `world.md` § Virtual records.

use std::num::{NonZeroU32, NonZeroU64};

use gaslightmq_clock::{Duration, Instant, TimeSpan, UtcInstant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::{
    BatchSize, Linger, Lists, Rate, RecordValues, Seed, Template, VirtualRecords, VirtualTopic, VirtualTopicError,
    WorldTopic,
};
use gaslightmq_wire::RecordBatch;
use proptest::prelude::*;
use proptest::test_runner::FileFailurePersistence;

/// `2026-01-01T00:00:00Z`.
const START: u64 = 1_767_225_600_000;

fn topic(partitions: u16, records: &VirtualRecords, batch: BatchSize) -> Result<VirtualTopic, VirtualTopicError> {
    VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(START).expect("an instant"),
            topic: TopicName::new("orders.eu").expect("a topic name"),
            partitions: NonZeroU32::new(u32::from(partitions)).expect("partitions"),
        },
        records,
        batch,
        RecordValues {
            template: Some(
                Template::from_json(r#"{"id": "order-{{seq}}", "at": "{{timestamp}}"}"#).expect("a template"),
            ),
            schema: None,
        },
        &Lists::default(),
    )
}

/// The topic `orders.eu` of example 11: six partitions, `existing: 100000000` and `arriving: 50/s`.
fn example_11() -> VirtualTopic {
    let fifty = Rate::per_second(NonZeroU64::new(50).expect("fifty"));
    let records = VirtualRecords::new(100_000_000, Some(fifty)).expect("records");
    topic(6, &records, BatchSize::DEFAULT).expect("the topic of example 11")
}

/// The partition of record `n` of the topic, as records take the partitions in turn.
fn partition_of(n: u64, partitions: u16) -> PartitionNumber {
    PartitionNumber::from(u16::try_from(n % u64::from(partitions)).expect("a partition"))
}

fn after_millis(millis: u64) -> Instant {
    Instant::ZERO + Duration::from_millis(millis)
}

#[test]
fn existing_records_fill_the_partitions_in_turn() {
    let topic = example_11();
    let existing: Vec<u64> = (0..6_u16).map(|p| topic.existing(PartitionNumber::from(p))).collect();
    assert_eq!(
        existing,
        [16_666_667, 16_666_667, 16_666_667, 16_666_667, 16_666_666, 16_666_666]
    );
}

#[test]
fn arriving_records_take_the_partitions_in_turn() {
    let topic = example_11();
    let first = PartitionNumber::from(0);

    assert_eq!(topic.arrival(first, 0), Some(after_millis(20)));
    assert_eq!(
        topic.arrival(first, 1),
        Some(after_millis(140)),
        "the seventh record of the topic"
    );

    let after_a_second: Vec<u64> = (0..6_u16)
        .map(|p| topic.arrived(PartitionNumber::from(p), after_millis(1000)))
        .collect();
    assert_eq!(after_a_second, [9, 9, 8, 8, 8, 8]);
    assert_eq!(after_a_second.iter().sum::<u64>(), 50);
}

#[test]
fn the_last_existing_record_has_the_start_time_and_the_one_before_it_one_interval_earlier() {
    let topic = example_11();
    let last = PartitionNumber::from(3);
    let last_offset = Offset::from(16_666_666);

    let start = i64::try_from(START).expect("a timestamp");
    assert_eq!(topic.existing_timestamp(last, last_offset), Some(start));
    assert_eq!(
        topic.existing_timestamp(PartitionNumber::from(2), last_offset),
        Some(start - 20)
    );
    assert_eq!(topic.arriving_timestamp(PartitionNumber::from(0), 0), Some(start + 20));
}

#[test]
fn a_world_whose_first_record_lies_before_1970_does_not_read() {
    let records = VirtualRecords::new(u64::from(u32::MAX) * 1000, None).expect("records");
    let error = topic(1, &records, BatchSize::DEFAULT).expect_err("an error");
    assert!(matches!(error, VirtualTopicError::BeforeTheEpoch { .. }), "{error}");
}

#[test]
fn the_end_moves_at_a_tick() {
    let topic = example_11();
    let first = PartitionNumber::from(0);
    let existing = topic.existing(first);

    assert_eq!(topic.end_offset(first, after_millis(99)), Offset::from(16_666_667));
    assert_eq!(
        topic.end_offset(first, after_millis(100)),
        Offset::new(existing + 1).expect("an offset")
    );
    assert_eq!(topic.next_tick(after_millis(100)), after_millis(200));
}

#[test]
fn a_fetch_inside_a_batch_gets_it_from_its_first_record_on() {
    let topic = example_11();
    let first = PartitionNumber::from(0);

    let existing = topic
        .batch(first, Offset::from(16_666_650), Instant::ZERO)
        .expect("records")
        .expect("a batch");
    assert_eq!(existing.base_offset(), Offset::from(16_666_600));
    assert_eq!(
        existing.records().len(),
        67,
        "the last batch ends with the existing records"
    );

    let arriving = topic
        .batch(first, Offset::from(16_666_667), after_millis(1000))
        .expect("records")
        .expect("a batch");
    assert_eq!(arriving.base_offset(), Offset::from(16_666_667));
    assert_eq!(
        arriving.records().len(),
        1,
        "one record of partition 0 arrives in the first 100 ms"
    );

    assert_eq!(
        topic
            .batch(first, Offset::from(16_666_667), after_millis(99))
            .expect("records"),
        None,
        "no batch before its tick"
    );
}

#[test]
fn a_batch_is_written_as_kafka_writes_one() {
    let topic = example_11();
    let batch = topic
        .batch(PartitionNumber::from(1), Offset::from(0), Instant::ZERO)
        .expect("records")
        .expect("a batch");

    let bytes = batch.encode(LeaderEpoch::from(3)).expect("a batch that fits");

    assert_eq!(&bytes[12..16], &3_i32.to_be_bytes(), "the leader epoch");
    assert_eq!(&bytes[53..57], &(-1_i32).to_be_bytes(), "no sequence");
    let decoded = RecordBatch::decode_all(&bytes).expect("a record batch");
    assert_eq!(decoded.len(), 1);
    let records = &decoded[0].records;
    assert_eq!(records.len(), 100);
    assert_eq!(records[1].offset.map(|offset| offset.value()), Some(1));
    assert_eq!(
        records[1].timestamp,
        topic.existing_timestamp(PartitionNumber::from(1), Offset::from(1))
    );
    assert_eq!(records[1].value.as_deref(), Some(batch.records()[1].value()));
    assert!(
        records
            .iter()
            .all(|record| record.headers.is_empty() && record.key.is_none())
    );
}

#[test]
fn a_lookup_by_time_finds_the_first_record_at_or_after_it() {
    let topic = example_11();
    let first = PartitionNumber::from(0);
    let start = i64::try_from(START).expect("a timestamp");

    assert_eq!(topic.offset_of_time(first, 0, Instant::ZERO), Some(Offset::ZERO));
    assert_eq!(
        topic.offset_of_time(first, start, Instant::ZERO),
        None,
        "the last record of partition 0 is earlier"
    );
    assert_eq!(
        topic.offset_of_time(first, start + 1, after_millis(1000)),
        Some(Offset::from(16_666_667)),
        "the first arriving record"
    );
    assert_eq!(
        topic.offset_of_time(first, start + 1, Instant::ZERO),
        None,
        "nothing has arrived yet"
    );
}

#[test]
fn a_partition_that_an_incident_added_has_no_virtual_records() {
    let topic = example_11();
    let added = PartitionNumber::from(6);
    assert_eq!(topic.existing(added), 0);
    assert_eq!(topic.arrival(added, 0), None);
    assert!(topic.record(added, Offset::ZERO, 0).is_err());
}

fn rate() -> impl Strategy<Value = Option<Rate>> {
    prop_oneof![
        Just(None),
        (1_u64..5000).prop_map(|count| Some(Rate::per_second(NonZeroU64::new(count).expect("a count")))),
        (1_u64..5000).prop_map(|count| Some(Rate::per_minute(NonZeroU64::new(count).expect("a count")))),
        (1_u64..5000).prop_map(|count| Some(Rate::per_hour(NonZeroU64::new(count).expect("a count")))),
    ]
}

/// Virtual records of a world that reads: its first existing record lies after 1970.
///
/// Existing records lie one arriving interval apart before the start, or one second without arriving records,
/// so a million of them at a few each hour would reach back before 1970.
fn records() -> impl Strategy<Value = VirtualRecords> {
    (0_u64..1_000_000, rate(), 1_u64..2000).prop_filter_map("a world that reads", |(existing, rate, linger)| {
        let (count, per_millis) = rate.map_or((1, 1000), |rate| (rate.count(), rate.per_millis()));
        let reaches_back = u128::from(existing.saturating_sub(1)) * u128::from(per_millis) / u128::from(count);
        if reaches_back > u128::from(START) {
            return None;
        }
        let linger = Linger::new(TimeSpan::from_millis(linger)).ok()?;
        Some(VirtualRecords::new(existing, rate).ok()?.with_linger(linger))
    })
}

/// Virtual records of a world that reads, of which some arrive.
fn arriving_records() -> impl Strategy<Value = VirtualRecords> {
    records().prop_filter("records that arrive", |records| records.arriving().is_some())
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource("proptest-regressions"))),
        ..ProptestConfig::default()
    })]

    #[test]
    fn timestamps_never_go_back_along_the_offsets(
        records in records(), partitions in 1_u16..20, batch in 1_u32..500, offset in 0_u64..100_000,
    ) {
        let topic = topic(partitions, &records, BatchSize::new(batch).expect("a batch")).expect("a topic");
        let partition = partition_of(offset, partitions);
        let existing = topic.existing(partition);
        if offset + 1 < existing {
            let here = topic.existing_timestamp(partition, Offset::new(offset).expect("an offset"));
            let next = topic.existing_timestamp(partition, Offset::new(offset + 1).expect("an offset"));
            prop_assert!(here <= next);
        }
        if topic.arrival(partition, 0).is_some() {
            prop_assert!(topic.arrival(partition, offset) <= topic.arrival(partition, offset + 1));
            let last_existing = existing
                .checked_sub(1)
                .and_then(|last| topic.existing_timestamp(partition, Offset::new(last).ok()?));
            prop_assert!(last_existing <= topic.arriving_timestamp(partition, 0));
        }
    }

    #[test]
    fn the_offset_of_the_time_of_a_record_is_the_first_record_of_that_time(
        records in records(), partitions in 1_u16..20, place in 0_u64..u64::MAX, at in 0_u64..10_000_000,
    ) {
        let topic = topic(partitions, &records, BatchSize::DEFAULT).expect("a topic");
        let partition = partition_of(place, partitions);
        let at = after_millis(at);
        let end = topic.end_offset(partition, at).value();
        prop_assume!(end > 0);
        let offset = place % end;
        let existing = topic.existing(partition);
        let timestamp = |offset: u64| {
            if offset < existing {
                topic.existing_timestamp(partition, Offset::new(offset).expect("an offset"))
            } else {
                topic.arriving_timestamp(partition, offset - existing)
            }
            .expect("a record")
        };

        let found = topic.offset_of_time(partition, timestamp(offset), at).expect("an offset").value();

        prop_assert!(found <= offset);
        prop_assert_eq!(timestamp(found), timestamp(offset));
        prop_assert!(found == 0 || timestamp(found - 1) < timestamp(offset));
    }

    #[test]
    fn a_batch_that_is_there_never_changes(
        records in records(), partitions in 1_u16..20, batch in 1_u32..500,
        place in 0_u64..u64::MAX, seen in 0_u64..10_000_000, later in 0_u64..10_000_000,
    ) {
        let topic = topic(partitions, &records, BatchSize::new(batch).expect("a batch")).expect("a topic");
        let partition = partition_of(place, partitions);
        let seen = after_millis(seen);
        let later = after_millis(seen.as_nanos() / 1_000_000 + later);
        let end = topic.end_offset(partition, seen).value();
        prop_assume!(end > 0);
        let offset = Offset::new(place % end).expect("an offset");

        let first = topic.batch(partition, offset, seen).expect("records").expect("a batch before the end");
        let again = topic.batch(partition, offset, later).expect("records");

        prop_assert_eq!(Some(&first), again.as_ref());
        prop_assert!(first.base_offset() <= offset);
        prop_assert!(first.records().iter().any(|record| record.offset() == offset));
    }

    #[test]
    fn arriving_batches_follow_each_other_and_come_at_most_one_linger_late(
        records in arriving_records(), partitions in 1_u16..20, k in 0_u64..100_000,
    ) {
        let topic = topic(partitions, &records, BatchSize::DEFAULT).expect("a topic");
        let partition = partition_of(k, partitions);
        let linger = records.linger().span().duration();

        let batch = topic.arriving_batch(partition, k).expect("a batch");
        let arrives = topic.arrival(partition, k).expect("an arrival");

        prop_assert!(batch.records.contains(&k));
        prop_assert!(arrives <= batch.there && batch.there - arrives < linger);
        prop_assert_eq!(topic.arrived(partition, batch.there) , batch.records.end);
        let next = topic.arriving_batch(partition, batch.records.end).expect("the next batch");
        prop_assert_eq!(next.records.start, batch.records.end);
        prop_assert!(next.there > batch.there);
    }
}
