//! What the World remembers of an idempotent producer, and how a client deletes the start of a log.

use std::num::NonZeroU32;

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{PRODUCER_BATCHES_RETAINED, ProducerBatch, TopicStart, World, WorldStart};

/// When the records of the batches of a test were written, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

#[test]
fn a_producer_keeps_its_last_batches_on_a_partition_and_a_new_epoch_starts_them_again() -> anyhow::Result<()> {
    let orders_0: TopicPartition = "orders/0".parse()?;
    let mut world = World::empty(ClusterId::from_bytes([7; 16]));
    let id = world
        .producers_mut()
        .init()
        .ok_or_else(|| anyhow::anyhow!("a producer ID"))?;
    let producer = world
        .producers_mut()
        .get_mut(id)
        .ok_or_else(|| anyhow::anyhow!("the producer"))?;
    let first_epoch = ProducerEpoch::from(0);
    let batches = (0..7).map(|sequence| ProducerBatch {
        epoch: first_epoch,
        first_sequence: sequence,
        last_sequence: sequence,
        base_offset: Offset::from(u32::try_from(sequence).unwrap_or_default()),
        last_offset: Offset::from(u32::try_from(sequence).unwrap_or_default()),
        max_timestamp: PLACED_AT,
    });
    for batch in batches {
        producer.appended(orders_0.clone(), batch);
    }

    let kept: Vec<i32> = producer
        .batches(&orders_0)
        .iter()
        .map(|batch| batch.first_sequence)
        .collect();
    assert_eq!(kept.len(), PRODUCER_BATCHES_RETAINED);
    assert_eq!(kept, [2, 3, 4, 5, 6]);
    assert_eq!(producer.sequences().get(&orders_0), Some(&6));

    let next_epoch = ProducerBatch {
        epoch: ProducerEpoch::from(1),
        first_sequence: 0,
        last_sequence: 0,
        base_offset: Offset::from(7),
        last_offset: Offset::from(7),
        max_timestamp: PLACED_AT,
    };
    producer.appended(orders_0.clone(), next_epoch);
    assert_eq!(producer.batches(&orders_0), [next_epoch]);
    Ok(())
}

#[test]
fn deleting_records_moves_the_log_start_forward_up_to_the_end() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = world
        .partition_mut(&orders_0)
        .ok_or_else(|| anyhow::anyhow!("orders/0"))?
        .log_mut();
    let ten = NonZeroU32::new(10).ok_or_else(|| anyhow::anyhow!("ten offsets"))?;
    log.append_stored(ten, Bytes::from_static(b"ten records"));
    log.append_stored(ten, Bytes::from_static(b"ten more"));

    assert_eq!(log.delete_records_before(Offset::from(12)), Some(Offset::from(12)));
    assert_eq!(log.delete_records_before(Offset::from(5)), Some(Offset::from(12)));
    assert_eq!(log.delete_records_before(Offset::from(21)), None);
    assert_eq!(log.log_start(), Offset::from(12));
    // The first batch ends before the log start, and is gone. The second holds it, and stays.
    assert_eq!(log.stretches().len(), 1);
    Ok(())
}
