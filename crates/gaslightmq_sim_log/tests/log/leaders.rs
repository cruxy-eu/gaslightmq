//! A partition is answered for by its leader, and a client learns from leader epochs what changed under it.

use std::num::NonZeroU32;

use gaslightmq_clock::Instant;
use gaslightmq_incident::Incident;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

use crate::support::PartitionRequests;

const PRODUCE_V11: i16 = 11;
const FETCH_V16: i16 = 16;
const OFFSET_FOR_LEADER_EPOCH_V4: i16 = 4;
const NO_EPOCH: i32 = -1;
const NO_OFFSET: i64 = -1;
const NOT_LEADER_OR_FOLLOWER: i16 = ErrorCode::NOT_LEADER_OR_FOLLOWER.value();
const FENCED_LEADER_EPOCH: i16 = ErrorCode::FENCED_LEADER_EPOCH.value();
const UNKNOWN_LEADER_EPOCH: i16 = ErrorCode::UNKNOWN_LEADER_EPOCH.value();

#[test]
fn only_the_leader_appends_and_a_follower_names_it() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let (one, two) = (BrokerId::from(1), BrokerId::from(2));
    let three_replicas = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_nodes([1, 2, 3].map(BrokerId::from))
            .with_topic(TopicStart::new(orders, TopicId::new([1; 16])?).with_replication(three_replicas)),
    )?;
    let log = ClusterLog::new();
    let produce = orders_0.produce(RecordBatch::new(vec![Record::new("order 1")]).encode()?);

    let at_two = Asked {
        node: two,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    let refused = log.produce(&mut world, at_two, &produce);
    let refused = &refused.responses[0].partition_responses[0];
    assert_eq!(refused.error_code, NOT_LEADER_OR_FOLLOWER);
    let current_leader = &refused.current_leader;
    assert_eq!((current_leader.leader_id.0, current_leader.leader_epoch), (1, 0));

    let at_one = Asked { node: one, ..at_two };
    let appended = log.produce(&mut world, at_one, &produce);
    assert_eq!(appended.responses[0].partition_responses[0].error_code, 0);
    Ok(())
}

#[test]
fn offset_for_leader_epoch_says_where_each_epoch_ends_after_the_leader_moved_and_the_log_was_truncated()
-> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_id = TopicId::new([1; 16])?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let (one, two) = (BrokerId::from(1), BrokerId::from(2));
    let three_replicas = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_nodes([1, 2, 3].map(BrokerId::from))
            .with_topic(TopicStart::new(orders, orders_id).with_replication(three_replicas)),
    )?;
    let log = ClusterLog::new();
    let two_orders = orders_0.produce(RecordBatch::new(vec![Record::new("order 1"), Record::new("order 2")]).encode()?);

    // Epoch 0 writes offsets 0 and 1 on broker 1, and epoch 1 writes 2 and 3 on broker 2.
    let produce_at_one = Asked {
        node: one,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    log.produce(&mut world, produce_at_one, &two_orders);
    let to_two = Incident::LeaderMoves {
        partition: orders_0.clone(),
        to: Some(two),
    };
    world.apply(to_two, Instant::ZERO)?;
    log.produce(
        &mut world,
        Asked {
            node: two,
            ..produce_at_one
        },
        &two_orders,
    );

    // Each row asks for an epoch, knowing the current epoch as the client does: (epoch, current).
    let request = orders_0.offset_for_leader_epoch(&[(0, 1), (1, 1), (2, 1), (0, 0), (0, 2)]);
    let asked = Asked {
        node: two,
        version: OFFSET_FOR_LEADER_EPOCH_V4,
        at: Instant::ZERO,
    };
    let ends: Vec<(i16, i32, i64)> = log.offset_for_leader_epoch(&mut world, asked, &request).topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.error_code, partition.leader_epoch, partition.end_offset))
        .collect();
    assert_eq!(
        ends,
        [
            (0, 0, 2),
            (0, 1, 4),
            (0, NO_EPOCH, NO_OFFSET),
            (FENCED_LEADER_EPOCH, NO_EPOCH, NO_OFFSET),
            (UNKNOWN_LEADER_EPOCH, NO_EPOCH, NO_OFFSET),
        ]
    );
    let at_one = log.offset_for_leader_epoch(&mut world, Asked { node: one, ..asked }, &request);
    assert_eq!(at_one.topics[0].partitions[0].error_code, NOT_LEADER_OR_FOLLOWER);

    // The log loses offset 1 on: epoch 1 is gone, and epochs 0 and 1 end at 1, where epoch 2 starts.
    let truncated = Incident::LogTruncated {
        partition: orders_0.clone(),
        to: Offset::from(1),
    };
    world.apply(truncated, Instant::ZERO)?;
    let unknown_current = -1;
    let request = orders_0.offset_for_leader_epoch(&[(0, unknown_current), (1, unknown_current)]);
    let ends: Vec<(i16, i32, i64)> = log.offset_for_leader_epoch(&mut world, asked, &request).topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.error_code, partition.leader_epoch, partition.end_offset))
        .collect();
    assert_eq!(ends, [(0, 0, 1), (0, 0, 1)]);
    Ok(())
}

#[test]
fn a_fetch_learns_where_its_log_diverges_and_that_its_epoch_is_fenced() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_id = TopicId::new([1; 16])?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let (one, two) = (BrokerId::from(1), BrokerId::from(2));
    let three_replicas = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_nodes([1, 2, 3].map(BrokerId::from))
            .with_topic(TopicStart::new(orders, orders_id).with_replication(three_replicas)),
    )?;
    let log = ClusterLog::new();
    let two_orders = orders_0.produce(RecordBatch::new(vec![Record::new("order 1"), Record::new("order 2")]).encode()?);

    // Epoch 0 writes offsets 0 and 1, and epoch 1 writes 2 and 3. Then the log loses offset 1 on, under epoch 2.
    let produce_at_one = Asked {
        node: one,
        version: PRODUCE_V11,
        at: Instant::ZERO,
    };
    log.produce(&mut world, produce_at_one, &two_orders);
    world.apply(
        Incident::LeaderMoves {
            partition: orders_0.clone(),
            to: Some(two),
        },
        Instant::ZERO,
    )?;
    log.produce(
        &mut world,
        Asked {
            node: two,
            ..produce_at_one
        },
        &two_orders,
    );
    world.apply(
        Incident::LogTruncated {
            partition: orders_0.clone(),
            to: Offset::from(1),
        },
        Instant::ZERO,
    )?;

    // A consumer that read up to offset 4 under epoch 1 learns, from its Fetch, where its log diverges.
    // From version 13 on, a Fetch names a topic by its ID.
    let mut fetch = orders_0.fetch_by_id_at(orders_id, 4);
    fetch.topics[0].partitions[0].last_fetched_epoch = 1;
    fetch.topics[0].partitions[0].current_leader_epoch = 2;
    let asked = Asked {
        node: two,
        version: FETCH_V16,
        at: Instant::ZERO,
    };
    let Fetched::Answer(fetched) = log.fetch(&mut world, asked, fetch.clone()) else {
        anyhow::bail!("a diverging log is answered at once");
    };
    let diverging = &fetched.responses[0].partitions[0].diverging_epoch;
    assert_eq!((diverging.epoch, diverging.end_offset), (0, 1));

    // A consumer that still knows epoch 1 is fenced, and told who leads under which epoch.
    fetch.topics[0].partitions[0].current_leader_epoch = 1;
    let Fetched::Answer(fenced) = log.fetch(&mut world, asked, fetch) else {
        anyhow::bail!("an error is answered at once");
    };
    let partition = &fenced.responses[0].partitions[0];
    assert_eq!(partition.error_code, FENCED_LEADER_EPOCH);
    assert_eq!(
        (
            partition.current_leader.leader_id.0,
            partition.current_leader.leader_epoch
        ),
        (2, 2)
    );
    Ok(())
}
