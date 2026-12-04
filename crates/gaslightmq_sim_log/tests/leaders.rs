//! A partition is answered for by its leader, and a client learns from leader epochs what changed under it.

use std::num::NonZeroU32;

use gaslightmq_clock::Instant;
use gaslightmq_incident::Incident;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{FetchRequest, OffsetForLeaderEpochRequest, ProduceRequest};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const FETCH_V16: i16 = 16;
const OFFSET_FOR_LEADER_EPOCH_V4: i16 = 4;
const ALL_IN_SYNC: i16 = -1;
const ONE_MEBIBYTE: i32 = 1 << 20;
const NO_EPOCH: i32 = -1;
const NO_OFFSET: i64 = -1;
const NOT_LEADER_OR_FOLLOWER: i16 = ErrorCode::NOT_LEADER_OR_FOLLOWER.value();
const FENCED_LEADER_EPOCH: i16 = ErrorCode::FENCED_LEADER_EPOCH.value();
const UNKNOWN_LEADER_EPOCH: i16 = ErrorCode::UNKNOWN_LEADER_EPOCH.value();

#[test]
fn only_the_leader_appends_and_a_follower_names_it() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let (one, two) = (BrokerId::from(1), BrokerId::from(2));
    let three_replicas = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_nodes([1, 2, 3].map(BrokerId::from))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?).with_replication(three_replicas)),
    )?;
    let log = ClusterLog::new();
    let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(StrBytes::from_string(orders.to_string()).into())
            .with_partition_data(vec![
                PartitionProduceData::default()
                    .with_index(0)
                    .with_records(Some(RecordBatch::new(vec![Record::new("order 1")]).encode()?)),
            ]),
    ]);

    let at_two = log.produce(
        &mut world,
        Asked {
            node: two,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        },
        &produce,
    );
    let refused = &at_two.responses[0].partition_responses[0];
    assert_eq!(refused.error_code, NOT_LEADER_OR_FOLLOWER);
    assert_eq!(
        (refused.current_leader.leader_id.0, refused.current_leader.leader_epoch),
        (1, 0)
    );

    let at_one = log.produce(
        &mut world,
        Asked {
            node: one,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        },
        &produce,
    );
    assert_eq!(at_one.responses[0].partition_responses[0].error_code, 0);
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows one partition through a move of its leader and a truncation of its log"
)]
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
            .with_topic(TopicStart::new(orders.clone(), orders_id).with_replication(three_replicas)),
    )?;
    let log = ClusterLog::new();
    let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(StrBytes::from_string(orders.to_string()).into())
            .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                RecordBatch::new(vec![Record::new("order 1"), Record::new("order 2")]).encode()?,
            ))]),
    ]);

    // Epoch 0 writes offsets 0 and 1 on broker 1, and epoch 1 writes 2 and 3 on broker 2.
    log.produce(
        &mut world,
        Asked {
            node: one,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        },
        &produce,
    );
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
            version: PRODUCE_V11,
            at: Instant::ZERO,
        },
        &produce,
    );

    // Each row asks for an epoch, knowing the current epoch as the client does.
    let asked_for = [(0, 1), (1, 1), (2, 1), (0, 0), (0, 2)];
    let request = OffsetForLeaderEpochRequest::default().with_topics(vec![
        OffsetForLeaderTopic::default()
            .with_topic(StrBytes::from_string(orders.to_string()).into())
            .with_partitions(
                asked_for
                    .iter()
                    .map(|(epoch, current)| {
                        OffsetForLeaderPartition::default()
                            .with_partition(0)
                            .with_leader_epoch(*epoch)
                            .with_current_leader_epoch(*current)
                    })
                    .collect(),
            ),
    ]);
    let asked = Asked {
        node: two,
        version: OFFSET_FOR_LEADER_EPOCH_V4,
        at: Instant::ZERO,
    };
    let ends: Vec<(i16, i32, i64)> = log.offset_for_leader_epoch(&world, asked, &request).topics[0]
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
    let at_one = log.offset_for_leader_epoch(&world, Asked { node: one, ..asked }, &request);
    assert_eq!(at_one.topics[0].partitions[0].error_code, NOT_LEADER_OR_FOLLOWER);

    // The log loses offset 1 on: epoch 1 is gone, and epochs 0 and 1 end at 1, where epoch 2 starts.
    world.apply(
        Incident::LogTruncated {
            partition: orders_0.clone(),
            to: Offset::from(1),
        },
        Instant::ZERO,
    )?;
    let unknown_current = -1;
    let after_truncation = OffsetForLeaderEpochRequest::default().with_topics(vec![
        OffsetForLeaderTopic::default()
            .with_topic(StrBytes::from_string(orders.to_string()).into())
            .with_partitions(
                [0, 1]
                    .map(|epoch| {
                        OffsetForLeaderPartition::default()
                            .with_partition(0)
                            .with_leader_epoch(epoch)
                            .with_current_leader_epoch(unknown_current)
                    })
                    .to_vec(),
            ),
    ]);
    let ends: Vec<(i16, i32, i64)> = log.offset_for_leader_epoch(&world, asked, &after_truncation).topics[0]
        .partitions
        .iter()
        .map(|partition| (partition.error_code, partition.leader_epoch, partition.end_offset))
        .collect();
    assert_eq!(ends, [(0, 0, 1), (0, 0, 1)]);

    // A consumer that read up to offset 4 under epoch 1 learns, from its Fetch, where its log diverges.
    // From version 13 on, a Fetch names a topic by its ID.
    let fetch = FetchRequest::default().with_max_bytes(ONE_MEBIBYTE).with_topics(vec![
        FetchTopic::default()
            .with_topic_id(orders_id.as_bytes().to_vec().try_into()?)
            .with_partitions(vec![
                FetchPartition::default()
                    .with_partition(0)
                    .with_fetch_offset(4)
                    .with_last_fetched_epoch(1)
                    .with_current_leader_epoch(2)
                    .with_partition_max_bytes(ONE_MEBIBYTE),
            ]),
    ]);
    let Fetched::Answer(fetched) = log.fetch(
        &world,
        Asked {
            node: two,
            version: FETCH_V16,
            at: Instant::ZERO,
        },
        fetch.clone(),
    ) else {
        anyhow::bail!("a diverging log is answered at once");
    };
    let diverging = &fetched.responses[0].partitions[0].diverging_epoch;
    assert_eq!((diverging.epoch, diverging.end_offset), (0, 1));

    // A consumer that still knows epoch 1 is fenced, and told who leads under which epoch.
    let mut stale = fetch;
    stale.topics[0].partitions[0].current_leader_epoch = 1;
    let Fetched::Answer(fenced) = log.fetch(
        &world,
        Asked {
            node: two,
            version: FETCH_V16,
            at: Instant::ZERO,
        },
        stale,
    ) else {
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
