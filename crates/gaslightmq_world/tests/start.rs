//! The start of a World: what its definition says, and what follows from it.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use bytes::Bytes;
use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{
    ClusterConfigs, EndpointState, EpochStart, NodeState, RecordSource, StoredBatch, StoredLog, Stretch, TopicConfigs,
    TopicConfigsConflict, TopicDefaultsStartError, TopicRecords, TopicStart, World, WorldStart, WorldStartError,
};

/// The ID of the cluster of the empty World, which follows from the seed 0 and the empty name.
const EMPTY_WORLD: ClusterId = ClusterId::from_bytes([
    0xbd, 0x74, 0x06, 0xca, 0xa1, 0x29, 0x47, 0x47, 0x8c, 0x5a, 0xe7, 0x5d, 0xb4, 0xf6, 0x20, 0x23,
]);

#[test]
fn the_empty_world_has_one_live_node_and_nothing_else() -> anyhow::Result<()> {
    let b1 = BrokerId::from(1);
    let world = World::empty(EMPTY_WORLD);

    assert_eq!(
        world,
        World::new(WorldStart::new(EMPTY_WORLD))?,
        "the World of the start with every default"
    );
    assert_eq!(world.cluster_id().to_string(), "vXQGyqEpR0eMWuddtPYgIw");
    assert_eq!(world.started_at(), "2026-01-01T00:00:00.000Z".parse::<UtcInstant>()?);
    let nodes: Vec<_> = world.nodes().iter().map(|node| (node.id(), node.state())).collect();
    assert_eq!(nodes, [(b1, NodeState::Live)]);
    assert_eq!(world.controller(), Some(b1));
    assert_eq!(world.bootstrap(), EndpointState::Open);
    assert!(world.topics().is_empty());
    assert!(world.groups().is_empty());
    assert_eq!(world.configs(), &ClusterConfigs::default());
    assert!(world.configs().auto_create_topics_enable);
    assert_eq!(world.configs().num_partitions, PartitionCount::ONE);
    assert_eq!(world.configs().default_replication_factor, NonZeroU32::MIN);
    Ok(())
}

#[test]
fn replicas_go_round_the_nodes_in_the_order_of_their_ids() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let orders: TopicName = "orders".parse()?;
    let two = NonZeroU32::new(2).ok_or_else(|| anyhow::anyhow!("two replicas"))?;
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_nodes([b3, b1, b2])
        .with_topic(
            TopicStart::new(orders.clone(), TopicId::new([1; 16])?)
                .with_partitions(PartitionCount::new(4)?)
                .with_replication(two),
        );

    let world = World::new(start)?;

    let ids: Vec<_> = world.nodes().iter().map(gaslightmq_world::Node::id).collect();
    assert_eq!(ids, [b1, b2, b3]);
    let topic = world.topic(&orders).ok_or_else(|| anyhow::anyhow!("orders"))?;
    assert_eq!(topic.id(), TopicId::new([1; 16])?);
    assert_eq!(topic.source(), RecordSource::Produced);
    let expected = [[b1, b2], [b2, b3], [b3, b1], [b1, b2]];
    for (partition, replicas) in topic.partitions().iter().zip(expected) {
        assert_eq!(partition.replicas(), replicas);
        assert_eq!(partition.in_sync_replicas(), replicas, "every replica is in sync");
        assert_eq!(partition.leader(), Some(replicas[0]), "the first replica leads");
        assert_eq!(partition.leader_epoch(), LeaderEpoch::from(0));
        assert_eq!(partition.log().log_start(), Offset::ZERO);
        assert_eq!(partition.log().high_watermark(), Offset::ZERO);
    }
    Ok(())
}

#[test]
fn a_topic_without_partitions_or_replication_takes_those_of_the_cluster() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let configs = ClusterConfigs {
        num_partitions: PartitionCount::new(3)?,
        default_replication_factor: NonZeroU32::new(2).ok_or_else(|| anyhow::anyhow!("two replicas"))?,
        ..ClusterConfigs::default()
    };
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_nodes([1, 2].map(BrokerId::from))
        .with_configs(configs)
        .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?));

    let world = World::new(start)?;

    let topic = world.topic(&orders).ok_or_else(|| anyhow::anyhow!("orders"))?;
    let replicas: Vec<_> = topic
        .partitions()
        .iter()
        .map(|partition| partition.replicas().len())
        .collect();
    assert_eq!(replicas, [2, 2, 2]);
    Ok(())
}

#[test]
fn existing_virtual_records_fill_the_partitions_in_turn() -> anyhow::Result<()> {
    // The topic, its partitions, its existing records, and the end of each partition.
    let cases: [(&str, u32, u64, &[u32]); 3] = [
        ("ten over three", 3, 10, &[4, 3, 3]),
        (
            "example 11: a hundred million over six",
            6,
            100_000_000,
            &[16_666_667, 16_666_667, 16_666_667, 16_666_667, 16_666_666, 16_666_666],
        ),
        ("none", 2, 0, &[0, 0]),
    ];

    for (case, partitions, existing, ends) in cases {
        let topic: TopicName = "orders.eu".parse()?;
        let start = WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(
            TopicStart::new(topic.clone(), TopicId::new([1; 16])?)
                .with_partitions(PartitionCount::new(partitions)?)
                .with_records(TopicRecords::Virtual { existing }),
        );

        let world = World::new(start)?;

        let topic = world.topic(&topic).ok_or_else(|| anyhow::anyhow!("orders.eu"))?;
        assert_eq!(topic.source(), RecordSource::Virtual, "{case}");
        for (partition, end) in topic.partitions().iter().zip(ends) {
            let log = partition.log();
            assert_eq!(log.log_start(), Offset::ZERO, "{case}");
            assert_eq!(log.high_watermark(), Offset::from(*end), "{case}");
            assert_eq!(log.arrived(), Some(0), "{case}");
            let stretches = if *end == 0 {
                vec![]
            } else {
                vec![Stretch::Existing {
                    records: u64::from(*end),
                }]
            };
            assert_eq!(log.stretches(), stretches, "{case}");
            assert_eq!(
                partition.leader_epochs(),
                [EpochStart {
                    epoch: LeaderEpoch::from(0),
                    start_offset: Offset::ZERO
                }],
                "{case}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_stored_log_starts_and_ends_where_its_records_say() -> anyhow::Result<()> {
    let payments: TopicName = "payments.settled".parse()?;
    let batch = |base: u32, offsets: u32| -> anyhow::Result<StoredBatch> {
        let offsets = NonZeroU32::new(offsets).ok_or_else(|| anyhow::anyhow!("a batch spans an offset"))?;
        Ok(StoredBatch::new(
            Offset::from(base),
            offsets,
            Bytes::from_static(b"batch"),
        ))
    };
    let recorded = StoredLog {
        log_start: Offset::from(100),
        high_watermark: Offset::from(130),
        batches: vec![batch(100, 10)?, batch(120, 5)?],
    };
    let start = WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(
        TopicStart::new(payments.clone(), TopicId::new([1; 16])?)
            .with_partitions(PartitionCount::new(2)?)
            .with_records(TopicRecords::Stored([(PartitionNumber::from(1), recorded)].into())),
    );

    let world = World::new(start)?;

    let topic = world
        .topic(&payments)
        .ok_or_else(|| anyhow::anyhow!("payments.settled"))?;
    assert_eq!(topic.source(), RecordSource::Stored);
    let [empty, recorded] = topic.partitions() else {
        anyhow::bail!("two partitions");
    };
    assert_eq!(
        empty.log().high_watermark(),
        Offset::ZERO,
        "a partition that the map leaves out starts empty"
    );
    assert_eq!(recorded.log().log_start(), Offset::from(100));
    assert_eq!(recorded.log().high_watermark(), Offset::from(130));
    assert_eq!(
        recorded.log().stretches(),
        [Stretch::Stored(batch(100, 10)?), Stretch::Stored(batch(120, 5)?)]
    );
    assert!(!recorded.log().has_virtual_records());
    assert_eq!(recorded.leader_epochs()[0].start_offset, Offset::from(100));
    Ok(())
}

#[test]
fn a_group_of_the_definition_is_empty_with_the_coordinator_of_its_hash() -> anyhow::Result<()> {
    let payments: GroupId = "payments".parse()?;
    let analytics: GroupId = "analytics-etl".parse()?;
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_group(payments.clone())
        .with_group(analytics.clone());

    let world = World::new(start)?;

    // Java's hash of "payments" is 1382682413, and of "analytics-etl" -1345886506: the rests after dividing by
    // three are 2 and 1, so the third and the second node.
    let coordinators: Vec<_> = [&payments, &analytics]
        .into_iter()
        .map(|group| {
            world
                .group(group)
                .map(|group| (group.coordinator(), group.has_members()))
        })
        .collect();
    assert_eq!(
        coordinators,
        [Some((BrokerId::from(3), false)), Some((BrokerId::from(2), false))]
    );
    Ok(())
}

#[test]
fn the_first_producer_gets_the_id_0_and_the_epoch_0() {
    let mut world = World::empty(EMPTY_WORLD);

    let first = world.producers_mut().init();
    let second = world.producers_mut().init();

    assert_eq!(first, Some(ProducerId::from(0)));
    assert_eq!(second, Some(ProducerId::from(1)));
    let epochs: Vec<_> = world
        .producers()
        .iter()
        .map(|(id, producer)| (id, producer.epoch()))
        .collect();
    assert_eq!(
        epochs,
        [
            (ProducerId::from(0), ProducerEpoch::from(0)),
            (ProducerId::from(1), ProducerEpoch::from(0))
        ]
    );
}

#[test]
fn a_start_that_does_not_fit_starts_no_world() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_topic =
        || -> anyhow::Result<TopicStart> { Ok(TopicStart::new("orders".parse()?, TopicId::new([1; 16])?)) };
    let three = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let stored = |log: StoredLog| TopicRecords::Stored(BTreeMap::from([(PartitionNumber::from(0), log)]));
    let batch = StoredBatch::new(Offset::from(5), NonZeroU32::MIN, Bytes::from_static(b"batch"));
    let empty = WorldStart::new(ClusterId::from_bytes([7; 16]));

    let cases = [
        (
            "no node",
            empty.clone().with_nodes([]),
            "a World has at least one broker node",
        ),
        (
            "a node twice",
            empty.clone().with_nodes([1, 2, 1].map(BrokerId::from)),
            "broker 1 is named twice",
        ),
        (
            "a topic twice",
            empty.clone().with_topic(orders_topic()?).with_topic(orders_topic()?),
            "topic orders is named twice",
        ),
        (
            "a group twice",
            empty
                .clone()
                .with_group("payments".parse()?)
                .with_group("payments".parse()?),
            "group payments is named twice",
        ),
        (
            "more replicas than nodes",
            empty.clone().with_topic(orders_topic()?.with_replication(three)),
            "topic orders has 3 replicas, and the cluster has 1 broker nodes",
        ),
        (
            "a stored log of a partition that the topic does not have",
            empty
                .clone()
                .with_topic(orders_topic()?.with_records(TopicRecords::Stored(BTreeMap::from([(
                    PartitionNumber::from(1),
                    StoredLog {
                        log_start: Offset::ZERO,
                        high_watermark: Offset::ZERO,
                        batches: vec![],
                    },
                )])))),
            "orders/1 has a stored log, and its topic has no such partition",
        ),
        (
            "a stored log that ends before it starts",
            empty.clone().with_topic(orders_topic()?.with_records(stored(StoredLog {
                log_start: Offset::from(5),
                high_watermark: Offset::from(4),
                batches: vec![],
            }))),
            "the stored log of orders/0 ends at 4, before its start at 5",
        ),
        (
            "a stored batch behind the end",
            empty.clone().with_topic(orders_topic()?.with_records(stored(StoredLog {
                log_start: Offset::ZERO,
                high_watermark: Offset::from(5),
                batches: vec![batch.clone()],
            }))),
            "the stored batch of orders/0 at offset 5 lies outside the log or over the batch before it",
        ),
        (
            "two stored batches over each other",
            empty.clone().with_topic(orders_topic()?.with_records(stored(StoredLog {
                log_start: Offset::ZERO,
                high_watermark: Offset::from(10),
                batches: vec![batch.clone(), batch],
            }))),
            "the stored batch of orders/0 at offset 5 lies outside the log or over the batch before it",
        ),
        (
            "more existing records than a partition has offsets",
            empty.with_topic(orders_topic()?.with_records(TopicRecords::Virtual { existing: u64::MAX })),
            "topic orders has 18446744073709551615 existing records, more than its partitions have offsets",
        ),
    ];

    for (case, start, message) in cases {
        let started = World::new(start);
        assert_eq!(
            started.map_err(|error| error.to_string()),
            Err(message.to_owned()),
            "{case}"
        );
    }
    assert!(matches!(
        World::new(WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(orders_topic()?).with_topic(orders_topic()?)),
        Err(WorldStartError::DuplicateTopic { topic }) if topic == orders
    ));
    Ok(())
}

#[test]
fn brokers_that_kafka_would_not_start_start_no_world_in_whatever_order_their_properties_were_set() -> anyhow::Result<()>
{
    let started = |sets: [(&str, &str); 2]| -> anyhow::Result<Option<WorldStartError>> {
        let mut configs = ClusterConfigs::default();
        for (name, value) in sets {
            configs.topic_defaults.set(name, value)?;
        }
        let start = WorldStart::new(ClusterId::from_bytes([7; 16])).with_configs(configs);
        Ok(World::new(start).err())
    };
    let no_retention = Some(WorldStartError::InvalidTopicDefaults {
        error: TopicDefaultsStartError::NoRetention,
    });

    // Kafka reads every property, and then requires its retention of the one that counts: the hours do not count
    // behind the milliseconds, and the minutes count before the hours.
    assert_eq!(
        started([("log.retention.hours", "0"), ("log.retention.ms", "1000")])?,
        None
    );
    assert_eq!(
        started([("log.retention.ms", "1000"), ("log.retention.hours", "0")])?,
        None
    );
    assert_eq!(
        started([("log.retention.minutes", "0"), ("log.retention.hours", "24")])?,
        no_retention
    );
    assert_eq!(
        started([("log.retention.hours", "24"), ("log.retention.minutes", "0")])?,
        no_retention
    );
    assert_eq!(
        no_retention.map(|error| error.to_string()).as_deref(),
        Some(
            "the brokers cannot set that for their topics: requirement failed: log.retention.ms must be unlimited \
             (-1) or, greater than or equal to 1"
        )
    );
    // Each of the two lags is a value that Kafka takes, and a record cannot wait longer than it may: no broker
    // starts with them, also in a cluster without a topic.
    let lags = Some(WorldStartError::InvalidTopicDefaults {
        error: TopicDefaultsStartError::CompactionLags { min: 9, max: 3 },
    });
    assert_eq!(
        started([
            ("log.cleaner.min.compaction.lag.ms", "9"),
            ("log.cleaner.max.compaction.lag.ms", "3")
        ])?,
        lags
    );
    assert_eq!(
        started([
            ("log.cleaner.max.compaction.lag.ms", "3"),
            ("log.cleaner.min.compaction.lag.ms", "9")
        ])?,
        lags
    );
    assert_eq!(
        started([
            ("log.cleaner.min.compaction.lag.ms", "3"),
            ("log.cleaner.max.compaction.lag.ms", "3")
        ])?,
        None
    );
    assert_eq!(
        lags.map(|error| error.to_string()).as_deref(),
        Some(
            "the brokers cannot set that for their topics: conflict topic config setting min.compaction.lag.ms (9) > \
             max.compaction.lag.ms (3)"
        )
    );
    Ok(())
}

#[test]
fn a_topic_whose_properties_kafka_refuses_together_starts_no_world() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    // Each of the two is a value that Kafka takes, and a record cannot wait longer than it may.
    let lags = TopicConfigs::default()
        .with("min.compaction.lag.ms", "9")?
        .with("max.compaction.lag.ms", "3")?;
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?).with_configs(lags));

    let refused = World::new(start).err();

    assert_eq!(
        refused,
        Some(WorldStartError::InvalidTopicConfigs {
            topic: orders,
            error: TopicConfigsConflict::CompactionLags { min: 9, max: 3 },
        })
    );
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some(
            "topic orders cannot have its properties: conflict topic config setting min.compaction.lag.ms (9) > \
             max.compaction.lag.ms (3)"
        )
    );
    Ok(())
}
