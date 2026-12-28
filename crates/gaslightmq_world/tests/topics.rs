//! The topics that clients create and delete, and the partitions they add.

use std::num::NonZeroU32;

use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::Seed;
use gaslightmq_world::{PartitionCreationError, Placement, TopicConfigs, TopicCreationError, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);

fn three_nodes() -> anyhow::Result<World> {
    Ok(World::new(
        WorldStart::new(CLUSTER).with_nodes([1, 2, 3].map(BrokerId::from)),
    )?)
}

fn round_robin(partitions: u32, replication: u32) -> anyhow::Result<Placement> {
    Ok(Placement::RoundRobin {
        partitions: Some(PartitionCount::new(partitions)?),
        replication: Some(NonZeroU32::new(replication).ok_or_else(|| anyhow::anyhow!("replicas"))?),
    })
}

fn replicas(world: &World, topic: &TopicName) -> Vec<Vec<BrokerId>> {
    world.topic(topic).map_or_else(Vec::new, |topic| {
        topic
            .partitions()
            .iter()
            .map(|partition| partition.replicas().to_vec())
            .collect()
    })
}

#[test]
fn a_created_topic_has_its_replicas_round_the_nodes_and_a_deleted_one_counts_on() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);

    let seven = Seed::new(7);
    let mut world = World::new(
        WorldStart::new(CLUSTER)
            .with_seed(seven)
            .with_nodes([1, 2, 3].map(BrokerId::from)),
    )?;
    let first = world
        .create_topic(orders.clone(), TopicConfigs::default(), &round_robin(3, 2)?)?
        .id();
    assert_eq!(Some(first), seven.topic_id(&orders, 0), "the ID follows from the seed");

    assert_eq!(replicas(&world, &orders), [vec![b1, b2], vec![b2, b3], vec![b3, b1]]);
    let leaders: Vec<_> = world.topic(&orders).map_or_else(Vec::new, |topic| {
        topic
            .partitions()
            .iter()
            .map(|partition| (partition.leader(), partition.leader_epoch()))
            .collect()
    });
    assert_eq!(leaders, [b1, b2, b3].map(|leader| (Some(leader), LeaderEpoch::from(0))));
    assert_eq!(world.earlier_topics(&orders), 1);

    let deleted = world.delete_topic(&orders).map(|topic| topic.id());
    assert_eq!(deleted, Some(first));
    assert_eq!(world.delete_topic(&orders), None);
    assert_eq!(
        world.earlier_topics(&orders),
        1,
        "a topic of that name was there before"
    );

    // The same name again is another topic, with another ID.
    let again = world
        .create_topic(orders.clone(), TopicConfigs::default(), &round_robin(1, 1)?)?
        .id();
    assert_eq!(Some(again), seven.topic_id(&orders, 1));
    assert_ne!(again, first);
    Ok(())
}

#[test]
fn a_topic_that_cannot_be_created_changes_nothing() -> anyhow::Result<()> {
    let mut world = three_nodes()?;
    world.create_topic("orders.eu".parse()?, TopicConfigs::default(), &round_robin(1, 1)?)?;
    let before = world.clone();
    let [b1, b9] = [1, 9].map(BrokerId::from);

    let cases = [
        ("orders.eu", round_robin(1, 1)?, "topic orders.eu exists already"),
        (
            "orders_eu",
            round_robin(1, 1)?,
            "topic orders_eu collides with the existing topic orders.eu",
        ),
        (
            "payments",
            round_robin(1, 4)?,
            "topic payments cannot have its replicas: the replication factor of 4 cannot be reached, because the \
             cluster has 3 broker nodes",
        ),
        (
            "payments",
            Placement::Assigned(vec![vec![b1], vec![b9]]),
            "topic payments cannot have its replicas where they were placed: the cluster has no broker 9",
        ),
        (
            "payments",
            Placement::Assigned(vec![vec![b1, b1]]),
            "topic payments cannot have its replicas where they were placed: the partition at place 0 names broker 1 \
             twice",
        ),
        (
            "payments",
            Placement::Assigned(Vec::new()),
            "topic payments cannot have its partitions: it has no partition",
        ),
    ];
    for (topic, placement, message) in cases {
        let error: TopicCreationError = world
            .create_topic(topic.parse()?, TopicConfigs::default(), &placement)
            .err()
            .ok_or_else(|| anyhow::anyhow!("{topic} is not created"))?;
        assert_eq!(error.to_string(), message);
        assert_eq!(world, before, "{message}");
    }
    Ok(())
}

#[test]
fn partitions_are_added_round_the_nodes_or_where_a_client_placed_them() -> anyhow::Result<()> {
    let mut world = three_nodes()?;
    let orders: TopicName = "orders".parse()?;
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    world.create_topic(orders.clone(), TopicConfigs::default(), &round_robin(1, 2)?)?;

    world.add_partitions(&orders, PartitionCount::new(2)?, None)?;
    world.add_partitions(&orders, PartitionCount::new(3)?, Some(&[vec![b3, b1]]))?;
    assert_eq!(replicas(&world, &orders), [vec![b1, b2], vec![b2, b3], vec![b3, b1]]);

    let before = world.clone();
    let cases = [
        (
            "orders",
            3,
            None,
            "topic orders cannot have 3 partitions: the topic has 3 partitions already",
        ),
        (
            "orders",
            4,
            Some(vec![vec![b1]]),
            "the new partitions of topic orders cannot have their replicas where they were placed: the partition at \
             place 0 has 1 replicas, and the others have 2",
        ),
        (
            "orders",
            5,
            Some(vec![vec![b1, b2]]),
            "the new partitions of topic orders cannot have their replicas where they were placed: 1 replica lists for \
             2 new partitions",
        ),
        ("missing", 2, None, "the cluster has no topic missing"),
    ];
    for (topic, count, assigned, message) in cases {
        let error: PartitionCreationError = world
            .add_partitions(&topic.parse()?, PartitionCount::new(count)?, assigned.as_deref())
            .err()
            .ok_or_else(|| anyhow::anyhow!("{message}"))?;
        assert_eq!(error.to_string(), message);
        assert_eq!(world, before, "{message}");
    }
    Ok(())
}

#[test]
fn a_topic_that_is_only_checked_gets_an_id_that_no_topic_gets() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let seven = Seed::new(7);
    let mut world = World::new(WorldStart::new(CLUSTER).with_seed(seven))?;

    let first = world.make_up_topic_id(&orders);
    let second = world.make_up_topic_id(&orders);
    let created = world
        .create_topic(orders.clone(), TopicConfigs::default(), &round_robin(1, 1)?)?
        .id();

    assert_eq!(first, seven.topic_id(&orders, 0), "the ID follows from the seed");
    assert_eq!(second, seven.topic_id(&orders, 1), "and each check gets another");
    assert_eq!(Some(created), seven.topic_id(&orders, 2));
    assert_eq!(world.topics().len(), 1, "a check creates nothing");
    Ok(())
}

#[test]
fn a_name_collides_with_the_one_that_has_an_underscore_for_its_dot() -> anyhow::Result<()> {
    let dotted: TopicName = "orders.eu".parse()?;
    let underscored: TopicName = "orders_eu".parse()?;
    let mut world = World::new(WorldStart::new(CLUSTER))?;
    world.create_topic(dotted.clone(), TopicConfigs::default(), &round_robin(1, 1)?)?;

    assert_eq!(world.colliding_topic(&underscored), Some(&dotted));
    assert_eq!(
        world.colliding_topic(&dotted),
        None,
        "a topic does not collide with itself"
    );
    assert_eq!(world.colliding_topic(&"payments".parse()?), None);
    Ok(())
}
