//! Kafka's verifiable producer and verifiable consumer: the Java clients of the Kafka that the workspace tests
//! against.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use gaslightmq_clock::TimeSpan;
use gaslightmq_control_api::GroupProtocol as ProtocolOfTheGroup;
use gaslightmq_test_clients::{GroupProtocol, TopicPartition, VerifiableConsumer, VerifiableProducer};
use gaslightmq_test_kafka::ContainerNetwork;
use gaslightmq_testcontainers::{GaslightMqContainer, incident, world};

/// What the name of the network of a test starts with, and what the hostname of the proxy on that network does.
const CLIENTS_TEST: &str = "clients-test";
const GASLIGHT: &str = "gaslight";

/// The broker nodes of the cluster of a test. The orders have a partition for each of them, and every node holds a
/// replica of every partition, so each node leads one partition when the World starts.
const BROKER_NODES: u16 = 3;
const ORDERS: &str = "orders";
const PARTITIONS: u32 = 3;

/// The records that a producer of a test writes and then ends, and the keys that it gives them in turn, so that
/// they spread over the partitions.
const RECORDS: u64 = 300;
const KEYS: u32 = 12;

/// How many records a producer that runs on sends in a second.
const RECORDS_PER_SECOND: u32 = 50;

/// The group of the consumers of a test.
const ANALYTICS_ETL: &str = "analytics-etl";

/// The node that a test takes down, and the partition of the orders that it leads when the World starts.
const SECOND_NODE: u16 = 2;
const LED_BY_THE_SECOND_NODE: u32 = 1;

/// How many records more the producer of a test gets acknowledged on a partition whose leader moved.
const RECORDS_AFTER_THE_FAILOVER: usize = 20;

/// How often the clients of a test refresh their metadata without a reason, in milliseconds: `metadata.max.age.ms`.
const METADATA_MAX_AGE: (&str, &str) = ("metadata.max.age.ms", "1000");

/// How long a client gets for each thing that a test waits for.
const WITHIN: TimeSpan = TimeSpan::from_secs(90);

#[tokio::test]
async fn the_java_producer_gets_every_record_acknowledged_once_at_the_next_offset_of_its_partition()
-> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;

    // The Java producer is idempotent: it asks for a producer ID, and numbers the batches of each partition.
    let producer = VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_max_messages(RECORDS)
        .with_repeating_keys(KEYS)
        .start()
        .await?;
    let written = producer.ended(WITHIN).await?;
    let world = gaslight.world().state().await?;

    assert_eq!(written.failed(), Vec::<&_>::new());
    assert_eq!(written.totals(), Some((RECORDS, RECORDS)));
    // The producer counts its records from 0, and each of them was acknowledged once.
    let mut values = Vec::new();
    for record in written.acknowledged() {
        values.push(record.value.parse::<u64>()?);
    }
    values.sort_unstable();
    assert_eq!(values, (0..RECORDS).collect::<Vec<_>>());
    // The keys spread the records over every partition, each led by another node, and a partition gave its records
    // the offsets from 0 on, without a gap and without a record twice.
    let offsets = written.offsets();
    assert_eq!(
        offsets.keys().cloned().collect::<BTreeSet<_>>(),
        TopicPartition::every(ORDERS, PARTITIONS)
    );
    for (partition, offsets) in &offsets {
        let from_zero: Vec<i64> = (0..).take(offsets.len()).collect();
        assert_eq!(offsets, &from_zero, "{partition}");
    }
    // The World holds what the producer was told that it holds.
    let ends: BTreeMap<String, u64> = world
        .topics
        .iter()
        .filter(|topic| topic.topic == ORDERS)
        .flat_map(|topic| &topic.partitions)
        .map(|partition| (format!("{ORDERS}/{}", partition.partition), u64::from(partition.end)))
        .collect();
    let acknowledged: BTreeMap<String, u64> = offsets
        .iter()
        .map(|(partition, offsets)| (partition.to_string(), offsets.len() as u64))
        .collect();
    assert_eq!(ends, acknowledged);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_java_consumer_reads_every_partition_and_the_world_holds_what_it_committed() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    let written = VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_max_messages(RECORDS)
        .with_repeating_keys(KEYS)
        .start()
        .await?
        .ended(WITHIN)
        .await?;
    // The offset after the last record of each partition, which a consumer that read it all commits.
    let ends: BTreeMap<TopicPartition, i64> = written
        .offsets()
        .into_iter()
        .map(|(partition, offsets)| (partition, offsets.iter().max().map_or(0, |last| last + 1)))
        .collect();

    // The consumer joins its group alone, gets every partition, and commits after each poll that read something.
    let consumer = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .start()
        .await?;
    let read = consumer
        .until(
            "every record, and a commit of the end of each partition",
            |events| events.consumed() >= RECORDS && events.committed() == ends,
            WITHIN,
        )
        .await?;
    let joined = gaslight.world().state().await?;
    let left = consumer.stop().await?;
    let world = gaslight.world().state().await?;

    // The consumer read each record once: one that came twice shows here.
    assert_eq!(read.consumed(), RECORDS);
    assert_eq!(read.assignment(), TopicPartition::every(ORDERS, PARTITIONS));
    assert_eq!(read.failed_commits(), Vec::<&str>::new());
    assert!(left.shut_down());
    // The World knew the member while it read, and holds the commits of the group after it left.
    let members_while_joined: Vec<u32> = joined.groups.iter().map(|group| group.members).collect();
    assert_eq!(members_while_joined, [1]);
    let group = world.groups.first().context("the World holds the group")?;
    assert_eq!(group.group.as_str(), ANALYTICS_ETL);
    assert_eq!((group.protocol, group.members), (Some(ProtocolOfTheGroup::Classic), 0));
    let committed: BTreeMap<String, i64> = group
        .committed
        .iter()
        .map(|committed| {
            let offset = i64::try_from(u64::from(committed.offset))?;
            Ok((committed.partition.to_string(), offset))
        })
        .collect::<anyhow::Result<_>>()?;
    let ends_by_name: BTreeMap<String, i64> = ends
        .iter()
        .map(|(partition, end)| (partition.to_string(), *end))
        .collect();
    assert_eq!(committed, ends_by_name);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn two_java_consumers_of_the_classic_protocol_share_the_partitions_and_rebalance_when_one_leaves()
-> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_max_messages(RECORDS)
        .with_repeating_keys(KEYS)
        .start()
        .await?
        .ended(WITHIN)
        .await?;

    let every_partition = TopicPartition::every(ORDERS, PARTITIONS);

    let first = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .start()
        .await?;
    let alone = first
        .until(
            "every partition and every record",
            |events| events.assignment() == every_partition && events.consumed() >= RECORDS,
            WITHIN,
        )
        .await?;
    // The second one joins, and the group rebalances: each of the two holds a part, and together they hold all.
    let second = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .start()
        .await?;
    let part_of_the_second = second
        .until(
            "a part of the partitions",
            |events| !events.assignment().is_empty(),
            WITHIN,
        )
        .await?
        .assignment();
    let part_of_the_first = first
        .until(
            "a part of the partitions, and no longer all of them",
            |events| !events.assignment().is_empty() && events.assignment() != every_partition,
            WITHIN,
        )
        .await?
        .assignment();
    let shared = gaslight.world().state().await?;
    // The second one leaves, and the first one gets every partition back.
    let left = second.stop().await?;
    let alone_again = first
        .until(
            "every partition again",
            |events| events.assignment() == every_partition && events.assignments() > alone.assignments(),
            WITHIN,
        )
        .await?;
    let after = first.stop().await?;

    assert_eq!(alone.consumed(), RECORDS);
    assert!(part_of_the_first.is_disjoint(&part_of_the_second));
    let together: BTreeSet<TopicPartition> = part_of_the_first.union(&part_of_the_second).cloned().collect();
    assert_eq!(together, every_partition);
    let members_while_shared: Vec<u32> = shared.groups.iter().map(|group| group.members).collect();
    assert_eq!(members_while_shared, [2]);
    assert!(left.shut_down());
    assert_eq!(alone_again.assignment(), every_partition);
    // No record came twice: whoever took a partition over went on at the offset that the group had committed.
    assert_eq!(after.consumed() + left.consumed(), RECORDS);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn two_java_consumers_of_the_consumer_protocol_get_their_partitions_from_the_coordinator() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_max_messages(RECORDS)
        .with_repeating_keys(KEYS)
        .start()
        .await?
        .ended(WITHIN)
        .await?;

    let every_partition = TopicPartition::every(ORDERS, PARTITIONS);

    // Both consumers heartbeat to the coordinator, which assigns the partitions itself.
    let first = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_group_protocol(GroupProtocol::Consumer)
        .start()
        .await?;
    let alone = first
        .until(
            "every partition and every record",
            |events| events.assignment() == every_partition && events.consumed() >= RECORDS,
            WITHIN,
        )
        .await?;
    let second = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_group_protocol(GroupProtocol::Consumer)
        .start()
        .await?;
    let part_of_the_second = second
        .until(
            "a part of the partitions",
            |events| !events.assignment().is_empty(),
            WITHIN,
        )
        .await?
        .assignment();
    // The coordinator gives a partition to the second member once the first one said that it let go of it.
    let part_of_the_first = first
        .until(
            "a part of the partitions, and no longer all of them",
            |events| !events.assignment().is_empty() && events.assignment() != every_partition,
            WITHIN,
        )
        .await?
        .assignment();
    let shared = gaslight.world().state().await?;
    let left = second.stop().await?;
    let alone_again = first
        .until(
            "every partition again",
            |events| events.assignment() == every_partition,
            WITHIN,
        )
        .await?;
    let after = first.stop().await?;

    assert_eq!(alone.consumed(), RECORDS);
    assert_eq!(alone.failed_commits(), Vec::<&str>::new());
    // The coordinator gave the second member only what the first one had given up.
    assert!(part_of_the_first.is_disjoint(&part_of_the_second));
    let together: BTreeSet<TopicPartition> = part_of_the_first.union(&part_of_the_second).cloned().collect();
    assert_eq!(together, every_partition);
    let group: Vec<(Option<ProtocolOfTheGroup>, u32)> = shared
        .groups
        .iter()
        .filter(|group| group.group == ANALYTICS_ETL)
        .map(|group| (group.protocol, group.members))
        .collect();
    assert_eq!(group, [(Some(ProtocolOfTheGroup::Consumer), 2)]);
    assert!(left.shut_down());
    assert_eq!(alone_again.assignment(), every_partition);
    assert_eq!(after.consumed() + left.consumed(), RECORDS);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn the_java_clients_follow_the_leader_of_a_partition_when_its_broker_node_goes_down() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    let every_partition = TopicPartition::every(ORDERS, PARTITIONS);
    let moved = TopicPartition::new(ORDERS, LED_BY_THE_SECOND_NODE);
    let (max_age, a_second) = METADATA_MAX_AGE;

    // A producer that writes on, and a consumer that reads what it writes, both with metadata that they refresh
    // every second.
    let producer = VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_repeating_keys(KEYS)
        .with_throughput(RECORDS_PER_SECOND)
        .with_property(max_age, a_second)
        .start()
        .await?;
    let consumer = VerifiableConsumer::in_group(ANALYTICS_ETL)
        .reading(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_property(max_age, a_second)
        .start()
        .await?;
    producer
        .until(
            "acknowledgements of every partition",
            |events| events.offsets().keys().eq(&every_partition),
            WITHIN,
        )
        .await?;
    // The consumer has joined its group and reads every partition before a node goes down: a consumer that is
    // still joining then is another case.
    consumer
        .until(
            "records of every partition while every node is up",
            |events| {
                every_partition
                    .iter()
                    .all(|partition| events.read_up_to(partition).is_some())
            },
            WITHIN,
        )
        .await?;
    let before_on_the_moved = producer.events()?.acknowledged_on(&moved);
    // The second node goes down, and each partition that it led gets another leader.
    gaslight
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (SECOND_NODE), failover: true })
        .await?;
    producer
        .until(
            "acknowledgements of the partition whose leader moved",
            |events| events.acknowledged_on(&moved) >= before_on_the_moved + RECORDS_AFTER_THE_FAILOVER,
            WITHIN,
        )
        .await?;
    let written = producer.stop().await?;
    // The offset of the last record that each partition acknowledged, which the consumer reads up to.
    let last_offsets: BTreeMap<TopicPartition, i64> = written
        .offsets()
        .into_iter()
        .filter_map(|(partition, offsets)| Some((partition, offsets.into_iter().max()?)))
        .collect();
    consumer
        .until(
            "the last record that each partition acknowledged",
            |events| {
                last_offsets
                    .iter()
                    .all(|(partition, last)| events.read_up_to(partition) == Some(*last))
            },
            WITHIN,
        )
        .await?;
    let world = gaslight.world().state().await?;
    consumer.stop().await?;

    // The producer gave up on no record, and tried again what the node that went down never answered.
    let (sent, acknowledged) = written.totals().unwrap_or_default();
    assert_eq!(written.failed(), Vec::<&_>::new());
    assert_eq!(sent, acknowledged);
    // A partition gave its records the offsets from 0 on, also across the move of its leader: a record that the
    // producer sent twice is in the log once.
    for (partition, offsets) in &written.offsets() {
        let from_zero: Vec<i64> = (0..).take(offsets.len()).collect();
        assert_eq!(offsets, &from_zero, "{partition}");
    }
    assert!(last_offsets.keys().eq(&every_partition), "{last_offsets:?}");
    let leaders: Vec<_> = world
        .topics
        .iter()
        .filter(|topic| topic.topic == ORDERS)
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.leader)
        .collect();
    assert!(
        !leaders.contains(&None) && !leaders.contains(&Some(SECOND_NODE.into())),
        "{leaders:?}"
    );
    gaslight.stop().await;
    Ok(())
}
