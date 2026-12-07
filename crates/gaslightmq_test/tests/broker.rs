//! A test of a Kafka client starts a fake cluster in its own process: a proxy in front of a broker, which starts from
//! the world that the test writes, from a world of a workspace, or from the empty World. The test pauses and steps
//! the clock of the broker, breaks a broker node by hand, arms a rule as in front of a real cluster, and reads the
//! World back.
//!
//! This is how a user of GaslightMQ writes such a test. It needs no Docker: the broker is in the process of the test.
//! The clients under test are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the
//! proxy and nothing else.

use anyhow::Context;
use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::incident::{Consequence, Incident};
use gaslightmq_control_api::kernel::{BrokerId, Offset as LogOffset, PartitionNumber, TopicName, TopicPartition};
use gaslightmq_control_api::{RecordData, RecordFormat, TopicRecords};
use gaslightmq_kafka_client_native::{ConsumerConfiguration, KafkaConsumer, KafkaProducer};
use gaslightmq_test::{GaslightMq, GaslightMqStartError, incident, rule, selector, world};
use gaslightmq_wire::{Offset, Partition, Record};

/// The topic of the orders, and how many of them it holds when the World starts.
const ORDERS: &str = "orders";
const EXISTING_ORDERS: u64 = 1000;

/// The broker nodes of the cluster of a test. The orders have a partition for each of them, and every node holds a
/// replica of every partition, so each node leads one partition when the World starts.
const BROKER_NODES: u16 = 3;

/// The broker node that a test takes down, the partition of the orders that it leads when the World starts, and the
/// node with the next replica of that partition, which takes over.
const SECOND_BROKER: u16 = 2;
const LED_BY_THE_SECOND_BROKER: u16 = 1;
const THIRD_BROKER: u16 = 3;

/// The key of the first order of the partition that the second broker leads: the world gives every order the key
/// `order-{{seq}}`, and the sequence number of the first record of a partition is the number of the partition.
const FIRST_ORDER_KEY: &[u8] = b"order-1";

/// The group of the consumer of a test, and the session timeout of that consumer: the shortest that a broker of Kafka
/// takes by default.
const ANALYTICS_ETL: &str = "analytics-etl";
const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(6);

/// A step of the clock well past the session timeout of the consumer.
const PAST_THE_SESSION: TimeSpan = TimeSpan::from_secs(30);

/// The name of a world that a test writes without one.
const UNNAMED_WORLD: &str = "world";

/// A topic that no World of a test has until a client names it, and when its payment was settled, in milliseconds
/// since 1970.
const PAYMENTS: &str = "payments";
const SETTLED_AT: i64 = 1_700_000_000_000;

/// The one broker node of the empty World.
const ONLY_BROKER: u16 = 1;

/// The world of a pair of broker nodes, as a test writes it and as its file holds it: one topic with a partition for
/// each node and a replica of each partition on both nodes, and a group.
const PAIR_WORLD: &str = "pair-world";
const PAIR_SEED: u64 = 7;
const PAIR: u16 = 2;
const FIRST_OF_THE_PAIR: u16 = 1;
const SECOND_OF_THE_PAIR: u16 = 2;
const PAIR_WORLD_FILE: &str = "\
name: pair-world
seed: 7
brokers: 2
topics:
  - name: orders
    partitions: 2
    replication: 2
groups:
  - name: analytics-etl
";

/// The workspace of example 11, and its world: three broker nodes, two topics of virtual orders whose template and
/// schema are files, a topic of payments from a data file, and a topic that holds what clients produce.
const ORDERS_WORKSPACE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/11-complete-orders-setup/gaslight"
);
const ORDERS_WORLD: &str = "orders-world";

/// The topics of the world of example 11, in the order of their names.
const TOPICS_OF_THE_ORDERS_WORLD: [&str; 4] = ["audit.log", "orders.eu", "orders.us", "payments.settled"];

/// A topic of the world of example 11 whose orders the broker makes up from `templates/order.json`, and the key of
/// its first order: the world gives that topic the key `order-{{seq}}`.
const ORDERS_EU: &str = "orders.eu";
const FIRST_ORDER_OF_ORDERS_EU: &[u8] = b"order-0";

/// The topic of the world of example 11 whose records are the lines of `data/payments.jsonl`, the partition that
/// Kafka's partitioner sends the key `pay-1002` to, and how many records a test asks for there.
const PAYMENTS_SETTLED: &str = "payments.settled";
const DATA_FILE_OF_THE_PAYMENTS: &str = "data/payments.jsonl";
const PARTITION_OF_PAY_1002: &str = "payments.settled/1";
const PAY_1002: &str = "pay-1002";
const TEN_RECORDS: u32 = 10;

/// A number of broker nodes that no cluster has, and the key of a world that names it.
const NO_BROKER_NODES: u16 = 0;
const KEY_OF_THE_BROKER_NODES: &str = "brokers";

/// A world that the workspace of no test has, and what a start says that names it.
const NO_SUCH_WORLD: &str = "no-such-world";
const NO_SUCH_WORLD_IN_THE_WORKSPACE: &str = "environment \"broker\" does not fit the workspace: \
    environment \"broker\" refers to world \"no-such-world\", which does not exist";

/// More replicas of a partition than the one broker node of a world that names no broker nodes can hold, and what a
/// start says whose world asks for them: the world has no name of its own, so it is `world`, and the error names the
/// path of the key.
const THREE_REPLICAS: u32 = 3;
const MORE_REPLICAS_THAN_BROKER_NODES: &str = "world \"world\" does not fit the workspace: world \"world\": \
    the world does not read: topics[0].replication: topic orders has 3 replicas, and the cluster has 1 broker nodes";

/// The bootstrap server of a real cluster that no test reaches: a proxy that names a world never starts.
const SOME_CLUSTER: &str = "127.0.0.1:9092";

/// The Produce calls of a record whose first try is refused: that try, and the one after it.
const TRIES_OF_THE_PAYMENT: u64 = 2;

#[tokio::test]
async fn a_client_follows_the_leader_when_a_broker_node_goes_down_and_a_step_of_the_clock_ends_its_session()
-> anyhow::Result<()> {
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            // An empty group rebalances at once, so the consumer joins without a wait of the clock.
            configs: { group.initial.rebalance.delay.ms: 0 },
            topics: [{
                name: (ORDERS),
                partitions: (BROKER_NODES),
                replication: (BROKER_NODES),
                records: {
                    key: "order-{{seq}}",
                    template: { id: "order-{{seq}}", amount: "{{number 5 500}}" },
                    existing: (EXISTING_ORDERS),
                },
            }],
        })
        .start()
        .await?;
    let mut configuration = ConsumerConfiguration::new(gaslight.bootstrap());
    configuration.session_timeout = SESSION_TIMEOUT;
    let consumer = KafkaConsumer::new(configuration);
    consumer.join_group(ANALYTICS_ETL).await?;
    consumer.sync_group(ANALYTICS_ETL).await?;
    let partition = Partition::from(u32::from(LED_BY_THE_SECOND_BROKER));
    let from_the_second_broker = consumer.fetch(ORDERS, partition, Offset::new(0)).await?;

    let paused = gaslight.clock().pause().await?;
    let down = gaslight
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (SECOND_BROKER), failover: true })
        .await?;
    // The consumer still knows the second broker as the leader: it learns who leads now, and reads there.
    let from_the_new_leader = consumer.fetch(ORDERS, partition, Offset::new(0)).await?;
    let stepped = gaslight.clock().step(PAST_THE_SESSION).await?;
    let world = gaslight.world().state().await?;

    // The incident moved the partition that the second broker led, because the test asked for failover.
    let moved = TopicPartition::new(TopicName::new(ORDERS)?, PartitionNumber::from(LED_BY_THE_SECOND_BROKER));
    assert!(
        down.consequences().iter().any(|consequence| matches!(
            consequence,
            Consequence::Incident(Incident::LeaderMoves { partition, .. }) if partition == &moved
        )),
        "{down:?}"
    );
    // The broker makes up the same orders, whoever leads their partition.
    let first = from_the_new_leader
        .first()
        .context("the partition holds orders when the World starts")?;
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_KEY));
    assert_eq!(from_the_new_leader, from_the_second_broker);
    // The clock stood still, and the step moved it past the session of the consumer at once.
    assert_eq!(stepped.speed, Speed::PAUSED);
    assert_eq!(stepped.at, paused.at + PAST_THE_SESSION.duration());
    assert_eq!(world.clock, stepped);
    // The World started from the world of the test, which has no name of its own.
    assert_eq!(world.world, Some(UNNAMED_WORLD.parse()?));
    let orders = world
        .topics
        .iter()
        .find(|topic| topic.topic == ORDERS)
        .context("the World has the topic of the orders")?;
    let led_by_the_third = &orders.partitions[usize::from(LED_BY_THE_SECOND_BROKER)];
    assert_eq!(led_by_the_third.leader, Some(BrokerId::from(THIRD_BROKER)));
    assert!(!led_by_the_third.in_sync.contains(&BrokerId::from(SECOND_BROKER)));
    // The session of the consumer ended on the clock of the broker, so its group has no member any more.
    let group = world
        .groups
        .iter()
        .find(|group| group.group == ANALYTICS_ETL)
        .context("the World has the group of the consumer")?;
    assert_eq!(group.members, 0);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_client_creates_its_topic_in_the_empty_world() -> anyhow::Result<()> {
    // No world: the broker starts from the empty World, with one broker node and no topic.
    let gaslight = GaslightMq::broker().start().await?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(SETTLED_AT);

    // The producer names a topic that is not there, and the broker creates it as a broker of Kafka does.
    let written = KafkaProducer::from(gaslight.bootstrap())
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let read = KafkaConsumer::from(gaslight.bootstrap())
        .fetch(PAYMENTS, Partition::new(0), Offset::new(0))
        .await?;
    let world = gaslight.world().state().await?;

    assert_eq!(written, Ok(Offset::new(0)));
    assert_eq!(read, [payment.with_offset(Offset::new(0))]);
    // The World started from no world definition, and holds the topic that the client created, with its record.
    assert_eq!(world.world, None);
    let [payments] = world.topics.as_slice() else {
        anyhow::bail!(
            "the World holds other topics than the one of the client: {:?}",
            world.topics
        );
    };
    assert_eq!(payments.topic, PAYMENTS);
    assert_eq!(payments.records, TopicRecords::Produced);
    let [partition] = payments.partitions.as_slice() else {
        anyhow::bail!(
            "a new topic of the empty World has one partition: {:?}",
            payments.partitions
        );
    };
    assert_eq!(partition.leader, Some(BrokerId::from(ONLY_BROKER)));
    assert_eq!(partition.replicas, [BrokerId::from(ONLY_BROKER)]);
    assert_eq!(partition.end, LogOffset::from(1));
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_that_a_test_writes_starts_the_world_that_the_text_of_its_file_starts() -> anyhow::Result<()> {
    let written = GaslightMq::broker()
        .with_world(world! {
            name: (PAIR_WORLD),
            seed: (PAIR_SEED),
            brokers: (PAIR),
            topics: [{ name: (ORDERS), partitions: (PAIR), replication: (PAIR) }],
            groups: [{ name: (ANALYTICS_ETL) }],
        })
        .start()
        .await?;
    let pasted = GaslightMq::broker().with_world(PAIR_WORLD_FILE).start().await?;

    let world = written.world().state().await?;
    let of_the_file = pasted.world().state().await?;

    // The World is the one that the test wrote: its name, its topic with a replica of each partition on both nodes,
    // and its group, which never had a member.
    assert_eq!(world.world, Some(PAIR_WORLD.parse()?));
    let [orders] = world.topics.as_slice() else {
        anyhow::bail!("the World holds other topics than the orders: {:?}", world.topics);
    };
    assert_eq!(orders.topic, ORDERS);
    assert_eq!(orders.records, TopicRecords::Produced);
    let (first, second) = (BrokerId::from(FIRST_OF_THE_PAIR), BrokerId::from(SECOND_OF_THE_PAIR));
    let leaders: Vec<Option<BrokerId>> = orders.partitions.iter().map(|partition| partition.leader).collect();
    assert_eq!(leaders, [Some(first), Some(second)]);
    let replicas: Vec<&[BrokerId]> = orders
        .partitions
        .iter()
        .map(|partition| partition.replicas.as_slice())
        .collect();
    assert_eq!(replicas, [[first, second], [second, first]]);
    let [group] = world.groups.as_slice() else {
        anyhow::bail!(
            "the World holds other groups than the one of the world: {:?}",
            world.groups
        );
    };
    assert_eq!(group.group, ANALYTICS_ETL);
    assert_eq!((group.protocol, group.members), (None, 0));
    // The text of the file starts the same World: the same cluster, the same topics and the same groups.
    assert_eq!(of_the_file.world, world.world);
    assert_eq!(of_the_file.cluster, world.cluster);
    assert_eq!(of_the_file.topics, world.topics);
    assert_eq!(of_the_file.groups, world.groups);
    written.stop().await;
    pasted.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_of_a_workspace_starts_by_its_name_with_the_files_that_it_names() -> anyhow::Result<()> {
    let gaslight = GaslightMq::broker()
        .with_workspace(ORDERS_WORKSPACE)
        .with_world(ORDERS_WORLD)
        .start()
        .await?;

    // The broker makes up the orders from the template and the schema that the world names by their paths.
    let orders = KafkaConsumer::from(gaslight.bootstrap())
        .fetch(ORDERS_EU, Partition::new(0), Offset::new(0))
        .await?;
    let settled = gaslight
        .world()
        .records(&PARTITION_OF_PAY_1002.parse()?, LogOffset::from(0), TEN_RECORDS)
        .await?;
    let world = gaslight.world().state().await?;

    let first = orders
        .first()
        .context("orders.eu/0 holds orders when the World starts")?;
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_OF_ORDERS_EU));
    // The payments are the lines of the data file, each in the partition of its key.
    let keys: Vec<Option<RecordData>> = settled.records.into_iter().map(|record| record.key).collect();
    assert_eq!(keys, [Some(RecordData::Json(PAY_1002.into()))]);
    assert_eq!(world.world, Some(ORDERS_WORLD.parse()?));
    let topics: Vec<&str> = world.topics.iter().map(|topic| topic.topic.as_str()).collect();
    assert_eq!(topics, TOPICS_OF_THE_ORDERS_WORLD);
    let payments = world
        .topics
        .iter()
        .find(|topic| topic.topic == PAYMENTS_SETTLED)
        .context("the World has the topic of the payments")?;
    assert_eq!(
        payments.records,
        TopicRecords::File {
            file: DATA_FILE_OF_THE_PAYMENTS.to_owned(),
            format: RecordFormat::Json
        }
    );
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_rule_refuses_the_produce_of_a_client_in_front_of_a_broker_as_in_front_of_a_cluster() -> anyhow::Result<()> {
    let gaslight = GaslightMq::broker().recording_from_the_start().start().await?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(SETTLED_AT);
    let mut produces = gaslight.follow(selector! { api: Produce }).await?;

    // The first Produce is told that its broker no longer leads the partition, though nothing moved in the World.
    let leader_moves = gaslight
        .rules()
        .arm(rule! {
            selector: { api: Produce },
            action: { lie: refusal, error: NOT_LEADER_OR_FOLLOWER },
            trigger: { first: 1 },
        })
        .await?;
    let written = KafkaProducer::from(gaslight.bootstrap())
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    produces.wait_for(TRIES_OF_THE_PAYMENT).await?;
    let recording = gaslight.recordings().current().await?;
    recording.stop().await?;
    let recorded = recording.query(selector! { api: Produce }).await?;
    let world = gaslight.world().state().await?;

    // The producer tried again, and the recording shows the try that the rule refused.
    assert_eq!(written, Ok(Offset::new(0)));
    let applied: Vec<bool> = recorded
        .calls
        .iter()
        .map(|call| call.explanation().applied(&leader_moves))
        .collect();
    assert_eq!(applied, [true, false]);
    // The refusal came before the broker, so the World holds the payment once.
    let ends: Vec<LogOffset> = world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.end)
        .collect();
    assert_eq!(ends, [LogOffset::from(1)]);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_that_does_not_read_fails_the_start_with_the_path_of_its_key() {
    let started = GaslightMq::broker()
        .with_world(world! { brokers: (NO_BROKER_NODES) })
        .start()
        .await;

    let Err(GaslightMqStartError::WorldUnreadable { error }) = started else {
        panic!("a world of no broker node started, or failed for another reason");
    };
    assert_eq!(error.path.as_deref(), Some(KEY_OF_THE_BROKER_NODES));
}

#[tokio::test]
async fn a_world_that_is_no_start_of_a_world_fails_the_start() {
    // One broker node holds one replica of a partition, and no more.
    let started = GaslightMq::broker()
        .with_world(world! { topics: [{ name: (ORDERS), replication: (THREE_REPLICAS) }] })
        .start()
        .await;

    let Err(GaslightMqStartError::WorldNotTaken { error }) = started else {
        panic!("a world with more replicas than broker nodes started, or failed for another reason");
    };
    assert_eq!(error.to_string(), MORE_REPLICAS_THAN_BROKER_NODES);
}

#[tokio::test]
async fn a_world_that_the_workspace_does_not_have_fails_the_start() {
    let started = GaslightMq::broker().with_world(NO_SUCH_WORLD).start().await;

    let Err(GaslightMqStartError::EnvironmentNotCreated { error }) = started else {
        panic!("a broker started from a world that is not there, or failed for another reason");
    };
    assert_eq!(error.to_string(), NO_SUCH_WORLD_IN_THE_WORKSPACE);
}

#[tokio::test]
async fn a_proxy_in_front_of_a_real_cluster_starts_from_no_world() -> anyhow::Result<()> {
    let started = GaslightMq::proxy_in_front_of(SOME_CLUSTER.parse()?)
        .with_world(world! { brokers: (BROKER_NODES) })
        .start()
        .await;

    assert_eq!(started.err(), Some(GaslightMqStartError::WorldWithoutBroker));
    Ok(())
}
