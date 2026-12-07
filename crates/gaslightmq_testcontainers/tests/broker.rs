//! A test of a Kafka client starts a fake cluster in a container next to it: the image of GaslightMQ runs a proxy in
//! front of a broker, which starts from the world that the test writes, from a world of the workspace that the test
//! hands over, or from the empty World. The test pauses and steps the clock of the broker, breaks a broker node by
//! hand and reads the World back, through the control plane of the container, and asks the built-in schema registry
//! where the container publishes it.
//!
//! This is how a user of GaslightMQ writes such a test with the image of a release. It starts no Kafka and sets up
//! no network: the container alone is the cluster. The tests need Docker, and the image of GaslightMQ:
//! `just test-image` builds it, and names it in `GASLIGHTMQ_IMAGE`.
//! The clients under test are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the
//! proxy and nothing else.

use anyhow::Context;
use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::incident::{Consequence, Incident};
use gaslightmq_control_api::kernel::{BrokerId, Offset as LogOffset, TopicPartition};
use gaslightmq_control_api::{RecordFormat, TopicRecords};
use gaslightmq_kafka_client_api::ClientError;
use gaslightmq_kafka_client_native::{ConsumerConfiguration, KafkaConsumer, KafkaProducer, ProducerConfiguration};
use gaslightmq_test_kafka::ContainerNetwork;
use gaslightmq_testcontainers::{GaslightMqContainer, GaslightMqContainerStartError, incident, world};
use gaslightmq_wire::{Offset, Partition, Record, ResponseError};

/// The topic of the orders, and how many of them it holds when the World starts.
const ORDERS: &str = "orders";
const EXISTING_ORDERS: u64 = 1000;

/// The broker nodes of the cluster of a test. The orders have a partition for each of them, and every node holds a
/// replica of every partition, so each node leads one partition when the World starts.
const BROKER_NODES: u16 = 3;

/// The broker node that leads each partition of the orders when the World starts, in the order of the partitions.
const LEADERS_AT_THE_START: [u16; 3] = [1, 2, 3];

/// The key of the first order of each partition of the orders: the world gives every order the key `order-{{seq}}`,
/// and the sequence number of the first record of a partition is the number of the partition.
const FIRST_ORDER_KEYS: [&[u8]; 3] = [b"order-0", b"order-1", b"order-2"];

/// The broker node that a test takes down, the partition of the orders that it leads when the World starts, as a
/// client names it and as the World does, the key of the first order of that partition, and the node with the next
/// replica of that partition, which takes over.
const SECOND_BROKER: u16 = 2;
const LED_BY_THE_SECOND_BROKER: u32 = 1;
const ORDERS_OF_THE_SECOND_BROKER: &str = "orders/1";
const FIRST_ORDER_OF_THE_SECOND_BROKER: &[u8] = b"order-1";
const THIRD_BROKER: u16 = 3;

/// The group of the consumer of a test, and the session timeout of that consumer: the shortest that a broker of Kafka
/// takes by default.
const ANALYTICS_ETL: &str = "analytics-etl";
const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(6);

/// A step of the clock well past the session timeout of the consumer.
const PAST_THE_SESSION: TimeSpan = TimeSpan::from_secs(30);

/// The name of a world that a test writes without one: crates.md § What a test says gives it, "a world without a name
/// is `world`", and the file that the workspace in the container gets for it.
const UNNAMED_WORLD: &str = "world";
const FILE_OF_THE_UNNAMED_WORLD: &str = "worlds/world.yaml";

/// The name of the environment of a proxy in front of a broker that the test names no other for.
const BROKER: &str = "broker";

/// A topic that no World of a test has until a client names it, and the payment that a client writes there: its key,
/// its value, and when it was settled, in milliseconds since 1970.
const PAYMENTS: &str = "payments";
const PAYMENT_KEY: &str = "p-1";
const SETTLED: &str = "settled";
const SETTLED_AT: i64 = 1_700_000_000_000;

/// The order that a client writes to a topic of orders: its key, its value, and when it was placed, in milliseconds
/// since 1970.
const ORDER_KEY: &str = "o-1";
const PLACED: &str = "placed";
const PLACED_AT: i64 = 1_700_000_000_000;

/// What the name of the network of a test starts with, and what the hostname of the proxy on that network does.
const PAYMENTS_TEST: &str = "payments-test";
const GASLIGHT: &str = "gaslight";

/// The one broker node of the empty World.
const ONLY_BROKER: u16 = 1;

/// Example 06: a workspace whose world `orders-world` has one topic of Avro orders, with the schema of
/// `schemas/order.avsc`, which the built-in registry serves as the subject of the values of that topic.
const EXAMPLE_06: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/06-avro-and-schema-registry"
);
const ORDERS_WORLD: &str = "orders-world";
const ORDER_SUBJECTS: &str = r#"["orders-value"]"#;

/// Example 09: a workspace with a rule that loses acknowledgements of the order topics, and no world.
const EXAMPLE_09: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/09-proxy-in-front-of-real-kafka"
);
const LOST_ACKNOWLEDGEMENTS: &str = "order-acknowledgements-get-lost";
const ORDERS_EU: &str = "orders.eu";

/// The ports that the image exposes for the bootstrap listener of the proxy and for the schema registry of a broker,
/// where the containers of a network reach them.
const BOOTSTRAP_PORT_OF_THE_IMAGE: u16 = 9092;
const SCHEMA_REGISTRY_PORT_OF_THE_IMAGE: u16 = 8081;

/// A producer that reports the first answer it gets, and does not try again.
const NO_RETRIES: u32 = 0;

/// A number of broker nodes that no cluster has, and the key of a world that names it.
const NO_BROKER_NODES: u16 = 0;
const KEY_OF_THE_BROKER_NODES: &str = "brokers";

/// A text that is YAML, and no map: the list of two topics.
const A_LIST_OF_TOPICS: &str = "- orders\n- payments\n";

/// A world of the workspace of a test that is called `world`, as its file holds it.
const WORLD_OF_THE_WORKSPACE: &str = "name: world\nbrokers: 3\n";

#[tokio::test]
async fn a_client_creates_its_topic_in_the_empty_world_of_a_container() -> anyhow::Result<()> {
    // No world, no cluster and no network: the broker starts from the empty World, with one broker node and no topic.
    let gaslight = GaslightMqContainer::broker().start().await?;
    let payment = Record::new(SETTLED).with_key(PAYMENT_KEY).with_timestamp(SETTLED_AT);

    // The producer names a topic that is not there, and the broker creates it as a broker of Kafka does.
    let written = KafkaProducer::from(gaslight.bootstrap())
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let read = KafkaConsumer::from(gaslight.bootstrap())
        .fetch(PAYMENTS, Partition::new(0), Offset::new(0))
        .await?;
    let world = gaslight.world().state().await?;

    assert_eq!(gaslight.environment().as_str(), BROKER);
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
    assert_eq!(partition.end, LogOffset::from(1));
    // The test asked for no schema registry, so the container has none.
    assert_eq!(gaslight.schema_registry(), None);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_client_reads_the_orders_that_the_broker_makes_up_from_the_world_that_the_test_wrote() -> anyhow::Result<()> {
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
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
    let consumer = KafkaConsumer::from(gaslight.bootstrap());

    // Each partition has its leader on another broker node, which the consumer reaches where the container publishes
    // the listener of that node. Nobody produced an order: the broker makes each one up when the consumer asks.
    let mut first_keys = Vec::new();
    for partition in 0..u32::from(BROKER_NODES) {
        let orders = consumer
            .fetch(ORDERS, Partition::new(partition), Offset::new(0))
            .await?;
        let first = orders
            .into_iter()
            .next()
            .context("every partition holds orders when the World starts")?;
        first_keys.push(first.key);
    }
    let world = gaslight.world().state().await?;

    let made_up: Vec<Option<&[u8]>> = first_keys.iter().map(Option::as_deref).collect();
    assert_eq!(made_up, FIRST_ORDER_KEYS.map(Some));
    // The World started from the world of the test, which has no name of its own.
    assert_eq!(world.world, Some(UNNAMED_WORLD.parse()?));
    let leaders: Vec<Option<BrokerId>> = world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.leader)
        .collect();
    assert_eq!(leaders, LEADERS_AT_THE_START.map(|node| Some(BrokerId::from(node))));
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_client_follows_the_leader_when_a_broker_node_goes_down_and_a_step_of_the_clock_ends_its_session()
-> anyhow::Result<()> {
    let gaslight = GaslightMqContainer::broker()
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
    let from_the_second_broker = consumer
        .fetch(ORDERS, Partition::new(LED_BY_THE_SECOND_BROKER), Offset::new(0))
        .await?;

    let paused = gaslight.clock().pause().await?;
    let down = gaslight
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (SECOND_BROKER), failover: true })
        .await?;
    // The consumer still knows the second broker as the leader: it learns who leads now, and reads there.
    let from_the_new_leader = consumer
        .fetch(ORDERS, Partition::new(LED_BY_THE_SECOND_BROKER), Offset::new(0))
        .await?;
    let stepped = gaslight.clock().step(PAST_THE_SESSION).await?;
    let world = gaslight.world().state().await?;

    // The incident moved the partition that the second broker led, because the test asked for failover.
    let moved: TopicPartition = ORDERS_OF_THE_SECOND_BROKER.parse()?;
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
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_OF_THE_SECOND_BROKER));
    assert_eq!(from_the_new_leader, from_the_second_broker);
    // The clock stood still, and the step moved it past the session of the consumer at once.
    assert_eq!(stepped.speed, Speed::PAUSED);
    assert_eq!(stepped.at, paused.at + PAST_THE_SESSION.duration());
    assert_eq!(world.clock, stepped);
    let led_by_the_third = world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .find(|partition| partition.partition == moved.partition())
        .context("the orders have the partition that the second broker led")?;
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
async fn a_clock_that_the_configuration_starts_paused_stands_still_until_the_test_steps_it() -> anyhow::Result<()> {
    let mut configuration = GaslightMqContainer::broker();
    configuration.clock_speed = Speed::PAUSED;
    let gaslight = configuration.start().await?;

    let started = gaslight.clock().state().await?;
    let stepped = gaslight.clock().step(PAST_THE_SESSION).await?;
    let world = gaslight.world().state().await?;

    assert_eq!(started.speed, Speed::PAUSED);
    assert_eq!(stepped.at, started.at + PAST_THE_SESSION.duration());
    assert_eq!(world.clock, stepped);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn the_schema_registry_of_a_world_of_the_workspace_answers_where_the_container_publishes_it() -> anyhow::Result<()>
{
    // The files of example 06 are copied into the container: its world, by its name, and the schema that it names.
    let gaslight = GaslightMqContainer::broker()
        .with_workspace(EXAMPLE_06)
        .with_world(ORDERS_WORLD)
        .with_schema_registry()
        .start()
        .await?;
    let registry = gaslight
        .schema_registry_url()
        .context("the test asked for a schema registry")?;

    let subjects = reqwest::get(format!("{registry}/subjects")).await?.text().await?;
    let orders = KafkaConsumer::from(gaslight.bootstrap())
        .fetch(ORDERS, Partition::new(0), Offset::new(0))
        .await?;
    let world = gaslight.world().state().await?;

    // The registry serves the schema of the values of the one topic of the world.
    assert_eq!(subjects, ORDER_SUBJECTS);
    assert_eq!(
        gaslight.schema_registry().map(|address| format!("http://{address}")),
        Some(registry)
    );
    // The broker makes up the orders of that topic from the schema that the world names by its path.
    let first = orders.first().context("orders/0 holds orders when the World starts")?;
    assert_eq!(first.offset, Some(Offset::new(0)));
    assert_eq!(world.world, Some(ORDERS_WORLD.parse()?));
    let [topic] = world.topics.as_slice() else {
        anyhow::bail!("the World holds other topics than the orders: {:?}", world.topics);
    };
    assert!(
        matches!(
            topic.records,
            TopicRecords::Virtual {
                format: RecordFormat::Avro,
                ..
            }
        ),
        "{:?}",
        topic.records
    );
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_that_the_test_wrote_stands_next_to_the_rules_of_the_workspace_that_it_hands_over() -> anyhow::Result<()>
{
    // The files of example 09 hold a rule and no world: the copy of the workspace gets the world of the test.
    let gaslight = GaslightMqContainer::broker()
        .with_workspace(EXAMPLE_09)
        .with_world(world! { topics: [{ name: (ORDERS_EU) }] })
        .arming(LOST_ACKNOWLEDGEMENTS)
        .start()
        .await?;
    // The rule of the workspace loses one in ten acknowledgements. A firing skips the chance for the next Produce.
    let [lost] = gaslight.armed() else {
        anyhow::bail!(
            "the container armed other rules than the one of the test: {:?}",
            gaslight.armed()
        );
    };
    lost.fire().await?;
    let mut producer = ProducerConfiguration::new(gaslight.bootstrap());
    producer.retries = NO_RETRIES;
    let placed = Record::new(PLACED).with_key(ORDER_KEY).with_timestamp(PLACED_AT);

    let written = KafkaProducer::new(producer)
        .send(ORDERS_EU, Partition::new(0), std::slice::from_ref(&placed))
        .await;
    let world = gaslight.world().state().await?;

    assert_eq!(
        written,
        Err(ClientError::Refused {
            error: ResponseError::RequestTimedOut
        })
    );
    // The World holds the record that the client was told it lost.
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
async fn a_broker_reached_on_the_network_names_its_broker_nodes_to_a_client_in_another_container_of_it()
-> anyhow::Result<()> {
    // The container runtime creates the network with the first container that joins it.
    let network = ContainerNetwork::unique(PAYMENTS_TEST);
    // The name of a container is unique on the machine, as the name of the network is.
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .reached_on_network(network.name(), &hostname)
        .with_schema_registry()
        .start()
        .await?;
    // The client in another container of the network is a proxy in front of the fake cluster, which the test reaches
    // on the machine. It follows the broker node that the broker names to it under its hostname.
    let client = GaslightMqContainer::proxy_in_front_of(gaslight.bootstrap_servers().parse()?)
        .with_network(network.name())
        .start()
        .await?;
    let payment = Record::new(SETTLED).with_key(PAYMENT_KEY).with_timestamp(SETTLED_AT);

    let written = KafkaProducer::from(client.bootstrap())
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let world = gaslight.world().state().await?;

    assert_eq!(
        gaslight.bootstrap_servers(),
        format!("{hostname}:{BOOTSTRAP_PORT_OF_THE_IMAGE}")
    );
    // The containers of the network reach the registry under the hostname too, and the container publishes its
    // control plane alone.
    assert_eq!(
        gaslight.schema_registry_url(),
        Some(format!("http://{hostname}:{SCHEMA_REGISTRY_PORT_OF_THE_IMAGE}"))
    );
    assert_eq!(written, Ok(Offset::new(0)));
    // The World of the broker holds the record that the client wrote through the proxy in front of it.
    let ends: Vec<LogOffset> = world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.end)
        .collect();
    assert_eq!(ends, [LogOffset::from(1)]);
    client.stop().await;
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_that_is_no_start_of_a_world_ends_the_process_which_names_its_file_and_its_key() -> anyhow::Result<()> {
    let started = GaslightMqContainer::broker()
        .with_world(world! { brokers: (NO_BROKER_NODES) })
        .start()
        .await;

    // The process in the container reads the world, as it reads every file of its workspace.
    match started {
        Err(GaslightMqContainerStartError::NotReady { log, .. }) => {
            assert!(log.contains(FILE_OF_THE_UNNAMED_WORLD), "{log}");
            assert!(log.contains(KEY_OF_THE_BROKER_NODES), "{log}");
        }
        other => anyhow::bail!("a world of no broker node started, or failed for another reason: {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn a_world_that_is_no_map_starts_no_container() -> anyhow::Result<()> {
    // The text is read before any container starts, so this needs no image.
    let started = GaslightMqContainer::broker().with_world(A_LIST_OF_TOPICS).start().await;

    match started {
        Err(GaslightMqContainerStartError::WorldUnreadable { error }) => assert_eq!(error.path, None),
        other => anyhow::bail!("a list started as a world, or failed for another reason: {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn a_world_whose_file_the_workspace_of_the_test_holds_already_starts_no_container() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let file = workspace.path().join(FILE_OF_THE_UNNAMED_WORLD);
    std::fs::create_dir_all(file.parent().context("the file of a world is in a directory")?)?;
    std::fs::write(&file, WORLD_OF_THE_WORKSPACE)?;

    // The workspace is read before any container starts, so this needs no image.
    let started = GaslightMqContainer::broker()
        .with_workspace(workspace.path())
        .with_world(world! { brokers: (BROKER_NODES) })
        .start()
        .await;

    match started {
        Err(GaslightMqContainerStartError::WorldFileTaken { directory, file }) => {
            assert_eq!(directory, workspace.path());
            assert_eq!(file, FILE_OF_THE_UNNAMED_WORLD);
        }
        other => anyhow::bail!("a world took the file of another, or failed for another reason: {other:?}"),
    }
    Ok(())
}
