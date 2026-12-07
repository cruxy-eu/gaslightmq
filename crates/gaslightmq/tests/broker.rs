//! A program starts a fake cluster with `gaslightmq::Broker`: a proxy with a broker behind it, from a world of a
//! workspace, from a world that the program writes itself, or from the empty World. A real client fetches the records
//! that the broker makes up, and the program reads and changes the World through the host that the broker hands out.
//!
//! The broker is in the process of the test, so the tests need no Docker.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the proxy and
//! nothing else. A program listens where it is told: every listener of a test takes a free port of `127.0.0.1`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use gaslightmq::clock::{Speed, TimeSpan};
use gaslightmq::environment::{BrokerListeners, ListenAddress, Listeners, WorldName};
use gaslightmq::field::Endpoint;
use gaslightmq::journal::ChangeSurface;
use gaslightmq::kernel::{BrokerId, Offset, PartitionNumber, TopicPartition};
use gaslightmq::wire::{Offset as WireOffset, Partition, Record};
use gaslightmq::world::{TopicDefinition, WorldDefinition};
use gaslightmq::{Broker, BrokerStartError, WorkspaceFiles, world};
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};

/// The workspace of example 11: its world `orders-world` has three broker nodes, two topics of virtual orders, a
/// topic of payments from a file, and a topic that holds what clients produce.
const EXAMPLE_11: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/11-complete-orders-setup/gaslight"
);
const ORDERS_WORLD: &str = "orders-world";

/// A topic of the world of example 11 whose records the broker makes up: a hundred million orders that are there
/// when the World starts.
const ORDERS_EU: &str = "orders.eu";

/// The key of the first order of `orders.eu/0`. The world of example 11 gives that topic the key `order-{{seq}}`,
/// and the first record of a partition has the sequence number 0.
const FIRST_ORDER_KEY: &[u8] = b"order-0";

/// Where the log of `orders.eu/0` ends when the World of example 11 starts: a hundred million orders fill the six
/// partitions of the topic in turn, 16 666 666 each, and one more in each of the first four.
const EXISTING_IN_ORDERS_EU_0: u32 = 16_666_667;

/// The topic of the world of example 11 that starts empty, and holds what clients produce.
const AUDIT_LOG: &str = "audit.log";

/// The world that a program writes itself, and its one topic.
const AUDIT_WORLD: &str = "audit-world";

/// The world that a program writes inline has no name, so it is called `world`. It has three broker nodes, and its
/// topic of orders has a replica on each of them.
const UNNAMED_WORLD: &str = "world";
const ORDERS: &str = "orders";
const THREE_NODES: u16 = 3;

/// A topic that no World of a test has until a client names it.
const PAYMENTS: &str = "payments";

/// The name of the environment of a broker that the program does not name: the default of `Broker`, which is the
/// one of `gmq start --simulated`.
const DEFAULT_NAME_OF_A_BROKER: &str = "broker";

/// The partition that the clients of these tests write to and read from, and that the tests read in the World.
const FIRST_PARTITION: u16 = 0;

/// The address that the listeners of a test listen on, and that its clients connect to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port.
const ANY_PORT: u16 = 0;

/// When the records of these tests were written, in milliseconds since 1970.
/// A record with a timestamp of its own reads back as it was written.
const WRITTEN_AT: i64 = 1_700_000_000_000;

/// A step of the clock of a broker.
const HALF_A_MINUTE: TimeSpan = TimeSpan::from_secs(30);

#[tokio::test]
async fn a_client_fetches_the_made_up_records_of_a_broker_of_a_world_of_the_workspace() -> anyhow::Result<()> {
    let orders_world: WorldName = ORDERS_WORLD.parse()?;
    let on_free_ports = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    // The files of the example are read, and never written.
    let example = WorkspaceFiles::in_directory(EXAMPLE_11).read_only();
    let fake = Broker::of(orders_world)
        .listening_on(on_free_ports)
        .with_workspace(example)
        .await?
        .start()
        .await?;
    let orders_eu_0 = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(FIRST_PARTITION));

    let made_up = KafkaConsumer::from(fake.bootstrap())
        .fetch(ORDERS_EU, Partition::new(FIRST_PARTITION.into()), WireOffset::new(0))
        .await?;
    // The World of the broker, read through the host that the broker hands out.
    let state = fake.host().world(fake.environment()).await?;

    // The broker makes up the orders of the World when a consumer asks for them.
    let first = made_up
        .first()
        .expect("orders.eu/0 holds records when the World starts");
    assert_eq!(first.offset, Some(WireOffset::new(0)));
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_KEY));
    // The environment is called `broker`, whatever its world is called, and every node of the World is an endpoint
    // of its proxy.
    assert_eq!(fake.environment().as_str(), DEFAULT_NAME_OF_A_BROKER);
    let node = |id: u16| Endpoint::Broker(BrokerId::from(id));
    assert_eq!(
        fake.host().endpoints(fake.environment())?,
        [Endpoint::Bootstrap, node(1), node(2), node(3)]
    );
    let end = state
        .world
        .partition(&orders_eu_0)
        .map(|partition| partition.log().high_watermark());
    // The orders that were there at the start are there, and more arrive while the clock of the broker runs.
    assert!(end >= Some(Offset::from(EXISTING_IN_ORDERS_EU_0)), "{end:?}");
    // Nobody asked for a control plane, so none listens.
    assert!(fake.control().is_none());
    assert_eq!(fake.control_plane(), None);

    fake.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_broker_starts_from_the_world_that_a_program_writes_and_has_a_control_plane_when_asked() -> anyhow::Result<()>
{
    // A world with one topic, which holds what clients produce. The program names no workspace, so it lives in
    // memory.
    let audit_world = WorldDefinition::new(AUDIT_WORLD.parse()?).with_topic(TopicDefinition::new(AUDIT_LOG.parse()?));
    let on_free_ports = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let on_a_free_port = SocketAddr::new(LOCALHOST, ANY_PORT);
    let fake = Broker::of(audit_world.clone())
        .listening_on(on_free_ports)
        .with_control_plane(on_a_free_port)
        .start()
        .await?;
    let audited = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_timestamp(WRITTEN_AT);

    let written = KafkaProducer::from(fake.bootstrap())
        .send(
            AUDIT_LOG,
            Partition::new(FIRST_PARTITION.into()),
            std::slice::from_ref(&audited),
        )
        .await;
    let read = KafkaConsumer::from(fake.bootstrap())
        .fetch(AUDIT_LOG, Partition::new(FIRST_PARTITION.into()), WireOffset::new(0))
        .await?;
    // The program drives the clock of the broker through the host.
    let paused = fake
        .host()
        .set_clock_speed(fake.environment(), Speed::PAUSED, ChangeSurface::Api)
        .await?;
    let stepped = fake
        .host()
        .step_clock(fake.environment(), HALF_A_MINUTE, ChangeSurface::Api)
        .await?;
    // The control plane that the program asked for says the same of the clock, through the client that the broker
    // hands out.
    let control = fake.control().expect("the program asked for a control plane");
    let told = control.environment(fake.environment().clone()).clock().state().await?;
    let state = fake.host().world(fake.environment()).await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert_eq!(read, [audited.with_offset(WireOffset::new(0))]);
    assert_eq!(stepped.speed, Speed::PAUSED);
    assert_eq!(stepped.at, paused.at + HALF_A_MINUTE.duration());
    assert_eq!(told.at, stepped.at);
    // The workspace took the world of the program, and the broker started from it.
    assert_eq!(state.definition.as_deref(), Some(&audit_world));
    let audit_log_0 = TopicPartition::new(AUDIT_LOG.parse()?, PartitionNumber::from(FIRST_PARTITION));
    let end = state
        .world
        .partition(&audit_log_0)
        .map(|partition| partition.log().high_watermark());
    assert_eq!(end, Some(Offset::from(1)));
    assert!(fake.control_plane().is_some());

    fake.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_client_creates_its_topic_in_the_empty_world_of_a_broker() -> anyhow::Result<()> {
    let on_free_ports = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let fake = Broker::empty().listening_on(on_free_ports).start().await?;
    let settled = Record::new("settled").with_key("p-1").with_timestamp(WRITTEN_AT);

    // The producer names a topic that is not there, and the broker creates it as a broker of Kafka does.
    let written = KafkaProducer::from(fake.bootstrap())
        .send(
            PAYMENTS,
            Partition::new(FIRST_PARTITION.into()),
            std::slice::from_ref(&settled),
        )
        .await;
    let read = KafkaConsumer::from(fake.bootstrap())
        .fetch(PAYMENTS, Partition::new(FIRST_PARTITION.into()), WireOffset::new(0))
        .await?;
    let state = fake.host().world(fake.environment()).await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert_eq!(read, [settled.with_offset(WireOffset::new(0))]);
    // The empty World has one broker node, no world definition, and now the topic of the client.
    assert_eq!(
        fake.host().endpoints(fake.environment())?,
        [Endpoint::Bootstrap, Endpoint::Broker(BrokerId::from(1))]
    );
    assert_eq!(state.definition, None);
    assert!(state.world.topics().contains_key(PAYMENTS));
    assert_eq!(fake.schema_registry(), None);

    fake.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_broker_starts_from_the_world_that_a_program_writes_inline_as_a_test_does() -> anyhow::Result<()> {
    let on_free_ports = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    // The world is written as the file of a world writes it, and it names no file and has no name.
    let fake = Broker::of(world! {
        brokers: (THREE_NODES),
        topics: [{ name: orders, partitions: 3, replication: 3 }],
    })
    .listening_on(on_free_ports)
    .start()
    .await?;
    let placed = Record::new("placed").with_key("o-1").with_timestamp(WRITTEN_AT);

    let written = KafkaProducer::from(fake.bootstrap())
        .send(
            ORDERS,
            Partition::new(FIRST_PARTITION.into()),
            std::slice::from_ref(&placed),
        )
        .await;
    let read = KafkaConsumer::from(fake.bootstrap())
        .fetch(ORDERS, Partition::new(FIRST_PARTITION.into()), WireOffset::new(0))
        .await?;
    let state = fake.host().world(fake.environment()).await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert_eq!(read, [placed.with_offset(WireOffset::new(0))]);
    // The workspace took the world under the name `world`, and every node of it is an endpoint of the proxy.
    let named = state.definition.as_deref().map(|world| world.name().as_str());
    assert_eq!(named, Some(UNNAMED_WORLD));
    let nodes: Vec<Endpoint> = (1..=THREE_NODES)
        .map(|id| Endpoint::Broker(BrokerId::from(id)))
        .collect();
    assert_eq!(fake.host().endpoints(fake.environment())?[1..], nodes);

    fake.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_world_that_does_not_read_starts_no_broker() -> anyhow::Result<()> {
    // A world has at least one broker node.
    let unread = Broker::of(world! { brokers: 0 }).start().await;

    let Err(BrokerStartError::WorldUnreadable { error }) = unread else {
        anyhow::bail!("a broker started from a world that does not read: {unread:?}");
    };
    assert_eq!(error.path.as_deref(), Some("brokers"));
    Ok(())
}
