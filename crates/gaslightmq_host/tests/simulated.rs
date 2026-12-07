//! A host runs a proxy in front of a broker in the same process: the broker starts from a world of the workspace, or
//! from the empty World, and a real client produces and fetches through the proxy. The clock of the broker is the
//! clock of the environment, someone pauses and steps it, an incident by hand changes the World, the built-in schema
//! registry answers on its listener, and the journal records every change of the clock and every incident.
//!
//! The tests need no Docker: the broker is in the process of the test.
//! Every listener of a test takes a free port of `127.0.0.1`, unless the test names one.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the environment and
//! nothing else, and the raw client of `gaslightmq_kafka_client_api` for a request that they do not send.

use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::num::NonZeroU32;
use std::time::Instant as RealInstant;

use anyhow::Context;
use gaslightmq_backend::IncidentRejection;
use gaslightmq_clock::{Duration, Instant, Speed, TimeSpan};
use gaslightmq_definition_api::prelude::*;
use gaslightmq_definition_text::DefinitionText;
use gaslightmq_environment::prelude::*;
use gaslightmq_field::prelude::*;
use gaslightmq_host::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_journal::prelude::*;
use gaslightmq_kafka_client_api::RawKafkaClient;
use gaslightmq_kafka_client_native::{ClientError, ConsumerConfiguration, KafkaConsumer, KafkaProducer};
use gaslightmq_kernel::prelude::*;
use gaslightmq_lie::prelude::*;
use gaslightmq_lie_api::prelude::*;
use gaslightmq_recording::RecordedBackend;
use gaslightmq_rule::prelude::*;
use gaslightmq_schema::Value;
use gaslightmq_schema_registry::RegistryServerConfiguration;
use gaslightmq_selector::prelude::*;
use gaslightmq_trigger::prelude::*;
use gaslightmq_virtual_log::FilePath;
use gaslightmq_wire::messages::{DescribeGroupsRequest, GroupId as WireGroupId};
use gaslightmq_wire::{Offset as WireOffset, Partition, Record, ResponseError};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::prelude::*;
use gaslightmq_world::{ClusterConfigs, RecordSource};

/// The world of example 11: three broker nodes, two topics of virtual orders, a topic of payments from a file, and
/// a topic that holds what clients produce.
const ORDERS_WORLD_FILE: &str =
    include_str!("../../../examples/11-complete-orders-setup/gaslight/worlds/orders-world.yaml");

/// The files that the world of example 11 names, each with the path that the world names it by.
const ORDER_TEMPLATE: (&str, &str) = (
    "templates/order.json",
    include_str!("../../../examples/11-complete-orders-setup/gaslight/templates/order.json"),
);
const ORDER_SCHEMA: (&str, &str) = (
    "schemas/order.avsc",
    include_str!("../../../examples/11-complete-orders-setup/gaslight/schemas/order.avsc"),
);
const SETTLED_PAYMENTS: (&str, &str) = (
    "data/payments.jsonl",
    include_str!("../../../examples/11-complete-orders-setup/gaslight/data/payments.jsonl"),
);

/// The name that the file of example 11 gives its world.
const ORDERS_WORLD: &str = "orders-world";

/// The topic of the world of example 11 that starts empty, and holds what clients produce.
const AUDIT_LOG: &str = "audit.log";

/// A topic of the world of example 11 whose records the broker makes up: a hundred million orders that are there
/// when the World starts.
const ORDERS_EU: &str = "orders.eu";

/// The key of the first order of `orders.eu/0`. The world of example 11 gives that topic the key `order-{{seq}}`,
/// and the first record of a partition has the sequence number 0.
const FIRST_ORDER_KEY: &[u8] = b"order-0";

/// The ID of the first order of `orders.eu/0`, which the template of example 11 makes from its sequence number too.
const FIRST_ORDER_ID: &str = "order-0";

/// Where the log of `orders.eu/0` ends when the World of example 11 starts: a hundred million orders fill the six
/// partitions of the topic in turn, 16 666 666 each, and one more in each of the first four.
const EXISTING_IN_ORDERS_EU_0: u32 = 16_666_667;

/// The topic of the world of example 11 whose records are the lines of `data/payments.jsonl`, and its partitions.
const PAYMENTS_SETTLED: &str = "payments.settled";
const PAYMENTS_SETTLED_PARTITIONS: u16 = 3;

/// The subjects of the world of example 11: both topics of virtual orders have the schema of `schemas/order.avsc`.
const ORDER_SUBJECTS: &str = r#"["orders.eu-value","orders.us-value"]"#;

/// The environment of a test: a proxy in front of a broker.
const ORDERS_SIM: &str = "orders-sim";

/// A second environment with a broker, for a test that runs two.
const PAYMENTS_SIM: &str = "payments-sim";

/// A topic that no world of a test has until a client names it.
const PAYMENTS: &str = "payments";

/// The world of two broker nodes, and its one topic, whose partition has a replica on both of them.
const PAIR_WORLD: &str = "pair-world";
const ORDERS: &str = "orders";

/// The world whose groups rebalance at once, and the group of the consumer of a test.
const GROUPS_WORLD: &str = "groups-world";
const ANALYTICS_ETL: &str = "analytics-etl";

/// The address that the listeners of a test listen on, and that its clients connect to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// The host of the clients of a test, as a broker of Kafka writes the host of a member of a group.
const HOST_OF_THE_CLIENTS: &str = "/127.0.0.1";

/// Port 0: the system picks a free port.
const ANY_PORT: u16 = 0;

/// The version of `DescribeGroups` that the raw client of a test asks with.
const DESCRIBE_GROUPS_VERSION: i16 = 5;

/// The run of the host of a test. A test names its own, and `gmq` makes one from the randomness of the system.
const RUN: RunId = RunId::from_random_bits(0x4be0_643f_1d98_573b_97cd_ca98_a653_47dd);

/// When the orders of these tests were placed, in milliseconds since 1970.
/// A record with a timestamp of its own reads back as it was written.
const PLACED_AT: i64 = 1_700_000_000_000;

/// The session timeout of the consumer of a test: the shortest that a broker of Kafka takes by default.
const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(6);

/// A step of the clock well past the session timeout of the consumer.
const PAST_THE_SESSION: TimeSpan = TimeSpan::from_secs(30);

/// The instant in UTC at which a clock stands that started with the empty World, at the start of a world that names
/// none, and stepped once past the session: `2026-01-01T00:00:00Z` and thirty seconds.
const START_OF_THE_EMPTY_WORLD_AND_A_STEP: &str = "2026-01-01T00:00:30.000Z";

/// How fast the clock of a test runs, when the test speeds it up.
const TEN_TIMES: Speed = Speed::times(10);

/// How long the slow rule of a test holds a Produce, and how fast the clock runs while it does: ten minutes of the
/// clock are one second of the test.
const SLOW_PRODUCE: TimeSpan = TimeSpan::from_secs(600);
const SIX_HUNDRED_TIMES: Speed = Speed::times(600);

/// How many records the host of a test gives in one preview, when the test sets it, and how many a test asks for
/// that wants more than that.
const THREE_RECORDS: u32 = 3;
const TEN_RECORDS: u32 = 10;

/// How long a test waits for something that happens at once, before it fails.
const PATIENCE: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_client_produces_and_fetches_through_the_proxy_into_the_broker_of_a_world() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN,
    );
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    // Every broker node of the World is an endpoint of the proxy.
    let broker = |id: u16| Endpoint::Broker(BrokerId::from(id));
    assert_eq!(
        host.endpoints(orders_sim.name())?,
        [Endpoint::Bootstrap, broker(1), broker(2), broker(3)]
    );
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let audited = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_timestamp(PLACED_AT);

    let written = KafkaProducer::from(bootstrap)
        .send(AUDIT_LOG, Partition::new(0), std::slice::from_ref(&audited))
        .await;
    let consumer = KafkaConsumer::from(bootstrap);
    let read = consumer.fetch(AUDIT_LOG, Partition::new(0), WireOffset::new(0)).await?;
    let made_up = consumer.fetch(ORDERS_EU, Partition::new(0), WireOffset::new(0)).await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert_eq!(read, [audited.with_offset(WireOffset::new(0))]);
    // The broker makes up the orders of the World when a consumer asks for them.
    let first = made_up
        .first()
        .context("orders.eu/0 holds records when the World starts")?;
    assert_eq!(first.offset, Some(WireOffset::new(0)));
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_KEY));

    host.stop_all().await;
    assert_eq!(host.running(), Vec::<EnvironmentName>::new());
    Ok(())
}

#[tokio::test]
async fn a_client_creates_its_topic_in_the_empty_world() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    // `broker: {}`: no world, and so no file and nothing of the workspace.
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    // The empty World has one broker node, with the ID 1.
    assert_eq!(
        host.endpoints(orders_sim.name())?,
        [Endpoint::Bootstrap, Endpoint::Broker(BrokerId::from(1))]
    );
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(PLACED_AT);

    // The producer names a topic that is not there, and the broker creates it as a broker of Kafka does.
    let written = KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let read = KafkaConsumer::from(bootstrap)
        .fetch(PAYMENTS, Partition::new(0), WireOffset::new(0))
        .await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert_eq!(read, [payment.with_offset(WireOffset::new(0))]);
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn an_incident_by_hand_moves_a_leader_and_the_client_follows_it() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // Two broker nodes, and one partition on both of them, which broker 1 leads.
    let two = NonZeroU32::new(2).context("two is no zero")?;
    let orders = TopicDefinition::new(ORDERS.parse()?).with_replication(two);
    let pair = WorldDefinition::new(PAIR_WORLD.parse()?)
        .with_brokers(Brokers::count(2)?)
        .with_topic(orders);
    host.create(pair, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(PAIR_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let mut changes = host.changes();
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let producer = KafkaProducer::from(bootstrap);
    let placed = Record::new("placed").with_key("o-1").with_timestamp(PLACED_AT);
    let shipped = Record::new("shipped").with_key("o-1").with_timestamp(PLACED_AT);
    let before = producer
        .send(ORDERS, Partition::new(0), std::slice::from_ref(&placed))
        .await;
    let orders_0 = TopicPartition::new(ORDERS.parse()?, PartitionNumber::from(0));
    let to_broker_2 = Incident::LeaderMoves {
        partition: orders_0.clone(),
        to: Some(BrokerId::from(2)),
    };

    let applied = host
        .apply_incident(orders_sim.name(), to_broker_2.clone(), ChangeSurface::Test)
        .await?;
    // The producer still sends to broker 1, which no longer leads: it learns the new leader, and sends again there.
    let after = producer
        .send(ORDERS, Partition::new(0), std::slice::from_ref(&shipped))
        .await;

    assert_eq!(applied.incident(), &to_broker_2);
    assert_eq!(before, Ok(WireOffset::new(0)));
    assert_eq!(after, Ok(WireOffset::new(1)));
    let read = KafkaConsumer::from(bootstrap)
        .fetch(ORDERS, Partition::new(0), WireOffset::new(0))
        .await?;
    assert_eq!(
        read,
        [
            placed.with_offset(WireOffset::new(0)),
            shipped.with_offset(WireOffset::new(1))
        ]
    );
    // The journal records what the broker applied, with the surface of the request and no revision.
    let journal = host.journal(orders_sim.name(), None)?;
    let incident = journal
        .iter()
        .find(|entry| matches!(entry.change, Change::IncidentApplied { .. }))
        .context("the journal records the incident")?;
    assert_eq!(incident.change, Change::IncidentApplied { incident: applied });
    assert_eq!(incident.from, ChangeSource::from(ChangeSurface::Test));
    assert_eq!(incident.revision, None);
    // Whoever follows the host learns that the World changed.
    let world_changed = loop {
        let change = tokio::time::timeout(PATIENCE, changes.next()).await??;
        if let HostChange::WorldChanged { environment } = change {
            break environment;
        }
    };
    assert_eq!(&world_changed, orders_sim.name());
    // An incident that cannot happen changes nothing, and the host answers with why.
    let to_broker_9 = Incident::LeaderMoves {
        partition: orders_0,
        to: Some(BrokerId::from(9)),
    };
    let rejected = host
        .apply_incident(orders_sim.name(), to_broker_9, ChangeSurface::Test)
        .await;
    assert!(
        matches!(
            rejected,
            Err(ApplyIncidentError::Rejected {
                error: IncidentRejection::Impossible { .. },
                ..
            })
        ),
        "{rejected:?}"
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_step_of_a_clock_that_stands_still_ends_a_session_without_a_wait() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // An empty group rebalances at once, so the consumer joins without a wait of the clock.
    let configs = ClusterConfigs {
        group_initial_rebalance_delay: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let groups = WorldDefinition::new(GROUPS_WORLD.parse()?).with_configs(configs);
    host.create(groups, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(GROUPS_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let mut configuration = ConsumerConfiguration::new(bootstrap);
    configuration.session_timeout = SESSION_TIMEOUT;
    let consumer = KafkaConsumer::new(configuration);
    consumer.join_group(ANALYTICS_ETL).await?;
    consumer.sync_group(ANALYTICS_ETL).await?;
    consumer.heartbeat(ANALYTICS_ETL).await?;
    let started = RealInstant::now();

    let paused = host
        .set_clock_speed(orders_sim.name(), Speed::PAUSED, ChangeSurface::Test)
        .await?;
    let stepped = host
        .step_clock(orders_sim.name(), PAST_THE_SESSION, ChangeSurface::Test)
        .await?;
    let late = consumer.heartbeat(ANALYTICS_ETL).await;

    // The session of the member ended on the clock of the broker, and no real time passed for it.
    assert_eq!(
        late,
        Err(ClientError::Refused {
            error: ResponseError::UnknownMemberId
        })
    );
    assert!(
        started.elapsed() < SESSION_TIMEOUT.duration(),
        "the test waited for the session to end"
    );
    assert_eq!(paused.speed, Speed::PAUSED);
    assert_eq!(stepped.speed, Speed::PAUSED);
    assert_eq!(stepped.at, paused.at + PAST_THE_SESSION.duration());
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_delay_of_a_lie_ends_when_the_clock_of_the_broker_reaches_it() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    // "Hold every Produce for ten minutes."
    let slow = Rule::new(
        "slow-produce".parse()?,
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
        TimingLie::new().with_delay(SLOW_PRODUCE),
    );
    host.create_live_rule_armed(orders_sim.name(), slow, ChangeSurface::Test)
        .await?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(PLACED_AT);

    // The proxy waits on the clock of the broker, so ten minutes of that clock are over in a second.
    let before = host
        .set_clock_speed(orders_sim.name(), SIX_HUNDRED_TIMES, ChangeSurface::Test)
        .await?;
    let started = RealInstant::now();
    let written = KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let after = host
        .set_clock_speed(orders_sim.name(), Speed::REAL_TIME, ChangeSurface::Test)
        .await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    assert!(after.at >= before.at + SLOW_PRODUCE.duration(), "{before:?} {after:?}");
    assert!(
        started.elapsed() < SLOW_PRODUCE.duration(),
        "the Produce was held in real time"
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn the_broker_tells_the_host_that_a_member_of_a_group_connects_from() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // An empty group rebalances at once, so the consumer joins without a wait of the clock.
    let configs = ClusterConfigs {
        group_initial_rebalance_delay: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let groups = WorldDefinition::new(GROUPS_WORLD.parse()?).with_configs(configs);
    host.create(groups, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(GROUPS_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let consumer = KafkaConsumer::from(bootstrap);
    consumer.join_group(ANALYTICS_ETL).await?;
    consumer.sync_group(ANALYTICS_ETL).await?;

    // The one node of the World answers on the bootstrap endpoint, and it is the coordinator of every group.
    let admin = RawKafkaClient::new(bootstrap);
    let describe = DescribeGroupsRequest::default().with_groups(vec![WireGroupId(ANALYTICS_ETL.into())]);
    let asked = admin.send_request(DESCRIBE_GROUPS_VERSION, &describe).await?;
    let described = admin.receive_response(&asked).await?;

    // The broker heard the connection of the consumer open, with the host of its client, before its `JoinGroup`.
    let hosts: Vec<&str> = described
        .groups
        .iter()
        .flat_map(|group| &group.members)
        .map(|member| member.client_host.as_str())
        .collect();
    assert_eq!(hosts, [HOST_OF_THE_CLIENTS]);
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn the_journal_records_every_change_of_the_clock_and_every_client_hears_of_it() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let mut changes = host.changes();

    let faster = host
        .set_clock_speed(orders_sim.name(), TEN_TIMES, ChangeSurface::Ui)
        .await?;
    let stepped = host
        .step_clock(orders_sim.name(), PAST_THE_SESSION, ChangeSurface::Test)
        .await?;

    assert_eq!(faster.speed, TEN_TIMES);
    assert!(stepped.at >= faster.at + PAST_THE_SESSION.duration());
    // The clock of the empty World starts at the start of a world without one: 2026-01-01T00:00:00Z.
    assert!(
        stepped.now.to_string().starts_with("2026-01-01T00:00:"),
        "{}",
        stepped.now
    );
    let journal = host.journal(orders_sim.name(), None)?;
    let of_the_clock: Vec<(&Change, ChangeSource, Option<gaslightmq_journal::Revision>)> = journal
        .iter()
        .map(|entry| (&entry.change, entry.from, entry.revision))
        .collect();
    assert_eq!(
        of_the_clock,
        [
            (
                &Change::ClockSpeedSet { speed: TEN_TIMES },
                ChangeSource::from(ChangeSurface::Ui),
                None
            ),
            (
                &Change::ClockStepped { by: PAST_THE_SESSION },
                ChangeSource::from(ChangeSurface::Test),
                None
            ),
        ]
    );
    // The time of a step is the time after it.
    assert!(journal[1].at >= stepped.at);
    let mut heard = Vec::new();
    while heard.len() < 2 {
        let change = tokio::time::timeout(PATIENCE, changes.next()).await??;
        if let HostChange::WorldChanged { environment } = change {
            heard.push(environment);
        }
    }
    assert_eq!(heard, [orders_sim.name().clone(), orders_sim.name().clone()]);
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_clock_that_starts_paused_stands_at_the_start_of_its_world_until_someone_steps_it() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    // Whoever starts the environment says how fast its clock runs at the start.
    let mut configuration = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(simulated) = &mut configuration.backend else {
        anyhow::bail!("the environment runs a broker");
    };
    simulated.clock_speed = Speed::PAUSED;
    host.start(configuration).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let payment = Record::new("settled").with_key("p-1").with_timestamp(PLACED_AT);

    // A client is answered on a clock that stands still: nothing waits there.
    let written = KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), std::slice::from_ref(&payment))
        .await;
    let stepped = host
        .step_clock(orders_sim.name(), PAST_THE_SESSION, ChangeSurface::Test)
        .await?;

    assert_eq!(written, Ok(WireOffset::new(0)));
    // The clock stood at the start of the empty World, and stands one step after it.
    assert_eq!(
        stepped,
        ClockState {
            now: START_OF_THE_EMPTY_WORLD_AND_A_STEP.parse()?,
            at: Instant::ZERO + PAST_THE_SESSION.duration(),
            speed: Speed::PAUSED,
        }
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn the_built_in_registry_serves_the_subjects_of_the_world_on_its_listener() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN,
    );
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let registry = SchemaRegistry::BuiltIn {
        listen: ListenAddress::new(LOCALHOST, ANY_PORT),
    };
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    )
    .with_schema_registry(registry)?;
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let registry = host
        .registry_address(orders_sim.name())?
        .context("the environment names a built-in registry")?;

    let subjects = reqwest::get(format!("http://{registry}/subjects"))
        .await?
        .text()
        .await?;

    assert_eq!(subjects, ORDER_SUBJECTS);
    host.stop_all().await;
    // The registry stops with its environment, and its address is free again.
    assert!(reqwest::get(format!("http://{registry}/subjects")).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_registry_never_takes_a_port_that_another_environment_listens_on() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // A port that the system has just handed out, which the first environment names for its bootstrap endpoint.
    let named = ListenAddress::new(
        LOCALHOST,
        TcpListener::bind((LOCALHOST, ANY_PORT))?.local_addr()?.port(),
    );
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(Listeners::new(
                named,
                BrokerListeners::any_port(LOCALHOST),
                LOCALHOST.into(),
            )?),
            broker: BrokerDefinition::empty(),
        },
    );
    let payments_sim = Environment::new(
        PAYMENTS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(Listeners::new(
                ListenAddress::new(LOCALHOST, ANY_PORT),
                BrokerListeners::any_port(LOCALHOST),
                LOCALHOST.into(),
            )?),
            broker: BrokerDefinition::empty(),
        },
    )
    .with_schema_registry(SchemaRegistry::BuiltIn { listen: named })?;
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;

    let refused = host.start(EnvironmentConfiguration::new(&payments_sim)?).await;

    assert_eq!(
        refused,
        Err(EnvironmentStartError::SharedListener {
            name: payments_sim.name().clone(),
            running: orders_sim.name().clone(),
            address: named,
        })
    );
    assert_eq!(host.running(), [orders_sim.name().clone()]);
    // The other way round: the registry of an environment that runs keeps its port from the listeners of the next.
    host.stop_all().await;
    host.start(EnvironmentConfiguration::new(&payments_sim)?).await?;
    let refused = host.start(EnvironmentConfiguration::new(&orders_sim)?).await;
    assert_eq!(
        refused,
        Err(EnvironmentStartError::SharedListener {
            name: orders_sim.name().clone(),
            running: payments_sim.name().clone(),
            address: named,
        })
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_registry_never_takes_a_port_of_the_proxy_of_its_own_environment() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let named = ListenAddress::new(
        LOCALHOST,
        TcpListener::bind((LOCALHOST, ANY_PORT))?.local_addr()?.port(),
    );
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(Listeners::new(
                named,
                BrokerListeners::any_port(LOCALHOST),
                LOCALHOST.into(),
            )?),
            broker: BrokerDefinition::empty(),
        },
    );
    // An environment refuses such a registry itself, and whoever starts one can still set it in the configuration.
    let mut configuration = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(simulated) = &mut configuration.backend else {
        anyhow::bail!("the environment runs a broker");
    };
    let mut registry = RegistryServerConfiguration::default();
    registry.listen = named.into();
    simulated.schema_registry = Some(registry);

    let refused = host.start(configuration).await;

    assert_eq!(
        refused,
        Err(EnvironmentStartError::RegistryAmongListeners {
            name: orders_sim.name().clone(),
            address: named,
        })
    );
    assert_eq!(host.running(), Vec::<EnvironmentName>::new());
    Ok(())
}

#[tokio::test]
async fn a_broker_records_the_whole_of_every_call_unless_its_environment_says_otherwise() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    let configuration = EnvironmentConfiguration::new(&orders_sim)?;
    assert_eq!(configuration.recording, RecordingMode::Full);
    host.start(configuration).await?;

    let recording = host
        .start_recording(orders_sim.name(), None, ChangeSurface::Test)
        .await?;
    host.stop_recording(orders_sim.name()).await?;
    let stored = host.open_recording(&recording).await?;

    // The data of a broker is synthetic, so the recording keeps keys, values and headers.
    assert_eq!(stored.description.mode, RecordingMode::Full);
    assert_eq!(stored.description.backend, RecordedBackend::Simulated);
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn an_environment_whose_world_is_not_in_the_workspace_does_not_start() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );

    let started = host.start(EnvironmentConfiguration::new(&orders_sim)?).await;

    assert_eq!(
        started,
        Err(EnvironmentStartError::WorldNotFound {
            name: orders_sim.name().clone(),
            world: ORDERS_WORLD.parse()?,
        })
    );
    assert_eq!(host.running(), Vec::<EnvironmentName>::new());
    Ok(())
}

#[tokio::test]
async fn an_environment_whose_world_names_files_that_are_not_there_does_not_start() -> anyhow::Result<()> {
    // The world of example 11 is in the store, and none of the files that it names: someone took them away after
    // the workspace took the world in.
    let stores = MemoryStores::new();
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    stores.worlds().create(orders_world).await?;
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::over(stores),
        Lies::of_every_build(),
        RUN,
    );
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );

    let started = host.start(EnvironmentConfiguration::new(&orders_sim)?).await;

    // The error says everything that does not fit, each with the path of its key.
    let Err(EnvironmentStartError::WorldDoesNotFit { name, world, reason }) = started else {
        anyhow::bail!("the environment started, or did not for another reason: {started:?}");
    };
    assert_eq!(&name, orders_sim.name());
    assert_eq!(world.as_str(), ORDERS_WORLD);
    for missing in [ORDER_TEMPLATE.0, ORDER_SCHEMA.0, SETTLED_PAYMENTS.0] {
        assert!(reason.contains(missing), "{reason}");
    }
    assert!(reason.starts_with("topics[0].records."), "{reason}");
    assert_eq!(host.running(), Vec::<EnvironmentName>::new());
    Ok(())
}

#[tokio::test]
async fn the_state_of_a_world_is_read_through_the_host() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN,
    );
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world.clone(), ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );
    // The clock stands still, so no order arrives while the test reads.
    let mut configuration = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(simulated) = &mut configuration.backend else {
        anyhow::bail!("the environment runs a broker");
    };
    simulated.clock_speed = Speed::PAUSED;
    host.start(configuration).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let orders_eu_0 = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(0));
    let audit_log_0 = TopicPartition::new(AUDIT_LOG.parse()?, PartitionNumber::from(0));
    let audited = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_timestamp(PLACED_AT);

    let started = host.world(orders_sim.name()).await?;
    KafkaProducer::from(bootstrap)
        .send(AUDIT_LOG, Partition::new(0), std::slice::from_ref(&audited))
        .await?;
    host.step_clock(orders_sim.name(), PAST_THE_SESSION, ChangeSurface::Test)
        .await?;
    let later = host.world(orders_sim.name()).await?;

    // The World is as its definition starts it, and the host hands the definition out with it.
    assert_eq!(started.definition.as_deref(), Some(&orders_world));
    assert_eq!(started.clock.at, Instant::ZERO);
    assert_eq!(started.clock.speed, Speed::PAUSED);
    let topics: Vec<&str> = started.world.topics().keys().map(TopicName::as_str).collect();
    assert_eq!(topics, [AUDIT_LOG, ORDERS_EU, "orders.us", PAYMENTS_SETTLED]);
    let end_of = |state: &WorldState, partition: &TopicPartition| {
        state
            .world
            .partition(partition)
            .map(|found| found.log().high_watermark())
    };
    assert_eq!(
        end_of(&started, &orders_eu_0),
        Some(Offset::from(EXISTING_IN_ORDERS_EU_0))
    );
    assert_eq!(end_of(&started, &audit_log_0), Some(Offset::from(0)));
    assert!(started.world.groups().contains_key(ANALYTICS_ETL));
    // What a client produced is there, and so are the orders that arrived while the clock stepped.
    assert_eq!(later.clock.at, Instant::ZERO + PAST_THE_SESSION.duration());
    assert_eq!(end_of(&later, &audit_log_0), Some(Offset::from(1)));
    assert!(
        end_of(&later, &orders_eu_0) > Some(Offset::from(EXISTING_IN_ORDERS_EU_0)),
        "{:?}",
        end_of(&later, &orders_eu_0)
    );
    let source_of = |topic: &str| later.world.topics().get(topic).map(gaslightmq_world::Topic::source);
    assert_eq!(source_of(AUDIT_LOG), Some(RecordSource::Produced));
    assert_eq!(source_of(ORDERS_EU), Some(RecordSource::Virtual));
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_preview_reads_the_records_of_a_partition_and_decodes_what_its_topic_says_how() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN,
    );
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );
    let mut configuration = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(simulated) = &mut configuration.backend else {
        anyhow::bail!("the environment runs a broker");
    };
    simulated.clock_speed = Speed::PAUSED;
    host.start(configuration).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let audited = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_timestamp(PLACED_AT);
    KafkaProducer::from(bootstrap)
        .send(AUDIT_LOG, Partition::new(0), std::slice::from_ref(&audited))
        .await?;
    let orders_eu_0 = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(0));
    let audit_log_0 = TopicPartition::new(AUDIT_LOG.parse()?, PartitionNumber::from(0));

    let orders = host
        .preview_records(orders_sim.name(), &orders_eu_0, Offset::from(0), 2)
        .await?;
    let audit = host
        .preview_records(orders_sim.name(), &audit_log_0, Offset::from(0), TEN_RECORDS)
        .await?;
    let mut payments = Vec::new();
    for partition in 0..PAYMENTS_SETTLED_PARTITIONS {
        let settled = TopicPartition::new(PAYMENTS_SETTLED.parse()?, PartitionNumber::from(partition));
        let preview = host
            .preview_records(orders_sim.name(), &settled, Offset::from(0), TEN_RECORDS)
            .await?;
        payments.extend(preview.records);
    }

    // The broker makes the orders up, and the schema of their topic decodes them.
    assert_eq!(
        (orders.log_start, orders.end),
        (Offset::from(0), Offset::from(EXISTING_IN_ORDERS_EU_0))
    );
    let offsets: Vec<Option<WireOffset>> = orders.records.iter().map(|order| order.record.offset).collect();
    assert_eq!(offsets, [Some(WireOffset::new(0)), Some(WireOffset::new(1))]);
    let first = &orders.records[0];
    assert!(first.made_up);
    assert_eq!(first.record.key.as_deref(), Some(FIRST_ORDER_KEY));
    let id = first.decoded.as_ref().and_then(|order| order.field("id"));
    assert_eq!(id, Some(&Value::from(FIRST_ORDER_ID)));
    // The broker holds what a client produced. Its topic has no format, so its value has its bytes alone.
    assert_eq!((audit.log_start, audit.end), (Offset::from(0), Offset::from(1)));
    let [produced] = audit.records.as_slice() else {
        anyhow::bail!("audit.log/0 holds one record: {audit:?}");
    };
    assert_eq!(produced.record, audited.with_offset(WireOffset::new(0)));
    assert!(!produced.made_up);
    assert_eq!(produced.decoded, None);
    // The lines of a data file are records that the broker holds, and JSON decodes them.
    assert_eq!(payments.len(), SETTLED_PAYMENTS.1.lines().count());
    for payment in &payments {
        assert!(!payment.made_up);
        let status = payment.decoded.as_ref().and_then(|settled| settled.field("status"));
        assert!(status.is_some(), "{payment:?}");
    }
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_preview_holds_as_many_records_as_the_host_gives_and_none_outside_the_log() -> anyhow::Result<()> {
    let mut of_the_host = HostConfiguration::default();
    of_the_host.preview_records = PreviewLimit::new(THREE_RECORDS)?;
    let host = Host::new(of_the_host, MemoryContext::new(), Lies::of_every_build(), RUN);
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::empty(),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    // Five payments, each a batch of its own.
    let producer = KafkaProducer::from(bootstrap);
    for payment in ["p-1", "p-2", "p-3", "p-4", "p-5"] {
        let settled = Record::new("settled").with_key(payment).with_timestamp(PLACED_AT);
        producer.send(PAYMENTS, Partition::new(0), &[settled]).await?;
    }
    let payments_0 = TopicPartition::new(PAYMENTS.parse()?, PartitionNumber::from(0));
    let payments_9 = TopicPartition::new(PAYMENTS.parse()?, PartitionNumber::from(9));

    let from_the_second = host
        .preview_records(orders_sim.name(), &payments_0, Offset::from(1), TEN_RECORDS)
        .await?;
    let at_the_end = host
        .preview_records(orders_sim.name(), &payments_0, Offset::from(5), TEN_RECORDS)
        .await?;
    let unknown = host
        .preview_records(orders_sim.name(), &payments_9, Offset::from(0), TEN_RECORDS)
        .await;

    // The test asked for ten records, and the host gives three in one answer.
    let keys: Vec<Option<&[u8]>> = from_the_second
        .records
        .iter()
        .map(|payment| payment.record.key.as_deref())
        .collect();
    assert_eq!(
        keys,
        [
            Some(b"p-2".as_slice()),
            Some(b"p-3".as_slice()),
            Some(b"p-4".as_slice())
        ]
    );
    // An offset outside the log gives no record, and the answer still says where the log starts and ends.
    assert_eq!(
        at_the_end,
        PreviewedRecords {
            log_start: Offset::from(0),
            end: Offset::from(5),
            records: Vec::new(),
        }
    );
    assert_eq!(
        unknown,
        Err(PreviewRecordsError::UnknownPartition {
            environment: orders_sim.name().clone(),
            partition: payments_9,
        })
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn an_incident_that_a_rule_fires_on_a_call_reaches_the_broker() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // Two broker nodes, and one partition on both of them, which broker 1 leads.
    let two = NonZeroU32::new(2).context("two is no zero")?;
    let orders = TopicDefinition::new(ORDERS.parse()?).with_replication(two);
    let pair = WorldDefinition::new(PAIR_WORLD.parse()?)
        .with_brokers(Brokers::count(2)?)
        .with_topic(orders);
    host.create(pair, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(PAIR_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let orders_0 = TopicPartition::new(ORDERS.parse()?, PartitionNumber::from(0));
    // "The first Produce moves the leader of its partition to broker 2."
    let election = Rule::new(
        "election-on-produce".parse()?,
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
        IncidentDefinition::LeaderMoves {
            partition: None,
            to: Some(BrokerId::from(2)),
        },
    )
    .with_lifetime(Lifetime::Firings(Count::ONE));
    host.create_live_rule_armed(orders_sim.name(), election, ChangeSurface::Test)
        .await?;
    let placed = Record::new("placed").with_key("o-1").with_timestamp(PLACED_AT);

    // The client finds that broker 1 no longer leads, learns the new leader, and sends again there.
    let written = KafkaProducer::from(bootstrap)
        .send(ORDERS, Partition::new(0), std::slice::from_ref(&placed))
        .await;
    let world = host.world(orders_sim.name()).await?.world;

    assert_eq!(written, Ok(WireOffset::new(0)));
    let leader = world.partition(&orders_0).and_then(gaslightmq_world::Partition::leader);
    assert_eq!(leader, Some(BrokerId::from(2)));
    // The journal records what the broker applied. No request asked for it, so its surface is `step`.
    let journal = host.journal(orders_sim.name(), None)?;
    let applied: Vec<(&Incident, ChangeSource, Option<gaslightmq_journal::Revision>)> = journal
        .iter()
        .filter_map(|entry| match &entry.change {
            Change::IncidentApplied { incident } => Some((incident.incident(), entry.from, entry.revision)),
            _ => None,
        })
        .collect();
    let to_broker_2 = Incident::LeaderMoves {
        partition: orders_0,
        to: Some(BrokerId::from(2)),
    };
    assert_eq!(applied, [(&to_broker_2, ChangeSource::from(ChangeSurface::Step), None)]);
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn a_rule_that_someone_fires_by_hand_hands_its_incident_to_the_broker() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    // Two broker nodes, and one partition on both of them, which broker 1 leads.
    let two = NonZeroU32::new(2).context("two is no zero")?;
    let orders = TopicDefinition::new(ORDERS.parse()?).with_replication(two);
    let pair = WorldDefinition::new(PAIR_WORLD.parse()?)
        .with_brokers(Brokers::count(2)?)
        .with_topic(orders);
    host.create(pair, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(PAIR_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let orders_0 = TopicPartition::new(ORDERS.parse()?, PartitionNumber::from(0));
    // A pad that moves the leader of the first partition of the orders to broker 2.
    let election = Rule::new(
        "leader-election".parse()?,
        Conditions::new(),
        IncidentDefinition::LeaderMoves {
            partition: Some(orders_0.clone()),
            to: Some(BrokerId::from(2)),
        },
    )
    .with_trigger(Trigger::Manual);

    // A broker applies incidents, so the rule arms, and its firing by hand moves the leader.
    host.arm(orders_sim.name(), &election, None, ChangeSurface::Test)
        .await?;
    host.fire(orders_sim.name(), election.name(), ChangeSurface::Pad)
        .await?;
    let world = host.world(orders_sim.name()).await?.world;

    let leader = world.partition(&orders_0).and_then(gaslightmq_world::Partition::leader);
    assert_eq!(leader, Some(BrokerId::from(2)));
    // The journal records the arming, what the broker applied, and then the firing, each with its surface.
    let journal = host.journal(orders_sim.name(), None)?;
    let to_broker_2 = Incident::LeaderMoves {
        partition: orders_0,
        to: Some(BrokerId::from(2)),
    };
    let [armed, applied, fired] = journal.as_slice() else {
        anyhow::bail!("the journal holds three entries: {journal:?}");
    };
    assert!(matches!(armed.change, Change::RuleArmed { .. }), "{armed:?}");
    let Change::IncidentApplied { incident } = &applied.change else {
        anyhow::bail!("the second entry is the incident: {applied:?}");
    };
    assert_eq!(incident.incident(), &to_broker_2);
    assert_eq!(
        (applied.from, applied.revision),
        (ChangeSource::from(ChangeSurface::Pad), None)
    );
    assert_eq!(
        fired.change,
        Change::RuleFiredByHand {
            rule: election.name().as_str().parse()?
        }
    );
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn the_worlds_of_the_workspace_are_listed_through_the_host_with_their_revisions() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let pair = WorldDefinition::new(PAIR_WORLD.parse()?).with_brokers(Brokers::count(2)?);
    let groups = WorldDefinition::new(GROUPS_WORLD.parse()?);

    let pair_created = host.create(pair.clone(), ChangeSurface::Test).await?;
    let groups_created = host.create(groups.clone(), ChangeSurface::Test).await?;

    // A world is a definition like every other: the workspace of the host lists it, and says its revision.
    let workspace = host.workspace().await;
    let worlds = workspace.stores().worlds().list().await?;
    let revisions: Vec<gaslightmq_workspace::Revision> = worlds
        .iter()
        .map(|world| workspace.revision(world.name().clone()))
        .collect();
    assert_eq!(worlds, [groups, pair]);
    assert_eq!(revisions, [groups_created, pair_created]);
    Ok(())
}
