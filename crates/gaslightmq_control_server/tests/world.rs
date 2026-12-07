//! The control plane serves the World of an environment with a broker, driven through the client as the UI, the CLI
//! and tests drive it: the state of the World, the worlds of the workspace, the records of a partition, the clock,
//! and an incident by hand, which every client of the live stream hears of.
//!
//! The tests need no Docker: the broker is in the process of the test.
//! Each test starts a host whose workspace lives in memory and holds the world of example 11, an environment with a
//! broker that starts from that world, and a server in front of the host on a free port, and speaks to that server
//! with a client. The tests in `tests/real_cluster` run environments in front of real Kafka brokers, which have no
//! World.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use anyhow::Context;
use gaslightmq_control_api::clock::{Duration, Instant, Speed, TimeSpan};
use gaslightmq_control_api::environment::{
    BrokerDefinition, BrokerListeners, Environment, Instances, ListenAddress, Listeners, ProxyDefinition,
};
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::{Consequence, ExpandedIncident, Incident, IncidentDefinition, IncidentKind};
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface};
use gaslightmq_control_api::kernel::{BrokerId, LeaderEpoch, Offset, PartitionNumber, TopicPartition};
use gaslightmq_control_api::prelude::*;
// The revision of the control plane, and not the one of the workspace behind it, whose prelude names its own.
use gaslightmq_control_api::Revision;
use gaslightmq_control_client::{
    ApplyError, ClockStepError, ControlClient, ControlClientConfiguration, RecordsError, StreamError, incident,
};
use gaslightmq_control_server::prelude::*;
use gaslightmq_definition_text::DefinitionText;
use gaslightmq_host::{BackendConfiguration, EnvironmentConfiguration, Host, HostConfiguration, PreviewLimit};
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};
use gaslightmq_lie_api::prelude::*;
use gaslightmq_virtual_log::FilePath;
use gaslightmq_wire::{Partition, Record};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::{Brokers, ClusterConfigs, WorldDefinition, WorldFiles};

/// The world of example 11: three broker nodes, two topics of virtual orders, a topic of payments from a file, a
/// topic that holds what clients produce, and one group.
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

/// The name that the file of example 11 gives its world, and the instant at which that world starts its clock.
const ORDERS_WORLD: &str = "orders-world";
const START_OF_THE_ORDERS_WORLD: &str = "2026-01-01T00:00:00.000Z";

/// The topics of the world of example 11, in the order of their names: one that starts empty and holds what clients
/// produce, two whose orders the broker makes up, and one whose records are the lines of a file.
const AUDIT_LOG: &str = "audit.log";
const ORDERS_EU: &str = "orders.eu";
const ORDERS_US: &str = "orders.us";
const PAYMENTS_SETTLED: &str = "payments.settled";

/// How many orders each topic of orders holds when the World starts, and how many arrive in `orders.eu` each second
/// while the clock runs.
const EXISTING_IN_ORDERS_EU: u64 = 100_000_000;
const EXISTING_IN_ORDERS_US: u64 = 5_000_000;
const ARRIVING_IN_ORDERS_EU_EACH_SECOND: u64 = 50;

/// The partitions of `orders.eu`, and where the log of its first partition ends when the World starts: a hundred
/// million orders fill the six partitions in turn, 16 666 666 each, and one more in each of the first four.
const PARTITIONS_OF_ORDERS_EU: usize = 6;
const EXISTING_IN_ORDERS_EU_0: u32 = 16_666_667;

/// The three broker nodes of the world of example 11. The first partition of a topic with three replicas has its
/// replicas on them in the order of their IDs, and the first one leads it.
const BROKERS: [u16; 3] = [1, 2, 3];

/// The group of the world of example 11, and the broker node that the World makes its coordinator.
const ANALYTICS_ETL: &str = "analytics-etl";
const COORDINATOR_OF_ANALYTICS_ETL: u16 = 2;

/// The first partition of the orders of the EU, as an incident and a preview name it, and its leader epoch once its
/// leader moved for the first time.
const ORDERS_EU_0: &str = "orders.eu/0";
const EPOCH_AFTER_THE_MOVE: u16 = 1;

/// The order that the broker makes up at the start of `orders.eu/0`: the world of example 11 gives the topic the key
/// `order-{{seq}}`, its template makes the ID of an order from the same sequence number, and the first record of a
/// partition has the sequence number 0.
const FIRST_ORDER: &str = "order-0";

/// The partition of the settled payments that holds one line of `data/payments.jsonl`, with the key and the order
/// of that line.
const PAYMENTS_SETTLED_1: &str = "payments.settled/1";
const SECOND_PAYMENT: &str = "pay-1002";
const ORDER_OF_THE_SECOND_PAYMENT: &str = "order-18";

/// A partition that no topic of the world of example 11 has.
const PAYMENTS_SETTLED_9: &str = "payments.settled/9";

/// The transactional ID of a producer of orders, which an incident would fence.
const ORDER_TRANSACTIONS: &str = "order-transactions";

/// A broker node that the cluster of the world of example 11 does not have.
const NO_SUCH_BROKER: u16 = 9;

/// A second world of the workspace, with its title: two broker nodes, and nothing else.
const PAIR_WORLD: &str = "pair-world";
const PAIR_WORLD_TITLE: &str = "A pair of brokers";
const BROKERS_OF_THE_PAIR: u32 = 2;

/// The world of the test with a consumer: one broker node, no topic, and groups that rebalance at once, so a
/// consumer joins without a wait of the clock.
const GROUPS_WORLD: &str = "groups-world";

/// A topic that the world of the groups does not have until a producer names it.
const PAYMENTS: &str = "payments";

/// The generation of a group of the classic protocol once its first member joined, and how many members it has then.
const FIRST_GENERATION: u32 = 1;
const ONE_MEMBER: u32 = 1;

/// What the clients of the test with a consumer change in the World: the producer creates a topic, and the consumer
/// joins a group.
const CHANGES_BY_THE_CLIENTS: usize = 2;

/// How many records the host of a test gives in one preview, when the test sets it, and how many a test asks for
/// that wants one record, or more than the host gives.
const THREE_RECORDS: u32 = 3;
const ONE_RECORD: u32 = 1;
const TEN_RECORDS: u32 = 10;

/// How fast the clock of a test runs, when the test speeds it up.
const TEN_TIMES: Speed = Speed::times(10);

/// A step of the clock past the session timeout of a consumer, and the instant at which a clock stands that started
/// with the world of example 11 and stepped once by it.
const PAST_THE_SESSION: TimeSpan = TimeSpan::from_secs(30);
const START_OF_THE_ORDERS_WORLD_AND_A_STEP: &str = "2026-01-01T00:00:30.000Z";

/// How long a test waits for a message of the live stream that the server has a reason to send.
const PATIENCE: Duration = Duration::from_secs(10);

/// The environment of a test: a proxy in front of a broker.
const ORDERS_SIM: &str = "orders-sim";

/// The address that the listeners and the server of a test listen on, and that its client connects to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port, so the tests run side by side.
const ANY_PORT: u16 = 0;

/// The run of the host of a test, as the snapshot writes it. A test names its own run.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test reads one World from its clock to its topics, a partition and its group"
)]
async fn a_client_reads_the_world_of_an_environment_with_a_broker() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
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
    // The clock of the broker stands still at the start of its World, so the test knows the time that it reads.
    let mut starting = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(broker) = &mut starting.backend else {
        anyhow::bail!("the environment has a broker");
    };
    broker.clock_speed = Speed::PAUSED;
    host.start(starting).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));

    let world = client
        .send(GetWorld {
            environment: orders_sim.name().clone(),
        })
        .await??;
    let in_the_words_of_a_test = client.environment(orders_sim.name().clone()).world().state().await?;

    // The World started from the world of the workspace, and its clock stands at the start of that world.
    assert_eq!(world.world, Some(ORDERS_WORLD.parse()?));
    assert_eq!(world.cluster, host.world(orders_sim.name()).await?.world.cluster_id());
    assert_eq!(
        world.clock,
        ClockState {
            now: START_OF_THE_ORDERS_WORLD.parse()?,
            at: Instant::ZERO,
            speed: Speed::PAUSED,
        }
    );
    // Every topic says where its records come from, as the world definition wrote it.
    let records: Vec<(&str, &TopicRecords)> = world
        .topics
        .iter()
        .map(|topic| (topic.topic.as_str(), &topic.records))
        .collect();
    assert_eq!(
        records,
        [
            (AUDIT_LOG, &TopicRecords::Produced),
            (
                ORDERS_EU,
                &TopicRecords::Virtual {
                    existing: EXISTING_IN_ORDERS_EU,
                    arriving: Some(ArrivalRate::new(ARRIVING_IN_ORDERS_EU_EACH_SECOND, RatePeriod::Second)),
                    format: RecordFormat::Avro,
                }
            ),
            (
                ORDERS_US,
                &TopicRecords::Virtual {
                    existing: EXISTING_IN_ORDERS_US,
                    arriving: None,
                    format: RecordFormat::Avro,
                }
            ),
            (
                PAYMENTS_SETTLED,
                &TopicRecords::File {
                    file: SETTLED_PAYMENTS.0.to_owned(),
                    format: RecordFormat::Json,
                }
            ),
        ]
    );
    // A partition says who leads it, its replicas, and where its log starts and ends.
    let orders_eu = world
        .topics
        .iter()
        .find(|topic| topic.topic.as_str() == ORDERS_EU)
        .context("the World has the orders of the EU")?;
    assert_eq!(orders_eu.partitions.len(), PARTITIONS_OF_ORDERS_EU);
    assert_eq!(
        orders_eu.partitions[0],
        PartitionState {
            partition: PartitionNumber::from(0),
            leader: Some(BrokerId::from(BROKERS[0])),
            epoch: LeaderEpoch::from(0),
            replicas: BROKERS.map(BrokerId::from).to_vec(),
            in_sync: BROKERS.map(BrokerId::from).to_vec(),
            log_start: Offset::ZERO,
            end: Offset::from(EXISTING_IN_ORDERS_EU_0),
        }
    );
    // The group of the world is there before a member joined it: it has a coordinator, and no protocol yet.
    assert_eq!(
        world.groups,
        [GroupState {
            group: ANALYTICS_ETL.parse()?,
            protocol: None,
            epoch: 0,
            members: 0,
            coordinator: BrokerId::from(COORDINATOR_OF_ANALYTICS_ETL),
            committed: Vec::new(),
        }]
    );
    // The words of a test read the same World.
    assert_eq!(in_the_words_of_a_test, world);
    server.stop().await;
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn the_worlds_of_the_workspace_are_listed_by_their_names_with_their_titles_and_their_revisions()
-> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    let pair_world = WorldDefinition::new(PAIR_WORLD.parse()?)
        .with_title(PAIR_WORLD_TITLE.parse()?)
        .with_brokers(Brokers::count(BROKERS_OF_THE_PAIR)?);
    // The host answers a create with the revision of the world, which the control plane hands out by its number.
    let orders_created = Revision::new(host.create(orders_world, ChangeSurface::Test).await?.number());
    let pair_created = Revision::new(host.create(pair_world, ChangeSurface::Test).await?.number());
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let mut stream = client.live_stream().await?;

    let worlds = client.send(ListWorlds {}).await?;
    let StreamMessage::Snapshot(state) = tokio::time::timeout(PATIENCE, stream.next()).await?? else {
        anyhow::bail!("the stream did not start with a snapshot");
    };

    // A world travels by its name: the list holds nothing of its content, and no environment needs to run.
    let by_their_names = vec![
        WorldSummary {
            world: ORDERS_WORLD.parse()?,
            title: None,
            revision: orders_created,
        },
        WorldSummary {
            world: PAIR_WORLD.parse()?,
            title: Some(PAIR_WORLD_TITLE.parse()?),
            revision: pair_created,
        },
    ];
    assert_eq!(worlds, Ok(by_their_names.clone()));
    // The snapshot holds the same worlds.
    assert_eq!(state.definitions.worlds, by_their_names);
    server.stop().await;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test reads one World from a record that the broker makes up to a partition that is not there"
)]
async fn a_preview_reads_the_records_of_a_partition_decoded_as_many_as_the_host_gives() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let mut of_the_host = HostConfiguration::default();
    of_the_host.preview_records = PreviewLimit::new(THREE_RECORDS)?;
    let host = Arc::new(Host::new(
        of_the_host,
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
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
    // The clock of the broker stands still, so no order arrives while the test reads.
    let mut starting = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(broker) = &mut starting.backend else {
        anyhow::bail!("the environment has a broker");
    };
    broker.clock_speed = Speed::PAUSED;
    host.start(starting).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let orders = client.environment(orders_sim.name().clone());
    let orders_eu_0: TopicPartition = ORDERS_EU_0.parse()?;
    let payments_settled_1: TopicPartition = PAYMENTS_SETTLED_1.parse()?;
    let payments_settled_9: TopicPartition = PAYMENTS_SETTLED_9.parse()?;
    let end_of_orders_eu_0 = Offset::from(EXISTING_IN_ORDERS_EU_0);

    let first_order = client
        .send(PreviewRecords {
            environment: orders_sim.name().clone(),
            topic: orders_eu_0.topic().clone(),
            partition: orders_eu_0.partition(),
            offset: Offset::ZERO,
            count: ONE_RECORD,
        })
        .await??;
    let more_than_the_host_gives = orders.world().records(&orders_eu_0, Offset::ZERO, TEN_RECORDS).await?;
    let past_the_end = orders
        .world()
        .records(&orders_eu_0, end_of_orders_eu_0, TEN_RECORDS)
        .await?;
    let settled = orders
        .world()
        .records(&payments_settled_1, Offset::ZERO, TEN_RECORDS)
        .await?;
    let unknown = orders
        .world()
        .records(&payments_settled_9, Offset::ZERO, TEN_RECORDS)
        .await;

    // The broker makes the first order up when someone asks for it, and the preview decodes its Avro to JSON.
    assert_eq!(first_order.log_start, Offset::ZERO);
    assert_eq!(first_order.end, end_of_orders_eu_0);
    let [order] = first_order.records.as_slice() else {
        anyhow::bail!("the preview holds the one record that it was asked for: {first_order:?}");
    };
    assert_eq!(order.offset, Offset::ZERO);
    assert!(order.made_up, "{order:?}");
    assert_eq!(order.key, Some(RecordData::Json(FIRST_ORDER.into())));
    let Some(RecordData::Json(decoded)) = &order.value else {
        anyhow::bail!("the value of an order decodes: {order:?}");
    };
    assert_eq!(decoded["id"], FIRST_ORDER);
    assert_eq!(order.headers, []);
    // The test asked for ten records, and the host gives three in one answer, in the order of their offsets.
    let offsets: Vec<Offset> = more_than_the_host_gives
        .records
        .iter()
        .map(|record| record.offset)
        .collect();
    let the_first_three: Vec<Offset> = (0..THREE_RECORDS).map(Offset::from).collect();
    assert_eq!(offsets, the_first_three);
    assert_eq!(more_than_the_host_gives.records[0], *order);
    // An offset outside the log gives no record, and the answer still says where the log starts and ends.
    assert_eq!(
        past_the_end,
        PreviewedRecords {
            log_start: Offset::ZERO,
            end: end_of_orders_eu_0,
            records: Vec::new(),
        }
    );
    // A record of a data file is one that the broker holds: the line of the file, with its key and its JSON.
    let [payment] = settled.records.as_slice() else {
        anyhow::bail!("the partition holds one settled payment: {settled:?}");
    };
    assert!(!payment.made_up, "{payment:?}");
    assert_eq!(payment.key, Some(RecordData::Json(SECOND_PAYMENT.into())));
    let Some(RecordData::Json(decoded)) = &payment.value else {
        anyhow::bail!("the value of a payment is JSON: {payment:?}");
    };
    assert_eq!(decoded["order"], ORDER_OF_THE_SECOND_PAYMENT);
    // A partition that the World does not have gives no preview.
    assert_eq!(
        unknown,
        Err(RecordsError::Refused {
            error: PreviewRecordsError::UnknownPartition {
                environment: orders_sim.name().clone(),
                partition: payments_settled_9,
            }
        })
    );
    server.stop().await;
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows one clock from its first step to the journal that records every change of it"
)]
async fn the_clock_of_a_broker_takes_a_step_and_a_speed_and_every_client_hears_of_both() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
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
    // The clock of the broker stands still at the start of its World, until the test moves it.
    let mut starting = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(broker) = &mut starting.backend else {
        anyhow::bail!("the environment has a broker");
    };
    broker.clock_speed = Speed::PAUSED;
    host.start(starting).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let mut stream = client.live_stream().await?;
    let orders = client.environment(orders_sim.name().clone());

    let stepped = orders.clock().step(PAST_THE_SESSION).await?;
    let read = orders.clock().state().await?;
    // The UI is one client, and names itself with the request.
    let faster = client
        .send_from(
            RequestSurface::Ui,
            SetClock {
                environment: orders_sim.name().clone(),
                change: ClockChange::Speed(TEN_TIMES),
            },
        )
        .await??;
    let paused = orders.clock().pause().await?;
    let no_step = orders.clock().step(TimeSpan::ZERO).await;

    // A step moves a clock that stands still by its span, and the operation answers with the clock afterwards.
    assert_eq!(
        stepped,
        ClockState {
            now: START_OF_THE_ORDERS_WORLD_AND_A_STEP.parse()?,
            at: Instant::ZERO + PAST_THE_SESSION.duration(),
            speed: Speed::PAUSED,
        }
    );
    assert_eq!(read, stepped);
    // A speed lets the clock run from where it stands, and a pause stands it still again.
    assert_eq!(faster.speed, TEN_TIMES);
    assert!(faster.at >= stepped.at, "{faster:?}");
    assert_eq!(paused.speed, Speed::PAUSED);
    assert!(paused.at >= faster.at, "{paused:?}");
    // A step is longer than nothing, and the client sends no other.
    assert_eq!(no_step, Err(ClockStepError::NoStep));
    // The journal records each change with the surface of its request and no revision: time that passed has passed.
    let journal = orders.journal().await?;
    let of_the_clock: Vec<(&Change, ChangeSource, Option<Revision>)> = journal
        .iter()
        .map(|entry| (&entry.change, entry.from, entry.revision))
        .collect();
    assert_eq!(
        of_the_clock,
        [
            (
                &Change::ClockStepped { by: PAST_THE_SESSION },
                ChangeSource::from(ChangeSurface::Api),
                None
            ),
            (
                &Change::ClockSpeedSet { speed: TEN_TIMES },
                ChangeSource::from(ChangeSurface::Ui),
                None
            ),
            (
                &Change::ClockSpeedSet { speed: Speed::PAUSED },
                ChangeSource::from(ChangeSurface::Api),
                None
            ),
        ]
    );
    // The time of the entry of a step is the time after it.
    assert_eq!(journal[0].at, stepped.at);
    // Every client hears of each change of the clock, as a `world-changed` of the environment.
    let heard = tokio::time::timeout(PATIENCE, async {
        let mut heard = Vec::new();
        while heard.len() < of_the_clock.len() {
            if let StreamMessage::WorldChanged { environment } = stream.next().await? {
                heard.push(environment);
            }
        }
        Ok::<_, StreamError>(heard)
    })
    .await??;
    assert_eq!(heard, vec![orders_sim.name().clone(); of_the_clock.len()]);
    server.stop().await;
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows one World from its first incident to the incidents that its broker rejects"
)]
async fn an_incident_by_hand_changes_the_world_and_every_client_hears_of_it() -> anyhow::Result<()> {
    let files = WorldFiles::new()
        .with(FilePath::new(ORDER_TEMPLATE.0), ORDER_TEMPLATE.1)
        .with(FilePath::new(ORDER_SCHEMA.0), ORDER_SCHEMA.1)
        .with(FilePath::new(SETTLED_PAYMENTS.0), SETTLED_PAYMENTS.1);
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::over(MemoryStores::holding(files)),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders_world: WorldDefinition = DefinitionText::new(ORDERS_WORLD_FILE).read()?;
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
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
    // The clock of the broker stands still, so the World changes by the incidents of the test alone.
    let mut starting = EnvironmentConfiguration::new(&orders_sim)?;
    let BackendConfiguration::Simulated(broker) = &mut starting.backend else {
        anyhow::bail!("the environment has a broker");
    };
    broker.clock_speed = Speed::PAUSED;
    host.start(starting).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let mut stream = client.live_stream().await?;
    let orders = client.environment(orders_sim.name().clone());
    let [first, second, third] = BROKERS.map(BrokerId::from);
    let orders_eu_0: TopicPartition = ORDERS_EU_0.parse()?;

    // A test moves a leader between two calls of its client: broker 1 leads the partition, and broker 2 takes over.
    let moved = orders
        .world()
        .apply(incident! { incident: leader-moves, partition: (ORDERS_EU_0), to: (BROKERS[1]) })
        .await?;
    // The stream tells it, next to the entry of the journal.
    let (world_changed, recorded) = tokio::time::timeout(PATIENCE, async {
        let (mut world_changed, mut recorded) = (None, None);
        while world_changed.is_none() || recorded.is_none() {
            match stream.next().await? {
                StreamMessage::WorldChanged { environment } => world_changed = Some(environment),
                StreamMessage::JournalEntry { environment, entry } => recorded = Some((environment, entry)),
                _ => {}
            }
        }
        Ok::<_, StreamError>((world_changed, recorded))
    })
    .await??;
    let after_the_move = orders.world().state().await?;
    // A person breaks a broker node in the UI. Its partitions stay without a leader, because nobody asked for failover.
    let down = client
        .send_from(
            RequestSurface::Ui,
            ApplyIncident {
                environment: orders_sim.name().clone(),
                incident: IncidentDefinition::BrokerGoesDown {
                    broker: Some(third),
                    failover: false,
                },
            },
        )
        .await??;
    let backend = client
        .send(GetBackend {
            environment: orders_sim.name().clone(),
        })
        .await??;
    let after_the_outage = orders.world().state().await?;
    let incomplete = orders.world().apply(incident! { incident: broker-goes-down }).await;
    let impossible = orders
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (NO_SUCH_BROKER) })
        .await;
    let not_yet = orders
        .world()
        .apply(IncidentDefinition::ProducerFenced {
            transactional_id: Some(ORDER_TRANSACTIONS.parse()?),
        })
        .await;

    // The answer is what the broker applied: the incident with its consequences, and a move of a leader has none.
    let to_the_second = Incident::LeaderMoves {
        partition: orders_eu_0.clone(),
        to: Some(second),
    };
    assert_eq!(moved, ExpandedIncident::from_parts(to_the_second, Vec::new()));
    assert_eq!(world_changed.as_ref(), Some(orders_sim.name()));
    let (environment, entry) = recorded.context("the stream told the entry of the journal")?;
    assert_eq!(&environment, orders_sim.name());
    assert_eq!(entry.change, Change::IncidentApplied { incident: moved });
    // An incident is no change of what someone set: its entry has the surface of the request, and no revision.
    assert_eq!(entry.from, ChangeSource::from(ChangeSurface::Api));
    assert_eq!(entry.revision, None);
    let leader_of_orders_eu_0 = |world: &WorldState| {
        let orders_eu = world.topics.iter().find(|topic| &topic.topic == orders_eu_0.topic())?;
        let first_partition = orders_eu.partitions.first()?;
        Some((first_partition.leader, first_partition.epoch))
    };
    assert_eq!(
        leader_of_orders_eu_0(&after_the_move),
        Some((Some(second), LeaderEpoch::from(EPOCH_AFTER_THE_MOVE)))
    );
    // Every partition that the broker led has no leader while it is down, and the answer names each of them.
    assert!(!down.consequences().is_empty(), "{down:?}");
    assert!(
        down.consequences()
            .iter()
            .all(|consequence| matches!(consequence, Consequence::Leaderless { .. })),
        "{down:?}"
    );
    let leaders: Vec<Option<BrokerId>> = after_the_outage
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.leader)
        .collect();
    assert!(!leaders.contains(&Some(third)), "{leaders:?}");
    assert_eq!(
        leaders.iter().filter(|leader| leader.is_none()).count(),
        down.consequences().len()
    );
    // The brokers are the nodes of the World, each with its state and the listener of its endpoint: the listener
    // of a broker that is down is closed.
    let listener = |broker| {
        let address = host.address_of(orders_sim.name(), Endpoint::Broker(broker))?;
        Ok::<_, anyhow::Error>(address.map(ListenAddress::from))
    };
    assert_eq!(backend.kind, BackendKind::Simulated);
    assert_eq!(
        backend.brokers,
        [
            BrokerStatus {
                broker: first,
                state: BrokerState::Live,
                listener: Some(listener(first)?.context("the endpoint of broker 1 is open")?),
                address: None,
            },
            BrokerStatus {
                broker: second,
                state: BrokerState::Live,
                listener: Some(listener(second)?.context("the endpoint of broker 2 is open")?),
                address: None,
            },
            BrokerStatus {
                broker: third,
                state: BrokerState::Down,
                listener: None,
                address: None,
            },
        ]
    );
    // An incident by hand has no call that could name its broker, and a broker that rejects an incident changed
    // nothing.
    let Err(ApplyError::Refused {
        error: ApplyIncidentError::Incomplete { environment, reason },
    }) = incomplete
    else {
        anyhow::bail!("an incident that names no broker was applied: {incomplete:?}");
    };
    assert_eq!(&environment, orders_sim.name());
    assert_eq!(reason, "broker-goes-down needs a broker, and none is named");
    let Err(ApplyError::Refused {
        error: ApplyIncidentError::Impossible { environment, reason },
    }) = impossible
    else {
        anyhow::bail!("a broker that the cluster does not have went down: {impossible:?}");
    };
    assert_eq!(&environment, orders_sim.name());
    assert_eq!(reason, format!("the cluster has no broker {NO_SUCH_BROKER}"));
    // The broker has no transactions yet, so it fences no producer, and says which incident it cannot apply.
    assert_eq!(
        not_yet,
        Err(ApplyError::Refused {
            error: ApplyIncidentError::Unsupported {
                environment: orders_sim.name().clone(),
                incidents: vec![IncidentKind::ProducerFenced],
            }
        })
    );
    assert_eq!(orders.world().state().await?, after_the_outage);
    server.stop().await;
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn what_the_clients_of_a_broker_do_shows_in_its_world_and_every_client_of_the_stream_hears_of_it()
-> anyhow::Result<()> {
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let configs = ClusterConfigs {
        group_initial_rebalance_delay: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let groups_world = WorldDefinition::new(GROUPS_WORLD.parse()?).with_configs(configs);
    host.create(groups_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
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
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let mut stream = client.live_stream().await?;
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;

    // A producer names a topic that is not there, and the broker creates it. A consumer joins the group.
    KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), &[Record::new("settled")])
        .await?;
    let consumer = KafkaConsumer::from(bootstrap);
    consumer.join_group(ANALYTICS_ETL).await?;
    consumer.sync_group(ANALYTICS_ETL).await?;
    let world = client.environment(orders_sim.name().clone()).world().state().await?;

    // A topic that a client created holds what clients produce, and its log ends after the one record.
    let [payments] = world.topics.as_slice() else {
        anyhow::bail!(
            "the World has the one topic that the producer named: {:?}",
            world.topics
        );
    };
    assert_eq!(payments.topic.as_str(), PAYMENTS);
    assert_eq!(payments.records, TopicRecords::Produced);
    let ends: Vec<Offset> = payments.partitions.iter().map(|partition| partition.end).collect();
    assert_eq!(ends, [Offset::from(ONE_RECORD)]);
    // The group says its protocol once a member joined it, with the generation of that protocol.
    let [group] = world.groups.as_slice() else {
        anyhow::bail!(
            "the World has the one group that the consumer joined: {:?}",
            world.groups
        );
    };
    assert_eq!(group.group.as_str(), ANALYTICS_ETL);
    assert_eq!(group.protocol, Some(GroupProtocol::Classic));
    assert_eq!((group.epoch, group.members), (FIRST_GENERATION, ONE_MEMBER));
    // A client changed a topic and a group, and the stream said so for each: no request of the control plane did.
    let heard = tokio::time::timeout(PATIENCE, async {
        let mut heard = Vec::new();
        while heard.len() < CHANGES_BY_THE_CLIENTS {
            if let StreamMessage::WorldChanged { environment } = stream.next().await? {
                heard.push(environment);
            }
        }
        Ok::<_, StreamError>(heard)
    })
    .await??;
    assert_eq!(heard, vec![orders_sim.name().clone(); CHANGES_BY_THE_CLIENTS]);
    server.stop().await;
    host.stop_all().await;
    Ok(())
}
