//! The control plane writes worlds: it saves the World of an environment as a world of the workspace, and seeds a
//! world from a recording of the process. Each is driven through the client, as the UI, the CLI and tests drive it.
//!
//! The tests need no Docker: every broker is in the process of the test, and so is the storage of the recordings.
//! Each test starts a host whose workspace lives in memory, an environment with a broker, and a server in front of
//! the host on a free port, and speaks to that server with a client. The clients of Kafka are those of
//! `gaslightmq_kafka_client_native`, which know the bootstrap address of an environment and nothing else.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::sync::Arc;

use anyhow::Context;
use gaslightmq_control_api::clock::Duration;
use gaslightmq_control_api::environment::{
    BrokerDefinition, BrokerListeners, Environment, Instances, Listeners, ProxyDefinition, RecordingMode, WorldTitle,
};
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::{IncidentDefinition, PartitionCount};
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface, RecordedDefinition};
use gaslightmq_control_api::kernel::{Offset, TopicName};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration, StreamError};
use gaslightmq_control_server::prelude::*;
use gaslightmq_definition_api::Store;
use gaslightmq_host::{EnvironmentConfiguration, Host, HostConfiguration};
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};
use gaslightmq_lie_api::prelude::*;
use gaslightmq_virtual_log::{Records, Seed, Source, Template, TemplateSource, VirtualRecords};
use gaslightmq_wire::{Offset as WireOffset, Partition, Record};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::{Brokers, ClusterConfigs, TopicDefinition, WorldDefinition};

/// The world that the environment of a test starts from: three broker nodes, and the seed of its made-up orders.
const ORDERS_WORLD: &str = "orders-world";
const BROKERS: u32 = 3;
const SEED_OF_THE_ORDERS: u64 = 7;

/// The topic whose orders the broker makes up: a thousand of them over three partitions, each with a replica on
/// every node, from a template that the world holds itself.
const ORDERS: &str = "orders";
const PARTITIONS_OF_ORDERS: u32 = 3;
const REPLICAS_OF_ORDERS: u32 = 3;
const EXISTING_ORDERS: u64 = 1000;
const ORDER_TEMPLATE: &str = r#"{"id": "order-{{seq}}"}"#;

/// The topic of the world that starts empty, with the one partition and the one replica of a cluster of Kafka with
/// its defaults, and how many partitions it has once an incident added one.
const AUDIT_LOG: &str = "audit.log";
const PARTITIONS_OF_AUDIT_LOG_AFTER_THE_INCIDENT: u32 = 2;

/// The topic of the world that an incident deletes before someone saves the World.
const RETURNS: &str = "returns";

/// A topic that no world of a test has until a producer names it: the broker creates it with one partition and one
/// replica, as a cluster of Kafka with its defaults does.
const PAYMENTS: &str = "payments";
const PARTITIONS_OF_A_NEW_TOPIC: u32 = 1;
const REPLICAS_OF_A_NEW_TOPIC: u32 = 1;

/// The group that a consumer of a test joins.
const ANALYTICS_ETL: &str = "analytics-etl";

/// The environment of a test, and the one that starts from the world that the test wrote.
const ORDERS_SIM: &str = "orders-sim";
const ORDERS_COPY: &str = "orders-copy";

/// An environment that no test starts.
const STAGING_PROXY: &str = "staging-proxy";

/// The world that a save writes, and its title.
const SAVED_WORLD: &str = "orders-after-the-outage";
const SAVED_TITLE: &str = "Orders, after the outage of broker 2";

/// The world that a seed writes, and its title, and the world of a seed that got no records.
const SEEDED_WORLD: &str = "orders-as-recorded";
const SEEDED_TITLE: &str = "The orders, as recorded";
const STRUCTURE_ALONE: &str = "orders-without-records";

/// A recording that the storage of a test does not have.
const NO_SUCH_RECORDING: &str = "orders-sim.2026-11-21T14-02-11.527Z";

/// When the orders of these tests were placed, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

/// How many records a test produces to a topic, and where an empty log ends.
const TWO_RECORDS: u32 = 2;
const NO_RECORD: u32 = 0;

/// How many members the group of a test has once its consumer joined, and how many a group has that just started.
const ONE_MEMBER: u32 = 1;
const NO_MEMBER: u32 = 0;

/// How long a test waits for a message of the live stream that the server has a reason to send.
const PATIENCE: Duration = Duration::from_secs(10);

/// The address that the listeners and the server of a test listen on, and that its client connects to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port, so the tests run side by side.
const ANY_PORT: u16 = 0;

/// The run of the host of a test, as the snapshot writes it. A test names its own run.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows one World from what changes it to the world that a save writes, and the World that \
              starts from that world"
)]
async fn a_save_writes_the_world_of_an_environment_as_a_world_that_starts_the_same_structure() -> anyhow::Result<()> {
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let orders: TopicName = ORDERS.parse()?;
    let audit_log: TopicName = AUDIT_LOG.parse()?;
    let returns: TopicName = RETURNS.parse()?;
    // Groups that rebalance at once, so the consumer of the test joins without a wait of the clock.
    let configs = ClusterConfigs {
        group_initial_rebalance_delay: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let made_up = VirtualRecords::new(EXISTING_ORDERS, None)?
        .with_template(TemplateSource::Inline(Template::from_json(ORDER_TEMPLATE)?));
    let made_up_orders = TopicDefinition::new(orders.clone())
        .with_partitions(PartitionCount::new(PARTITIONS_OF_ORDERS)?)
        .with_replication(NonZeroU32::new(REPLICAS_OF_ORDERS).context("a topic has a replica")?)
        .with_records(Records::new(Source::Virtual(made_up))?);
    let orders_world = WorldDefinition::new(ORDERS_WORLD.parse()?)
        .with_seed(Seed::new(SEED_OF_THE_ORDERS))
        .with_brokers(Brokers::count(BROKERS)?)
        .with_configs(configs.clone())
        .with_topic(made_up_orders.clone())
        .with_topic(TopicDefinition::new(audit_log.clone()))
        .with_topic(TopicDefinition::new(returns.clone()));
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen.clone()),
            broker: BrokerDefinition::new(ORDERS_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;

    // The World changes before someone saves it: a producer creates a topic and writes to it, a consumer joins a
    // group, an incident adds a partition to a topic, and another deletes a topic.
    let settled = [Record::new("p-1 settled"), Record::new("p-2 settled")];
    KafkaProducer::from(bootstrap)
        .send(PAYMENTS, Partition::new(0), &settled)
        .await?;
    KafkaConsumer::from(bootstrap).join_group(ANALYTICS_ETL).await?;
    let by_hand = |incident| ApplyIncident {
        environment: orders_sim.name().clone(),
        incident,
    };
    client
        .send(by_hand(IncidentDefinition::PartitionAdded {
            topic: Some(audit_log.clone()),
            count: PartitionCount::ONE,
        }))
        .await??;
    client
        .send(by_hand(IncidentDefinition::TopicDeleted {
            topic: Some(returns.clone()),
        }))
        .await??;
    let mut stream = client.live_stream().await?;
    let save = SaveWorld {
        environment: orders_sim.name().clone(),
        name: SAVED_WORLD.parse()?,
        title: Some(SAVED_TITLE.parse()?),
    };

    let saved = client.send(save.clone()).await??;
    let saved_again = client.send(save).await?;
    let nothing_runs_there = client
        .send(SaveWorld {
            environment: STAGING_PROXY.parse()?,
            name: STRUCTURE_ALONE.parse()?,
            title: None,
        })
        .await?;

    // The answer is the world that the workspace has now, and `list-worlds` has it with the same revision.
    let named = (saved.world.as_str(), saved.title.as_ref().map(WorldTitle::as_str));
    assert_eq!(named, (SAVED_WORLD, Some(SAVED_TITLE)));
    assert!(client.send(ListWorlds {}).await??.contains(&saved));
    // The world holds the structure of the World as it is now: the seed, the broker nodes and the properties of the
    // cluster, the topics of its definition first, with the partitions that they have now and where their records
    // come from, then the topic that a client created, and the group. The topic that someone deleted is gone.
    let one_replica = NonZeroU32::new(REPLICAS_OF_A_NEW_TOPIC).context("a topic has a replica")?;
    let as_it_is_now = WorldDefinition::new(SAVED_WORLD.parse()?)
        .with_title(SAVED_TITLE.parse()?)
        .with_seed(Seed::new(SEED_OF_THE_ORDERS))
        .with_brokers(Brokers::count(BROKERS)?)
        .with_configs(configs)
        .with_topic(made_up_orders)
        .with_topic(
            TopicDefinition::new(audit_log.clone())
                .with_partitions(PartitionCount::new(PARTITIONS_OF_AUDIT_LOG_AFTER_THE_INCIDENT)?)
                .with_replication(one_replica),
        )
        .with_topic(
            TopicDefinition::new(PAYMENTS.parse()?)
                .with_partitions(PartitionCount::new(PARTITIONS_OF_A_NEW_TOPIC)?)
                .with_replication(one_replica),
        )
        .with_group(ANALYTICS_ETL.parse()?);
    let written = {
        let workspace = host.workspace().await;
        workspace.stores().worlds().get(as_it_is_now.name()).await?
    };
    assert_eq!(written, Some(as_it_is_now));
    // A save creates a definition, and never overwrites one. An environment that does not run has no World to save.
    assert_eq!(
        saved_again,
        Err(SaveWorldError::NameTaken {
            world: SAVED_WORLD.parse()?
        })
    );
    assert_eq!(
        nothing_runs_there,
        Err(SaveWorldError::NotRunning {
            environment: STAGING_PROXY.parse()?
        })
    );
    // The new world is a definition like every other: the journal of the environment records that it was created,
    // with the surface of the request and the revision of the answer, and the stream tells it.
    let journal = client
        .send(QueryJournal {
            environment: orders_sim.name().clone(),
            after: None,
        })
        .await??;
    let last = journal.last().context("the journal has an entry")?;
    assert_eq!(
        (last.revision, last.from, &last.change),
        (
            Some(saved.revision),
            ChangeSource::new(ChangeSurface::Api),
            &Change::DefinitionCreated {
                definition: RecordedDefinition::World(SAVED_WORLD.parse()?),
            }
        )
    );
    let told = tokio::time::timeout(PATIENCE, async {
        loop {
            if let StreamMessage::DefinitionChanged {
                definition: AnyDefinition::World(world),
                revision,
                ..
            } = stream.next().await?
            {
                break Ok::<_, StreamError>((world, revision));
            }
        }
    })
    .await??;
    assert_eq!(
        told,
        (
            WorldHeading {
                name: SAVED_WORLD.parse()?,
                title: Some(SAVED_TITLE.parse()?),
            },
            saved.revision
        )
    );

    // An environment that starts from the saved world has the same structure: the same topics with the same
    // partitions, replicas and sources of records, and the same group.
    let orders_copy = Environment::new(
        ORDERS_COPY.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(SAVED_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_copy)?).await?;
    let world_of = |environment: &Environment| GetWorld {
        environment: environment.name().clone(),
    };
    let original = client.send(world_of(&orders_sim)).await??;
    let copy = client.send(world_of(&orders_copy)).await??;
    let structure = |world: &WorldState| -> Vec<(TopicName, TopicRecords, Vec<usize>)> {
        let topics = world.topics.iter();
        topics
            .map(|topic| {
                let replicas = topic.partitions.iter().map(|partition| partition.replicas.len());
                (topic.topic.clone(), topic.records.clone(), replicas.collect())
            })
            .collect()
    };
    let groups = |world: &WorldState| -> Vec<String> {
        let groups = world.groups.iter();
        groups.map(|group| group.group.as_str().to_owned()).collect()
    };
    assert_eq!(copy.world, Some(SAVED_WORLD.parse()?));
    assert_eq!(structure(&copy), structure(&original));
    assert_eq!(groups(&copy), groups(&original));
    // A saved world is a starting state: the records that a client produced stay behind, and so do the members.
    let end_of_payments = |world: &WorldState| -> Vec<Offset> {
        let payments = world.topics.iter().filter(|topic| topic.topic.as_str() == PAYMENTS);
        payments
            .flat_map(|topic| topic.partitions.iter().map(|partition| partition.end))
            .collect()
    };
    assert_eq!(end_of_payments(&original), [Offset::from(TWO_RECORDS)]);
    assert_eq!(end_of_payments(&copy), [Offset::from(NO_RECORD)]);
    let members = |world: &WorldState| -> Vec<u32> { world.groups.iter().map(|group| group.members).collect() };
    assert_eq!(
        (members(&original), members(&copy)),
        (vec![ONE_MEMBER], vec![NO_MEMBER])
    );
    server.stop().await;
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows the records from the clients that write them, through a recording and a seed, to the \
              client that reads them back"
)]
async fn a_seed_writes_a_world_from_a_recording_and_its_broker_serves_the_recorded_records() -> anyhow::Result<()> {
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let listen = Listeners::new(
        SocketAddr::new(LOCALHOST, ANY_PORT).into(),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    // The recorded environment starts from the empty World: its clients create what the recording sees.
    let orders_sim = Environment::new(
        ORDERS_SIM.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen.clone()),
            broker: BrokerDefinition::empty(),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_sim)?).await?;
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let client = ControlClient::new(ControlClientConfiguration::new(server.address().into()));
    let bootstrap = host
        .address_of(orders_sim.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let first = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_header("trace", "t-1")
        .with_timestamp(PLACED_AT);
    let second = Record::new("order o-2 placed")
        .with_key("o-2")
        .with_timestamp(PLACED_AT);
    let traffic = async || -> anyhow::Result<()> {
        KafkaProducer::from(bootstrap)
            .send(ORDERS, Partition::new(0), &[first.clone(), second.clone()])
            .await?;
        KafkaConsumer::from(bootstrap)
            .fetch(ORDERS, Partition::new(0), WireOffset::new(0))
            .await?;
        Ok(())
    };
    let record = |mode| StartRecording {
        environment: orders_sim.name().clone(),
        mode,
    };
    let stop = || StopRecording {
        environment: orders_sim.name().clone(),
    };

    // The same traffic runs through two recordings: one that keeps the whole of every call, as the recording of an
    // environment with a broker does, and one that is metadata-only.
    let full = client.send(record(None)).await??;
    traffic().await?;
    client.send(stop()).await??;
    let metadata_only = client.send(record(Some(RecordingMode::MetadataOnly))).await??;
    traffic().await?;
    client.send(stop()).await??;

    let with_the_records = SeedWorld {
        recording: full.clone(),
        name: SEEDED_WORLD.parse()?,
        title: Some(SEEDED_TITLE.parse()?),
        records: true,
    };
    let seeded = client.send(with_the_records.clone()).await??;
    let seeded_again = client.send(with_the_records).await?;
    let structure_alone = client
        .send(SeedWorld {
            recording: metadata_only,
            name: STRUCTURE_ALONE.parse()?,
            title: None,
            records: true,
        })
        .await??;
    let of_no_recording = client
        .send(SeedWorld {
            recording: NO_SUCH_RECORDING.parse()?,
            name: SAVED_WORLD.parse()?,
            title: None,
            records: false,
        })
        .await?;

    // The answer is the world that the workspace has now, and whether it got the records: a recording that is
    // metadata-only holds none, so its seed wrote the structure alone.
    let worlds = client.send(ListWorlds {}).await??;
    let revision_of = |world: &str| {
        worlds
            .iter()
            .find(|listed| listed.world.as_str() == world)
            .map(|w| w.revision)
    };
    assert_eq!(
        seeded,
        SeededWorld {
            world: SEEDED_WORLD.parse()?,
            title: Some(SEEDED_TITLE.parse()?),
            revision: revision_of(SEEDED_WORLD).context("the workspace has the seeded world")?,
            records: true,
        }
    );
    assert_eq!(
        structure_alone,
        SeededWorld {
            world: STRUCTURE_ALONE.parse()?,
            title: None,
            revision: revision_of(STRUCTURE_ALONE).context("the workspace has the world without records")?,
            records: false,
        }
    );
    // A seed creates a definition, and never overwrites one. A recording that the storage does not have seeds none.
    assert_eq!(
        seeded_again,
        Err(SeedWorldError::NameTaken {
            world: SEEDED_WORLD.parse()?
        })
    );
    assert_eq!(
        of_no_recording,
        Err(SeedWorldError::NoRecording {
            recording: NO_SUCH_RECORDING.parse()?
        })
    );

    // A broker starts from each world. The one with the records names its recording as the source of the topic,
    // and its log holds the recorded records. The other has the same topic, which starts empty.
    let from_the_world = |environment: &str, world: &str| -> anyhow::Result<Environment> {
        Ok(Environment::new(
            environment.parse()?,
            Instances::ProxyInFrontOfBroker {
                proxy: ProxyDefinition::new(listen.clone()),
                broker: BrokerDefinition::new(world.parse()?),
            },
        ))
    };
    let orders_copy = from_the_world(ORDERS_COPY, SEEDED_WORLD)?;
    let without_records = from_the_world(STAGING_PROXY, STRUCTURE_ALONE)?;
    host.start(EnvironmentConfiguration::new(&orders_copy)?).await?;
    host.start(EnvironmentConfiguration::new(&without_records)?).await?;
    let topics_of = async |environment: &Environment| -> anyhow::Result<Vec<(String, TopicRecords, Vec<Offset>)>> {
        let world = client
            .send(GetWorld {
                environment: environment.name().clone(),
            })
            .await??;
        let topics = world.topics.into_iter();
        Ok(topics
            .map(|topic| {
                let ends = topic.partitions.iter().map(|partition| partition.end).collect();
                (topic.topic.as_str().to_owned(), topic.records, ends)
            })
            .collect())
    };
    assert_eq!(
        topics_of(&orders_copy).await?,
        [(
            ORDERS.to_owned(),
            TopicRecords::Recording { recording: full },
            vec![Offset::from(TWO_RECORDS)]
        )]
    );
    assert_eq!(
        topics_of(&without_records).await?,
        [(ORDERS.to_owned(), TopicRecords::Produced, vec![Offset::from(NO_RECORD)])]
    );
    let copy = host
        .address_of(orders_copy.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let read = KafkaConsumer::from(copy)
        .fetch(ORDERS, Partition::new(0), WireOffset::new(0))
        .await?;
    assert_eq!(
        read,
        [
            first.with_offset(WireOffset::new(0)),
            second.with_offset(WireOffset::new(1))
        ]
    );
    server.stop().await;
    host.stop_all().await;
    Ok(())
}
