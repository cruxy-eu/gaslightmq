//! A host seeds a world from a recording, and starts a broker from it: the world has the brokers, the topics and the
//! groups that the recording saw, each topic names the recording as the source of its records, and a real client
//! reads the recorded records from the broker of an environment that starts from that world.
//!
//! The tests need no Docker: every broker is in the process of the test, and so is the storage of the recordings.
//! Every listener of a test takes a free port of `127.0.0.1`.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the environment and
//! nothing else.

use std::net::{IpAddr, Ipv4Addr};
use std::num::NonZeroU32;

use anyhow::Context;
use gaslightmq_clock::Duration;
use gaslightmq_definition_api::prelude::*;
use gaslightmq_environment::prelude::*;
use gaslightmq_field::prelude::*;
use gaslightmq_host::prelude::*;
use gaslightmq_incident::PartitionCount;
use gaslightmq_journal::prelude::*;
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};
use gaslightmq_kernel::prelude::*;
use gaslightmq_lie_api::prelude::*;
use gaslightmq_virtual_log::{Records, Source};
use gaslightmq_wire::{Offset as WireOffset, Partition, Record};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::prelude::*;
use gaslightmq_world::{ClusterConfigs, RecordSource, Topic};
use gaslightmq_world_seed::WorldSeed;

/// The world that the recorded environment starts from: two broker nodes, and the topic of the orders with two
/// partitions, each with a replica on both nodes.
const ORDERS_WORLD: &str = "orders-world";
const BROKERS: u32 = 2;
const ORDERS: &str = "orders";
const PARTITIONS_OF_ORDERS: u32 = 2;
const REPLICAS_OF_ORDERS: u32 = 2;

/// A topic of the recorded world that no client names while the recording runs.
const AUDIT_LOG: &str = "audit.log";

/// The group that a consumer joins while the recording runs.
const ANALYTICS_ETL: &str = "analytics-etl";

/// The environment whose traffic is recorded, and the one that starts from the seeded world.
const ORDERS_SIM: &str = "orders-sim";
const ORDERS_COPY: &str = "orders-copy";

/// The world that a seed writes, and its title.
const SEEDED_WORLD: &str = "orders-as-recorded";
const SEEDED_TITLE: &str = "The orders, as recorded";

/// A recording that the storage of a test does not have.
const NO_SUCH_RECORDING: &str = "orders-sim.2026-11-21T14-02-11.527Z";

/// When the orders of these tests were placed, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

/// The address that the listeners of a test listen on, and that its clients connect to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port.
const ANY_PORT: u16 = 0;

/// The run of the host of a test. A test names its own, and `gmq` makes one from the randomness of the system.
const RUN: RunId = RunId::from_random_bits(0x4be0_643f_1d98_573b_97cd_ca98_a653_47dd);

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows the records from the clients that write them to the client that reads them back"
)]
async fn a_recording_seeds_a_world_and_a_broker_that_starts_from_it_serves_the_recorded_records() -> anyhow::Result<()>
{
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let orders: TopicName = ORDERS.parse()?;
    let two_partitions = PartitionCount::new(PARTITIONS_OF_ORDERS)?;
    let two_replicas = NonZeroU32::new(REPLICAS_OF_ORDERS).context("a topic has a replica")?;
    // Groups that rebalance at once, so the consumer of the test joins without a wait of the clock.
    let configs = ClusterConfigs {
        group_initial_rebalance_delay: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let orders_world = WorldDefinition::new(ORDERS_WORLD.parse()?)
        .with_brokers(Brokers::count(BROKERS)?)
        .with_configs(configs)
        .with_topic(
            TopicDefinition::new(orders.clone())
                .with_partitions(two_partitions)
                .with_replication(two_replicas),
        )
        .with_topic(TopicDefinition::new(AUDIT_LOG.parse()?));
    host.create(orders_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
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
    let third = Record::new("order o-3 placed")
        .with_key("o-3")
        .with_timestamp(PLACED_AT);

    // The recording sees a producer write to both partitions, and a consumer read one of them and join a group.
    let recording = host
        .start_recording(orders_sim.name(), None, ChangeSurface::Test)
        .await?;
    let producer = KafkaProducer::from(bootstrap);
    producer
        .send(ORDERS, Partition::new(0), &[first.clone(), second.clone()])
        .await?;
    producer
        .send(ORDERS, Partition::new(1), std::slice::from_ref(&third))
        .await?;
    let consumer = KafkaConsumer::from(bootstrap);
    consumer.fetch(ORDERS, Partition::new(0), WireOffset::new(0)).await?;
    consumer.join_group(ANALYTICS_ETL).await?;
    let started = host.open_recording(&recording).await?.description.started;
    host.stop_recording(orders_sim.name()).await?;

    let seed = WorldSeed {
        name: SEEDED_WORLD.parse()?,
        title: Some(SEEDED_TITLE.parse()?),
        records: true,
    };
    let seeded = host.seed_world(&recording, seed, ChangeSurface::Test).await?;

    // The world has what the recording saw: its start, the brokers that the cluster named, the topic that a call
    // named with its partitions and its replicas, and the group. The topic names the recording as its source.
    let from_the_recording = Records::new(Source::Recording(recording.clone()))?;
    let as_recorded = WorldDefinition::new(SEEDED_WORLD.parse()?)
        .with_title(SEEDED_TITLE.parse()?)
        .starting_at(started)
        .with_brokers(Brokers::list([BrokerId::from(1), BrokerId::from(2)])?)
        .with_topic(
            TopicDefinition::new(orders.clone())
                .with_partitions(two_partitions)
                .with_replication(two_replicas)
                .with_records(from_the_recording),
        )
        .with_group(ANALYTICS_ETL.parse()?);
    assert!(seeded.records);
    let (written, revision) = {
        let workspace = host.workspace().await;
        let written = workspace.stores().worlds().get(as_recorded.name()).await?;
        (written, workspace.revision(as_recorded.name().clone()))
    };
    assert_eq!(written, Some(as_recorded));
    assert_eq!(revision, seeded.revision);
    // The seed is a change of the workspace, and the journal of the environment that runs records it.
    let last = host
        .journal(orders_sim.name(), None)?
        .pop()
        .context("the journal has an entry")?;
    assert_eq!(
        last.change,
        Change::DefinitionCreated {
            definition: RecordedDefinition::World(SEEDED_WORLD.parse()?),
        }
    );
    assert_eq!(last.from, ChangeSource::new(ChangeSurface::Test));

    // A broker that starts from the seeded world holds the recorded records, at the offsets that they had.
    let orders_copy = Environment::new(
        ORDERS_COPY.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(SEEDED_WORLD.parse()?),
        },
    );
    host.start(EnvironmentConfiguration::new(&orders_copy)?).await?;
    let bootstrap = host
        .address_of(orders_copy.name(), Endpoint::Bootstrap)?
        .context("the bootstrap endpoint of the proxy is open")?;
    let consumer = KafkaConsumer::from(bootstrap);
    let read = consumer.fetch(ORDERS, Partition::new(0), WireOffset::new(0)).await?;
    let never_fetched = consumer.fetch(ORDERS, Partition::new(1), WireOffset::new(0)).await?;

    assert_eq!(
        read,
        [
            first.with_offset(WireOffset::new(0)),
            second.with_offset(WireOffset::new(1))
        ]
    );
    // The recording saw the records of the second partition in a Produce alone, which the cluster accepted.
    assert_eq!(never_fetched, [third.with_offset(WireOffset::new(0))]);
    let copy = host.world(orders_copy.name()).await?;
    assert_eq!(copy.world.topic(&orders).map(Topic::source), Some(RecordSource::Stored));
    assert!(copy.world.group(&ANALYTICS_ETL.parse()?).is_some());
    host.stop_all().await;
    Ok(())
}

#[tokio::test]
async fn an_environment_whose_recording_is_not_there_does_not_start() -> anyhow::Result<()> {
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    );
    let missing: gaslightmq_recording::RecordingId = NO_SUCH_RECORDING.parse()?;
    let from_the_recording = Records::new(Source::Recording(missing.clone()))?;
    let seeded_world = WorldDefinition::new(SEEDED_WORLD.parse()?)
        .with_topic(TopicDefinition::new(ORDERS.parse()?).with_records(from_the_recording));
    // The workspace takes the world: it knows no recording, so it does not check that name.
    host.create(seeded_world, ChangeSurface::Test).await?;
    let listen = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let orders_copy = Environment::new(
        ORDERS_COPY.parse()?,
        Instances::ProxyInFrontOfBroker {
            proxy: ProxyDefinition::new(listen),
            broker: BrokerDefinition::new(SEEDED_WORLD.parse()?),
        },
    );

    let started = host.start(EnvironmentConfiguration::new(&orders_copy)?).await;

    assert_eq!(
        started,
        Err(EnvironmentStartError::RecordingNotFound {
            name: orders_copy.name().clone(),
            world: SEEDED_WORLD.parse()?,
            recording: missing,
        })
    );
    assert_eq!(host.running(), Vec::<EnvironmentName>::new());
    Ok(())
}
