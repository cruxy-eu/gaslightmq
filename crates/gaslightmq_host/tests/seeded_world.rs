//! A host seeds a world from a recording, and starts a broker from it: the world has the brokers, the topics and the
//! groups that the recording saw, each topic names the recording as the source of its records, and a real client
//! reads the recorded records from the broker of an environment that starts from that world.
//!
//! The tests need no Docker: every broker is in the process of the test, and so is the storage of the recordings.
//! Every listener of a test takes a free port of `127.0.0.1`.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of the environment and
//! nothing else.

use std::net::{IpAddr, Ipv4Addr};

use anyhow::Context;
use gaslightmq_clock::UtcInstant;
use gaslightmq_definition_api::prelude::*;
use gaslightmq_definition_text::DefinitionText;
use gaslightmq_environment::prelude::*;
use gaslightmq_field::prelude::*;
use gaslightmq_host::prelude::*;
use gaslightmq_journal::prelude::*;
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};
use gaslightmq_kernel::prelude::*;
use gaslightmq_lie_api::prelude::*;
use gaslightmq_recording::RecordingId;
use gaslightmq_wire::{Offset as WireOffset, Partition, Record};
use gaslightmq_workspace::prelude::*;
use gaslightmq_world::prelude::*;
use gaslightmq_world::{RecordSource, Topic};
use gaslightmq_world_seed::{SeedTakes, WorldSeed};

/// The world that the recorded environment starts from, as its file writes it: two broker nodes, the topic of the
/// orders with two partitions, each with a replica on both nodes, and a topic that no client names while the
/// recording runs. Its groups rebalance at once, so the consumer of the test joins without a wait of the clock.
const ORDERS_WORLD: &str = "orders-world";
const ORDERS_WORLD_FILE: &str = "\
name: orders-world
brokers: 2
configs:
  group.initial.rebalance.delay.ms: 0
topics:
  - name: orders
    partitions: 2
    replication: 2
  - name: audit.log
";

/// The topic that the clients of the test write to and read from, and the group that its consumer joins while the
/// recording runs.
const ORDERS: &str = "orders";
const ANALYTICS_ETL: &str = "analytics-etl";

/// The environment whose traffic is recorded, and the one that starts from the seeded world.
const ORDERS_SIM: &str = "orders-sim";
const ORDERS_COPY: &str = "orders-copy";

/// The instant at which the clock of the host of a test stands, and the recording that `orders-sim` starts then.
const NOW: &str = "2026-11-21T14:02:11.527Z";
const RECORDING: &str = "orders-sim.2026-11-21T14-02-11.527Z";

/// The world that a seed writes, with its title, and what its file holds: what the recording saw of the cluster.
/// It starts when the recording started, with the brokers that the cluster named, as a list. It has the topic that
/// a call named, with its partitions and its replicas, and the recording as the source of its records, and the
/// group. The audit log is not there: no call named it.
const SEEDED_WORLD: &str = "orders-as-recorded";
const SEEDED_TITLE: &str = "The orders, as recorded";
const SEEDED_WORLD_FILE: &str = "\
name: orders-as-recorded
title: The orders, as recorded
start: 2026-11-21T14:02:11.527Z
brokers: [1, 2]
topics:
  - name: orders
    partitions: 2
    replication: 2
    records:
      recording: orders-sim.2026-11-21T14-02-11.527Z
groups:
  - name: analytics-etl
";

/// A world whose topic takes its records from a recording that no storage has.
const WORLD_OF_NO_RECORDING: &str = "\
name: orders-as-recorded
topics:
  - name: orders
    records:
      recording: staging-proxy.2026-11-21T14-02-11.527Z
";

/// The recording that the storage of a test does not have.
const NO_SUCH_RECORDING: &str = "staging-proxy.2026-11-21T14-02-11.527Z";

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
    // The clock of the host stands still, so the test knows the instant at which its recording starts.
    let host = Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN,
    )
    .with_utc_clock(NOW.parse::<UtcInstant>()?);
    let orders: TopicName = ORDERS.parse()?;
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
    host.stop_recording(orders_sim.name()).await?;
    assert_eq!(recording, RECORDING.parse()?);

    let seed = WorldSeed {
        name: SEEDED_WORLD.parse()?,
        title: Some(SEEDED_TITLE.parse()?),
        takes: SeedTakes::StructureAndRecords,
    };
    let seeded = host.seed_world(&recording, seed, ChangeSurface::Test).await?;

    // The world has what the recording saw, and took its records.
    let as_recorded: WorldDefinition = DefinitionText::new(SEEDED_WORLD_FILE).read()?;
    assert_eq!(seeded.took, SeedTakes::StructureAndRecords);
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
    let missing: RecordingId = NO_SUCH_RECORDING.parse()?;
    let seeded_world: WorldDefinition = DefinitionText::new(WORLD_OF_NO_RECORDING).read()?;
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
