//! A program runs the environments of a workspace with `gaslightmq::Host`: it starts and stops the environments that
//! the files of the workspace name, a real client fetches from the broker of one, and the program reads its World
//! through the host that the facade hands out. The workspace brings its settings, its recordings are files below
//! it, and a workspace that does not read starts nothing.
//!
//! The brokers are in the process of the test, so the tests need no Docker.
//! Each test writes a workspace of its own: the world of example 02 with its template, and environments on free
//! ports of `127.0.0.1`, because the environments of the examples listen on the ports that their README names.
//! The clients are those of `gaslightmq_kafka_client_native`, which know the bootstrap address of an environment
//! and nothing else.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;

use gaslightmq::control_api::ListEnvironments;
use gaslightmq::environment::{EnvironmentName, WorldName};
use gaslightmq::field::Endpoint;
use gaslightmq::host::EnvironmentStartError;
use gaslightmq::journal::ChangeSurface;
use gaslightmq::kernel::{ApiKey, ErrorCode, Offset, PartitionNumber, TopicPartition};
use gaslightmq::lie::RefusalLie;
use gaslightmq::rule::Rule;
use gaslightmq::selector::{Condition, Conditions};
use gaslightmq::wire::{Offset as WireOffset, Partition, Record};
use gaslightmq::workspace_fs::ScratchFiles;
use gaslightmq::{Broker, BrokerStartError, Host, HostStartError, SavedEnvironmentStartError, WorkspaceSettingsError};
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};

/// Example 02: a world whose topic `orders` holds a hundred million orders that the broker makes up.
const EXAMPLE_02: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/02-virtual-records");

/// The files of example 02 that its world is made of, each by its path below the workspace.
const WORLD_OF_EXAMPLE_02: [&str; 2] = ["worlds/orders-world.yaml", "templates/order.json"];

/// The name that the file of example 02 gives its world, and its topic of made-up orders.
const ORDERS_WORLD: &str = "orders-world";
const ORDERS: &str = "orders";

/// The key of the first order of `orders/0`. The world of example 02 gives its topic the key `order-{{seq}}`, and
/// the first record of a partition has the sequence number 0.
const FIRST_ORDER_KEY: &[u8] = b"order-0";

/// The saved environment of the tests, and its file: a proxy on free ports, in front of a broker of the world of
/// example 02.
const ORDERS_SIM: &str = "orders-sim";
const ORDERS_SIM_FILE: &str = "\
name: orders-sim
broker:
  world: orders-world
proxy:
  listen:
    bootstrap: 127.0.0.1:0
    brokers: 127.0.0.1:0
    advertise: 127.0.0.1
";

/// A second saved environment, and its file: a proxy on free ports, in front of a broker of the empty World.
const PAYMENTS_SIM: &str = "payments-sim";
const PAYMENTS_SIM_FILE: &str = "\
name: payments-sim
broker: {}
proxy:
  listen:
    bootstrap: 127.0.0.1:0
    brokers: 127.0.0.1:0
    advertise: 127.0.0.1
";

/// The name of the environment of a broker that the program does not name: the default of `Broker`, which is the
/// one of `gmq start --simulated`. And a saved environment of that name.
const DEFAULT_NAME_OF_A_BROKER: &str = "broker";
const BROKER_FILE: &str = "\
name: broker
broker: {}
proxy:
  listen:
    bootstrap: 127.0.0.1:0
    brokers: 127.0.0.1:0
    advertise: 127.0.0.1
";

/// An environment that no workspace of a test has.
const STAGING_PROXY: &str = "staging-proxy";

/// A topic that no World of a test has until a client names it.
const PAYMENTS: &str = "payments";

/// The settings of a workspace: its recordings are below `captures`, a preview of a partition holds two records,
/// and the traffic keeps twenty topics for each client.
const SETTINGS: &str = "\
recordings:
  directory: captures
world:
  preview_records: 2
traffic:
  client_topics: 20
";
const CAPTURES: &str = "captures";
const RECORDS_OF_A_PREVIEW: usize = 2;
const CLIENT_TOPICS_OF_THE_FILE: usize = 20;

/// The topics that the traffic keeps for each client when no file says so: the default of the traffic.
const CLIENT_TOPICS_BY_DEFAULT: usize = 100;

/// The partition that the clients of these tests write to and read from, and that the tests read in the World.
const FIRST_PARTITION: u16 = 0;

/// How many records a program asks a preview for, which is more than the settings give.
const TEN_RECORDS: u32 = 10;

/// Settings with a key that `gaslight.yaml` does not know.
const SETTINGS_WITH_AN_UNKNOWN_KEY: &str = "sead: 1337\n";

/// The file of an environment that does not read: a broker never stands alone.
const ENVIRONMENT_WITHOUT_A_PROXY: &str = "\
name: orders-sim
broker: {}
";

/// The address that the listeners of a test listen on, and that its clients connect to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port.
const ANY_PORT: u16 = 0;

/// When the records of these tests were written, in milliseconds since 1970.
const WRITTEN_AT: i64 = 1_700_000_000_000;

#[tokio::test]
async fn a_host_starts_and_stops_the_environments_that_its_workspace_names() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    for directory_of_a_kind in ["worlds", "templates", "environments"] {
        std::fs::create_dir(directory.join(directory_of_a_kind))?;
    }
    for file in WORLD_OF_EXAMPLE_02 {
        std::fs::copy(Path::new(EXAMPLE_02).join(file), directory.join(file))?;
    }
    std::fs::write(directory.join("environments/orders-sim.yaml"), ORDERS_SIM_FILE)?;
    std::fs::write(directory.join("environments/payments-sim.yaml"), PAYMENTS_SIM_FILE)?;
    let orders_sim: EnvironmentName = ORDERS_SIM.parse()?;
    let payments_sim: EnvironmentName = PAYMENTS_SIM.parse()?;
    let staging_proxy: EnvironmentName = STAGING_PROXY.parse()?;
    let on_a_free_port = SocketAddr::new(LOCALHOST, ANY_PORT);

    let host = Host::in_workspace(directory)
        .await?
        .with_control_plane(on_a_free_port)
        .start()
        .await?;
    // The host starts none of its environments by itself: the program names each one.
    assert_eq!(host.host().running(), Vec::<EnvironmentName>::new());
    host.start_environment(&orders_sim).await?;
    host.start_environment(&payments_sim).await?;
    let again = host.start_environment(&orders_sim).await;
    let unknown = host.start_environment(&staging_proxy).await;

    // A client fetches the orders that the broker of `orders-sim` makes up.
    let bootstrap = host
        .host()
        .address_of(&orders_sim, Endpoint::Bootstrap)?
        .expect("the bootstrap endpoint of the proxy is open");
    let made_up = KafkaConsumer::from(bootstrap)
        .fetch(ORDERS, Partition::new(FIRST_PARTITION.into()), WireOffset::new(0))
        .await?;
    // The World of each environment, read through the host that the facade hands out.
    let orders_world = host.host().world(&orders_sim).await?;
    let empty_world = host.host().world(&payments_sim).await?;
    // The control plane that the program asked for knows the environments of the workspace, and which of them run.
    let control = host.control().expect("the program asked for a control plane");
    let known = control.send(ListEnvironments {}).await??;

    let first = made_up.first().expect("orders/0 holds records when the World starts");
    assert_eq!(first.key.as_deref(), Some(FIRST_ORDER_KEY));
    assert_eq!(host.host().running(), [orders_sim.clone(), payments_sim.clone()]);
    let named: Option<WorldName> = orders_world
        .definition
        .as_deref()
        .map(|world| world.name().as_str().parse())
        .transpose()?;
    assert_eq!(named, Some(ORDERS_WORLD.parse()?));
    assert!(orders_world.world.topics().contains_key(ORDERS));
    assert_eq!(empty_world.definition, None);
    let running: Vec<(&str, bool)> = known
        .iter()
        .map(|status| (status.environment.name().as_str(), status.running))
        .collect();
    assert_eq!(running, [(ORDERS_SIM, true), (PAYMENTS_SIM, true)]);
    assert_eq!(
        again,
        Err(SavedEnvironmentStartError::NotStarted {
            error: EnvironmentStartError::AlreadyRunning {
                name: orders_sim.clone()
            }
        })
    );
    assert_eq!(
        unknown,
        Err(SavedEnvironmentStartError::NotFound {
            name: staging_proxy.clone()
        })
    );

    // A stop frees the listeners of one environment, and the other one runs on.
    host.stop_environment(&orders_sim).await?;
    assert_eq!(host.host().running(), [payments_sim]);
    assert!(std::net::TcpStream::connect(bootstrap).is_err());
    assert!(host.stop_environment(&staging_proxy).await.is_err());

    host.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_workspace_brings_its_settings_and_keeps_its_recordings_and_its_live_rules_in_its_files() -> anyhow::Result<()>
{
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    for directory_of_a_kind in ["worlds", "templates", "environments"] {
        std::fs::create_dir(directory.join(directory_of_a_kind))?;
    }
    for file in WORLD_OF_EXAMPLE_02 {
        std::fs::copy(Path::new(EXAMPLE_02).join(file), directory.join(file))?;
    }
    std::fs::write(directory.join("environments/orders-sim.yaml"), ORDERS_SIM_FILE)?;
    std::fs::write(directory.join("gaslight.yaml"), SETTINGS)?;
    let orders_sim: EnvironmentName = ORDERS_SIM.parse()?;
    let orders_0 = TopicPartition::new(ORDERS.parse()?, PartitionNumber::from(FIRST_PARTITION));

    let host = Host::in_workspace(directory).await?.start().await?;
    host.start_environment(&orders_sim).await?;
    let bootstrap = host
        .host()
        .address_of(&orders_sim, Endpoint::Bootstrap)?
        .expect("the bootstrap endpoint of the proxy is open");

    // The program asks for ten records, and `world.preview_records` of the workspace gives two in one answer.
    let preview = host
        .host()
        .preview_records(&orders_sim, &orders_0, Offset::from(0), TEN_RECORDS)
        .await?;
    // A recording of the environment, with a call of a client in it.
    let recording = host
        .host()
        .start_recording(&orders_sim, None, ChangeSurface::Api)
        .await?;
    let settled = Record::new("settled").with_key("p-1").with_timestamp(WRITTEN_AT);
    KafkaProducer::from(bootstrap)
        .send(
            PAYMENTS,
            Partition::new(FIRST_PARTITION.into()),
            std::slice::from_ref(&settled),
        )
        .await?;
    host.host().stop_recording(&orders_sim).await?;
    let recorded = host.host().recordings().await?;
    // A live rule of the environment, which no file of a definition holds.
    let refuse = Rule::new(
        "refuse-order-producers".parse()?,
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
        RefusalLie::new(ErrorCode::TOPIC_AUTHORIZATION_FAILED),
    );
    host.host()
        .create_live_rule(&orders_sim, refuse, ChangeSurface::Api)
        .await?;

    assert_eq!(preview.records.len(), RECORDS_OF_A_PREVIEW);
    assert_eq!(recorded, [recording]);
    // The recording is in files below `recordings.directory` of the workspace.
    let captures: Vec<_> = std::fs::read_dir(directory.join(CAPTURES))?.collect();
    assert!(!captures.is_empty());
    // No control plane listens: the program asked for none.
    assert!(host.control().is_none());

    host.stop().await;
    // The process ends, and the scratch file of the environment keeps its live rule.
    let scratch = std::fs::read_to_string(directory.join(ScratchFiles::file_of(&orders_sim)))?;
    assert!(scratch.contains("refuse-order-producers"), "{scratch}");
    Ok(())
}

#[tokio::test]
async fn a_start_holds_what_the_settings_say_and_what_the_program_sets_afterwards_wins() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::write(directory.join("gaslight.yaml"), SETTINGS)?;

    // The file is read when the program names the workspace, so the start holds what it says.
    let as_the_file_says = Broker::empty().with_workspace(directory).await?;
    // The program sets the default again, which is no property that it left alone: it wins over the file.
    let mut as_the_program_says = as_the_file_says.clone();
    as_the_program_says.host.traffic.client_topics = CLIENT_TOPICS_BY_DEFAULT;
    // A program without a workspace has the default of every property.
    let without_a_workspace = Broker::empty();

    assert_eq!(as_the_file_says.host.traffic.client_topics, CLIENT_TOPICS_OF_THE_FILE);
    assert_eq!(as_the_program_says.host.traffic.client_topics, CLIENT_TOPICS_BY_DEFAULT);
    assert_eq!(without_a_workspace.host.traffic.client_topics, CLIENT_TOPICS_BY_DEFAULT);
    Ok(())
}

#[tokio::test]
async fn a_workspace_whose_settings_do_not_read_is_not_taken() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::write(directory.join("gaslight.yaml"), SETTINGS_WITH_AN_UNKNOWN_KEY)?;

    let unread = Host::in_workspace(directory).await;

    let Err(WorkspaceSettingsError::Unreadable {
        directory: named,
        error,
    }) = unread
    else {
        anyhow::bail!("a start took a workspace whose settings do not read: {unread:?}");
    };
    assert_eq!(named, directory);
    // The error names the file below the workspace, and the key that does not read.
    assert_eq!(error.file, Path::new("gaslight.yaml"));
    assert!(error.reason.contains("sead"), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_workspace_whose_files_do_not_read_starts_no_host() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::create_dir(directory.join("environments"))?;
    std::fs::write(
        directory.join("environments/orders-sim.yaml"),
        ENVIRONMENT_WITHOUT_A_PROXY,
    )?;

    let unread = Host::in_workspace(directory).await?.start().await;

    let Err(HostStartError::WorkspaceUnreadable {
        directory: named,
        error,
    }) = unread
    else {
        anyhow::bail!("a host started over files that do not read: {unread:?}");
    };
    assert_eq!(named, directory);
    let files: Vec<&Path> = error.errors.iter().map(|error| error.file.as_path()).collect();
    assert_eq!(files, [Path::new("environments/orders-sim.yaml")]);
    Ok(())
}

#[tokio::test]
async fn a_broker_takes_no_name_of_an_environment_of_its_workspace() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::create_dir(directory.join("environments"))?;
    std::fs::write(directory.join("environments/broker.yaml"), BROKER_FILE)?;

    let taken = Broker::empty().with_workspace(directory).await?.start().await;

    assert_eq!(
        taken.map(|broker| broker.environment().clone()),
        Err(BrokerStartError::NameTaken {
            name: DEFAULT_NAME_OF_A_BROKER.parse()?
        })
    );
    Ok(())
}
