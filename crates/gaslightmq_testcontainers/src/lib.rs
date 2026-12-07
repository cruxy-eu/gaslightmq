//! GaslightMQ in a container next to a test: the image of GaslightMQ runs a proxy that lies to the client under test,
//! in front of a real cluster or in front of a broker, and the test arms its rules through the control plane of the
//! container.
//!
//! | Type | Is |
//! |---|---|
//! | [`GaslightMqContainer`] | GaslightMQ in a container: a proxy in front of a real cluster or in front of a broker, and its control plane. It runs until the test stops it. |
//! | [`GaslightMqContainerConfiguration`] | Of a proxy in front of a real cluster: the image, the cluster, where the proxy listens, the workspace it holds, and how long it gets to start and to stop. |
//! | [`GaslightMqBrokerContainerConfiguration`] | Of a proxy in front of a broker: the same, with the world that the broker starts from, the speed of its clock and its schema registry in the place of the cluster. A world is a word of this configuration alone. |
//! | [`Reached`] | Where the clients of the proxy reach it: on the machine of the test, or on the network of containers. |
//! | [`GaslightMqImage`] | The image of GaslightMQ, at the release that this crate belongs to. |
//! | [`GaslightMqContainerStartError`] | Why it did not start. |
//! | [`GaslightMqImageError`] | Why a text is no image. |
//! | [`rule!`], [`scenario!`], [`selector!`], [`incident!`], [`world!`] | A definition as a file of a workspace writes it, inside the code of the test. |
//! | [`RecordingMode`] | How much of each call a recording keeps. |
//!
//! A test starts GaslightMQ in front of a cluster, points its client at the
//! [bootstrap address](GaslightMqContainer::bootstrap), and tells the proxy what to lie about in the words of the files
//! of a workspace: it arms a [`rule!`], activates a [`scenario!`], records, and follows the calls of a [`selector!`].
//! It works as a test of the crate `gaslightmq_test` does, which starts GaslightMQ in its own process instead, and
//! both speak the words of [`ControlledEnvironment`](gaslightmq_control_client::ControlledEnvironment).
//! A test that wants a [fake cluster](#a-fake-cluster) starts a broker in place of the cluster, with the same words.
//!
//! ```no_run
//! use gaslightmq_testcontainers::{GaslightMqContainer, rule};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! // A proxy in a container, in front of the cluster that the test runs against, as the network `orders-test` has it.
//! let cluster = "kafka:19092".parse()?;
//! let gaslight = GaslightMqContainer::proxy_in_front_of(cluster)
//!     .with_network("orders-test")
//!     .with_workspace("gaslight")
//!     // A rule of the workspace, armed by its name before the test begins.
//!     .arming("order-acknowledgements-get-lost")
//!     .start()
//!     .await?;
//!
//! // The client under test connects here, where the container publishes the proxy.
//! let bootstrap_servers = gaslight.bootstrap_servers();
//! # let _ = bootstrap_servers;
//!
//! // From now on, the proxy refuses every Produce: the client may not write to its topic.
//! let refused = gaslight
//!     .rules()
//!     .arm(rule! { selector: { api: Produce }, action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED } })
//!     .await?;
//! assert_eq!(refused.name(), "refuse-with-topic-authorization-failed-on-produce");
//!
//! gaslight.stop().await;
//! # Ok(())
//! # }
//! ```
//!
//! # A fake cluster
//!
//! [`GaslightMqContainer::broker`] starts a proxy with a broker behind it, in the container: the test starts no Kafka
//! and sets up no network. One broker simulates a whole cluster, and its world says what that cluster holds when it
//! starts: its broker nodes, its topics and their records, and its groups. A test writes the world with [`world!`], as
//! its file does, with the template of its records in it, or names a world of the workspace that it hands over.
//! Without a world, the broker starts from the empty World: one broker node and no topic, so the test creates its
//! topics as against a real cluster.
//!
//! The [clock](GaslightMqContainer::clock) of the broker is the test's: it pauses the clock, and steps it over a
//! timeout without waiting for it. The [World](GaslightMqContainer::world) takes an [`incident!`] by hand, and tells
//! its state. A broker that is asked for its [schema registry](GaslightMqBrokerContainerConfiguration::with_schema_registry)
//! serves the schemas of its world where the container [publishes it](GaslightMqContainer::schema_registry).
//! Every other word is there too, because the instance is a proxy: a test that arms nothing has a truthful fake Kafka.
//!
//! ```no_run
//! use gaslightmq_control_api::clock::TimeSpan;
//! use gaslightmq_testcontainers::{GaslightMqContainer, incident, world};
//!
//! /// The session timeout of the consumer under test.
//! const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(45);
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! let gaslight = GaslightMqContainer::broker()
//!     .with_world(world! {
//!         brokers: 3,
//!         topics: [{
//!             name: orders,
//!             partitions: 3,
//!             replication: 3,
//!             records: { template: { id: "order-{{seq}}", amount: "{{number 5 500}}" }, existing: 1000 },
//!         }],
//!     })
//!     .start()
//!     .await?;
//! // … the consumer under test connects to `gaslight.bootstrap()`, and joins its group …
//!
//! gaslight.clock().pause().await?;
//! // Broker 2 goes down, and each partition that it led gets another leader, which the consumer has to follow.
//! let down = gaslight.world().apply(incident! { incident: broker-goes-down, broker: 2, failover: true }).await?;
//! // … the consumer reads on, and then stays away for longer than its session lasts …
//! gaslight.clock().step(SESSION_TIMEOUT).await?;
//! let world = gaslight.world().state().await?;
//! assert!(world.groups.iter().all(|group| group.members == 0));
//!
//! gaslight.stop().await;
//! # let _ = down;
//! # Ok(())
//! # }
//! ```
//!
//! A test that steps the clock uses clients whose waits it controls: a real client waits in real time, whatever the
//! clock of the broker says.
//!
//! # What runs
//!
//! - **`gmq start --upstream` in front of a real cluster, or `gmq start --simulated` in front of a broker.**
//!   The container runs the image of GaslightMQ, and the binary in it runs a proxy in an environment of its own,
//!   which the control plane knows by its name: `proxy` in front of a real cluster and `broker` in front of a broker,
//!   until the test names it. It tells the lies of the build of the image.
//! - **A broker starts from a world, or from the empty World.**
//!   The test declares the [world](GaslightMqBrokerContainerConfiguration::with_world) before the start: one that it
//!   writes, the text of a world file, or the name of a world of the workspace that it hands over.
//!   The process starts from a world of its workspace, so a world that the test wrote is a file of the copy of the
//!   workspace in the container, `worlds/world.yaml` when the test gave it no name, and the process reads it as it
//!   reads every file. A world that is no start of a World ends the process, and the error of the start holds what
//!   it wrote about the file. The control plane carries no world definition, so a test creates none later.
//! - **The network that the test names.**
//!   The container joins the [network of containers](GaslightMqContainerConfiguration::with_network) that the test
//!   names, and reaches the cluster under the bootstrap server that the test hands over: its alias and port on that
//!   network, or any address that the network leads to. The test sets its networks up, and the crate picks none.
//! - **Published listeners.**
//!   The container publishes the bootstrap listener, a listener for each of as many
//!   [brokers](GaslightMqContainerConfiguration::brokers) as the test asks for, the schema registry of a broker that
//!   has one, and the control plane, each on a free port of the machine, so tests run side by side. Once the
//!   container runs, the crate tells the process where its brokers are published, and the proxy names them to its
//!   clients there, as Kafka's `advertised.listeners` does.
//!   The proxy gives each broker that it finds in the cluster, and each broker node of a World, a listener of its
//!   own, so a test names no broker.
//! - **Or listeners on the network.**
//!   When the clients under test run in containers of the network, such as the pods of a cluster of containers, the
//!   test has the proxy [reached on the network](GaslightMqContainerConfiguration::reached_on_network): the container
//!   takes a hostname as its name there, the proxy names its brokers under that hostname and the ports inside the
//!   container, and the container publishes its control plane alone, through which the test still arms its rules.
//! - **The files of a workspace.**
//!   The files of the [workspace](GaslightMqContainerConfiguration::with_workspace) that a test hands over are copied
//!   into the container before the process starts. What the process writes, a definition or a recording, stays in
//!   the container, so the files of the test never change. Without a workspace, every definition lives in memory,
//!   unless the test wrote a world: the workspace in the container then holds the file of that world, and nothing
//!   else until the process writes there.
//! - **Ready means ready.**
//!   [`start`](GaslightMqContainerConfiguration::start) returns once the process said that it is ready, and its control
//!   plane says that the environment of the proxy runs.
//! - **A run of the process.**
//!   The process makes its [run](GaslightMqContainer::run) when it starts, and the test reads it.
//!
//! # What the machine needs
//!
//! A container runtime, such as Docker. Without one, [`start`](GaslightMqContainerConfiguration::start) returns an
//! error that says so.
//!
//! # The image
//!
//! The container runs [`GaslightMqImage::default`]: the release of GaslightMQ that this crate belongs to.
//! The environment variable [`GASLIGHTMQ_IMAGE`](GaslightMqImage::VARIABLE) names another image for a whole test run,
//! such as the one that `just image` builds, and [`GaslightMqContainerConfiguration::with_image`] names one for a
//! single container.
//!
//! # What is not here yet
//!
//! - **The storage of a broker.** A broker keeps every record that its clients produce: `--storage` of `gmq start`
//!   bounds that once a broker does, and the configuration of a broker gets its property then.
//! - **Clients on the machine and on the network at once.** The proxy has one set of listeners, which serves either
//!   the clients on the machine through the published ports, or those on the network under its hostname. Both at
//!   once arrives with a proxy of several listeners.
//! - **The environments of a workspace.** The container runs the proxy that its configuration describes.
//!   `gmq start <environment>` starts the environments of a workspace by their names, and the crate does not run it
//!   yet.
//!
//! # IO
//!
//! This crate is part of the IO edge: it is async, and it runs on Tokio.
//! The configuration, the image and the errors are plain values that never wait.

mod announcement;
mod configuration;
mod error;
mod image;
mod instance;
mod world;

pub use configuration::{GaslightMqBrokerContainerConfiguration, GaslightMqContainerConfiguration, Reached};
pub use error::GaslightMqContainerStartError;
pub use gaslightmq_control_api::environment::RecordingMode;
pub use gaslightmq_control_client::{incident, rule, scenario, selector, world};
pub use image::{GaslightMqImage, GaslightMqImageError};
pub use instance::GaslightMqContainer;
