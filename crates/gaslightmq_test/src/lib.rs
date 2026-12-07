//! GaslightMQ inside the process of a test: a proxy that lies to the client under test, in front of a real cluster or
//! in front of a broker, and the control plane that the test arms its rules through.
//!
//! | Type | Is |
//! |---|---|
//! | [`GaslightMq`] | GaslightMQ in the process of a test: a proxy in front of a real cluster or in front of a broker, and its control plane. It runs for as long as the value lives. |
//! | [`GaslightMqConfiguration`] | What it runs, where it listens, the workspace it holds, and the world that its broker starts from. |
//! | [`InFrontOfCluster`], [`InFrontOfBroker`] | What stands behind the proxy of a configuration: a real cluster, or a broker. A configuration has the words of that, so a world is a word of a broker alone. |
//! | [`GaslightMqStartError`] | Why it did not start. |
//! | [`rule!`], [`scenario!`], [`selector!`], [`incident!`], [`world!`] | A definition as a file of a workspace writes it, inside the code of the test. |
//! | [`RecordingMode`] | How much of each call a recording keeps. |
//!
//! A test starts GaslightMQ in front of a cluster, points its client at the [bootstrap address](GaslightMq::bootstrap),
//! and tells the proxy what to lie about in the words of the files of a workspace: it arms a [`rule!`], activates a
//! [`scenario!`], which plays a failure out over its steps, records, and follows the calls of a [`selector!`].
//! Those are the words of [`ControlledEnvironment`](gaslightmq_control_client::ControlledEnvironment), which the crate
//! `gaslightmq_testcontainers` speaks too.
//! A test that wants a [fake cluster](#a-fake-cluster) starts a broker in place of the cluster, with the same words.
//!
//! ```no_run
//! use gaslightmq_test::{GaslightMq, rule, selector};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! // A proxy in front of the cluster that the test runs against, which records from the start.
//! let cluster = "127.0.0.1:9092".parse()?;
//! let gaslight = GaslightMq::proxy_in_front_of(cluster).recording_from_the_start().start().await?;
//!
//! // The client under test connects here.
//! let bootstrap_servers = gaslight.bootstrap_servers();
//! # let _ = bootstrap_servers;
//!
//! // The test waits for the Produce calls that it follows, and never on the clock.
//! let mut produces = gaslight.follow(selector! { api: Produce }).await?;
//! // From now on, the proxy refuses the first Produce: the client is told that the leader moved.
//! let leader_moves = gaslight
//!     .rules()
//!     .arm(rule! {
//!         selector: { api: Produce },
//!         action: { lie: refusal, error: NOT_LEADER_OR_FOLLOWER },
//!         trigger: { first: 1 },
//!     })
//!     .await?;
//! // … the client produces, and tries again …
//! let calls = produces.wait_for(2).await?;
//! assert!(calls[0].explanation().applied(&leader_moves));
//!
//! gaslight.stop().await;
//! # Ok(())
//! # }
//! ```
//!
//! # A fake cluster
//!
//! [`GaslightMq::broker`] starts a proxy with a broker behind it, in the process of the test, and needs no Docker.
//! One broker simulates a whole cluster, and its world says what that cluster holds when it starts: its broker nodes,
//! its topics and their records, and its groups. A test writes the world with [`world!`], as its file does, with the
//! template of its records in it, so it names no file.
//! Without a world, the broker starts from the empty World: one broker node and no topic, so the test creates its
//! topics as against a real cluster.
//!
//! The [clock](GaslightMq::clock) of the broker is the test's: it pauses the clock, and steps it over a timeout
//! without waiting for it. The [World](GaslightMq::world) takes an [`incident!`] by hand, and tells its state.
//! Every other word is there too, because the instance is a proxy: a test that arms nothing has a truthful fake Kafka.
//!
//! ```no_run
//! use gaslightmq_control_api::clock::TimeSpan;
//! use gaslightmq_test::{GaslightMq, incident, world};
//!
//! /// The session timeout of the consumer under test.
//! const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(45);
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> anyhow::Result<()> {
//! let gaslight = GaslightMq::broker()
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
//! - **A proxy in front of a real cluster, or in front of a broker.**
//!   It runs in an environment of its own, which the workspace holds, so the control plane knows it by its name.
//!   It tells every lie that GaslightMQ has.
//! - **A broker starts from a world, or from the empty World.**
//!   The test declares the [world](GaslightMqConfiguration::with_world) before the start: one that it writes, the
//!   text of a world file, or the name of a world of the workspace that it hands over. The world is read when the
//!   instance starts, as the file of a world is read, and the workspace of the test gets it.
//!   The control plane carries no world definition, so a test creates none later.
//! - **A control plane in front of the proxy.**
//!   The test reaches the proxy through it, as it would reach a process of GaslightMQ in a container.
//!   Its client says that every request comes from a [test](gaslightmq_control_api::RequestSurface::Test),
//!   and names no presence.
//! - **Free ports.**
//!   Every listener of the proxy and the control plane takes a port that the system picks,
//!   so tests run side by side in one binary. The listeners accept connections once the test holds the value.
//!   The proxy gives each broker that it finds in the cluster, and each broker node of a World, a listener of its
//!   own, so a test names no broker, however many the cluster has.
//! - **Recordings in memory.**
//!   The host of the test keeps every recording in the segment layout in memory, for as long as the test runs.
//! - **Assertions on the recording.**
//!   A test starts and stops a recording, and [queries](gaslightmq_control_client::Recording::query) it with a selector:
//!   the answer holds the calls that it matches, each with its verdict and its explanation, and their count over the
//!   whole recording. A test asserts that a rule applied to exactly the calls it should have, and not merely that
//!   its client saw an error.
//! - **A workspace in memory.**
//!   It holds nothing but the environment of the proxy, and the world that the test wrote, until the test creates
//!   definitions through the control plane. A test that wants other stores, or stores that hold definitions already,
//!   hands over their [context](GaslightMqConfiguration::with_context).
//!   A test that names the [files of a workspace](GaslightMqConfiguration::with_workspace) gets their definitions,
//!   and the templates, the schemas and the data files that their worlds name: the crate reads them once.
//! - **What the proxy runs with is a property.**
//!   The [configuration of its environment](GaslightMqConfiguration::proxy) holds its engine and its backend, the one
//!   in front of the cluster or the broker, each with its defaults, and a test changes what it wants to: a timeout, a
//!   size, a seed, or the speed that the clock of a broker starts with.
//! - **A run of its own.**
//!   A test that names no [run](GaslightMqConfiguration::with_run) gets one from the randomness of the system.
//!   A test that has the process to itself leaves `expects` out of its changes, and the last change wins.
//!
//! # What is not here yet
//!
//! - **The address of the built-in schema registry.** A broker serves the subjects of its World on a registry when
//!   its [configuration](GaslightMqConfiguration::proxy) names a listener for one, and this crate hands out no
//!   address of it yet: a test that wants the registry names its port.
//!
//! # IO
//!
//! This crate is part of the IO edge: it is async, and it runs on Tokio.
//! The proxy and the control plane run their tasks on the runtime of the test.
//! The configuration and the errors are plain values that never wait.

mod configuration;
mod error;
mod instance;
mod world_files;

pub use configuration::{GaslightMqConfiguration, InFrontOfBroker, InFrontOfCluster};
pub use error::GaslightMqStartError;
pub use gaslightmq_control_api::environment::RecordingMode;
pub use gaslightmq_control_client::{incident, rule, scenario, selector, world};
pub use instance::GaslightMq;
