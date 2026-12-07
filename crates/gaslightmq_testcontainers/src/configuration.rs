//! What GaslightMQ in a container is configured with.
//!
//! A property is a public field with a default.
//! The container and the control plane are no Kafka API, so no property is one of Kafka's: each is ours, and says so.

use std::num::NonZeroU16;
use std::path::PathBuf;

use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::environment::{EnvironmentName, RecordingMode, ServerAddress};
use gaslightmq_control_api::rule::Rule;
use gaslightmq_control_client::{
    DefinitionText, Preparation, RuleToArm, ScenarioText, ScenarioToActivate, WorldToStartFrom,
};

use crate::image::GaslightMqImage;
use crate::world::WorldInTheContainer;

/// The port of the bootstrap listener inside the container, which the image exposes.
pub(crate) const BOOTSTRAP_PORT: u16 = 9092;

/// The port of the first broker listener inside the container, which the image exposes. Each broker after it takes
/// the port after the one before it.
pub(crate) const FIRST_BROKER_PORT: u16 = 19092;

/// The port of the control plane inside the container, where the image has it listen.
pub(crate) const CONTROL_PLANE_PORT: u16 = 7092;

/// The port of the built-in schema registry of a broker inside the container, which the image exposes.
pub(crate) const SCHEMA_REGISTRY_PORT: u16 = 8081;

/// Where the files of the workspace are inside the container.
pub(crate) const WORKSPACE_IN_THE_CONTAINER: &str = "/workspace";

/// The name of the environment of a proxy in front of a real cluster that the test names no other for.
const PROXY: &str = "proxy";

/// The name of the environment of a proxy in front of a broker that the test names no other for.
const BROKER: &str = "broker";

/// What `--advertised-listeners` says when the process reads its advertised listeners from its input.
const FROM_THE_INPUT: &str = "-";

/// Every address of the container, where a listener of the process listens so that a published port reaches it.
const EVERY_ADDRESS: &str = "0.0.0.0";

/// Where the clients of the proxy reach it: on the machine of the test, or on the network of containers.
///
/// ```
/// use gaslightmq_testcontainers::{GaslightMqContainer, Reached};
///
/// let cluster = "kafka:19092".parse().expect("a server address");
/// let configuration = GaslightMqContainer::proxy_in_front_of(cluster).reached_on_network("restore-test", "gaslight");
///
/// assert_eq!(configuration.network.as_deref(), Some("restore-test"));
/// assert_eq!(configuration.reached, Reached::OnTheNetwork { hostname: "gaslight".to_owned() });
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Reached {
    /// On the machine of the test: the container publishes the bootstrap listener and a listener for each broker on
    /// free ports of the machine, and the proxy names its brokers to its clients under those ports.
    #[default]
    OnTheMachine,
    /// On the [network](GaslightMqContainerConfiguration::network) of containers that the container joins: under
    /// `hostname`, the name of the container there, and the ports inside the container, as other containers of the
    /// network reach it. The container publishes the control plane alone, so the test still arms its rules.
    OnTheNetwork { hostname: String },
}

/// How long the process gets to start, unless the test gives it longer.
const START_TIMEOUT: TimeSpan = TimeSpan::from_secs(60);

/// How long the process gets to stop, unless the test gives it longer.
const STOP_TIMEOUT: TimeSpan = TimeSpan::from_secs(10);

/// How many of the last lines of the process an error shows, unless the test asks for another number.
const LOG_LINES_IN_ERRORS: usize = 40;

/// What GaslightMQ in a container next to a test is configured with: the image, the proxy that
/// `gmq start --upstream` runs there, the network of containers it joins, the workspace it holds, and how long it gets
/// to start and to stop.
///
/// [`GaslightMqContainer::proxy_in_front_of`](crate::GaslightMqContainer::proxy_in_front_of) makes one with every
/// default, and [`start`](Self::start) starts it. A proxy in front of a broker has a configuration of its own:
/// [`GaslightMqBrokerContainerConfiguration`].
///
/// ```
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_testcontainers::{GaslightMqContainer, GaslightMqImage};
///
/// // The cluster as the containers of the network `orders-test` reach it.
/// let cluster = "kafka:19092".parse().expect("a server address");
/// let mut configuration = GaslightMqContainer::proxy_in_front_of(cluster)
///     .named("orders-proxy".parse().expect("an environment name"))
///     .with_network("orders-test")
///     .with_workspace("examples/09-proxy-in-front-of-real-kafka")
///     .with_image(GaslightMqImage::version("latest").expect("an image"));
///
/// // Ten brokers of the cluster get a listener that the test reaches, until the test asks for more.
/// assert_eq!(configuration.brokers.get(), 10);
///
/// // A slow machine gives the process longer to start.
/// configuration.start_timeout = TimeSpan::from_secs(120);
/// ```
///
/// A real cluster holds its own truth, so its proxy has no World, and its configuration has no word for one:
///
/// ```compile_fail,E0599
/// use gaslightmq_testcontainers::{GaslightMqContainer, world};
///
/// let cluster = "kafka:19092".parse().expect("a server address");
/// let configuration = GaslightMqContainer::proxy_in_front_of(cluster).with_world(world! { brokers: 3 });
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GaslightMqContainerConfiguration {
    /// Ours. Default: none.
    ///
    /// The image the container runs.
    /// Without one, it runs the image that the environment variable [`GASLIGHTMQ_IMAGE`](GaslightMqImage::VARIABLE)
    /// names, and without that variable the [default image](GaslightMqImage::default).
    pub image: Option<GaslightMqImage>,
    /// Ours. Required.
    ///
    /// The bootstrap server of the real cluster, as the container reaches it: on its [network](Self::network), or
    /// anywhere else that the network of the container leads to.
    pub upstream: ServerAddress,
    /// Ours. Default: `proxy`.
    ///
    /// The name of the environment of the proxy, which every request about it names.
    /// The workspace holds no environment of that name, or the proxy does not start.
    pub environment: EnvironmentName,
    /// Ours. Default: none, so the container runs on the network that the container runtime gives it.
    ///
    /// The network of containers that the container joins, such as the one of the cluster.
    /// Whoever runs the test sets the networks up: a network that is not there, the container runtime creates, and
    /// removes again once its last container of the test is gone.
    pub network: Option<String>,
    /// Ours. Default: 10.
    ///
    /// How many brokers of the cluster get a listener that the test reaches: the container publishes a port for
    /// each, and the proxy names each one to its clients under its published port.
    /// A cluster with more brokers does not start the proxy.
    pub brokers: NonZeroU16,
    /// Ours. Default: [`Reached::OnTheMachine`].
    ///
    /// Where the clients of the proxy reach it, and so under which host and ports the proxy names its brokers.
    /// [`Reached::OnTheNetwork`] needs a [network](Self::network): a container without one has no name that another
    /// container resolves, and it does not start.
    pub reached: Reached,
    /// Ours. Default: none, so every definition lives in memory.
    ///
    /// The directory of a workspace on the machine of the test.
    /// Its files are copied into the container before the process starts, so the process reads them, and
    /// whatever it writes, a definition or a recording, stays in the container: the files of the test never change.
    pub workspace: Option<PathBuf>,
    /// Ours. Default: 1 minute.
    ///
    /// How long the process gets to start its environment and its control plane, once the machine holds the image.
    /// Pulling the image takes as long as it takes.
    pub start_timeout: TimeSpan,
    /// Ours. Default: 10 seconds.
    ///
    /// How long the process gets to stop once it is [asked to](crate::GaslightMqContainer::stop), before it is
    /// killed. The container runtime counts it in whole seconds, rounded up.
    pub stop_timeout: TimeSpan,
    /// Ours. Default: 40.
    ///
    /// How many of the last lines that the process wrote an error shows, when it does not get ready.
    pub log_lines_in_errors: usize,
    /// What the test declared that the instance starts with, which it does once the process is ready.
    pub(crate) preparation: Preparation,
}

/// What a fake cluster in a container next to a test is configured with: the image, the proxy in front of a broker
/// that `gmq start --simulated` runs there, the world that the broker starts from, the speed of its clock, its
/// schema registry, the workspace it holds, and how long it gets to start and to stop.
///
/// [`GaslightMqContainer::broker`](crate::GaslightMqContainer::broker) makes one with every default, and
/// [`start`](Self::start) starts it. It has the words of the
/// [configuration of a proxy in front of a real cluster](GaslightMqContainerConfiguration), and those of a broker:
/// its [world](Self::with_world) and its [schema registry](Self::with_schema_registry).
///
/// ```
/// use gaslightmq_control_api::clock::Speed;
/// use gaslightmq_testcontainers::{GaslightMqContainer, world};
///
/// let mut configuration = GaslightMqContainer::broker()
///     .with_world(world! { brokers: 3, topics: [{ name: orders, partitions: 3, replication: 3 }] })
///     .with_schema_registry();
///
/// assert_eq!(configuration.environment.as_str(), "broker");
/// assert!(configuration.schema_registry);
///
/// // The clock of the broker stands still from the start, until the test steps it.
/// assert_eq!(configuration.clock_speed, Speed::REAL_TIME);
/// configuration.clock_speed = Speed::PAUSED;
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GaslightMqBrokerContainerConfiguration {
    /// Ours. Default: none.
    ///
    /// The image the container runs.
    /// Without one, it runs the image that the environment variable [`GASLIGHTMQ_IMAGE`](GaslightMqImage::VARIABLE)
    /// names, and without that variable the [default image](GaslightMqImage::default).
    pub image: Option<GaslightMqImage>,
    /// Ours. Default: none, so the broker starts from the empty World: one broker node and no topic.
    ///
    /// The world that the broker starts from: a world that the test wrote, or a world of the
    /// [workspace](Self::workspace) by its name. See [`with_world`](Self::with_world).
    pub world: Option<WorldToStartFrom>,
    /// Ours. Default: real time.
    ///
    /// How fast the clock of the broker runs when the container starts, in times real time, as `--clock` of
    /// `gmq start` says it. [`Speed::PAUSED`] starts the clock paused, until the test steps it or sets its speed.
    pub clock_speed: Speed,
    /// Ours. Default: off, so the broker has no schema registry.
    ///
    /// Whether the built-in schema registry of the broker listens, which serves the schemas that the topics of the
    /// world name. The container publishes it as it publishes the bootstrap listener, and
    /// [`GaslightMqContainer::schema_registry`](crate::GaslightMqContainer::schema_registry) is its address.
    pub schema_registry: bool,
    /// Ours. Default: `broker`.
    ///
    /// The name of the environment of the proxy, which every request about it names.
    /// The workspace holds no environment of that name, or the proxy does not start.
    pub environment: EnvironmentName,
    /// Ours. Default: none, so the container runs on the network that the container runtime gives it.
    ///
    /// The network of containers that the container joins, such as the one of the clients under test.
    /// Whoever runs the test sets the networks up: a network that is not there, the container runtime creates, and
    /// removes again once its last container of the test is gone.
    pub network: Option<String>,
    /// Ours. Default: 10.
    ///
    /// How many broker nodes of the World get a listener that the test reaches: the container publishes a port for
    /// each, and the proxy names each one to its clients under its published port.
    /// A world with more broker nodes does not start the proxy.
    pub brokers: NonZeroU16,
    /// Ours. Default: [`Reached::OnTheMachine`].
    ///
    /// Where the clients of the proxy reach it, and so under which host and ports the proxy names its brokers.
    /// [`Reached::OnTheNetwork`] needs a [network](Self::network): a container without one has no name that another
    /// container resolves, and it does not start.
    pub reached: Reached,
    /// Ours. Default: none, so every definition lives in memory, but for a world that the test wrote.
    ///
    /// The directory of a workspace on the machine of the test.
    /// Its files are copied into the container before the process starts, so the process reads them, and
    /// whatever it writes, a definition or a recording, stays in the container: the files of the test never change.
    /// A broker that starts from a world that the test wrote has a workspace in the container without one here: it
    /// holds the file of that world.
    pub workspace: Option<PathBuf>,
    /// Ours. Default: 1 minute.
    ///
    /// How long the process gets to start its environment and its control plane, once the machine holds the image.
    /// Pulling the image takes as long as it takes.
    pub start_timeout: TimeSpan,
    /// Ours. Default: 10 seconds.
    ///
    /// How long the process gets to stop once it is [asked to](crate::GaslightMqContainer::stop), before it is
    /// killed. The container runtime counts it in whole seconds, rounded up.
    pub stop_timeout: TimeSpan,
    /// Ours. Default: 40.
    ///
    /// How many of the last lines that the process wrote an error shows, when it does not get ready.
    pub log_lines_in_errors: usize,
    /// What the test declared that the instance starts with, which it does once the process is ready.
    pub(crate) preparation: Preparation,
}

impl GaslightMqContainerConfiguration {
    /// A proxy in front of the real cluster at `cluster`, with every default.
    pub fn proxy_in_front_of(cluster: ServerAddress) -> Self {
        Self {
            image: None,
            upstream: cluster,
            environment: named_after(PROXY),
            network: None,
            brokers: ten_brokers(),
            reached: Reached::OnTheMachine,
            workspace: None,
            start_timeout: START_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
            preparation: Preparation::default(),
        }
    }
}

impl GaslightMqBrokerContainerConfiguration {
    /// A proxy in front of a broker, with every default: the broker starts from the empty World, with one broker
    /// node and no topic, unless the test names a [world](Self::with_world).
    pub fn broker() -> Self {
        Self {
            image: None,
            world: None,
            clock_speed: Speed::REAL_TIME,
            schema_registry: false,
            environment: named_after(BROKER),
            network: None,
            brokers: ten_brokers(),
            reached: Reached::OnTheMachine,
            workspace: None,
            start_timeout: START_TIMEOUT,
            stop_timeout: STOP_TIMEOUT,
            log_lines_in_errors: LOG_LINES_IN_ERRORS,
            preparation: Preparation::default(),
        }
    }

    /// The same configuration, whose broker starts from `world`: a [`world!`](gaslightmq_control_client::world), the
    /// YAML of a world as a file holds it, or the name of a world of the [workspace](Self::with_workspace) that the
    /// test hands over.
    ///
    /// A world that the test writes needs no name, and is `world` then. The copy of the workspace in the container
    /// gets it as the file of its name, `worlds/world.yaml`, before the process starts, and the process reads it as
    /// it reads every file of the workspace. The workspace of the test holds no file of that name, or nothing starts.
    /// A world is declared before the start alone: the control plane carries no world definition.
    #[must_use]
    pub fn with_world(mut self, world: impl Into<WorldToStartFrom>) -> Self {
        self.world = Some(world.into());
        self
    }

    /// The same configuration, whose broker has its built-in [schema registry](Self::schema_registry): it serves
    /// the schemas that the topics of the world name, where
    /// [`GaslightMqContainer::schema_registry`](crate::GaslightMqContainer::schema_registry) says.
    #[must_use]
    pub fn with_schema_registry(mut self) -> Self {
        self.schema_registry = true;
        self
    }
}

/// The words that the configuration of a container has, whatever stands behind its proxy.
macro_rules! words_of_every_container {
    ($configuration:ident) => {
        impl $configuration {
            /// The same configuration, with the environment named `environment`.
            #[must_use]
            pub fn named(mut self, environment: EnvironmentName) -> Self {
                self.environment = environment;
                self
            }

            /// The same configuration, on the network of containers `network`.
            #[must_use]
            pub fn with_network(mut self, network: impl Into<String>) -> Self {
                self.network = Some(network.into());
                self
            }

            /// The same configuration, on the network of containers `network`, where its clients reach the proxy
            /// under `hostname` and the ports inside the container: the clients run in containers of that network
            /// too.
            ///
            /// The `hostname` is the name of the container, so it is unique on the machine, as every name of a
            /// container is.
            #[must_use]
            pub fn reached_on_network(mut self, network: impl Into<String>, hostname: impl Into<String>) -> Self {
                self.network = Some(network.into());
                self.reached = Reached::OnTheNetwork {
                    hostname: hostname.into(),
                };
                self
            }

            /// The same configuration, over the files of the workspace in `directory`.
            #[must_use]
            pub fn with_workspace(mut self, directory: impl Into<PathBuf>) -> Self {
                self.workspace = Some(directory.into());
                self
            }

            /// The same configuration, whose workspace gets `rule`, disarmed, once the process is ready: a
            /// [`rule!`](gaslightmq_control_client::rule), or its YAML as a file holds it.
            #[must_use]
            pub fn with_rule(mut self, rule: impl Into<DefinitionText<Rule>>) -> Self {
                self.preparation = self.preparation.with_rule(rule);
                self
            }

            /// The same configuration, whose workspace gets `scenario` once the process is ready: a
            /// [`scenario!`](gaslightmq_control_client::scenario), or its YAML as a file holds it.
            #[must_use]
            pub fn with_scenario(mut self, scenario: impl Into<ScenarioText>) -> Self {
                self.preparation = self.preparation.with_scenario(scenario);
                self
            }

            /// The same configuration, which arms `rule` once the process is ready: a rule of the workspace by its
            /// name, or a new live rule. [`GaslightMqContainer::armed`](crate::GaslightMqContainer::armed) holds it
            /// then.
            #[must_use]
            pub fn arming(mut self, rule: impl Into<RuleToArm>) -> Self {
                self.preparation = self.preparation.arming(rule);
                self
            }

            /// The same configuration, which activates `scenario` once the process is ready, after everything else:
            /// a scenario of the workspace by its name, or one that the workspace gets first.
            #[must_use]
            pub fn activating(mut self, scenario: impl Into<ScenarioToActivate>) -> Self {
                self.preparation = self.preparation.activating(scenario);
                self
            }

            /// The same configuration, whose recordings keep as much of each call as `mode` says: the one from the
            /// start, and each that the test starts. A proxy in front of a real cluster keeps no records otherwise.
            #[must_use]
            pub fn recording(mut self, mode: RecordingMode) -> Self {
                self.preparation = self.preparation.recording_in(mode);
                self
            }

            /// The same configuration, which starts a recording once the process is ready, before it activates a
            /// scenario.
            #[must_use]
            pub fn recording_from_the_start(mut self) -> Self {
                self.preparation = self.preparation.recording_from_the_start();
                self
            }

            /// The same configuration, which runs `image` whatever the environment says.
            #[must_use]
            pub fn with_image(mut self, image: GaslightMqImage) -> Self {
                self.image = Some(image);
                self
            }
        }
    };
}

words_of_every_container!(GaslightMqContainerConfiguration);
words_of_every_container!(GaslightMqBrokerContainerConfiguration);

/// What stands behind the proxy of a container: a real cluster, or the broker of its environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Behind {
    /// The real cluster of this bootstrap server.
    Cluster { upstream: ServerAddress },
    /// A broker that starts from `world`, or from the empty World, on a clock of this speed, with its built-in schema
    /// registry or without it.
    Broker {
        world: Option<WorldToStartFrom>,
        clock_speed: Speed,
        schema_registry: bool,
    },
}

/// The container that a configuration describes, whichever of the two it is: what stands behind its proxy, and what
/// every container has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContainerToStart {
    pub(crate) image: Option<GaslightMqImage>,
    pub(crate) behind: Behind,
    pub(crate) environment: EnvironmentName,
    pub(crate) network: Option<String>,
    pub(crate) brokers: NonZeroU16,
    pub(crate) reached: Reached,
    pub(crate) workspace: Option<PathBuf>,
    pub(crate) start_timeout: TimeSpan,
    pub(crate) stop_timeout: TimeSpan,
    pub(crate) log_lines_in_errors: usize,
    pub(crate) preparation: Preparation,
}

impl From<GaslightMqContainerConfiguration> for ContainerToStart {
    fn from(configuration: GaslightMqContainerConfiguration) -> Self {
        Self {
            image: configuration.image,
            behind: Behind::Cluster {
                upstream: configuration.upstream,
            },
            environment: configuration.environment,
            network: configuration.network,
            brokers: configuration.brokers,
            reached: configuration.reached,
            workspace: configuration.workspace,
            start_timeout: configuration.start_timeout,
            stop_timeout: configuration.stop_timeout,
            log_lines_in_errors: configuration.log_lines_in_errors,
            preparation: configuration.preparation,
        }
    }
}

impl From<GaslightMqBrokerContainerConfiguration> for ContainerToStart {
    fn from(configuration: GaslightMqBrokerContainerConfiguration) -> Self {
        Self {
            image: configuration.image,
            behind: Behind::Broker {
                world: configuration.world,
                clock_speed: configuration.clock_speed,
                schema_registry: configuration.schema_registry,
            },
            environment: configuration.environment,
            network: configuration.network,
            brokers: configuration.brokers,
            reached: configuration.reached,
            workspace: configuration.workspace,
            start_timeout: configuration.start_timeout,
            stop_timeout: configuration.stop_timeout,
            log_lines_in_errors: configuration.log_lines_in_errors,
            preparation: configuration.preparation,
        }
    }
}

impl ContainerToStart {
    /// The world that the test declared for the broker, which a proxy in front of a real cluster never has.
    pub(crate) fn world(&self) -> Option<&WorldToStartFrom> {
        match &self.behind {
            Behind::Cluster { .. } => None,
            Behind::Broker { world, .. } => world.as_ref(),
        }
    }

    /// Whether a built-in schema registry listens in the container, which a real cluster never has.
    pub(crate) fn has_schema_registry(&self) -> bool {
        matches!(
            self.behind,
            Behind::Broker {
                schema_registry: true,
                ..
            }
        )
    }

    /// The ports of the brokers inside the container, one for each broker that gets a listener.
    pub(crate) fn broker_ports(&self) -> impl Iterator<Item = u16> {
        (0..self.brokers.get()).map(|broker| FIRST_BROKER_PORT.saturating_add(broker))
    }

    /// Every port that the container publishes: the bootstrap listener, the brokers, the schema registry of a broker
    /// that has one and the control plane on the machine, and the control plane alone on the network.
    pub(crate) fn published_ports(&self) -> Vec<u16> {
        match self.reached {
            Reached::OnTheMachine => {
                let mut ports = vec![BOOTSTRAP_PORT, CONTROL_PLANE_PORT];
                if self.has_schema_registry() {
                    ports.push(SCHEMA_REGISTRY_PORT);
                }
                ports.extend(self.broker_ports());
                ports
            }
            Reached::OnTheNetwork { .. } => vec![CONTROL_PLANE_PORT],
        }
    }

    /// The arguments of `gmq start` that say what stands behind the proxy: `--upstream` with the cluster, or
    /// `--simulated` with what the broker starts with. `world` is the world that the broker starts from, as the
    /// workspace in the container holds it.
    fn behind(&self, world: Option<&WorldInTheContainer>) -> Vec<String> {
        match &self.behind {
            Behind::Cluster { upstream } => vec!["--upstream".to_owned(), upstream.to_string()],
            Behind::Broker {
                clock_speed,
                schema_registry,
                ..
            } => {
                let mut arguments = vec!["--simulated".to_owned()];
                if let Some(world) = world {
                    arguments.extend(["--world".to_owned(), world.name().to_string()]);
                }
                arguments.extend(["--clock".to_owned(), clock_speed.factor().to_string()]);
                if *schema_registry {
                    arguments.extend([
                        "--schema-registry-listen".to_owned(),
                        format!("{EVERY_ADDRESS}:{SCHEMA_REGISTRY_PORT}"),
                    ]);
                }
                arguments
            }
        }
    }

    /// The arguments of `gmq` in the container: `gmq start` in front of the cluster, or of a broker that starts from
    /// `world`, on the ports of the container, and over the workspace where the crate copies it. On the machine, the
    /// process reads where its brokers are published from its input. On the network, it names them under its
    /// hostname and their own ports.
    pub(crate) fn arguments(&self, world: Option<&WorldInTheContainer>) -> Vec<String> {
        let last_broker = FIRST_BROKER_PORT.saturating_add(self.brokers.get() - 1);
        let mut arguments = vec!["start".to_owned()];
        arguments.extend(self.behind(world));
        arguments.extend(
            [
                "--name",
                self.environment.as_str(),
                "--listen",
                &format!("{EVERY_ADDRESS}:{BOOTSTRAP_PORT}"),
                "--brokers",
                &format!("{EVERY_ADDRESS}:{FIRST_BROKER_PORT}-{last_broker}"),
            ]
            .map(str::to_owned),
        );
        match &self.reached {
            Reached::OnTheMachine => {
                arguments.extend(["--advertised-listeners".to_owned(), FROM_THE_INPUT.to_owned()]);
            }
            Reached::OnTheNetwork { hostname } => {
                arguments.extend(["--advertise".to_owned(), hostname.clone()]);
            }
        }
        // A world that the test wrote is a file of the workspace in the container, also when the test hands none over.
        if self.workspace.is_some() || world.is_some_and(|world| world.file().is_some()) {
            arguments.extend(["--workspace".to_owned(), WORKSPACE_IN_THE_CONTAINER.to_owned()]);
        }
        arguments
    }
}

/// The advertised listeners of the brokers, as `gmq start` reads them: each broker port of the container
/// under `host` and the port that `published` says it is published on.
pub(crate) fn advertised_listeners(
    container: &ContainerToStart,
    host: &str,
    published: impl Fn(u16) -> Option<u16>,
) -> Result<String, u16> {
    let mut listeners = Vec::new();
    for port in container.broker_ports() {
        let outside = published(port).ok_or(port)?;
        listeners.push(format!("{port}={host}:{outside}"));
    }
    Ok(listeners.join(","))
}

/// How many brokers get a listener that the test reaches, unless the test asks for another number.
fn ten_brokers() -> NonZeroU16 {
    NonZeroU16::new(10).expect("ten is no zero")
}

/// The environment name that `text` is.
fn named_after(text: &str) -> EnvironmentName {
    text.parse().expect("`proxy` and `broker` are environment names")
}

#[cfg(test)]
mod tests {
    use gaslightmq_control_client::world;

    use super::*;

    /// The name that a test gives its world, and the speed of a clock that runs a minute in a second.
    const ORDERS_WORLD: &str = "orders-world";
    const A_MINUTE_IN_A_SECOND: u32 = 60;

    fn cluster() -> ServerAddress {
        "kafka:19092".parse().unwrap()
    }

    #[test]
    fn a_proxy_in_front_of_a_cluster_publishes_its_listeners_and_reads_where_from_its_input() {
        let configuration = GaslightMqContainerConfiguration::proxy_in_front_of(cluster());

        assert_eq!(configuration.image, None);
        assert_eq!(configuration.upstream, cluster());
        assert_eq!(configuration.environment.as_str(), "proxy");
        assert_eq!(configuration.network, None);
        assert_eq!(configuration.brokers.get(), 10);
        assert_eq!(configuration.reached, Reached::OnTheMachine);
        assert_eq!(configuration.workspace, None);
        assert_eq!(configuration.start_timeout, TimeSpan::from_secs(60));
        assert_eq!(configuration.stop_timeout, TimeSpan::from_secs(10));
        assert_eq!(configuration.log_lines_in_errors, 40);
        assert_eq!(
            ContainerToStart::from(configuration.clone()).arguments(None),
            [
                "start",
                "--upstream",
                "kafka:19092",
                "--name",
                "proxy",
                "--listen",
                "0.0.0.0:9092",
                "--brokers",
                "0.0.0.0:19092-19101",
                "--advertised-listeners",
                "-",
            ]
        );
        assert_eq!(
            ContainerToStart::from(configuration.clone()).published_ports().len(),
            12
        );
    }

    #[test]
    fn a_proxy_in_front_of_a_broker_starts_from_the_empty_world_on_a_clock_of_real_time_without_a_registry() {
        let configuration = GaslightMqBrokerContainerConfiguration::broker();

        assert_eq!(configuration.environment.as_str(), "broker");
        assert_eq!(configuration.clock_speed, Speed::REAL_TIME);
        assert!(!configuration.schema_registry);
        assert_eq!(configuration.world, None);
        assert_eq!(configuration.brokers.get(), 10);
        assert_eq!(configuration.workspace, None);
        assert_eq!(
            ContainerToStart::from(configuration.clone()).arguments(None),
            [
                "start",
                "--simulated",
                "--clock",
                "1",
                "--name",
                "broker",
                "--listen",
                "0.0.0.0:9092",
                "--brokers",
                "0.0.0.0:19092-19101",
                "--advertised-listeners",
                "-",
            ]
        );
        // The bootstrap listener, the control plane and ten broker nodes, and no registry.
        assert_eq!(
            ContainerToStart::from(configuration.clone()).published_ports().len(),
            12
        );
        assert!(
            !ContainerToStart::from(configuration.clone())
                .published_ports()
                .contains(&SCHEMA_REGISTRY_PORT)
        );
    }

    #[test]
    fn a_broker_starts_from_the_world_of_the_workspace_that_the_test_names_with_its_clock_and_its_registry() {
        let mut configuration = GaslightMqBrokerContainerConfiguration::broker()
            .with_workspace("gaslight")
            .with_world(ORDERS_WORLD)
            .with_schema_registry();
        configuration.clock_speed = Speed::times(A_MINUTE_IN_A_SECOND);
        let world = WorldInTheContainer::declared(configuration.world.as_ref().unwrap()).unwrap();

        let arguments = ContainerToStart::from(configuration.clone()).arguments(Some(&world));

        assert_eq!(
            arguments[1..8],
            [
                "--simulated",
                "--world",
                "orders-world",
                "--clock",
                "60",
                "--schema-registry-listen",
                "0.0.0.0:8081"
            ]
        );
        assert_eq!(arguments[arguments.len() - 2..], ["--workspace", "/workspace"]);
        assert!(
            ContainerToStart::from(configuration.clone())
                .published_ports()
                .contains(&SCHEMA_REGISTRY_PORT)
        );
    }

    #[test]
    fn a_world_that_the_test_wrote_is_a_world_of_the_workspace_in_the_container_also_without_a_workspace() {
        let configuration = GaslightMqBrokerContainerConfiguration::broker().with_world(world! { brokers: 3 });
        let world = WorldInTheContainer::declared(configuration.world.as_ref().unwrap()).unwrap();

        let arguments = ContainerToStart::from(configuration.clone()).arguments(Some(&world));

        assert_eq!(configuration.workspace, None);
        assert_eq!(arguments[1..3], ["--simulated", "--world"]);
        assert_eq!(arguments[3], "world");
        assert_eq!(arguments[arguments.len() - 2..], ["--workspace", "/workspace"]);
    }

    #[test]
    fn a_clock_that_starts_paused_is_a_clock_of_no_times_real_time() {
        let mut configuration = GaslightMqBrokerContainerConfiguration::broker();
        configuration.clock_speed = Speed::PAUSED;

        assert_eq!(
            ContainerToStart::from(configuration.clone()).arguments(None)[1..4],
            ["--simulated", "--clock", "0"]
        );
    }

    #[test]
    fn a_workspace_is_read_where_the_crate_copies_it() {
        let configuration = GaslightMqContainerConfiguration::proxy_in_front_of(cluster())
            .named("orders-proxy".parse().unwrap())
            .with_network("orders-test")
            .with_workspace("gaslight");

        let arguments = ContainerToStart::from(configuration.clone()).arguments(None);

        assert_eq!(configuration.network.as_deref(), Some("orders-test"));
        assert_eq!(arguments[3..5], ["--name", "orders-proxy"]);
        assert_eq!(arguments[arguments.len() - 2..], ["--workspace", "/workspace"]);
    }

    #[test]
    fn a_proxy_reached_on_the_network_names_its_brokers_under_its_hostname_and_publishes_its_control_plane_alone() {
        let configuration = GaslightMqContainerConfiguration::proxy_in_front_of(cluster())
            .reached_on_network("restore-test", "gaslight")
            .with_workspace("gaslight");

        let arguments = ContainerToStart::from(configuration.clone()).arguments(None);

        assert_eq!(configuration.network.as_deref(), Some("restore-test"));
        assert_eq!(
            arguments[7..11],
            ["--brokers", "0.0.0.0:19092-19101", "--advertise", "gaslight"]
        );
        assert!(!arguments.iter().any(|argument| argument == "--advertised-listeners"));
        assert_eq!(arguments[arguments.len() - 2..], ["--workspace", "/workspace"]);
        assert_eq!(
            ContainerToStart::from(configuration.clone()).published_ports(),
            [CONTROL_PLANE_PORT]
        );
    }

    #[test]
    fn a_broker_reached_on_the_network_publishes_its_control_plane_alone_whatever_it_has() {
        let configuration = GaslightMqBrokerContainerConfiguration::broker()
            .with_schema_registry()
            .reached_on_network("restore-test", "gaslight");

        assert_eq!(
            ContainerToStart::from(configuration.clone()).published_ports(),
            [CONTROL_PLANE_PORT]
        );
    }

    #[test]
    fn each_broker_is_advertised_under_the_port_that_it_is_published_on() {
        let mut configuration = GaslightMqContainerConfiguration::proxy_in_front_of(cluster());
        configuration.brokers = NonZeroU16::new(2).unwrap();
        let container = ContainerToStart::from(configuration);
        let published = |port: u16| Some(port + 40_000);

        let advertised = advertised_listeners(&container, "localhost", published);

        assert_eq!(advertised, Ok("19092=localhost:59092,19093=localhost:59093".to_owned()));
        assert_eq!(advertised_listeners(&container, "localhost", |_| None), Err(19092));
    }
}
