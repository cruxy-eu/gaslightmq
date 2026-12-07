//! One environment: a proxy with a broker behind it.

use std::net::SocketAddr;
use std::sync::Arc;

use gaslightmq_control_api::environment::{
    BrokerDefinition, EnvironmentName, Instances, Listeners, ProxyDefinition, RecordingMode, WorldName,
};
use gaslightmq_control_api::journal::ChangeSurface;
use gaslightmq_control_client::{ControlClient, ControlPlaneAddress};
use gaslightmq_control_server::ControlServerConfiguration;
use gaslightmq_engine::EngineConfiguration;
use gaslightmq_host::{BackendConfiguration, HostConfiguration, RunId, SimulatedBackendConfiguration};
use gaslightmq_world::WorldDefinition;

use crate::described::{self, bootstrap_of, configured, held_by_the_workspace};
use crate::error::BrokerStartError;
use crate::files::WorkspaceFiles;
use crate::process::{Host, Process, control_plane_on};
use crate::settings;
use crate::stores::WorkspaceStores;

/// The name of the environment of a broker, until the program says another: the one of `gmq start --simulated`.
const BROKER: &str = "broker";

/// One environment: a proxy with a broker behind it, started from a world or empty.
///
/// It is a fake cluster: the broker answers truthfully from its World, and the proxy in front of it lies once the
/// program arms a rule. It is a host with one environment, which runs from [`start`](BrokerStart::start) until the
/// program [stops](Self::stop) it. The clients of the program connect to its [bootstrap listener](Self::bootstrap).
/// Whatever it does, it does through the [host](Self::host) of `gaslightmq_host`, which it hands out for everything
/// else: the World of the environment, its clock, its incidents, its rules and its recordings.
///
/// ```no_run
/// use gaslightmq::BrokerStartError;
/// use gaslightmq::environment::WorldName;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), BrokerStartError> {
/// // The world of `worlds/orders-world.yaml` of the workspace in `gaslight`.
/// let orders_world: WorldName = "orders-world".parse().expect("a world name");
/// let fake = gaslightmq::Broker::of(orders_world)
///     .with_workspace("gaslight")
///     .with_control_plane("127.0.0.1:7092".parse().expect("a socket address"))
///     .start()
///     .await?;
///
/// // The World of the broker, read through the host: its topics are those of the world.
/// let state = fake.host().world(fake.environment()).await.expect("the environment has a broker");
/// assert!(!state.world.topics().is_empty());
///
/// fake.stop().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Broker {
    host: Host,
    environment: EnvironmentName,
    bootstrap: SocketAddr,
}

impl Broker {
    /// A proxy in front of a broker that starts from `world`, with every default: the ones of
    /// `gmq start --simulated`.
    ///
    /// `world` is the name of a world of the workspace, or a world definition, which the workspace gets when the
    /// broker starts. [`start`](BrokerStart::start) starts it, and the program changes what it wants to first.
    pub fn of(world: impl Into<WorldToStartFrom>) -> BrokerStart {
        let (name, defined) = match world.into() {
            WorldToStartFrom::Named(name) => (name, None),
            WorldToStartFrom::Defined(definition) => (named_by_a_broker(&definition), Some(*definition)),
        };
        let mut start = Self::empty();
        start.backend.world = Some(name);
        start.world = defined;
        start
    }

    /// A proxy in front of a broker that starts from the empty World, with every default: one broker node, no topic,
    /// and Kafka's defaults. A client creates its topics as it does on a real cluster.
    pub fn empty() -> BrokerStart {
        let listeners = described::default_listeners();
        let recording = in_front_of_a_broker(listeners.clone()).default_recording();
        BrokerStart {
            name: described::default_name(BROKER),
            engine: EngineConfiguration::new(listeners),
            backend: SimulatedBackendConfiguration::new(None),
            recording,
            workspace: None,
            host: HostConfiguration::default(),
            control_plane: None,
            run: None,
            world: None,
        }
    }

    /// The name of the environment that the broker runs in, which every call of the [host](Self::host) about it
    /// names.
    pub fn environment(&self) -> &EnvironmentName {
        &self.environment
    }

    /// Where the bootstrap listener of the proxy listens: the address that clients connect to first.
    ///
    /// The broker names its nodes to a client under the host that the listeners advertise, each on a listener of the
    /// proxy.
    pub fn bootstrap(&self) -> SocketAddr {
        self.bootstrap
    }

    /// Where the built-in schema registry listens, when the [backend](BrokerStart::backend) has one.
    pub fn schema_registry(&self) -> Option<SocketAddr> {
        // An environment that the program stopped through the host has no registry any more.
        self.host.host().registry_address(&self.environment).ok().flatten()
    }

    /// The host that runs the broker and its proxy, for everything that this type has no word for.
    pub fn host(&self) -> &Arc<gaslightmq_host::Host<WorkspaceStores>> {
        self.host.host()
    }

    /// A client of the control plane, when the program asked for one: see
    /// [`with_control_plane`](BrokerStart::with_control_plane).
    pub fn control(&self) -> Option<&ControlClient> {
        self.host.control()
    }

    /// Where the control plane and the UI listen, when the program asked for a control plane.
    pub fn control_plane(&self) -> Option<ControlPlaneAddress> {
        self.host.control_plane()
    }

    /// The ID of the run: the one the program named, or the one made for it.
    pub fn run(&self) -> RunId {
        self.host.run()
    }

    /// Stops the control plane, the proxy and then the broker, and waits until all have stopped.
    ///
    /// Every address is free once the call returns, and the World is gone.
    pub async fn stop(self) {
        self.host.stop().await;
    }
}

/// The world that a [`Broker`] starts from: a world of the workspace by its name, or a world definition.
///
/// ```
/// use gaslightmq::WorldToStartFrom;
/// use gaslightmq::environment::WorldName;
/// use gaslightmq::world::{TopicDefinition, WorldDefinition};
///
/// // A world of the workspace, by the name that an environment names it with.
/// let named: WorldName = "orders-world".parse().expect("a world name");
/// assert!(matches!(WorldToStartFrom::from(named), WorldToStartFrom::Named(_)));
///
/// // A world that the program writes itself: one topic, which holds what clients produce.
/// let written = WorldDefinition::new("audit-world".parse().expect("a world name"))
///     .with_topic(TopicDefinition::new("audit.log".parse().expect("a topic name")));
/// assert!(matches!(WorldToStartFrom::from(written), WorldToStartFrom::Defined(_)));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorldToStartFrom {
    /// A world of the workspace, by its name.
    Named(WorldName),
    /// A world definition, which the workspace gets when the broker starts, as it gets every definition.
    /// The files that it names are those of the workspace, so a world of a workspace in memory holds its templates
    /// and its schemas itself.
    Defined(Box<WorldDefinition>),
}

impl From<WorldName> for WorldToStartFrom {
    fn from(name: WorldName) -> Self {
        Self::Named(name)
    }
}

impl From<WorldDefinition> for WorldToStartFrom {
    fn from(definition: WorldDefinition) -> Self {
        Self::Defined(Box::new(definition))
    }
}

/// What a [`Broker`] starts with: its environment, the world of its broker, the workspace it holds, and its control
/// plane.
///
/// [`Broker::of`] and [`Broker::empty`] make one with every default, and [`start`](Self::start) starts it.
/// The defaults are those of the flags of `gmq`, and not the free ports of a test.
/// With a workspace, the process reads its `gaslight.yaml` once: a property that the program left at its default
/// takes what the file says, and a property that the program changed stays as it is.
///
/// ```
/// use gaslightmq::clock::Speed;
/// use gaslightmq::schema_registry::RegistryServerConfiguration;
///
/// let mut start = gaslightmq::Broker::empty().named("orders-sim".parse().expect("an environment name"));
///
/// // It listens where `gmq start --simulated` does, until the program says otherwise.
/// assert_eq!(start.engine.listeners.bootstrap().to_string(), "0.0.0.0:9092");
/// assert_eq!(start.backend.world, None);
///
/// // The clock of the broker stands still until the program steps it, and a schema registry serves the subjects of
/// // the World on `127.0.0.1:8081`.
/// start.backend.clock_speed = Speed::PAUSED;
/// start.backend.schema_registry = Some(RegistryServerConfiguration::default());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BrokerStart {
    /// Ours. Default: `broker`, whatever its world is called.
    ///
    /// The name of the environment, which the host, the control plane and the UI know the broker by.
    /// The environment is no definition of the workspace, so the workspace holds none of its name.
    pub name: EnvironmentName,
    /// Ours. Default: the defaults of an engine, on `0.0.0.0:9092`, with the brokers on `0.0.0.0:19092-19191`,
    /// under the host `localhost`, with `seed` and the settings of the recorder of `gaslight.yaml`.
    ///
    /// The engine of the proxy: where it listens, its seed, and its waits and limits.
    /// Every node of the World gets a listener of the brokers.
    pub engine: EngineConfiguration,
    /// Ours. Default: the defaults of a broker, which starts from the world of [`Broker::of`] or from the empty
    /// World, on a clock at the speed of real time, without a schema registry.
    ///
    /// The broker behind the proxy: the world it starts from, Kafka's properties of a broker, the speed of its
    /// clock, and the built-in schema registry next to it.
    pub backend: SimulatedBackendConfiguration,
    /// Ours. Default: `full`.
    ///
    /// How much of a call a recording of the environment keeps. The data of a broker is synthetic, so a recording
    /// keeps the whole of every call until the program says otherwise.
    pub recording: RecordingMode,
    /// Ours. Default: none, a workspace in memory.
    ///
    /// The files of the workspace, and whether the process writes them. Without them, every definition, every
    /// recording and every live rule lives in memory, and goes with the process.
    pub workspace: Option<WorkspaceFiles>,
    /// Ours. Default: the defaults of a host, with `traffic.client_topics` and `world.preview_records` of
    /// `gaslight.yaml`.
    ///
    /// What holds for the environment: how it reads a ⌘K sentence, and what its traffic keeps.
    pub host: HostConfiguration,
    /// Ours. Default: none, a process without a control plane and without the UI.
    ///
    /// The control server in front of the host. [`with_control_plane`](Self::with_control_plane) sets it, with
    /// `control.ping_interval` and `control.presence_grace` of `gaslight.yaml`.
    pub control_plane: Option<ControlServerConfiguration>,
    /// Ours. Default: none.
    ///
    /// The ID of the run. A program that names none gets one from the randomness of the system.
    pub run: Option<RunId>,
    /// The world definition that the workspace gets when the broker starts, when the program handed one over.
    world: Option<WorldDefinition>,
}

impl BrokerStart {
    /// The same start, with the environment named `name`.
    #[must_use]
    pub fn named(mut self, name: EnvironmentName) -> Self {
        self.name = name;
        self
    }

    /// The same start, with the proxy on `listeners`: its bootstrap listener, a listener for each node of the World,
    /// and the host and the advertised listeners that clients see in Metadata.
    #[must_use]
    pub fn listening_on(mut self, listeners: Listeners) -> Self {
        self.engine.listeners = listeners;
        self
    }

    /// The same start, over the files of the workspace in `files`: a directory, or [`WorkspaceFiles`].
    #[must_use]
    pub fn with_workspace(mut self, files: impl Into<WorkspaceFiles>) -> Self {
        self.workspace = Some(files.into());
        self
    }

    /// The same start, with a control plane and the UI on `listen`.
    ///
    /// Without it, the process serves no control plane, and the program drives the host with calls.
    #[must_use]
    pub fn with_control_plane(mut self, listen: SocketAddr) -> Self {
        self.control_plane = Some(control_plane_on(listen));
        self
    }

    /// Starts the broker and the proxy in front of it, on the runtime that the program runs on, and then the control
    /// plane when the program asked for one. The proxy accepts connections once the call returns, and tells the lies
    /// of its build once a rule is armed.
    ///
    /// The workspace gets the world definition of the program first, as it gets every definition, and keeps it.
    ///
    /// # Errors
    ///
    /// - [`BrokerStartError::HostNotStarted`] when the workspace or its `gaslight.yaml` does not read, the system
    ///   gives no randomness for the run, or the control plane cannot listen.
    /// - [`BrokerStartError::WorkspaceNotRead`] when the environments of the workspace could not be read.
    /// - [`BrokerStartError::NameTaken`] when the workspace holds an environment of the name of the broker.
    /// - [`BrokerStartError::WorldNotTaken`] when the workspace does not take the world definition of the program.
    /// - [`BrokerStartError::BrokerNotStarted`] when the workspace does not have the world, the world does not fit,
    ///   a listener is taken, or a node of the World gets no listener.
    pub async fn start(self) -> Result<Broker, BrokerStartError> {
        let Self {
            name,
            mut engine,
            backend,
            recording,
            workspace,
            host,
            control_plane,
            run,
            world,
        } = self;
        let process = Process {
            workspace,
            host,
            control_plane,
            run,
        };
        let assembled = process
            .assemble()
            .await
            .map_err(|error| BrokerStartError::HostNotStarted { error })?;
        if held_by_the_workspace(&assembled.host, &name)
            .await
            .map_err(|reason| BrokerStartError::WorkspaceNotRead { reason })?
        {
            return Err(BrokerStartError::NameTaken { name });
        }
        if let Some(world) = world {
            assembled
                .host
                .create(world, ChangeSurface::Api)
                .await
                .map_err(|error| BrokerStartError::WorldNotTaken { error })?;
        }

        settings::engine(&mut engine, &assembled.settings);
        let mut configuration = configured(name.clone(), in_front_of_a_broker(engine.listeners.clone()));
        configuration.engine = engine;
        configuration.backend = BackendConfiguration::Simulated(backend);
        configuration.recording = recording;
        // The environment of the broker is the one that the process starts with, so the process is healthy while it
        // runs.
        assembled
            .host
            .start_with([configuration])
            .await
            .map_err(|error| BrokerStartError::BrokerNotStarted { error })?;
        let bootstrap = bootstrap_of(&assembled.host, &name);
        let host = assembled
            .serve()
            .await
            .map_err(|error| BrokerStartError::HostNotStarted { error })?;
        Ok(Broker {
            host,
            environment: name,
            bootstrap,
        })
    }
}

/// The name of `world`, as a broker names it. A world and the broker that names it follow one rule for names.
fn named_by_a_broker(world: &WorldDefinition) -> WorldName {
    world
        .name()
        .as_str()
        .parse()
        .expect("the name of a world is a name that a broker names")
}

/// A proxy on `listeners`, in front of a broker. The world of the broker is a property of its backend.
fn in_front_of_a_broker(listeners: Listeners) -> Instances {
    Instances::ProxyInFrontOfBroker {
        proxy: ProxyDefinition::new(listeners),
        broker: BrokerDefinition::empty(),
    }
}
