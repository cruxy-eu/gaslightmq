//! GaslightMQ that runs in a container next to a test, and how it starts and stops.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;

use gaslightmq_control_api::clock::TimeSpan;
use gaslightmq_control_api::environment::{EnvironmentName, ServerAddress};
use gaslightmq_control_api::journal::JournalEntry;
use gaslightmq_control_api::rule::RuleName;
use gaslightmq_control_api::{CheckHealth, RequestSurface, RunId, ScenarioStatus};
use gaslightmq_control_client::{
    ActiveScenario, ControlClient, ControlClientConfiguration, ControlPlaneAddress, ControlledEnvironment,
    EnvironmentClock, EnvironmentRule, EnvironmentStateError, EnvironmentWorld, FollowError, FollowedCalls,
    JournalError, Prepared, Recordings, Rules, Scenarios, SelectorToMatch,
};
use testcontainers::bollard::Docker;
use testcontainers::bollard::query_parameters::{AttachContainerOptions, InspectContainerOptions};
use testcontainers::core::IntoContainerPort;
use testcontainers::core::client::ClientError;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt, TestcontainersError};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

use crate::announcement::Announcement;
use crate::configuration::{
    BOOTSTRAP_PORT, CONTROL_PLANE_PORT, ContainerToStart, SCHEMA_REGISTRY_PORT, WORKSPACE_IN_THE_CONTAINER,
    advertised_listeners,
};
use crate::world::{WorldFile, WorldInTheContainer};
use crate::{
    GaslightMqBrokerContainerConfiguration, GaslightMqContainerConfiguration, GaslightMqContainerStartError,
    GaslightMqImage, Reached,
};

/// The label of every container this crate starts, so the containers of the tests of a machine are found by it.
const LABEL: &str = "gaslightmq.testcontainers";

/// A host port of 0: the container runtime publishes the port on a free port of the machine.
const ANY_HOST_PORT: u16 = 0;

/// The user that the process runs as: the files of the workspace that the crate copies in belong to it, so the
/// process writes its definitions and its recordings there. The image itself runs as nobody.
const OWNER_OF_THE_WORKSPACE: &str = "0:0";

/// GaslightMQ in a container next to a test: `gmq start --upstream` in front of a real cluster, or
/// `gmq start --simulated` in front of a broker, with its control plane.
///
/// It runs from [`start`](GaslightMqContainerConfiguration::start) until the test [stops](Self::stop) it.
/// It runs the [image](GaslightMqContainerConfiguration::image) of GaslightMQ, and the test holds it once the process
/// said that it is ready and the control plane says that its environment runs.
/// The container publishes every listener on a free port of the machine, so tests run side by side, and the proxy
/// names its brokers to its clients under the ports they are published on.
/// A proxy [reached on the network](GaslightMqContainerConfiguration::reached_on_network) publishes its control plane
/// alone, and names its brokers under its hostname there.
///
/// The test reaches the proxy through the [control plane](Self::control), as it reaches any other process of
/// GaslightMQ, and its clients connect to the [bootstrap address](Self::bootstrap) of the proxy.
pub struct GaslightMqContainer {
    container: ContainerAsync<GenericImage>,
    control: ControlClient,
    environment: ControlledEnvironment,
    bootstrap: SocketAddr,
    bootstrap_servers: String,
    schema_registry: Option<Endpoint>,
    control_plane: SocketAddr,
    run: RunId,
    stop_timeout: TimeSpan,
    prepared: Prepared,
}

impl GaslightMqContainer {
    /// A proxy in front of the real cluster whose bootstrap server is `cluster`, as the container reaches it, with
    /// every default.
    ///
    /// [`start`](GaslightMqContainerConfiguration::start) starts it, and the test changes what it wants to first.
    pub fn proxy_in_front_of(cluster: ServerAddress) -> GaslightMqContainerConfiguration {
        GaslightMqContainerConfiguration::proxy_in_front_of(cluster)
    }

    /// A fake cluster: a proxy in front of a broker, with every default. It needs no cluster and no network.
    ///
    /// The broker starts from the empty World, with one broker node and no topic, so the test creates its topics as
    /// against a real cluster. A test that wants a cluster names its world
    /// [first](GaslightMqBrokerContainerConfiguration::with_world): one broker simulates all the broker nodes of
    /// that world, and the proxy gives each of them a listener, which the container publishes.
    /// A test that arms nothing has a truthful fake Kafka.
    pub fn broker() -> GaslightMqBrokerContainerConfiguration {
        GaslightMqBrokerContainerConfiguration::broker()
    }

    /// The address that a client bootstraps from: the bootstrap listener of the proxy, where the container publishes
    /// it, or its address on the network when the proxy is [reached there](Reached::OnTheNetwork).
    ///
    /// The proxy names its brokers to the client under the ports that they are published on, or under its hostname
    /// on the network.
    pub fn bootstrap(&self) -> SocketAddr {
        self.bootstrap
    }

    /// The bootstrap address as a client takes it in `bootstrap.servers`: `127.0.0.1:54321` on the machine, or
    /// `gaslight:9092` under the hostname of the proxy on the network.
    pub fn bootstrap_servers(&self) -> String {
        self.bootstrap_servers.clone()
    }

    /// The address of the built-in schema registry of a broker, where the container publishes it, or its address on
    /// the network when the proxy is [reached there](Reached::OnTheNetwork).
    ///
    /// `None` for a broker whose configuration asks for
    /// [no registry](GaslightMqBrokerContainerConfiguration::schema_registry), and for a proxy in front of a real
    /// cluster, which has none of ours.
    pub fn schema_registry(&self) -> Option<SocketAddr> {
        self.schema_registry.as_ref().map(|registry| registry.address)
    }

    /// The address of the schema registry as a client takes it in `schema.registry.url`: `http://127.0.0.1:54321` on
    /// the machine, or `http://gaslight:8081` under the hostname of the proxy on the network.
    pub fn schema_registry_url(&self) -> Option<String> {
        self.schema_registry
            .as_ref()
            .map(|registry| format!("http://{}", registry.as_clients_name_it))
    }

    /// The name of the environment that the proxy runs in, which every request about it names.
    pub fn environment(&self) -> &EnvironmentName {
        self.environment.name()
    }

    /// The environment of the proxy, in the words of a test: its rules, its scenario, its recordings, the calls it
    /// follows and its journal. The calls below are its words, which the container speaks for the test.
    pub fn controlled(&self) -> &ControlledEnvironment {
        &self.environment
    }

    /// The rules of the proxy: to [arm](Rules::arm) one, written as a [`rule!`](gaslightmq_control_client::rule),
    /// as the YAML of a file, or by the name of a rule of the workspace.
    pub fn rules(&self) -> Rules {
        self.environment.rules()
    }

    /// The rule of this name in the environment of the proxy.
    pub fn rule(&self, name: RuleName) -> EnvironmentRule {
        self.environment.rule(name)
    }

    /// The scenarios of the proxy: to [activate](Scenarios::activate) one.
    pub fn scenarios(&self) -> Scenarios {
        self.environment.scenarios()
    }

    /// The recordings of the proxy: to start one, or to take the one that runs. They keep as much of each call as
    /// the [configuration](GaslightMqContainerConfiguration::recording) says.
    pub fn recordings(&self) -> Recordings {
        self.environment.recordings()
    }

    /// Follows the calls of the proxy that `selector` matches, from now on, so the test [waits](FollowedCalls::wait_for)
    /// for them, and never on the clock.
    ///
    /// # Errors
    ///
    /// The [`FollowError`] of [`ControlledEnvironment::follow`].
    pub async fn follow(&self, selector: impl Into<SelectorToMatch>) -> Result<FollowedCalls, FollowError> {
        self.environment.follow(selector).await
    }

    /// The clock of a broker, which is the clock of its whole environment: to [pause](EnvironmentClock::pause) it, to
    /// set its speed, to [step](EnvironmentClock::step) it over a timeout, and to read its time.
    ///
    /// A proxy in front of a real cluster runs on the wall clock, which nobody changes: every word of its clock fails.
    pub fn clock(&self) -> EnvironmentClock {
        self.environment.clock()
    }

    /// The World of a broker: to read its [state](EnvironmentWorld::state) and the
    /// [records](EnvironmentWorld::records) of a partition, and to [apply](EnvironmentWorld::apply) an
    /// [`incident!`](gaslightmq_control_client::incident) by hand.
    ///
    /// A proxy in front of a real cluster has no World, and no incident: every word of it fails.
    pub fn world(&self) -> EnvironmentWorld {
        self.environment.world()
    }

    /// Every entry of the journal of the proxy.
    ///
    /// # Errors
    ///
    /// The errors of [`ControlledEnvironment::journal`].
    pub async fn journal(&self) -> Result<Vec<JournalEntry>, JournalError> {
        self.environment.journal().await
    }

    /// Where the scenario of the proxy stands.
    ///
    /// # Errors
    ///
    /// The errors of [`ControlledEnvironment::scenario_status`].
    pub async fn scenario_status(&self) -> Result<ScenarioStatus, EnvironmentStateError> {
        self.environment.scenario_status().await
    }

    /// The rules that the configuration [armed](GaslightMqContainerConfiguration::arming), in its order.
    pub fn armed(&self) -> &[EnvironmentRule] {
        &self.prepared.armed
    }

    /// The scenario that the configuration [activated](GaslightMqContainerConfiguration::activating), when it named
    /// one.
    pub fn scenario(&self) -> Option<&ActiveScenario> {
        self.prepared.scenario.as_ref()
    }

    /// A client of the control plane, whose every request says that it comes from a test: for whatever the words of
    /// the [environment](Self::controlled) do not say.
    ///
    /// It names no presence, so a hold that it adds ends by its release or by a disarm alone.
    /// A test that has the process to itself leaves `expects` out: the last change wins.
    pub fn control(&self) -> &ControlClient {
        &self.control
    }

    /// Where the container publishes the control plane, for another client: the UI in a browser, or one with a
    /// configuration of its own.
    pub fn control_plane(&self) -> ControlPlaneAddress {
        self.control_plane.into()
    }

    /// The ID of the run of the process, which it made when it started.
    pub fn run(&self) -> RunId {
        self.run
    }

    /// Asks the process to stop, kills it once the [stop timeout](GaslightMqContainerConfiguration::stop_timeout) is
    /// over, and waits until the container is gone.
    ///
    /// Every published port is free once the call returns.
    /// A test that lets go of the value without a stop removes the container at once, and waits for that.
    pub async fn stop(self) {
        let seconds = self.stop_timeout.as_millis().div_ceil(1000);
        // A container that is gone already, or a machine that no longer answers, leaves nothing to stop.
        let _ = self
            .container
            .stop_with_timeout(Some(i32::try_from(seconds).unwrap_or(i32::MAX)))
            .await;
        let _ = self.container.rm().await;
    }
}

impl fmt::Debug for GaslightMqContainer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GaslightMqContainer")
            .field("environment", self.environment.name())
            .field("bootstrap", &self.bootstrap_servers)
            .field("schema_registry", &self.schema_registry_url())
            .field("control_plane", &self.control_plane)
            .field("run", &self.run)
            .finish_non_exhaustive()
    }
}

/// Where a listener of the container is reached: its address, and how the clients of the proxy name it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Endpoint {
    /// Its address: where the container publishes it, or its address on the network of containers.
    address: SocketAddr,
    /// The address as a client takes it: `127.0.0.1:54321` on the machine, or `gaslight:9092` under the hostname of
    /// the proxy on the network.
    as_clients_name_it: String,
}

/// Where a container publishes its ports, as the test reaches them.
struct Published {
    /// The IPv4 address of the machine that runs the containers, as the test reaches it: `127.0.0.1`, for one.
    ///
    /// The ports are the ones that the container runtime publishes on IPv4, so the address is one of IPv4 too: the
    /// runtime may publish a port of the container on another port for IPv6, and `localhost` may resolve to `::1`
    /// first.
    host: Ipv4Addr,
    /// The port of the machine for each port of the container, on IPv4.
    ports: BTreeMap<u16, u16>,
}

impl Published {
    /// The address under which the test reaches `port` of the container.
    fn address_of(&self, port: u16) -> Result<SocketAddr, String> {
        let published = self.ports.get(&port).copied().ok_or_else(|| unpublished(port))?;
        Ok(SocketAddr::new(IpAddr::V4(self.host), published))
    }
}

/// The first IPv4 address of `addresses`, which the host of the containers resolves to.
fn first_ipv4(addresses: impl IntoIterator<Item = SocketAddr>) -> Option<Ipv4Addr> {
    addresses.into_iter().find_map(|address| match address.ip() {
        IpAddr::V4(ip) => Some(ip),
        IpAddr::V6(ip) => ip.to_ipv4_mapped(),
    })
}

/// The text of a port of the container that was not published.
fn unpublished(port: u16) -> String {
    format!("the container runtime did not say where port {port} of the container is published")
}

impl GaslightMqContainerConfiguration {
    /// Starts GaslightMQ in a container next to the test, and returns once it is ready.
    ///
    /// The container joins the [network](Self::network) that the test names, and publishes the bootstrap listener,
    /// a listener for each of the [brokers](Self::brokers) and the control plane on free ports of the machine.
    /// A proxy [reached on the network](Reached::OnTheNetwork) publishes its control plane alone, and its container
    /// takes its hostname as its name.
    /// The files of the workspace are copied into the container before the process starts.
    /// Once the container runs, the process learns where its brokers are published, and names them to its clients
    /// there. It is ready once it said so, and its control plane says that its environment runs.
    /// The image is pulled first when the machine does not hold it.
    ///
    /// # Errors
    ///
    /// - [`GaslightMqContainerStartError::InvalidImage`] when the environment names no image.
    /// - [`GaslightMqContainerStartError::WorkspaceUnreadable`] when the workspace of the test cannot be read.
    /// - [`GaslightMqContainerStartError::ImageMissing`] when the machine does not hold the image, and cannot pull it.
    /// - [`GaslightMqContainerStartError::ContainerNotStarted`] when no container starts, or when the proxy is
    ///   [reached on the network](Reached::OnTheNetwork) and the configuration names no network.
    /// - [`GaslightMqContainerStartError::NotReady`] when the process in the container does not get ready within the
    ///   start timeout.
    /// - [`GaslightMqContainerStartError::NotPrepared`] when the process did not do what the configuration declared.
    pub async fn start(self) -> Result<GaslightMqContainer, GaslightMqContainerStartError> {
        ContainerToStart::from(self).start().await
    }
}

impl GaslightMqBrokerContainerConfiguration {
    /// Starts a fake cluster in a container next to the test, and returns once it is ready.
    ///
    /// The container publishes the bootstrap listener, a listener for each of the [brokers](Self::brokers), the
    /// [schema registry](Self::schema_registry) when the broker has one, and the control plane on free ports of the
    /// machine. A proxy [reached on the network](Reached::OnTheNetwork) publishes its control plane alone, and its
    /// container takes its hostname as its name.
    /// The files of the workspace are copied into the container before the process starts, and so is the world that
    /// the test [wrote](Self::with_world), as a file of that workspace.
    /// Once the container runs, the process learns where its brokers are published, and names them to its clients
    /// there. It is ready once it said so, and its control plane says that its environment runs.
    /// The image is pulled first when the machine does not hold it.
    ///
    /// # Errors
    ///
    /// - [`GaslightMqContainerStartError::InvalidImage`] when the environment names no image.
    /// - [`GaslightMqContainerStartError::WorldUnreadable`] when the world that the test wrote is no map of YAML, or
    ///   its name is no world name.
    /// - [`GaslightMqContainerStartError::WorkspaceUnreadable`] when the workspace of the test cannot be read.
    /// - [`GaslightMqContainerStartError::WorldFileTaken`] when the workspace of the test holds the file of the name
    ///   of the world that the test wrote.
    /// - [`GaslightMqContainerStartError::ImageMissing`] when the machine does not hold the image, and cannot pull it.
    /// - [`GaslightMqContainerStartError::ContainerNotStarted`] when no container starts, or when the proxy is
    ///   [reached on the network](Reached::OnTheNetwork) and the configuration names no network.
    /// - [`GaslightMqContainerStartError::NotReady`] when the process in the container does not get ready within the
    ///   start timeout, or ends: the world of its broker is not in the workspace, or is no start of a World.
    /// - [`GaslightMqContainerStartError::NotPrepared`] when the process did not do what the configuration declared.
    pub async fn start(self) -> Result<GaslightMqContainer, GaslightMqContainerStartError> {
        ContainerToStart::from(self).start().await
    }
}

impl ContainerToStart {
    /// Starts the container, and returns once the process in it is ready and did what the test declared.
    async fn start(self) -> Result<GaslightMqContainer, GaslightMqContainerStartError> {
        let image = match &self.image {
            Some(image) => image.clone(),
            None => image_of_the_environment()?,
        };
        let world = match self.world() {
            Some(world) => Some(
                WorldInTheContainer::declared(world)
                    .map_err(|error| GaslightMqContainerStartError::WorldUnreadable { error })?,
            ),
            None => None,
        };
        let mut request = GenericImage::new(image.repository(), image.tag())
            .with_cmd(self.arguments(world.as_ref()))
            .with_open_stdin(true)
            .with_user(OWNER_OF_THE_WORKSPACE)
            .with_label(LABEL, "");
        for port in self.published_ports() {
            request = request.with_mapped_port(ANY_HOST_PORT, port.tcp());
        }
        if let Some(network) = &self.network {
            request = request.with_network(network);
        }
        if let Reached::OnTheNetwork { hostname } = &self.reached {
            if self.network.is_none() {
                return Err(GaslightMqContainerStartError::ContainerNotStarted {
                    reason: format!(
                        "clients reach the proxy under the hostname {hostname} on a network of containers, and the \
                         configuration names no network"
                    ),
                });
            }
            request = request.with_container_name(hostname).with_hostname(hostname);
        }
        if let Some(directory) = &self.workspace {
            require_directory(directory).await?;
            request = request.with_copy_to(WORKSPACE_IN_THE_CONTAINER, directory.clone());
        }
        // The world that the test wrote is a file of the copy of the workspace, and the only one without a workspace.
        if let Some(file) = world.as_ref().and_then(WorldInTheContainer::file) {
            if let Some(directory) = &self.workspace {
                require_no_file(directory, file).await?;
            }
            let in_the_container = format!("{WORKSPACE_IN_THE_CONTAINER}/{}", file.path());
            request = request.with_copy_to(in_the_container, file.text().as_bytes().to_vec());
        }
        let container = request.start().await.map_err(|error| self.not_started(&image, error))?;

        let ready = match self.ready(&container).await {
            Ok(ready) => ready,
            Err(error) => {
                let _ = container.rm().await;
                return Err(error);
            }
        };
        let controlled = match self.preparation.recording_mode() {
            Some(mode) => ready.control.environment(self.environment.clone()).recording_in(mode),
            None => ready.control.environment(self.environment.clone()),
        };
        let prepared = match self.preparation.prepare(&controlled).await {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = container.rm().await;
                return Err(GaslightMqContainerStartError::NotPrepared { error });
            }
        };
        Ok(GaslightMqContainer {
            container,
            control: ready.control,
            environment: controlled,
            bootstrap: ready.bootstrap.address,
            bootstrap_servers: ready.bootstrap.as_clients_name_it,
            schema_registry: ready.schema_registry,
            control_plane: ready.control_plane,
            run: ready.run,
            stop_timeout: self.stop_timeout,
            prepared,
        })
    }

    /// Hand the process in `container` the advertised listeners of its brokers, wait until it said that it is ready,
    /// and until its control plane says that its environment runs.
    async fn ready(&self, container: &ContainerAsync<GenericImage>) -> Result<Ready, GaslightMqContainerStartError> {
        let mut printed = Printed::keeping(self.log_lines_in_errors);
        let not_ready = |reason: String, printed: Printed| async move {
            GaslightMqContainerStartError::NotReady {
                reason,
                log: printed.with_errors_of(container).await,
            }
        };
        let published = match published(container, &self.published_ports()).await {
            Ok(published) => published,
            Err(reason) => return Err(not_ready(reason, printed).await),
        };
        // On the network, the process names its brokers under its hostname, and reads nothing from its input.
        if self.reached == Reached::OnTheMachine {
            let host = published.host.to_string();
            let advertised =
                advertised_listeners(self, &host, |port| published.ports.get(&port).copied()).map_err(unpublished);
            let handed = match advertised {
                Ok(advertised) => hand_over(container.id(), &advertised).await,
                Err(reason) => Err(reason),
            };
            if let Err(reason) = handed {
                return Err(not_ready(reason, printed).await);
            }
        }

        let mut announcement = Announcement::default();
        let mut lines = container.stdout(true).lines();
        let followed = tokio::time::timeout(self.start_timeout.duration(), async {
            // An output that cannot be read any further is the end of the process too.
            while let Ok(Some(line)) = lines.next_line().await {
                announcement.take(&line);
                printed.take(line);
                if announcement.is_ready() {
                    return true;
                }
            }
            false
        })
        .await;
        let run = match (followed, announcement.run()) {
            (Ok(true), Some(run)) => run,
            (Ok(true), None) => {
                let reason = "the process said that it is ready, and did not say its run".to_owned();
                return Err(not_ready(reason, printed).await);
            }
            (Ok(false), _) => {
                return Err(not_ready("the process ended before it was ready".to_owned(), printed).await);
            }
            (Err(_), _) => {
                let reason = format!(
                    "the process did not say that it is ready within {} ms",
                    self.start_timeout.as_millis()
                );
                return Err(not_ready(reason, printed).await);
            }
        };
        let bootstrap = self.endpoint(container, &published, BOOTSTRAP_PORT).await;
        let schema_registry = if self.has_schema_registry() {
            self.endpoint(container, &published, SCHEMA_REGISTRY_PORT)
                .await
                .map(Some)
        } else {
            Ok(None)
        };
        let addresses = match (bootstrap, schema_registry, published.address_of(CONTROL_PLANE_PORT)) {
            (Ok(bootstrap), Ok(schema_registry), Ok(control_plane)) => (bootstrap, schema_registry, control_plane),
            (Err(reason), _, _) | (_, Err(reason), _) | (_, _, Err(reason)) => {
                return Err(not_ready(reason, printed).await);
            }
        };
        let (bootstrap, schema_registry, control_plane) = addresses;

        let mut configuration = ControlClientConfiguration::new(control_plane.into());
        configuration.surface = RequestSurface::Test;
        let control = ControlClient::new(configuration);
        let reason = match control.send(CheckHealth {}).await {
            Ok(Ok(_)) => {
                return Ok(Ready {
                    control,
                    bootstrap,
                    schema_registry,
                    control_plane,
                    run,
                });
            }
            Ok(Err(unhealthy)) => unhealthy.to_string(),
            Err(unanswered) => unanswered.to_string(),
        };
        Err(not_ready(reason, printed).await)
    }

    /// Where the clients of the proxy reach the listener on `port` of the container: where the container publishes
    /// it, or under the hostname of the proxy on the network.
    async fn endpoint(
        &self,
        container: &ContainerAsync<GenericImage>,
        published: &Published,
        port: u16,
    ) -> Result<Endpoint, String> {
        match &self.reached {
            Reached::OnTheMachine => published.address_of(port).map(|address| Endpoint {
                address,
                as_clients_name_it: address.to_string(),
            }),
            Reached::OnTheNetwork { hostname } => address_on_the_network(container.id(), self.network.as_deref(), port)
                .await
                .map(|address| Endpoint {
                    address,
                    as_clients_name_it: format!("{hostname}:{port}"),
                }),
        }
    }

    /// The error of a container of `image` that did not start, for what the machine said.
    fn not_started(&self, image: &GaslightMqImage, error: TestcontainersError) -> GaslightMqContainerStartError {
        match error {
            TestcontainersError::Client(ClientError::PullImage { .. }) => GaslightMqContainerStartError::ImageMissing {
                image: image.clone(),
                reason: error.to_string(),
            },
            // Without a workspace of the test, the one file that goes in is the world that the test wrote, which
            // the crate holds: the machine did not take it.
            TestcontainersError::Client(ClientError::CopyToContainerError(_)) => match &self.workspace {
                Some(directory) => GaslightMqContainerStartError::WorkspaceUnreadable {
                    directory: directory.clone(),
                    reason: error.to_string(),
                },
                None => GaslightMqContainerStartError::ContainerNotStarted {
                    reason: error.to_string(),
                },
            },
            other => GaslightMqContainerStartError::ContainerNotStarted {
                reason: other.to_string(),
            },
        }
    }
}

/// What a process that is ready hands the test.
struct Ready {
    control: ControlClient,
    bootstrap: Endpoint,
    schema_registry: Option<Endpoint>,
    control_plane: SocketAddr,
    run: RunId,
}

/// Where `container` publishes each of `ports`.
async fn published(container: &ContainerAsync<GenericImage>, ports: &[u16]) -> Result<Published, String> {
    let host = container
        .get_host()
        .await
        .map_err(|error| format!("the container runtime did not say which host its containers are on: {error}"))?;
    let mut published = BTreeMap::new();
    for port in ports {
        let outside = container
            .get_host_port_ipv4(port.tcp())
            .await
            .map_err(|_| unpublished(*port))?;
        published.insert(*port, outside);
    }
    let host = host.to_string();
    let addresses = tokio::net::lookup_host((host.as_str(), 0))
        .await
        .map_err(|error| format!("the host {host} of the containers does not resolve: {error}"))?;
    let host = first_ipv4(addresses).ok_or_else(|| {
        format!("the host {host} of the containers has no IPv4 address, where its ports are published")
    })?;
    Ok(Published { host, ports: published })
}

/// The listener on `port` of the container `id` at its address on `network`, as the other containers of the network
/// reach it.
async fn address_on_the_network(id: &str, network: Option<&str>, port: u16) -> Result<SocketAddr, String> {
    let unknown = |reason: String| format!("the container runtime did not say the address of the container: {reason}");
    let network = network.ok_or_else(|| unknown("the container joined no network".to_owned()))?;
    let docker = Docker::connect_with_defaults().map_err(|error| unknown(error.to_string()))?;
    let inspected = docker
        .inspect_container(id, None::<InspectContainerOptions>)
        .await
        .map_err(|error| unknown(error.to_string()))?;
    let address = inspected
        .network_settings
        .and_then(|settings| settings.networks)
        .and_then(|mut networks| networks.remove(network))
        .and_then(|endpoint| endpoint.ip_address)
        .filter(|address| !address.is_empty())
        .ok_or_else(|| unknown(format!("it has no address on the network {network}")))?;
    let ip = address
        .parse()
        .map_err(|_| unknown(format!("{address} on the network {network} is no IP address")))?;
    Ok(SocketAddr::new(ip, port))
}

/// Write `advertised` as a line to the input of the container `id`, which the process reads before it starts.
async fn hand_over(id: &str, advertised: &str) -> Result<(), String> {
    let undelivered = |reason: String| format!("the process did not get the advertised listeners: {reason}");
    let docker = Docker::connect_with_defaults().map_err(|error| undelivered(error.to_string()))?;
    let options = AttachContainerOptions {
        stdin: true,
        stream: true,
        ..AttachContainerOptions::default()
    };
    let mut attached = docker
        .attach_container(id, Some(options))
        .await
        .map_err(|error| undelivered(error.to_string()))?;
    let line = format!("{advertised}\n");
    attached
        .input
        .write_all(line.as_bytes())
        .await
        .map_err(|error| undelivered(error.to_string()))?;
    attached
        .input
        .flush()
        .await
        .map_err(|error| undelivered(error.to_string()))
}

/// The last lines that the process printed.
struct Printed {
    lines: VecDeque<String>,
    keep: usize,
}

impl Printed {
    fn keeping(keep: usize) -> Self {
        Self {
            lines: VecDeque::new(),
            keep,
        }
    }

    fn take(&mut self, line: String) {
        if self.keep == 0 {
            return;
        }
        if self.lines.len() >= self.keep {
            self.lines.pop_front();
        }
        self.lines.push_back(line);
    }

    /// The last lines of what the process printed, and of what it wrote about its errors after them.
    async fn with_errors_of(mut self, container: &ContainerAsync<GenericImage>) -> String {
        if let Ok(errors) = container.stderr_to_vec().await {
            for line in String::from_utf8_lossy(&errors).lines() {
                self.take(line.to_owned());
            }
        }
        Vec::from(self.lines).join("\n")
    }
}

/// Check that `directory` is a directory that the crate can copy into a container.
async fn require_directory(directory: &Path) -> Result<(), GaslightMqContainerStartError> {
    let unreadable = |reason: String| GaslightMqContainerStartError::WorkspaceUnreadable {
        directory: directory.to_owned(),
        reason,
    };
    match tokio::fs::metadata(directory).await {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(unreadable("it is no directory".to_owned())),
        Err(error) => Err(unreadable(error.to_string())),
    }
}

/// Check that the workspace in `directory` holds no file where `world`, which the test wrote, goes in its copy.
async fn require_no_file(directory: &Path, world: &WorldFile) -> Result<(), GaslightMqContainerStartError> {
    match tokio::fs::try_exists(directory.join(world.path())).await {
        Ok(false) => Ok(()),
        Ok(true) => Err(GaslightMqContainerStartError::WorldFileTaken {
            directory: directory.to_owned(),
            file: world.path(),
        }),
        Err(error) => Err(GaslightMqContainerStartError::WorkspaceUnreadable {
            directory: directory.to_owned(),
            reason: error.to_string(),
        }),
    }
}

/// The image that the environment names for every container of the test run, or the default image.
fn image_of_the_environment() -> Result<GaslightMqImage, GaslightMqContainerStartError> {
    match std::env::var_os(GaslightMqImage::VARIABLE) {
        Some(text) if !text.is_empty() => text
            .to_string_lossy()
            .parse()
            .map_err(|error| GaslightMqContainerStartError::InvalidImage { error }),
        _ => Ok(GaslightMqImage::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_test_dials_an_ipv4_address_where_localhost_resolves_to_ipv6_first() {
        // `localhost` on a machine whose Docker publishes a port on `0.0.0.0:32899` and on `[::]:32895`.
        let localhost: [SocketAddr; 2] = ["[::1]:0".parse().unwrap(), "127.0.0.1:0".parse().unwrap()];
        let published = Published {
            host: first_ipv4(localhost).unwrap(),
            ports: BTreeMap::from([(CONTROL_PLANE_PORT, 32_899)]),
        };

        assert_eq!(
            published.address_of(CONTROL_PLANE_PORT),
            Ok("127.0.0.1:32899".parse().unwrap())
        );
    }

    #[test]
    fn a_host_of_ipv6_alone_has_no_address_for_the_ports_of_ipv4() {
        assert_eq!(first_ipv4(["[::1]:0".parse().unwrap()]), None);
        assert_eq!(
            first_ipv4(["[::ffff:10.0.0.7]:0".parse().unwrap()]),
            Some(Ipv4Addr::new(10, 0, 0, 7))
        );
    }
}
