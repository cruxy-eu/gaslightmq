//! One environment: a proxy in front of a real cluster.

use std::net::SocketAddr;
use std::sync::Arc;

use gaslightmq_backend_upstream::UpstreamBackendConfiguration;
use gaslightmq_control_api::environment::{
    EnvironmentName, Instances, Listeners, ProxyDefinition, RecordingMode, ServerAddress, Upstream,
};
use gaslightmq_control_client::{ControlClient, ControlPlaneAddress};
use gaslightmq_control_server::ControlServerConfiguration;
use gaslightmq_engine::EngineConfiguration;
use gaslightmq_host::{BackendConfiguration, HostConfiguration, RunId};

use crate::described::{self, bootstrap_of, configured, held_by_the_workspace};
use crate::error::ProxyStartError;
use crate::error::WorkspaceSettingsError;
use crate::files::WorkspaceFiles;
use crate::process::{Host, Process, control_plane_on, named};
use crate::settings::NamedWorkspace;
use crate::stores::WorkspaceStores;

/// The name of the environment of a proxy, until the program says another: the one of `gmq start --upstream`.
const PROXY: &str = "proxy";

/// One environment: a proxy in front of a real cluster.
///
/// It is a host with one environment, which runs from [`start`](ProxyStart::start) until the program
/// [stops](Self::stop) it. The clients of the program connect to its [bootstrap listener](Self::bootstrap).
/// Whatever it does, it does through the [host](Self::host) of `gaslightmq_host`, which it hands out for everything
/// else: the rules of the environment, its scenario and its recordings.
///
/// ```no_run
/// use gaslightmq::ProxyStartError;
/// use gaslightmq::environment::Listeners;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), ProxyStartError> {
/// let cluster = "kafka-1.staging:9092".parse().expect("a server address");
/// let listeners = Listeners::new(
///     "0.0.0.0:9092".parse().expect("a listen address"),
///     "0.0.0.0:19092-19191".parse().expect("broker listeners"),
///     "gaslight.staging".parse().expect("a host name"),
/// )
/// .expect("a bootstrap port outside the ports of the brokers");
///
/// // The rules and the scenarios of the workspace in `gaslight`, in front of the staging cluster.
/// let staging = gaslightmq::Proxy::in_front_of(cluster)
///     .listening_on(listeners)
///     .with_workspace("gaslight")
///     .await
///     .expect("the settings of the workspace read")
///     .start()
///     .await?;
///
/// // The program drives the host with calls: no control plane listens.
/// assert_eq!(staging.host().running(), [staging.environment().clone()]);
/// assert!(staging.control().is_none());
///
/// staging.stop().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Proxy {
    host: Host,
    environment: EnvironmentName,
    bootstrap: SocketAddr,
}

impl Proxy {
    /// A proxy in front of the real cluster whose bootstrap server is `cluster`, with every default: the ones of
    /// `gmq start --upstream`.
    ///
    /// [`start`](ProxyStart::start) starts it, and the program changes what it wants to first.
    pub fn in_front_of(cluster: ServerAddress) -> ProxyStart {
        let listeners = described::default_listeners();
        let backend = UpstreamBackendConfiguration::new(Upstream::new(cluster), listeners.advertised_host().clone());
        let recording = in_front_of(&backend, listeners.clone()).default_recording();
        ProxyStart {
            name: described::default_name(PROXY),
            engine: EngineConfiguration::new(listeners),
            backend,
            recording,
            workspace: None,
            host: HostConfiguration::default(),
            control_plane: None,
            run: None,
        }
    }

    /// The name of the environment that the proxy runs in, which every call of the [host](Self::host) about it names.
    pub fn environment(&self) -> &EnvironmentName {
        &self.environment
    }

    /// Where the bootstrap listener of the proxy listens: the address that clients connect to first.
    ///
    /// The proxy names its brokers to a client under the host that its listeners advertise.
    pub fn bootstrap(&self) -> SocketAddr {
        self.bootstrap
    }

    /// The host that runs the proxy, for everything that this type has no word for.
    pub fn host(&self) -> &Arc<gaslightmq_host::Host<WorkspaceStores>> {
        self.host.host()
    }

    /// A client of the control plane, when the program asked for one: see
    /// [`with_control_plane`](ProxyStart::with_control_plane).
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

    /// Stops the control plane and then the proxy, and waits until both have stopped.
    ///
    /// Every address is free once the call returns.
    pub async fn stop(self) {
        self.host.stop().await;
    }
}

/// What a [`Proxy`] starts with: its environment, the workspace it holds, and its control plane.
///
/// [`Proxy::in_front_of`] makes one with every default, and [`start`](Self::start) starts it.
/// The defaults are those of the flags of `gmq`, and not the free ports of a test.
/// A start reads the `gaslight.yaml` of a workspace when the program [names](Self::with_workspace) it, and holds what
/// the file says from then on, so what the program changes afterwards wins.
///
/// ```
/// use gaslightmq::clock::TimeSpan;
/// use gaslightmq::trigger::Seed;
///
/// let cluster = "kafka-1.staging:9092".parse().expect("a server address");
/// let mut start = gaslightmq::Proxy::in_front_of(cluster).named("staging-proxy".parse().expect("a name"));
///
/// // It listens where `gmq start --upstream` does, until the program says otherwise.
/// assert_eq!(start.engine.listeners.bootstrap().to_string(), "0.0.0.0:9092");
/// assert_eq!(start.engine.listeners.advertised_host(), "localhost");
///
/// // The dice roll as the program says, and the proxy waits less for the cluster than it would by default.
/// start.engine.seed = Seed::new(1337);
/// start.backend.request_timeout = TimeSpan::from_secs(5);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProxyStart {
    /// Ours. Default: `proxy`.
    ///
    /// The name of the environment, which the host, the control plane and the UI know the proxy by.
    /// The environment is no definition of the workspace, so the workspace holds none of its name.
    pub name: EnvironmentName,
    /// Ours. Default: the defaults of an engine, on `0.0.0.0:9092`, with the brokers on `0.0.0.0:19092-19191`,
    /// under the host `localhost`, with `seed` and the settings of the recorder of `gaslight.yaml`.
    ///
    /// The engine of the proxy: where it listens, its seed, and its waits and limits.
    pub engine: EngineConfiguration,
    /// Ours. Default: the defaults of the backend in front of a real cluster.
    ///
    /// The backend of the proxy: the cluster behind it, the host that clients see, and its waits and limits.
    pub backend: UpstreamBackendConfiguration,
    /// Ours. Default: `metadata-only`.
    ///
    /// How much of a call a recording of the environment keeps. A real cluster can carry production-like data, so a
    /// recording drops the keys, the values and the headers of records until the program says otherwise.
    pub recording: RecordingMode,
    /// The workspace that the program named, with what its `gaslight.yaml` says, or none for a workspace in memory.
    workspace: Option<NamedWorkspace>,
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
}

impl ProxyStart {
    /// The same start, with the environment named `name`.
    #[must_use]
    pub fn named(mut self, name: EnvironmentName) -> Self {
        self.name = name;
        self
    }

    /// The same start, with the proxy on `listeners`: its bootstrap listener, the listeners of its brokers, and the
    /// host and the advertised listeners that clients see in Metadata.
    #[must_use]
    pub fn listening_on(mut self, listeners: Listeners) -> Self {
        // The backend in front of a real cluster sends clients to a host of its own.
        self.backend.advertised_host = listeners.advertised_host().clone();
        self.backend.advertised_listeners = listeners.advertised_listeners().clone();
        self.engine.listeners = listeners;
        self
    }

    /// The same start, over the files of the workspace in `files`, a directory or [`WorkspaceFiles`], with what
    /// `gaslight.yaml` of the workspace sets.
    ///
    /// It reads `gaslight.yaml` now, and sets every property that the file names: the seed and the settings of the
    /// recorder of the [engine](Self::engine), what the traffic of the [host](Self::host) keeps and how many records
    /// a preview holds, and the pings and the grace of the [control plane](Self::control_plane).
    /// A word of a start sets its property, and the last one wins: what the program changes afterwards stays, and
    /// what it set before, where the file names it, does not. So a program names its workspace first.
    /// Without a workspace, every definition, every recording and every live rule lives in memory, and goes with
    /// the process.
    ///
    /// # Errors
    ///
    /// - [`WorkspaceSettingsError::Unreadable`] when `gaslight.yaml` does not read.
    /// - [`WorkspaceSettingsError::Invalid`] when a setting holds a value that what it configures does not take.
    pub async fn with_workspace(mut self, files: impl Into<WorkspaceFiles>) -> Result<Self, WorkspaceSettingsError> {
        let workspace = named(files.into()).await?;
        workspace.engines.set(&mut self.engine);
        workspace.set_host(&mut self.host);
        if let Some(control_plane) = &mut self.control_plane {
            workspace.set_control_plane(control_plane);
        }
        self.workspace = Some(workspace);
        Ok(self)
    }

    /// The same start, with a control plane and the UI on `listen`, with every default and what `gaslight.yaml` of
    /// the workspace says of its pings and of the grace of a presence.
    ///
    /// Without it, the process serves no control plane, and the program drives the host with calls.
    #[must_use]
    pub fn with_control_plane(mut self, listen: SocketAddr) -> Self {
        self.control_plane = Some(control_plane_on(listen, self.workspace.as_ref()));
        self
    }

    /// Starts the proxy, on the runtime that the program runs on, and then the control plane when the program asked
    /// for one. The proxy accepts connections once the call returns, and tells the lies of its build.
    ///
    /// # Errors
    ///
    /// - [`ProxyStartError::HostNotStarted`] when a file of the workspace does not read, the system gives no
    ///   randomness for the run, or the control plane cannot listen.
    /// - [`ProxyStartError::WorkspaceNotRead`] when the environments of the workspace could not be read.
    /// - [`ProxyStartError::NameTaken`] when the workspace holds an environment of the name of the proxy.
    /// - [`ProxyStartError::ProxyNotStarted`] when the proxy does not reach the cluster, a listener is taken, or a
    ///   broker of the cluster gets no listener.
    pub async fn start(self) -> Result<Proxy, ProxyStartError> {
        let Self {
            name,
            engine,
            backend,
            recording,
            workspace,
            host,
            control_plane,
            run,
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
            .map_err(|error| ProxyStartError::HostNotStarted { error })?;
        if held_by_the_workspace(&assembled.host, &name)
            .await
            .map_err(|reason| ProxyStartError::WorkspaceNotRead { reason })?
        {
            return Err(ProxyStartError::NameTaken { name });
        }

        let mut configuration = configured(name.clone(), in_front_of(&backend, engine.listeners.clone()));
        configuration.engine = engine;
        configuration.backend = BackendConfiguration::Upstream(backend);
        configuration.recording = recording;
        // The environment of the proxy is the one that the process starts with, so the process is healthy while it
        // runs.
        assembled
            .host
            .start_with([configuration])
            .await
            .map_err(|error| ProxyStartError::ProxyNotStarted { error })?;
        let bootstrap = bootstrap_of(&assembled.host, &name);
        let host = assembled
            .serve()
            .await
            .map_err(|error| ProxyStartError::HostNotStarted { error })?;
        Ok(Proxy {
            host,
            environment: name,
            bootstrap,
        })
    }
}

/// A proxy on `listeners`, in front of the cluster of `backend`.
fn in_front_of(backend: &UpstreamBackendConfiguration, listeners: Listeners) -> Instances {
    Instances::ProxyInFrontOfCluster {
        proxy: ProxyDefinition::new(listeners),
        upstream: backend.upstream.clone(),
    }
}
