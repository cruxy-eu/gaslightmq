//! A process with several environments, and how the facade puts one together.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration, ControlPlaneAddress};
use gaslightmq_control_server::{ControlServer, ControlServerConfiguration};
use gaslightmq_definition_api::Store;
use gaslightmq_engine::Recordings;
use gaslightmq_host::{EnvironmentConfiguration, HostConfiguration, NotRunningError, RunId};
use gaslightmq_lie_api::Lies;
use gaslightmq_recording_segments::SegmentStorage;
use gaslightmq_recording_segments_fs::FileBacking;
use gaslightmq_workspace::Stores;
use gaslightmq_workspace_fs::{Access, FileStores, ScratchFiles, SettingsFile};

use crate::error::{HostStartError, SavedEnvironmentStartError, WorkspaceSettingsError};
use crate::files::WorkspaceFiles;
use crate::scratch::WorkspaceScratch;
use crate::settings::{EngineSettings, NamedWorkspace};
use crate::stores::WorkspaceStores;

/// A process with several environments: it starts and stops the environments that its workspace names.
///
/// It holds the files of a workspace, and starts none of its environments by itself: the program names each one.
/// It runs from [`start`](HostStart::start) until the program [stops](Self::stop) it.
/// Whatever it does, it does through the [host](Self::host) of `gaslightmq_host`, which it hands out for everything
/// else: the rules of an environment, its scenario, its recordings, its World.
///
/// ```no_run
/// use gaslightmq::SavedEnvironmentStartError;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), SavedEnvironmentStartError> {
/// let control_plane = "127.0.0.1:7092".parse().expect("a socket address");
/// let host = gaslightmq::Host::in_workspace("gaslight")
///     .await
///     .expect("the settings of the workspace read")
///     .with_control_plane(control_plane)
///     .start()
///     .await
///     .expect("the files of the workspace read, and the control plane listens");
///
/// // The fake cluster of `environments/orders-sim.yaml`, and the proxy in front of staging next to it.
/// host.start_environment(&"orders-sim".parse().expect("an environment name")).await?;
/// host.start_environment(&"staging-proxy".parse().expect("an environment name")).await?;
/// assert_eq!(host.host().running().len(), 2);
///
/// host.stop().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Host {
    /// The host of `gaslightmq_host` that runs the environments.
    running: Arc<gaslightmq_host::Host<WorkspaceStores>>,
    control: Option<ControlPlane>,
    /// What `gaslight.yaml` of the workspace sets in the proxy of an environment that starts later.
    engines: EngineSettings,
    run: RunId,
}

/// The control plane of a process: the server in front of its host, and a client of it.
#[derive(Debug)]
struct ControlPlane {
    server: ControlServer,
    client: ControlClient,
}

impl Host {
    /// A host over the files of the workspace in `files`, a directory or [`WorkspaceFiles`], with every default and
    /// what `gaslight.yaml` of the workspace sets.
    ///
    /// It reads `gaslight.yaml` now, so the start holds what the file says, and what the program changes afterwards
    /// wins. [`start`](HostStart::start) starts the host.
    ///
    /// # Errors
    ///
    /// - [`WorkspaceSettingsError::Unreadable`] when `gaslight.yaml` does not read.
    /// - [`WorkspaceSettingsError::Invalid`] when a setting holds a value that what it configures does not take.
    pub async fn in_workspace(files: impl Into<WorkspaceFiles>) -> Result<HostStart, WorkspaceSettingsError> {
        let workspace = named(files.into()).await?;
        let mut host = HostConfiguration::default();
        workspace.set_host(&mut host);
        Ok(HostStart {
            workspace,
            host,
            control_plane: None,
            run: None,
        })
    }

    /// Starts the environment of the workspace with that name, as its file describes it: where its proxy listens,
    /// and the cluster or the broker behind it.
    ///
    /// The environment takes the seed and the settings of the recorder that `gaslight.yaml` names, and the default
    /// of every other property. A program that wants another configuration hands its own to the
    /// [host](Self::host).
    ///
    /// # Errors
    ///
    /// - [`SavedEnvironmentStartError::WorkspaceNotRead`] when the environments of the workspace could not be read.
    /// - [`SavedEnvironmentStartError::NotFound`] when the workspace has no environment of that name.
    /// - [`SavedEnvironmentStartError::BuiltWithout`] when this build does not run what stands behind its proxy.
    /// - [`SavedEnvironmentStartError::NotStarted`] when the environment runs already, or did not start.
    pub async fn start_environment(&self, name: &EnvironmentName) -> Result<(), SavedEnvironmentStartError> {
        let saved = {
            let workspace = self.running.workspace().await;
            workspace.stores().environments().get(name).await
        };
        let environment = saved
            .map_err(|error| SavedEnvironmentStartError::WorkspaceNotRead {
                reason: error.to_string(),
            })?
            .ok_or_else(|| SavedEnvironmentStartError::NotFound { name: name.clone() })?;
        let mut configuration = EnvironmentConfiguration::new(&environment)
            .map_err(|error| SavedEnvironmentStartError::BuiltWithout { error })?;
        // The configuration holds the defaults alone, so what the file names is all that sets a property here.
        self.engines.set(&mut configuration.engine);
        self.running
            .start(configuration)
            .await
            .map_err(|error| SavedEnvironmentStartError::NotStarted { error })
    }

    /// Stops the environment of that name, and waits until its listeners are free.
    ///
    /// # Errors
    ///
    /// [`NotRunningError`] when no environment of that name runs.
    pub async fn stop_environment(&self, name: &EnvironmentName) -> Result<(), NotRunningError> {
        self.running.stop(name).await
    }

    /// The host that runs the environments, for everything that this type has no word for.
    pub fn host(&self) -> &Arc<gaslightmq_host::Host<WorkspaceStores>> {
        &self.running
    }

    /// A client of the control plane, when the program asked for one: see
    /// [`with_control_plane`](HostStart::with_control_plane).
    ///
    /// Its every request says that it comes from a client of the API, and names no presence.
    pub fn control(&self) -> Option<&ControlClient> {
        self.control.as_ref().map(|control| &control.client)
    }

    /// Where the control plane and the UI listen, when the program asked for a control plane.
    pub fn control_plane(&self) -> Option<ControlPlaneAddress> {
        self.control.as_ref().map(|control| control.server.address().into())
    }

    /// The ID of the run: the one the program named, or the one made for it.
    pub fn run(&self) -> RunId {
        self.run
    }

    /// Stops the control plane and then every environment, and waits until all have stopped.
    ///
    /// Every address is free once the call returns.
    pub async fn stop(self) {
        let Self { running, control, .. } = self;
        // The control plane stops first, so nobody starts an environment that is about to stop.
        if let Some(control) = control {
            control.server.stop().await;
        }
        running.stop_all().await;
    }
}

/// What a [`Host`] starts with: the files of its workspace, what holds for every environment, and its control plane.
///
/// [`Host::in_workspace`] makes one, with every default and what `gaslight.yaml` of the workspace sets, and
/// [`start`](Self::start) starts it. The file was read when the program named the workspace, so each property
/// holds what the file says, and what the program changes afterwards wins.
///
/// ```no_run
/// use gaslightmq::WorkspaceSettingsError;
/// use gaslightmq::clock::TimeSpan;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), WorkspaceSettingsError> {
/// let start = gaslightmq::Host::in_workspace("gaslight").await?;
///
/// // No control plane, until the program asks for one.
/// assert_eq!(start.control_plane, None);
/// let mut start = start.with_control_plane("127.0.0.1:7092".parse().expect("a socket address"));
///
/// // A ⌘K sentence that names no delay means 750 ms, whatever the workspace says of anything else.
/// start.host.quick_inject.default_delay = TimeSpan::from_millis(750);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HostStart {
    /// The workspace that the program named: its files, and what its `gaslight.yaml` says.
    workspace: NamedWorkspace,
    /// Ours. Default: the defaults of a host, with `traffic.client_topics` and `world.preview_records` of
    /// `gaslight.yaml`.
    ///
    /// What holds for every environment: how it reads a ⌘K sentence, and what its traffic keeps.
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

impl HostStart {
    /// The same start, with a control plane and the UI on `listen`, with every default and what `gaslight.yaml` of
    /// the workspace says of its pings and of the grace of a presence.
    ///
    /// Without it, the process serves no control plane, and the program drives the host with calls.
    #[must_use]
    pub fn with_control_plane(mut self, listen: SocketAddr) -> Self {
        self.control_plane = Some(control_plane_on(listen, Some(&self.workspace)));
        self
    }

    /// Starts the host, on the runtime that the program runs on, with no environment.
    ///
    /// It reads the files of the workspace, keeps the recordings below `recordings.directory` of the workspace, and
    /// starts the control plane when the program asked for one. It tells the lies of its build.
    ///
    /// # Errors
    ///
    /// - [`HostStartError::WorkspaceUnreadable`] when a file of the workspace does not read.
    /// - [`HostStartError::NoRandomness`] when the program names no run, and the system gives no randomness.
    /// - [`HostStartError::ControlPlaneNotStarted`] when the control plane cannot listen.
    pub async fn start(self) -> Result<Host, HostStartError> {
        let Self {
            workspace,
            host,
            control_plane,
            run,
        } = self;
        let process = Process {
            workspace: Some(workspace),
            host,
            control_plane,
            run,
        };
        process.assemble().await?.serve().await
    }
}

/// The workspace in `files`, with what its `gaslight.yaml` says: the file is read once, here.
pub(crate) async fn named(files: WorkspaceFiles) -> Result<NamedWorkspace, WorkspaceSettingsError> {
    let settings = SettingsFile::in_workspace(&files.directory)
        .read()
        .await
        .map_err(|error| WorkspaceSettingsError::Unreadable {
            directory: files.directory.clone(),
            error,
        })?;
    NamedWorkspace::new(files, &settings)
}

/// The control server of a process that listens on `listen`, with every default, and with what `gaslight.yaml` of
/// the workspace says, when the program named one.
pub(crate) fn control_plane_on(listen: SocketAddr, workspace: Option<&NamedWorkspace>) -> ControlServerConfiguration {
    let mut control_plane = ControlServerConfiguration::default();
    control_plane.listen = listen;
    if let Some(workspace) = workspace {
        workspace.set_control_plane(&mut control_plane);
    }
    control_plane
}

/// What the facade puts a process together from, whichever of its three types starts it.
pub(crate) struct Process {
    /// The workspace that the program named, or `None` for a workspace in memory.
    pub(crate) workspace: Option<NamedWorkspace>,
    pub(crate) host: HostConfiguration,
    pub(crate) control_plane: Option<ControlServerConfiguration>,
    pub(crate) run: Option<RunId>,
}

impl Process {
    /// Puts the host of the process together, as `gmq` does: it opens the stores of the workspace, files or memory,
    /// picks the storage of the recordings and the scratch of the live rules, and makes the ID of the run.
    /// Nothing listens yet.
    pub(crate) async fn assemble(self) -> Result<Assembled, HostStartError> {
        let Self {
            workspace,
            host,
            control_plane,
            run,
        } = self;
        let Some(workspace) = workspace else {
            // Without a workspace, every definition, every recording and every live rule lives in memory.
            let run = run.map_or_else(random_run, Ok)?;
            return Ok(Assembled {
                host: Arc::new(gaslightmq_host::Host::new(
                    host,
                    WorkspaceStores::in_memory(),
                    lies(),
                    run,
                )),
                control_plane,
                engines: EngineSettings::default(),
                run,
            });
        };

        let NamedWorkspace {
            directory,
            access,
            recordings,
            engines,
            ..
        } = workspace;
        let stores =
            FileStores::open(directory.clone(), access)
                .await
                .map_err(|error| HostStartError::WorkspaceUnreadable {
                    directory: directory.clone(),
                    error,
                })?;
        let run = run.map_or_else(random_run, Ok)?;

        let backing = FileBacking::new(recordings.directory, recordings.files);
        let storage =
            Recordings::with_configuration(SegmentStorage::new(backing, recordings.segments), recordings.reading);
        let assembled =
            gaslightmq_host::Host::new(host, WorkspaceStores::in_files(stores), lies(), run).with_recordings(storage);
        // A workspace that the process may not write keeps its live rules in memory alone.
        let assembled = if access == Access::ReadOnly {
            assembled
        } else {
            assembled.with_scratch(WorkspaceScratch::new(ScratchFiles::in_workspace(&directory)))
        };
        Ok(Assembled {
            host: Arc::new(assembled),
            control_plane,
            engines,
            run,
        })
    }
}

/// The host of a process, before its control plane listens.
pub(crate) struct Assembled {
    pub(crate) host: Arc<gaslightmq_host::Host<WorkspaceStores>>,
    control_plane: Option<ControlServerConfiguration>,
    /// What `gaslight.yaml` of the workspace sets in the proxy of an environment, or nothing without a workspace.
    engines: EngineSettings,
    run: RunId,
}

impl Assembled {
    /// Starts the control plane in front of the host, when the program asked for one.
    /// A control plane that does not start stops every environment that runs.
    pub(crate) async fn serve(self) -> Result<Host, HostStartError> {
        let Self {
            host,
            control_plane,
            engines,
            run,
        } = self;
        let control = match control_plane {
            Some(configuration) => match ControlServer::start(configuration, Arc::clone(&host)).await {
                Ok(server) => {
                    let client = ControlClient::new(ControlClientConfiguration::new(reached_on(server.address())));
                    Some(ControlPlane { server, client })
                }
                Err(error) => {
                    host.stop_all().await;
                    return Err(HostStartError::ControlPlaneNotStarted { error });
                }
            },
            None => None,
        };
        Ok(Host {
            running: host,
            control,
            engines,
            run,
        })
    }
}

/// Where a client of this process reaches a control plane that listens on `listen`: a control plane that listens on
/// every address is reached on the loopback.
fn reached_on(listen: SocketAddr) -> ControlPlaneAddress {
    let reached = match listen.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(reached, listen.port()).into()
}

/// A run ID from the randomness of the system.
fn random_run() -> Result<RunId, HostStartError> {
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|error| HostStartError::NoRandomness {
        reason: error.to_string(),
    })?;
    Ok(RunId::from_random_bits(u128::from_be_bytes(random)))
}

/// The lies of the build: those that every build tells, and one for each crate of a lie kind that the build has.
fn lies() -> Lies {
    let lies = Lies::of_every_build();
    #[cfg(feature = "refusal")]
    let lies = lies
        .with(gaslightmq_lie_refusal::Refusal)
        .expect("no build tells the refusal without its crate");
    lies
}
