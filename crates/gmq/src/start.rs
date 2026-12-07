//! `gmq start` and `gmq run`: the environments of a process, with the control plane and the UI in front of them.

use std::path::PathBuf;
use std::sync::Arc;

use gaslightmq_control_api::journal::ChangeSurface;
use gaslightmq_control_api::scenario::{Mode, ScenarioName, ScenarioPosition};
use gaslightmq_control_server::{ControlServer, ControlServerConfiguration};
use gaslightmq_definition_api::Store;
use gaslightmq_engine::Recordings;
use gaslightmq_environment::{AdvertisedListeners, Environment, EnvironmentSet, Instances, WorkspaceSettings};
use gaslightmq_host::{EnvironmentConfiguration, Host, HostChange, HostChangesError, RunId};
use gaslightmq_lie_api::Lies;
use gaslightmq_recording_segments::SegmentStorage;
use gaslightmq_recording_segments_fs::FileBacking;
use gaslightmq_workspace::{MemoryContext, Stores, WorkspaceContext};
use gaslightmq_workspace_fs::{FileContext, FileStores, SettingsFile};
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::advertised::AdvertisedListenersFlag;
use crate::cli::{Behind, EnvironmentFlags, ProcessFlags, RunFlags, Start, StartFlags};
use crate::configuration::{StartConfiguration, Starting, WorkspaceConfiguration};
use crate::error::StartError;
use crate::report::{Ended, Holding, Running, RunningEnvironment, Step};
use crate::scratch::WorkspaceScratch;
use crate::stop::StopSignals;

/// Runs the environments that the flags start, until a signal stops them.
///
/// # Errors
///
/// [`StartError`] when something did not start. Nothing runs then.
pub(crate) async fn start(flags: StartFlags) -> Result<(), StartError> {
    let start = flags.start();
    let launch = Launch {
        start,
        environment: &flags.environment,
        scenario: flags.scenario.clone(),
        process: &flags.process,
        ending: Ending::Signal,
    };
    launch.run().await
}

/// Runs one environment with the scenario of the flags, until the scenario ends or a signal stops it.
///
/// # Errors
///
/// [`StartError`] when something did not start, the scenario among them. Nothing runs then.
pub(crate) async fn run(flags: RunFlags) -> Result<(), StartError> {
    let start = flags.start();
    let launch = Launch {
        start,
        environment: &flags.flags,
        scenario: Some(flags.scenario.clone()),
        process: &flags.process,
        ending: Ending::Scenario,
    };
    launch.run().await
}

/// What ends a process that runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// A signal: `gmq start`.
    Signal,
    /// A Sequence that ran its last step, or a signal: `gmq run`, which runs one environment.
    Scenario,
}

/// A start of `gmq`, with the flags it reads.
struct Launch<'a> {
    start: Start,
    environment: &'a EnvironmentFlags,
    scenario: Option<ScenarioName>,
    process: &'a ProcessFlags,
    ending: Ending,
}

impl Launch<'_> {
    /// Reads the settings and the files of the workspace, when the start has one, and runs the environments over
    /// them.
    ///
    /// The workspace is the directory of `--workspace`, or the directory that the command runs in when the start
    /// names something of a workspace: a saved environment, the world of a broker or a scenario. A start that names
    /// nothing of one, such as `--upstream` or `--simulated` alone, keeps every definition and every recording in
    /// memory: it writes nothing in the directory that someone starts it in.
    async fn run(self) -> Result<(), StartError> {
        // The input names the advertised listeners before anything starts: the ports of a container are published
        // only once it runs.
        let from_the_input = match self.environment.reached.advertised_listeners {
            Some(AdvertisedListenersFlag::FromTheInput) => Some(advertised_of_the_input().await?),
            _ => None,
        };
        let names_something = self.start.names_a_definition() || self.scenario.is_some();
        let here = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let Some(directory) = self.process.workspace.directory(names_something, &here) else {
            let settings = WorkspaceSettings::default();
            let kept = Kept {
                recordings: None,
                scratch: None,
            };
            return self
                .serve(MemoryContext::new(), kept, Holding::Memory, &settings, from_the_input)
                .await;
        };

        let settings =
            SettingsFile::in_workspace(&directory)
                .read()
                .await
                .map_err(|error| StartError::SettingsUnreadable {
                    directory: directory.clone(),
                    error,
                })?;
        let WorkspaceConfiguration {
            access,
            recordings,
            scratch,
        } = WorkspaceConfiguration::new(&directory, &self.process.workspace, &settings)?;
        let stores =
            FileStores::open(directory.clone(), access)
                .await
                .map_err(|error| StartError::WorkspaceUnreadable {
                    directory: directory.clone(),
                    error,
                })?;
        let holding = Holding::Files {
            directory,
            access,
            recordings: recordings.directory.clone(),
        };
        let backing = FileBacking::new(recordings.directory, recordings.files);
        let storage =
            Recordings::with_configuration(SegmentStorage::new(backing, recordings.segments), recordings.reading);
        let kept = Kept {
            recordings: Some(storage),
            scratch: scratch.map(WorkspaceScratch::new),
        };
        self.serve(FileContext::new(stores), kept, holding, &settings, from_the_input)
            .await
    }

    /// Starts the environments of the start over the stores of `context`, with their recordings and their live
    /// rules where `kept` says, and the control plane in front of them, and stops everything once the start ends.
    async fn serve<C: WorkspaceContext + 'static>(
        self,
        context: C,
        kept: Kept,
        holding: Holding,
        settings: &WorkspaceSettings,
        from_the_input: Option<AdvertisedListeners>,
    ) -> Result<(), StartError> {
        let environments = self.environments(&context, &holding, settings).await?;
        let StartConfiguration {
            environments,
            host,
            configurations,
            control,
        } = StartConfiguration::new(
            Starting {
                environments,
                flags: self.environment,
                scenario: self.scenario.as_ref(),
                control: &self.process.control,
                from_the_input,
            },
            settings,
        )?;

        let run = random_run()?;
        let signals = StopSignals::listen()?;
        let host = Host::new(host, context, lies(), run);
        // Without a workspace, the host keeps its recordings in memory.
        let host = match kept.recordings {
            Some(recordings) => host.with_recordings(recordings),
            None => host,
        };
        // Without a workspace that it may write, the host keeps its live rules in memory alone.
        let host = Arc::new(match kept.scratch {
            Some(scratch) => host.with_scratch(scratch),
            None => host,
        });
        // The changes from before the scenario activates, so that `gmq run` misses no step of it.
        let mut changes = host.changes();
        let started = match self.start_all(&host, configurations, control).await {
            Ok(started) => started,
            Err(error) => {
                host.stop_all().await;
                return Err(error);
            }
        };
        let Started {
            server,
            scenario,
            recording,
        } = started;

        let running = Running {
            run,
            holding,
            environments: environments
                .iter()
                .map(|environment| {
                    let position = scenario.as_ref().map(|(position, _)| position.clone());
                    running_environment(&host, environment, position, recording.clone())
                })
                .collect(),
            control: server.as_ref().map(ControlServer::address),
        };
        println!("{running}");

        match (self.ending, &environments[..]) {
            (Ending::Scenario, [environment]) => {
                let (scenario, mode) = scenario.expect("a run activates its scenario");
                tokio::select! {
                    () = signals.wait() => {}
                    () = follow(&host, &mut changes, environment, scenario, mode) => {}
                }
            }
            _ => signals.wait().await,
        }
        // The control plane stops first, so nobody starts an environment that is about to stop.
        if let Some(server) = server {
            server.stop().await;
        }
        host.stop_all().await;
        Ok(())
    }

    /// The environments that the start starts: the saved environments of its names, or of `gaslight.yaml`, or the
    /// one environment that its flags describe.
    async fn environments<C: WorkspaceContext>(
        &self,
        context: &C,
        holding: &Holding,
        settings: &WorkspaceSettings,
    ) -> Result<Vec<Environment>, StartError> {
        let store = context.stores().environments();
        match &self.start {
            Start::Described { behind } => {
                let environment = StartConfiguration::described(self.environment, behind)?;
                // The environment of the flags is no definition of the workspace, so the workspace holds none of its
                // name.
                if store
                    .get(environment.name())
                    .await
                    .map_err(|error| unread(&error))?
                    .is_some()
                {
                    return Err(StartError::NameTaken {
                        name: environment.name().clone(),
                    });
                }
                Ok(vec![environment])
            }
            Start::Saved { names } => {
                let file = match holding {
                    Holding::Files { directory, .. } => directory.join(SettingsFile::NAME),
                    Holding::Memory => PathBuf::from(SettingsFile::NAME),
                };
                let names = StartConfiguration::saved_names(names.clone(), settings, &file)?;
                if self.ending == Ending::Scenario && names.len() > 1 {
                    return Err(StartError::OneToRun { environments: names });
                }
                let mut saved = Vec::with_capacity(names.len());
                for name in &names {
                    // A name that the start gives twice is one environment.
                    if saved.iter().any(|environment: &Environment| environment.name() == name) {
                        continue;
                    }
                    let environment = store
                        .get(name)
                        .await
                        .map_err(|error| unread(&error))?
                        .ok_or_else(|| StartError::UnknownEnvironment { name: name.clone() })?;
                    saved.push(environment);
                }
                let saved = EnvironmentSet::new(saved).map_err(|error| StartError::EnvironmentsMeet { error })?;
                let together = saved
                    .to_start(&names)
                    .map_err(|error| StartError::EnvironmentsMeet { error })?;
                Ok(together.into_iter().cloned().collect())
            }
        }
    }

    /// Starts every environment, the control plane in front of them, the scenario and the recording, in that order.
    /// Whoever calls it stops the host when it fails.
    async fn start_all<C: WorkspaceContext + 'static>(
        &self,
        host: &Arc<Host<C>>,
        configurations: Vec<EnvironmentConfiguration>,
        control: Option<ControlServerConfiguration>,
    ) -> Result<Started, StartError> {
        let names: Vec<_> = configurations
            .iter()
            .map(|configuration| configuration.name().clone())
            .collect();
        // The environments of the start are the ones that the process is healthy with.
        host.start_with(configurations)
            .await
            .map_err(|error| StartError::ProxyNotStarted { error })?;
        // One environment at most takes a scenario or a recording: `one_environment` refused the others.
        let mut scenario = None;
        let mut recording = None;
        if let [name] = &names[..] {
            if let Some(activated) = &self.scenario {
                host.activate_scenario(name, activated, None, ChangeSurface::Cli)
                    .await
                    .map_err(|error| StartError::ScenarioNotActivated { error })?;
                let position = host.scenario_of(name).expect("the environment runs").active;
                let mode = mode_of(host, activated).await?;
                scenario = position.map(|position| (position, mode));
            }
            if self.environment.record {
                let id = host
                    .start_recording(name, None, ChangeSurface::Cli)
                    .await
                    .map_err(|error| StartError::RecordingNotStarted { error })?;
                recording = Some(id);
            }
        }
        let server = match control {
            Some(configuration) => Some(
                ControlServer::start(configuration, Arc::clone(host))
                    .await
                    .map_err(|error| StartError::ControlPlaneNotStarted { error })?,
            ),
            None => None,
        };
        Ok(Started {
            server,
            scenario,
            recording,
        })
    }
}

/// Where the host of a start keeps its recordings and its live rules: in the files of the workspace, or in memory
/// when it is handed none.
struct Kept {
    recordings: Option<Recordings>,
    scratch: Option<WorkspaceScratch>,
}

/// What a start started next to its environments.
struct Started {
    server: Option<ControlServer>,
    /// Where the scenario that the start activated stands, and its mode.
    scenario: Option<(ScenarioPosition, Mode)>,
    recording: Option<gaslightmq_control_api::journal::RecordingId>,
}

/// An environment that runs, with what stands behind its proxy and where it listens, for the lines of the start.
fn running_environment<C: WorkspaceContext>(
    host: &Host<C>,
    environment: &Environment,
    scenario: Option<ScenarioPosition>,
    recording: Option<gaslightmq_control_api::journal::RecordingId>,
) -> RunningEnvironment {
    let name = environment.name();
    let endpoints = host
        .endpoints(name)
        .expect("the environment runs")
        .into_iter()
        .filter_map(|endpoint| {
            let address = host.address_of(name, endpoint).expect("the environment runs");
            address.map(|address| (endpoint, address))
        })
        .collect();
    let behind = match environment.instances() {
        Instances::ProxyInFrontOfCluster { upstream, .. } => Behind::Cluster {
            bootstrap: upstream.bootstrap().clone(),
        },
        Instances::ProxyInFrontOfBroker { broker, .. } => Behind::Broker {
            world: broker.world().cloned(),
        },
    };
    RunningEnvironment {
        name: name.clone(),
        behind,
        endpoints,
        schema_registry: host.registry_address(name).expect("the environment runs"),
        scenario,
        recording,
    }
}

/// The mode of the scenario of that name, as the workspace holds it.
async fn mode_of<C: WorkspaceContext>(host: &Host<C>, scenario: &ScenarioName) -> Result<Mode, StartError> {
    let workspace = host.workspace().await;
    let definition =
        workspace
            .stores()
            .scenarios()
            .get(scenario)
            .await
            .map_err(|error| StartError::WorkspaceNotRead {
                reason: error.to_string(),
            })?;
    // The scenario activated, so the workspace has it: someone deleted it since, and it runs as it was.
    Ok(definition.map_or(Mode::Live, |definition| definition.mode().clone()))
}

/// Prints each step of the scenario of the environment as it starts, and returns once a Sequence ran its last step.
/// A scenario of another mode has no end, and this never returns for it.
async fn follow<C: WorkspaceContext>(
    host: &Host<C>,
    changes: &mut gaslightmq_host::HostChanges,
    environment: &Environment,
    mut position: ScenarioPosition,
    mode: Mode,
) {
    let name = environment.name();
    let is_sequence = matches!(mode, Mode::Sequence(_));
    loop {
        if is_sequence && position.step.is_none() {
            println!("{}", Ended(&position.scenario));
            return;
        }
        match changes.next().await {
            Ok(HostChange::ScenarioChanged { environment }) if environment == *name => {}
            Ok(_) => continue,
            // The changes that were missed may hold a step: ask where the scenario stands.
            Err(HostChangesError::Missed { .. }) => {}
            Err(HostChangesError::HostGone) => return std::future::pending().await,
        }
        let Ok(scenario) = host.scenario_of(name) else {
            return std::future::pending().await;
        };
        match scenario.active {
            Some(now) if now != position => {
                if now.step.is_some() {
                    println!("{}", Step(&now));
                }
                position = now;
            }
            Some(_) => {}
            // Someone deactivated the scenario: it runs no more steps, and the process runs until a signal stops it.
            None => return std::future::pending().await,
        }
    }
}

/// The definitions of the workspace could not be read: what the store said.
fn unread(error: &impl ToString) -> StartError {
    StartError::WorkspaceNotRead {
        reason: error.to_string(),
    }
}

/// The advertised listeners that the first line of the standard input names.
async fn advertised_of_the_input() -> Result<AdvertisedListeners, StartError> {
    let mut line = String::new();
    let read = BufReader::new(tokio::io::stdin())
        .read_line(&mut line)
        .await
        .map_err(|error| StartError::AdvertisedListenersUnread {
            reason: error.to_string(),
        })?;
    if read == 0 {
        return Err(StartError::AdvertisedListenersUnread {
            reason: "it ended before its first line".to_owned(),
        });
    }
    line.trim()
        .parse()
        .map_err(|error| StartError::InvalidAdvertisedListeners { error })
}

/// A run ID from the randomness of the system.
fn random_run() -> Result<RunId, StartError> {
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|error| StartError::NoRandomness {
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
