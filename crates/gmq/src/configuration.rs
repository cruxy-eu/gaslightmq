//! What a process of `gmq` is configured with: the flags, the variables, the environments and `gaslight.yaml`,
//! put together.
//!
//! A setting can come from several places, and the first one that sets it wins:
//! a flag, its variable, the environment it belongs to, `gaslight.yaml`, and the built-in default.
//! The parser of the command line puts a flag before its variable, so both arrive here as one value.
//! The built-in defaults are those of whoever is configured with the setting, and nothing here repeats them.
//!
//! | Type | Holds |
//! |---|---|
//! | [`WorkspaceConfiguration`] | Whether the stores of the workspace write back, and where its recordings are and how they are written and read. |
//! | [`StartConfiguration`] | The environments of the start, what the host runs each with, and what the control server is configured with. |

use std::path::{Path, PathBuf};

use gaslightmq_control_api::scenario::ScenarioName;
use gaslightmq_control_api::trigger::Seed;
use gaslightmq_control_server::{ControlServerConfiguration, PingInterval};
use gaslightmq_definition_api::WriteBack;
use gaslightmq_engine::{ReadingConfiguration, RecorderConfiguration};
use gaslightmq_environment::{
    AdvertisedListeners, BrokerListeners, ByteSize, Environment, EnvironmentName, HostName, Instances, ListenAddress,
    Listeners, ProxyDefinition, RecordingCodec, RecordingSettings, ServerAddress, Upstream, WorkspaceSettings,
};
use gaslightmq_host::{EnvironmentConfiguration, HostConfiguration};
use gaslightmq_recording_compression::{Compression, ZstandardLevel};
use gaslightmq_recording_segments::SegmentConfiguration;
use gaslightmq_recording_segments_fs::FileConfiguration;
use gaslightmq_workspace_fs::{Access, ScratchFiles};

use crate::advertised::AdvertisedListenersFlag;
use crate::cli::{ControlPlaneFlags, EnvironmentFlags, ReachedFlags, WorkspaceFlags};
use crate::error::StartError;

/// The name of an environment without a file in front of a real cluster, until `--name` says another.
const PROXY: &str = "proxy";

/// The bootstrap listener of an environment without a file, until `--listen` says another.
const LISTEN: &str = "0.0.0.0:9092";

/// The broker listeners of an environment without a file, until `--brokers` says others.
const BROKERS: &str = "0.0.0.0:19092-19191";

/// The host that clients see in Metadata for an environment without a file, until `--advertise` says another.
const ADVERTISE: &str = "localhost";

/// `recordings.directory`, below the directory of the workspace, until `gaslight.yaml` says another.
const RECORDINGS_DIRECTORY: &str = "recordings";

/// What the files of a workspace are opened with: whether its stores write back, and its recordings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkspaceConfiguration {
    /// Whether the stores write back, and when: `--read-only`, or `--write-back`, or `write_back` of `gaslight.yaml`,
    /// or each change.
    pub(crate) access: Access,
    /// Where the recordings are, and how they are written and read.
    pub(crate) recordings: RecordingsConfiguration,
    /// The scratch files that keep the live rules of every environment, or `None` for a read-only workspace, whose
    /// live rules live in memory alone.
    pub(crate) scratch: Option<ScratchFiles>,
}

impl WorkspaceConfiguration {
    /// The configuration of the workspace in `directory`, as the flags and its `gaslight.yaml` say.
    ///
    /// # Errors
    ///
    /// [`StartError::InvalidSetting`] when a setting of `recordings` holds a value that a recording does not take.
    pub(crate) fn new(
        directory: &Path,
        flags: &WorkspaceFlags,
        settings: &WorkspaceSettings,
    ) -> Result<Self, StartError> {
        let access = if flags.read_only {
            Access::ReadOnly
        } else {
            match flags.write_back.map(WriteBack::from).or(settings.write_back) {
                None | Some(WriteBack::EachChange) => Access::ReadWrite,
                Some(WriteBack::OnSave) => Access::WriteOnSave,
            }
        };
        let scratch = (access != Access::ReadOnly).then(|| ScratchFiles::in_workspace(directory));
        Ok(Self {
            access,
            recordings: RecordingsConfiguration::new(directory, &settings.recordings)?,
            scratch,
        })
    }
}

/// The recordings of a workspace: where they are, and how they are written and read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecordingsConfiguration {
    /// The directory of the recordings: `recordings.directory` below the directory of the workspace.
    pub(crate) directory: PathBuf,
    /// The segment layout.
    pub(crate) segments: SegmentConfiguration,
    /// The backing on files of the layout.
    pub(crate) files: FileConfiguration,
    /// How the recordings are read for the control plane.
    pub(crate) reading: ReadingConfiguration,
}

impl RecordingsConfiguration {
    /// The recordings of the workspace in `workspace`, as `recordings` of its `gaslight.yaml` says.
    fn new(workspace: &Path, settings: &RecordingSettings) -> Result<Self, StartError> {
        let directory = workspace.join(
            settings
                .directory
                .clone()
                .unwrap_or_else(|| PathBuf::from(RECORDINGS_DIRECTORY)),
        );

        let mut segments = SegmentConfiguration::new();
        segments.compression = compression(settings)?;
        set_bytes(&mut segments.block_size, settings.block_size);
        set_bytes(&mut segments.span_size, settings.span_size);
        set_bytes(&mut segments.segment_size, settings.segment_size);
        set_bytes(&mut segments.index_size, settings.index_size);
        if let Some(values) = settings.summary_values {
            segments.summary_values = values;
        }
        set_bytes(&mut segments.reader_memory, settings.reader_memory);
        set_bytes(&mut segments.all_readers_memory, settings.all_readers_memory);

        let mut files = FileConfiguration::new();
        if let Some(size) = settings.read_size {
            files.read_size = usize::try_from(size.bytes())
                .map_err(|_| invalid("recordings.read_size", &"more bytes than one read of this system holds"))?;
        }
        set_bytes(&mut files.read_ahead, settings.read_ahead);

        let mut reading = ReadingConfiguration::new();
        if let Some(open) = settings.open_recordings {
            reading.open_recordings = open;
        }
        if let Some(calls) = settings.query_calls {
            reading.query_calls = calls;
        }
        Ok(Self {
            directory,
            segments,
            files,
            reading,
        })
    }
}

/// What a start runs: its environments, what the host runs each with, and what the control server is configured with.
///
/// `gmq` hands the host and the control server their configuration as one value each, and neither reads a flag, a
/// variable or a file of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartConfiguration {
    /// The environments of the start, in its order, reached where the flags say.
    pub(crate) environments: Vec<Environment>,
    /// What the host is configured with: what holds for every environment it runs.
    pub(crate) host: HostConfiguration,
    /// What the host runs each environment with, in the same order.
    pub(crate) configurations: Vec<EnvironmentConfiguration>,
    /// What the control server is configured with, or `None` for a process without one.
    pub(crate) control: Option<ControlServerConfiguration>,
}

/// The environments of a start, and the flags and the settings that configure them.
pub(crate) struct Starting<'a> {
    /// The environments of the start: saved ones, or the one that the flags describe.
    pub(crate) environments: Vec<Environment>,
    /// The flags of one environment.
    pub(crate) flags: &'a EnvironmentFlags,
    /// The scenario that the start activates, which needs one environment.
    pub(crate) scenario: Option<&'a ScenarioName>,
    /// The flags of the control plane.
    pub(crate) control: &'a ControlPlaneFlags,
    /// The advertised listeners of `--advertised-listeners -`, once the standard input named them.
    pub(crate) from_the_input: Option<AdvertisedListeners>,
}

impl StartConfiguration {
    /// The configuration of a start: the flags win over the environments, and both over `gaslight.yaml`.
    ///
    /// # Errors
    ///
    /// - [`StartError::FlagOfOneEnvironment`] when the start has several environments, and a flag that sets something
    ///   of one: `--advertise`, `--advertised-listeners`, `--scenario` or `--record`.
    /// - [`StartError::Refused`] when the host refuses to run an environment.
    /// - [`StartError::InvalidSetting`] when a setting of `gaslight.yaml` holds a value that what it configures does
    ///   not take.
    pub(crate) fn new(started: Starting<'_>, settings: &WorkspaceSettings) -> Result<Self, StartError> {
        let Starting {
            environments,
            flags,
            scenario,
            control,
            from_the_input,
        } = started;
        one_environment(&environments, flags, scenario)?;
        let environments: Vec<Environment> = environments
            .into_iter()
            .map(|environment| reached(environment, &flags.reached, from_the_input.clone()))
            .collect();
        let configurations = environments
            .iter()
            .map(|environment| {
                let mut configuration =
                    EnvironmentConfiguration::new(environment).map_err(|error| StartError::Refused { error })?;
                if let Some(seed) = settings.seed {
                    configuration.engine.seed = Seed::new(seed);
                }
                configuration.engine.recorder = recorder(&settings.recordings);
                Ok(configuration)
            })
            .collect::<Result<Vec<_>, StartError>>()?;
        Ok(Self {
            environments,
            host: host(settings),
            configurations,
            control: control_server(control, settings)?,
        })
    }

    /// The environment that the flags describe, without a file: a proxy in front of the real cluster of
    /// `bootstrap`. Every property that no flag sets is its default.
    ///
    /// # Errors
    ///
    /// [`StartError::ListenersMeet`] when the bootstrap listener takes a port of the brokers.
    pub(crate) fn described(flags: &EnvironmentFlags, bootstrap: &ServerAddress) -> Result<Environment, StartError> {
        let name = flags.name.clone().unwrap_or_else(|| default(PROXY));
        let listen = flags.listen.unwrap_or_else(|| default::<ListenAddress>(LISTEN));
        let brokers = flags
            .brokers
            .clone()
            .unwrap_or_else(|| default::<BrokerListeners>(BROKERS));
        let listeners = Listeners::new(listen, brokers, default::<HostName>(ADVERTISE))
            .map_err(|error| StartError::ListenersMeet { error })?;
        Ok(Environment::new(
            name,
            Instances::ProxyInFrontOfCluster {
                proxy: ProxyDefinition::new(listeners),
                upstream: Upstream::new(bootstrap.clone()),
            },
        ))
    }

    /// The names of the saved environments that a start starts: those of the command, or `environments` of
    /// `gaslight.yaml` when it names none. `file` is the path of `gaslight.yaml`.
    ///
    /// # Errors
    ///
    /// [`StartError::NothingToStart`] when neither names one.
    pub(crate) fn saved_names(
        named: Vec<EnvironmentName>,
        settings: &WorkspaceSettings,
        file: &Path,
    ) -> Result<Vec<EnvironmentName>, StartError> {
        let chosen = if named.is_empty() {
            settings.environments.clone()
        } else {
            named
        };
        if chosen.is_empty() {
            return Err(StartError::NothingToStart {
                settings: file.to_path_buf(),
            });
        }
        Ok(chosen)
    }
}

/// A default of this module, which reads.
fn default<T: std::str::FromStr<Err: std::fmt::Debug>>(text: &str) -> T {
    text.parse().expect("a default of gmq reads")
}

/// The environment, reached where the flags say: `--advertise` and `--advertised-listeners` win over what its file,
/// or the default, says. `from_the_input` holds the advertised listeners of `--advertised-listeners -`.
fn reached(environment: Environment, flags: &ReachedFlags, from_the_input: Option<AdvertisedListeners>) -> Environment {
    let environment = match &flags.advertise {
        Some(advertise) => environment.with_advertised_host(advertise.clone()),
        None => environment,
    };
    match (&flags.advertised_listeners, from_the_input) {
        (Some(AdvertisedListenersFlag::Given(advertised)), _) => {
            environment.with_advertised_listeners(advertised.clone())
        }
        (_, Some(advertised)) => environment.with_advertised_listeners(advertised),
        (Some(AdvertisedListenersFlag::FromTheInput) | None, None) => environment,
    }
}

/// Refuses a flag of one environment on a start of several.
fn one_environment(
    environments: &[Environment],
    flags: &EnvironmentFlags,
    scenario: Option<&ScenarioName>,
) -> Result<(), StartError> {
    if environments.len() <= 1 {
        return Ok(());
    }
    let mut given = flags.reached.given();
    if scenario.is_some() {
        given.push("--scenario");
    }
    if flags.record {
        given.push("--record");
    }
    match given.first() {
        None => Ok(()),
        Some(flag) => Err(StartError::FlagOfOneEnvironment {
            flag: (*flag).to_owned(),
            environments: environments
                .iter()
                .map(|environment| environment.name().clone())
                .collect(),
        }),
    }
}

/// What the host is configured with: `traffic.client_topics` of `gaslight.yaml`, and the default of every other
/// property.
fn host(settings: &WorkspaceSettings) -> HostConfiguration {
    let mut host = HostConfiguration::default();
    if let Some(topics) = settings.traffic.client_topics {
        host.traffic.client_topics = topics;
    }
    host
}

/// What the control server is configured with, or `None` for a process without one.
fn control_server(
    flags: &ControlPlaneFlags,
    settings: &WorkspaceSettings,
) -> Result<Option<ControlServerConfiguration>, StartError> {
    if flags.no_control {
        return Ok(None);
    }
    let control = &settings.control;
    let mut configuration = ControlServerConfiguration::default();
    if let Some(listen) = flags.control_listen.or(control.listen) {
        configuration.listen = listen;
    }
    if let Some(interval) = control.ping_interval {
        configuration.ping_interval =
            PingInterval::new(interval).map_err(|error| invalid("control.ping_interval", &error))?;
    }
    if let Some(grace) = control.presence_grace {
        configuration.presence_grace = grace;
    }
    Ok(Some(configuration))
}

/// What the recorder of every environment is configured with: `recordings.queue_*` and `recordings.commit_*`.
fn recorder(settings: &RecordingSettings) -> RecorderConfiguration {
    let mut recorder = RecorderConfiguration::new();
    if let Some(entries) = settings.queue_entries {
        recorder.queue_entries = entries;
    }
    set_bytes(&mut recorder.queue_size, settings.queue_size);
    if let Some(interval) = settings.commit_interval {
        recorder.commit_interval = interval;
    }
    set_bytes(&mut recorder.commit_size, settings.commit_size);
    recorder
}

/// The codec of a new recording, as `recordings.compression` and `recordings.compression_level` say.
fn compression(settings: &RecordingSettings) -> Result<Compression, StartError> {
    match (settings.compression, settings.compression_level) {
        (Some(RecordingCodec::None), Some(_)) => Err(invalid(
            "recordings.compression_level",
            &"the codec none has no level: leave it out, or name the codec zstd",
        )),
        (Some(RecordingCodec::None), None) => Ok(Compression::None),
        (Some(RecordingCodec::Zstandard) | None, level) => {
            let level = match level {
                Some(level) => {
                    ZstandardLevel::new(level).map_err(|error| invalid("recordings.compression_level", &error))?
                }
                None => ZstandardLevel::DEFAULT,
            };
            Ok(Compression::Zstandard { level })
        }
    }
}

/// Sets a number of bytes of a configuration to the size of a setting, when the setting names one.
fn set_bytes(bytes: &mut u64, size: Option<ByteSize>) {
    if let Some(size) = size {
        *bytes = size.bytes();
    }
}

/// A setting of `gaslight.yaml` whose value the configuration it sets does not take.
fn invalid(key: &str, reason: &impl ToString) -> StartError {
    StartError::InvalidSetting {
        key: key.to_owned(),
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use clap::Parser;
    use gaslightmq_control_api::clock::TimeSpan;
    use gaslightmq_definition_text::DefinitionText;

    use super::*;
    use crate::cli::{Command, Gmq, StartFlags};

    /// A cluster that the tests name, and that nothing reaches.
    const CLUSTER: &str = "kafka:9092";

    /// The directory of the workspace of the tests.
    const WORKSPACE: &str = "gaslight";

    /// Where the control plane listens, as a flag names it.
    const FLAG_CONTROL_LISTEN: &str = "127.0.0.1:7093";

    /// Where the control plane listens, as `gaslight.yaml` names it.
    const SETTINGS_CONTROL_LISTEN: &str = "127.0.0.1:7094";

    /// How often the control plane pings its clients, in seconds, as `gaslight.yaml` names it.
    const PING_INTERVAL_SECONDS: u64 = 5;

    /// How long a presence stays, in seconds, as `gaslight.yaml` names it.
    const PRESENCE_GRACE_SECONDS: u64 = 30;

    /// The host that clients see in Metadata, as a flag names it.
    const ADVERTISED_HOST: &str = "gaslight.local";

    /// The seed of every environment, as `gaslight.yaml` names it.
    const SEED: u64 = 1337;

    /// The entries that may wait for the recorder, as `gaslight.yaml` names it.
    const QUEUE_ENTRIES: u64 = 20;

    /// The level of Zstandard, as `gaslight.yaml` names it.
    const COMPRESSION_LEVEL: i32 = 9;

    /// The size of a data segment, in MiB, as `gaslight.yaml` names it.
    const SEGMENT_MIB: u64 = 64;

    /// The calls of one answer to a query, as `gaslight.yaml` names it.
    const QUERY_CALLS: usize = 10;

    /// The topics that the traffic keeps for each client, as `gaslight.yaml` names it.
    const CLIENT_TOPICS: usize = 20;

    /// The directory of the recordings below the workspace, as `gaslight.yaml` names it.
    const CAPTURES: &str = "captures";

    fn start(arguments: &[&str]) -> StartFlags {
        let gmq = Gmq::try_parse_from(["gmq", "start"].iter().chain(arguments)).expect("the flags of gmq start");
        let Command::Start(flags) = gmq.command else {
            panic!("gmq start starts");
        };
        flags
    }

    fn settings(yaml: &str) -> WorkspaceSettings {
        DefinitionText::new(yaml).read().expect("the settings of the test read")
    }

    fn address(text: &str) -> SocketAddr {
        text.parse().expect("an address of the test")
    }

    /// The environment that the flags of the start describe, in front of the cluster of the tests.
    fn described(flags: &StartFlags) -> Environment {
        StartConfiguration::described(&flags.environment, &CLUSTER.parse().expect("the cluster of the tests"))
            .expect("the defaults of an environment hold together")
    }

    /// The configuration of a start of `environments`, with the flags of `flags`.
    fn configured(
        flags: &StartFlags,
        environments: Vec<Environment>,
        settings: &WorkspaceSettings,
    ) -> Result<StartConfiguration, StartError> {
        StartConfiguration::new(
            Starting {
                environments,
                flags: &flags.environment,
                scenario: flags.scenario.as_ref(),
                control: &flags.process.control,
                from_the_input: None,
            },
            settings,
        )
    }

    #[test]
    fn an_environment_without_a_file_takes_the_default_of_every_property_that_no_flag_sets() {
        let environment = described(&start(&["--upstream", CLUSTER]));

        assert_eq!(environment.name().as_str(), PROXY);
        let listeners = environment.listeners();
        assert_eq!(listeners.bootstrap(), default::<ListenAddress>(LISTEN));
        assert_eq!(listeners.brokers(), &default::<BrokerListeners>(BROKERS));
        assert_eq!(listeners.advertised_host(), &default::<HostName>(ADVERTISE));
        assert!(listeners.advertised_listeners().is_empty());
    }

    #[test]
    fn a_flag_wins_over_the_file_of_the_environment_and_over_gaslight_yaml() -> Result<(), StartError> {
        let flags = start(&[
            "--upstream",
            CLUSTER,
            "--advertise",
            ADVERTISED_HOST,
            "--control-listen",
            FLAG_CONTROL_LISTEN,
            "--workspace",
            WORKSPACE,
            "--write-back",
            "each-change",
        ]);
        let gaslight_yaml = settings(&format!(
            "write_back: on-save\ncontrol: {{ listen: {SETTINGS_CONTROL_LISTEN} }}\n"
        ));

        let configuration = configured(&flags, vec![described(&flags)], &gaslight_yaml)?;
        let workspace = WorkspaceConfiguration::new(Path::new(WORKSPACE), &flags.process.workspace, &gaslight_yaml)?;

        assert_eq!(
            configuration.environments[0].listeners().advertised_host(),
            ADVERTISED_HOST
        );
        assert_eq!(
            configuration.control.map(|control| control.listen),
            Some(address(FLAG_CONTROL_LISTEN))
        );
        assert_eq!(workspace.access, Access::ReadWrite);
        Ok(())
    }

    #[test]
    fn gaslight_yaml_wins_over_the_default() -> Result<(), StartError> {
        let flags = start(&["--upstream", CLUSTER, "--workspace", WORKSPACE]);
        let gaslight_yaml = settings(&format!(
            "write_back: on-save\n\
             control: {{ listen: {SETTINGS_CONTROL_LISTEN}, ping_interval: {PING_INTERVAL_SECONDS}s, \
             presence_grace: {PRESENCE_GRACE_SECONDS}s }}\n"
        ));

        let configuration = configured(&flags, vec![described(&flags)], &gaslight_yaml)?;
        let workspace = WorkspaceConfiguration::new(Path::new(WORKSPACE), &flags.process.workspace, &gaslight_yaml)?;

        let control = configuration.control.expect("a process with a control plane");
        assert_eq!(control.listen, address(SETTINGS_CONTROL_LISTEN));
        assert_eq!(control.ping_interval.span(), TimeSpan::from_secs(PING_INTERVAL_SECONDS));
        assert_eq!(control.presence_grace, TimeSpan::from_secs(PRESENCE_GRACE_SECONDS));
        assert_eq!(workspace.access, Access::WriteOnSave);

        let nothing = WorkspaceSettings::default();
        let configuration = configured(&flags, vec![described(&flags)], &nothing)?;
        let workspace = WorkspaceConfiguration::new(Path::new(WORKSPACE), &flags.process.workspace, &nothing)?;
        assert_eq!(configuration.control, Some(ControlServerConfiguration::default()));
        assert_eq!(workspace.access, Access::ReadWrite);
        Ok(())
    }

    #[test]
    fn a_read_only_workspace_writes_nothing_whatever_gaslight_yaml_says() -> Result<(), StartError> {
        let flags = start(&["--workspace", WORKSPACE, "--read-only"]);

        let workspace = WorkspaceConfiguration::new(
            Path::new(WORKSPACE),
            &flags.process.workspace,
            &settings("write_back: on-save\n"),
        )?;

        assert_eq!(workspace.access, Access::ReadOnly);
        // A read-only workspace keeps its live rules in memory alone: no scratch file.
        assert_eq!(workspace.scratch, None);
        Ok(())
    }

    #[test]
    fn a_workspace_that_takes_writes_keeps_the_live_rules_in_its_scratch_files() -> Result<(), StartError> {
        for flags in [
            start(&["--workspace", WORKSPACE]),
            start(&["--workspace", WORKSPACE, "--write-back", "on-save"]),
        ] {
            let workspace = WorkspaceConfiguration::new(
                Path::new(WORKSPACE),
                &flags.process.workspace,
                &WorkspaceSettings::default(),
            )?;

            assert_eq!(workspace.scratch, Some(ScratchFiles::in_workspace(WORKSPACE)));
        }
        Ok(())
    }

    #[test]
    fn the_topics_of_each_client_come_from_gaslight_yaml_or_the_default() -> Result<(), StartError> {
        let flags = start(&["--upstream", CLUSTER]);
        let gaslight_yaml = settings(&format!("traffic:\n  client_topics: {CLIENT_TOPICS}\n"));

        let configuration = configured(&flags, vec![described(&flags)], &gaslight_yaml)?;
        assert_eq!(configuration.host.traffic.client_topics, CLIENT_TOPICS);

        let nothing = configured(&flags, vec![described(&flags)], &WorkspaceSettings::default())?;
        assert_eq!(nothing.host, HostConfiguration::default());
        Ok(())
    }

    #[test]
    fn a_process_without_a_control_plane_has_none_whatever_gaslight_yaml_says() -> Result<(), StartError> {
        let flags = start(&["--upstream", CLUSTER, "--no-control"]);
        let gaslight_yaml = settings(&format!("control: {{ listen: {SETTINGS_CONTROL_LISTEN} }}\n"));

        let configuration = configured(&flags, vec![described(&flags)], &gaslight_yaml)?;

        assert_eq!(configuration.control, None);
        Ok(())
    }

    #[test]
    fn a_start_without_names_starts_the_environments_of_gaslight_yaml() -> Result<(), StartError> {
        let file = Path::new(WORKSPACE).join("gaslight.yaml");
        let gaslight_yaml = settings("environments: [staging-proxy, orders-sim]\n");
        let checkout: EnvironmentName = "checkout-test".parse().expect("an environment name");

        let names = StartConfiguration::saved_names(Vec::new(), &gaslight_yaml, &file)?;
        assert_eq!(names, ["staging-proxy", "orders-sim"]);

        let of_the_command = StartConfiguration::saved_names(vec![checkout.clone()], &gaslight_yaml, &file)?;
        assert_eq!(of_the_command, [checkout]);

        let error = StartConfiguration::saved_names(Vec::new(), &WorkspaceSettings::default(), &file)
            .expect_err("nothing names an environment");
        assert_eq!(
            error.to_string(),
            "nothing to start: name the saved environments to start, as `gmq start <environment>…`, or what stands \
             behind the proxy, as `gmq start --upstream <cluster>`; `environments` of gaslight/gaslight.yaml names \
             none"
        );
        Ok(())
    }

    #[test]
    fn a_flag_of_one_environment_is_refused_on_a_start_of_several() -> Result<(), StartError> {
        let flags = start(&["staging-proxy", "orders-proxy", "--advertise", ADVERTISED_HOST]);
        let staging = described(&start(&["--upstream", CLUSTER]));
        let orders = described(&start(&[
            "--upstream",
            CLUSTER,
            "--name",
            "orders-proxy",
            "--listen",
            "0.0.0.0:9093",
        ]));

        let error = configured(&flags, vec![staging.clone(), orders], &WorkspaceSettings::default())
            .expect_err("--advertise needs one environment");

        assert_eq!(
            error.to_string(),
            "--advertise sets something of one environment, and the start has 2: \"proxy\", \"orders-proxy\""
        );
        configured(&flags, vec![staging], &WorkspaceSettings::default())?;
        Ok(())
    }

    #[test]
    fn the_settings_of_the_recordings_reach_the_recorder_and_the_layout() -> Result<(), StartError> {
        let flags = start(&["--upstream", CLUSTER, "--workspace", WORKSPACE]);
        let gaslight_yaml = settings(&format!(
            "seed: {SEED}\n\
             recordings:\n  directory: {CAPTURES}\n  queue_entries: {QUEUE_ENTRIES}\n  \
             compression: zstd\n  compression_level: {COMPRESSION_LEVEL}\n  segment_size: {SEGMENT_MIB}MiB\n  \
             query_calls: {QUERY_CALLS}\n"
        ));

        let configuration = configured(&flags, vec![described(&flags)], &gaslight_yaml)?;
        let workspace = WorkspaceConfiguration::new(Path::new(WORKSPACE), &flags.process.workspace, &gaslight_yaml)?;

        let engine = &configuration.configurations[0].engine;
        assert_eq!(engine.seed, Seed::new(SEED));
        assert_eq!(engine.recorder.queue_entries, QUEUE_ENTRIES);
        assert_eq!(engine.recorder.queue_size, RecorderConfiguration::new().queue_size);
        let recordings = workspace.recordings;
        assert_eq!(recordings.directory, Path::new(WORKSPACE).join(CAPTURES));
        assert_eq!(
            recordings.segments.compression,
            Compression::Zstandard {
                level: ZstandardLevel::new(COMPRESSION_LEVEL).expect("a level of Zstandard")
            }
        );
        assert_eq!(recordings.segments.segment_size, SEGMENT_MIB << 20);
        assert_eq!(recordings.segments.block_size, SegmentConfiguration::new().block_size);
        assert_eq!(recordings.reading.query_calls, QUERY_CALLS);

        let nothing = WorkspaceConfiguration::new(
            Path::new(WORKSPACE),
            &flags.process.workspace,
            &WorkspaceSettings::default(),
        )?;
        assert_eq!(
            nothing.recordings.directory,
            Path::new(WORKSPACE).join(RECORDINGS_DIRECTORY)
        );
        assert_eq!(nothing.recordings.segments, SegmentConfiguration::new());
        Ok(())
    }

    #[test]
    fn a_level_for_no_codec_is_refused() {
        let flags = start(&["--workspace", WORKSPACE]);
        let gaslight_yaml = settings(&format!(
            "recordings: {{ compression: none, compression_level: {COMPRESSION_LEVEL} }}\n"
        ));

        let error = WorkspaceConfiguration::new(Path::new(WORKSPACE), &flags.process.workspace, &gaslight_yaml)
            .expect_err("the codec none has no level");

        assert_eq!(
            error.to_string(),
            "recordings.compression_level of gaslight.yaml: the codec none has no level: leave it out, or name the \
             codec zstd"
        );
    }
}
