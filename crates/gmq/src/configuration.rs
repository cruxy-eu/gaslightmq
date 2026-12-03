//! What a process of `gmq` is configured with: the flags, the variables, the environments and `gaslight.yaml`,
//! put together.
//!
//! A setting can come from several places, and the first one that sets it wins:
//! a flag, its variable, the environment it belongs to, `gaslight.yaml`, and the built-in default.
//! The parser of the command line puts a flag before its variable, so both arrive here as one value.
//! The built-in defaults are those of whoever is configured with the setting, and nothing here repeats them.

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
use gaslightmq_host::EnvironmentConfiguration;
use gaslightmq_recording_compression::{Compression, ZstandardLevel};
use gaslightmq_recording_segments::SegmentConfiguration;
use gaslightmq_recording_segments_fs::FileConfiguration;
use gaslightmq_workspace_fs::Access;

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

/// The environment that the flags describe, without a file: a proxy in front of the real cluster of `bootstrap`.
/// Every property that no flag sets is its default.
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

/// A default of this module, which reads.
fn default<T: std::str::FromStr<Err: std::fmt::Debug>>(text: &str) -> T {
    text.parse().expect("a default of gmq reads")
}

/// The environment, reached where the flags say: `--advertise` and `--advertised-listeners` win over what its file,
/// or the default, says. `from_the_input` holds the advertised listeners of `--advertised-listeners -`.
pub(crate) fn reached(
    environment: Environment,
    flags: &ReachedFlags,
    from_the_input: Option<AdvertisedListeners>,
) -> Environment {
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

/// The flags of one environment that a start of several environments refuses: `--advertise`,
/// `--advertised-listeners`, `--scenario` and `--record`.
///
/// # Errors
///
/// [`StartError::FlagOfOneEnvironment`] when the start has more than one environment, and a flag of one is given.
pub(crate) fn one_environment(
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

/// The names of the saved environments that a start starts: those of the command, or `environments` of
/// `gaslight.yaml` when it names none.
///
/// # Errors
///
/// [`StartError::NothingToStart`] when neither names one. `settings` is the path of `gaslight.yaml`.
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

/// Whether the stores of the workspace write back, and when: `--read-only`, or `--write-back`, or `write_back` of
/// `gaslight.yaml`, or each change.
pub(crate) fn access(flags: &WorkspaceFlags, settings: &WorkspaceSettings) -> Access {
    if flags.read_only {
        return Access::ReadOnly;
    }
    match flags.write_back.map(WriteBack::from).or(settings.write_back) {
        None | Some(WriteBack::EachChange) => Access::ReadWrite,
        Some(WriteBack::OnSave) => Access::WriteOnSave,
    }
}

/// What the control server is configured with, or `None` for a process without one.
///
/// # Errors
///
/// [`StartError::InvalidSetting`] when a setting of `control` holds a value that the control plane does not take.
pub(crate) fn control(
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

/// What the host runs an environment with: what the environment says, and the seed and the recorder of
/// `gaslight.yaml`.
///
/// # Errors
///
/// - [`StartError::BrokerNotYet`] when the environment is a proxy in front of a broker.
/// - [`StartError::InvalidSetting`] when a size of `recordings` does not fit the recorder.
pub(crate) fn environment(
    environment: &Environment,
    settings: &WorkspaceSettings,
) -> Result<EnvironmentConfiguration, StartError> {
    let mut configuration =
        EnvironmentConfiguration::new(environment).map_err(|error| StartError::BrokerNotYet { error })?;
    if let Some(seed) = settings.seed {
        configuration.engine.seed = Seed::new(seed);
    }
    configuration.engine.recorder = recorder(&settings.recordings);
    Ok(configuration)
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
    ///
    /// # Errors
    ///
    /// [`StartError::InvalidSetting`] when a setting of `recordings` holds a value that a recording does not take.
    pub(crate) fn of(workspace: &Path, settings: &RecordingSettings) -> Result<Self, StartError> {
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
    use clap::Parser;
    use gaslightmq_control_api::clock::TimeSpan;

    use super::*;
    use crate::cli::{Command, Gmq, StartFlags};

    /// A cluster that the tests name, and that nothing reaches.
    const CLUSTER: &str = "kafka:9092";

    fn start(arguments: &[&str]) -> StartFlags {
        let gmq = Gmq::try_parse_from(["gmq", "start"].iter().chain(arguments)).unwrap();
        let Command::Start(flags) = gmq.command else {
            panic!("gmq start starts");
        };
        flags
    }

    fn settings(yaml: &str) -> WorkspaceSettings {
        gaslightmq_definition_text::DefinitionText::new(yaml).read().unwrap()
    }

    #[test]
    fn an_environment_without_a_file_takes_the_default_of_every_property_that_no_flag_sets() {
        let flags = start(&["--upstream", CLUSTER]);

        let environment = described(&flags.environment, &CLUSTER.parse().unwrap()).unwrap();

        assert_eq!(environment.name().as_str(), "proxy");
        let listeners = environment.listeners();
        assert_eq!(listeners.bootstrap(), "0.0.0.0:9092".parse().unwrap());
        assert_eq!(listeners.brokers(), &"0.0.0.0:19092-19191".parse().unwrap());
        assert_eq!(listeners.advertised_host(), &"localhost".parse::<HostName>().unwrap());
        assert!(listeners.advertised_listeners().is_empty());
        assert_eq!(
            environment.instances().upstream().map(Upstream::bootstrap),
            Some(&CLUSTER.parse().unwrap())
        );
    }

    #[test]
    fn a_flag_wins_over_the_file_of_the_environment_and_over_gaslight_yaml() {
        let flags = start(&[
            "--upstream",
            CLUSTER,
            "--advertise",
            "gaslight.local",
            "--advertised-listeners",
            "19092=localhost:55002",
            "--control-listen",
            "127.0.0.1:7093",
            "--workspace",
            "gaslight",
            "--write-back",
            "each-change",
        ]);
        let gaslight_yaml = settings("write_back: on-save\ncontrol: { listen: 127.0.0.1:7094 }\n");

        let environment = described(&flags.environment, &CLUSTER.parse().unwrap()).unwrap();
        let environment = reached(environment, &flags.environment.reached, None);

        assert_eq!(
            environment.listeners().advertised_host(),
            &"gaslight.local".parse::<HostName>().unwrap()
        );
        assert_eq!(
            environment.listeners().advertised_listeners(),
            &"19092=localhost:55002".parse().unwrap()
        );
        let configured = control(&flags.process.control, &gaslight_yaml).unwrap().unwrap();
        assert_eq!(
            configured.listen,
            "127.0.0.1:7093".parse::<std::net::SocketAddr>().unwrap()
        );
        assert_eq!(access(&flags.process.workspace, &gaslight_yaml), Access::ReadWrite);
    }

    #[test]
    fn gaslight_yaml_wins_over_the_default() {
        let flags = start(&["--workspace", "gaslight"]);
        let gaslight_yaml = settings(
            "write_back: on-save\n\
             control: { listen: 127.0.0.1:7094, ping_interval: 5s, presence_grace: 30s }\n",
        );

        assert_eq!(access(&flags.process.workspace, &gaslight_yaml), Access::WriteOnSave);
        let configured = control(&flags.process.control, &gaslight_yaml).unwrap().unwrap();
        assert_eq!(
            configured.listen,
            "127.0.0.1:7094".parse::<std::net::SocketAddr>().unwrap()
        );
        assert_eq!(configured.ping_interval.span(), TimeSpan::from_secs(5));
        assert_eq!(configured.presence_grace, TimeSpan::from_secs(30));

        let nothing = WorkspaceSettings::default();
        assert_eq!(access(&flags.process.workspace, &nothing), Access::ReadWrite);
        assert_eq!(
            control(&flags.process.control, &nothing).unwrap(),
            Some(ControlServerConfiguration::default())
        );
    }

    #[test]
    fn a_read_only_workspace_writes_nothing_whatever_gaslight_yaml_says() {
        let flags = start(&["--workspace", "gaslight", "--read-only"]);

        assert_eq!(
            access(&flags.process.workspace, &settings("write_back: on-save\n")),
            Access::ReadOnly
        );
    }

    #[test]
    fn a_process_without_a_control_plane_has_none_whatever_gaslight_yaml_says() {
        let flags = start(&["--upstream", CLUSTER, "--no-control"]);

        assert_eq!(
            control(
                &flags.process.control,
                &settings("control: { listen: 127.0.0.1:7094 }\n")
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn a_start_without_names_starts_the_environments_of_gaslight_yaml() {
        let file = Path::new("gaslight/gaslight.yaml");
        let gaslight_yaml = settings("environments: [staging-proxy, orders-sim]\n");

        let names = saved_names(Vec::new(), &gaslight_yaml, file).unwrap();
        assert_eq!(names, ["staging-proxy", "orders-sim"]);

        let of_the_command = saved_names(vec!["checkout-test".parse().unwrap()], &gaslight_yaml, file).unwrap();
        assert_eq!(of_the_command, ["checkout-test"]);

        let error = saved_names(Vec::new(), &WorkspaceSettings::default(), file).unwrap_err();
        assert_eq!(
            error.to_string(),
            "nothing to start: name the saved environments to start, as `gmq start <environment>…`, or what stands \
             behind the proxy, as `gmq start --upstream <cluster>`; `environments` of gaslight/gaslight.yaml names \
             none"
        );
    }

    #[test]
    fn a_flag_of_one_environment_is_refused_on_a_start_of_several() {
        let flags = start(&["staging-proxy", "orders-proxy", "--advertise", "gaslight.local"]);
        let staging = described(&start(&["--upstream", CLUSTER]).environment, &CLUSTER.parse().unwrap()).unwrap();
        let orders = described(
            &start(&[
                "--upstream",
                CLUSTER,
                "--name",
                "orders-proxy",
                "--listen",
                "0.0.0.0:9093",
            ])
            .environment,
            &CLUSTER.parse().unwrap(),
        )
        .unwrap();

        let error = one_environment(&[staging.clone(), orders], &flags.environment, None).unwrap_err();

        assert_eq!(
            error.to_string(),
            "--advertise sets something of one environment, and the start has 2: \"proxy\", \"orders-proxy\""
        );
        assert_eq!(one_environment(&[staging], &flags.environment, None), Ok(()));
    }

    #[test]
    fn the_settings_of_the_recordings_reach_the_recorder_and_the_layout() {
        let gaslight_yaml = settings(
            "seed: 1337\n\
             recordings:\n  directory: captures\n  queue_entries: 20\n  commit_interval: 2s\n  \
             compression: zstd\n  compression_level: 9\n  segment_size: 64MiB\n  read_size: 1MiB\n  \
             query_calls: 10\n",
        );
        let environment = described(&start(&["--upstream", CLUSTER]).environment, &CLUSTER.parse().unwrap()).unwrap();

        let configuration = super::environment(&environment, &gaslight_yaml).unwrap();
        assert_eq!(configuration.engine.seed, Seed::new(1337));
        assert_eq!(configuration.engine.recorder.queue_entries, 20);
        assert_eq!(configuration.engine.recorder.commit_interval, TimeSpan::from_secs(2));
        assert_eq!(
            configuration.engine.recorder.queue_size,
            RecorderConfiguration::new().queue_size
        );

        let recordings = RecordingsConfiguration::of(Path::new("gaslight"), &gaslight_yaml.recordings).unwrap();
        assert_eq!(recordings.directory, Path::new("gaslight/captures"));
        assert_eq!(
            recordings.segments.compression,
            Compression::Zstandard {
                level: ZstandardLevel::new(9).unwrap()
            }
        );
        assert_eq!(recordings.segments.segment_size, 64 << 20);
        assert_eq!(recordings.segments.block_size, SegmentConfiguration::new().block_size);
        assert_eq!(recordings.files.read_size, 1 << 20);
        assert_eq!(recordings.reading.query_calls, 10);

        let nothing = RecordingsConfiguration::of(Path::new("gaslight"), &RecordingSettings::default()).unwrap();
        assert_eq!(nothing.directory, Path::new("gaslight/recordings"));
        assert_eq!(nothing.segments, SegmentConfiguration::new());
    }

    #[test]
    fn a_level_for_no_codec_is_refused() {
        let gaslight_yaml = settings("recordings: { compression: none, compression_level: 3 }\n");

        let error = RecordingsConfiguration::of(Path::new("gaslight"), &gaslight_yaml.recordings).unwrap_err();

        assert_eq!(
            error.to_string(),
            "recordings.compression_level of gaslight.yaml: the codec none has no level: leave it out, or name the \
             codec zstd"
        );
    }
}
