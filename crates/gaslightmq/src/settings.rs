//! What a process holds of the workspace that its program named: its files, and what its `gaslight.yaml` sets, as
//! `gmq` reads it.
//!
//! A start reads the settings when the program names the workspace, and sets every property that the file names
//! then, as any word of a start sets its property. What the program sets afterwards wins, so nothing here compares a
//! property with its default.
//! The built-in defaults are those of whoever is configured with the setting, and nothing here repeats them.

use std::path::{Path, PathBuf};

use gaslightmq_control_api::clock::TimeSpan;
use gaslightmq_control_api::environment::{ByteSize, RecordingCodec, RecordingSettings, WorkspaceSettings};
use gaslightmq_control_api::trigger::Seed;
use gaslightmq_control_server::{ControlServerConfiguration, PingInterval};
use gaslightmq_definition_api::WriteBack;
use gaslightmq_engine::{EngineConfiguration, ReadingConfiguration};
use gaslightmq_host::{HostConfiguration, PreviewLimit};
use gaslightmq_recording_compression::{Compression, ZstandardLevel};
use gaslightmq_recording_segments::SegmentConfiguration;
use gaslightmq_recording_segments_fs::FileConfiguration;
use gaslightmq_workspace_fs::Access;

use crate::error::WorkspaceSettingsError;
use crate::files::WorkspaceFiles;

/// `recordings.directory`, below the directory of the workspace, until `gaslight.yaml` says another.
const RECORDINGS_DIRECTORY: &str = "recordings";

/// The workspace that a start named: its files, and what its `gaslight.yaml` says, each value checked.
///
/// `environments` and `control.listen` say what `gmq start` starts and where its control plane listens, and a
/// program says both itself, so nothing here holds them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NamedWorkspace {
    /// The directory of the workspace.
    pub(crate) directory: PathBuf,
    /// Whether the stores of the workspace write back, and when: what the program says, or `write_back` of
    /// `gaslight.yaml`, or each change.
    pub(crate) access: Access,
    /// Where the recordings are, and how they are written and read: `recordings.*`.
    pub(crate) recordings: RecordingsConfiguration,
    /// What the file sets in the proxy of every environment.
    pub(crate) engines: EngineSettings,
    /// `traffic.client_topics`.
    client_topics: Option<usize>,
    /// `world.preview_records`.
    preview_records: Option<PreviewLimit>,
    /// `control.ping_interval`.
    ping_interval: Option<PingInterval>,
    /// `control.presence_grace`.
    presence_grace: Option<TimeSpan>,
}

impl NamedWorkspace {
    /// The workspace in `files`, with what `settings`, its `gaslight.yaml`, says.
    ///
    /// # Errors
    ///
    /// [`WorkspaceSettingsError::Invalid`] when a setting holds a value that what it configures does not take.
    pub(crate) fn new(files: WorkspaceFiles, settings: &WorkspaceSettings) -> Result<Self, WorkspaceSettingsError> {
        let access = files.access.unwrap_or(match settings.write_back {
            None | Some(WriteBack::EachChange) => Access::ReadWrite,
            Some(WriteBack::OnSave) => Access::WriteOnSave,
        });
        let recordings = RecordingsConfiguration::new(&files.directory, &settings.recordings)?;
        let preview_records = settings
            .world
            .preview_records
            .map(PreviewLimit::new)
            .transpose()
            .map_err(|error| invalid("world.preview_records", &error))?;
        let ping_interval = settings
            .control
            .ping_interval
            .map(PingInterval::new)
            .transpose()
            .map_err(|error| invalid("control.ping_interval", &error))?;
        Ok(Self {
            directory: files.directory,
            access,
            recordings,
            engines: EngineSettings::new(settings),
            client_topics: settings.traffic.client_topics,
            preview_records,
            ping_interval,
            presence_grace: settings.control.presence_grace,
        })
    }

    /// Sets what `traffic.client_topics` and `world.preview_records` say in the configuration of a host.
    pub(crate) fn set_host(&self, host: &mut HostConfiguration) {
        set(&mut host.traffic.client_topics, self.client_topics);
        set(&mut host.preview_records, self.preview_records);
    }

    /// Sets what `control.ping_interval` and `control.presence_grace` say in the configuration of a control server.
    /// Where the control plane listens, the program says.
    pub(crate) fn set_control_plane(&self, control_plane: &mut ControlServerConfiguration) {
        set(&mut control_plane.ping_interval, self.ping_interval);
        set(&mut control_plane.presence_grace, self.presence_grace);
    }
}

/// What `gaslight.yaml` sets in the proxy of every environment: `seed`, `recordings.queue_*` and
/// `recordings.commit_*`. A process without a workspace has none of them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EngineSettings {
    seed: Option<Seed>,
    queue_entries: Option<u64>,
    queue_size: Option<u64>,
    commit_interval: Option<TimeSpan>,
    commit_size: Option<u64>,
}

impl EngineSettings {
    fn new(settings: &WorkspaceSettings) -> Self {
        let recordings = &settings.recordings;
        Self {
            seed: settings.seed.map(Seed::new),
            queue_entries: recordings.queue_entries,
            queue_size: recordings.queue_size.map(ByteSize::bytes),
            commit_interval: recordings.commit_interval,
            commit_size: recordings.commit_size.map(ByteSize::bytes),
        }
    }

    /// Sets what the file says in the configuration of the proxy of an environment.
    pub(crate) fn set(&self, engine: &mut EngineConfiguration) {
        set(&mut engine.seed, self.seed);
        set(&mut engine.recorder.queue_entries, self.queue_entries);
        set(&mut engine.recorder.queue_size, self.queue_size);
        set(&mut engine.recorder.commit_interval, self.commit_interval);
        set(&mut engine.recorder.commit_size, self.commit_size);
    }
}

/// Sets `property` to what `gaslight.yaml` says, when it names a `setting`.
fn set<T>(property: &mut T, setting: Option<T>) {
    if let Some(setting) = setting {
        *property = setting;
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
    /// How the recordings are read.
    pub(crate) reading: ReadingConfiguration,
}

impl RecordingsConfiguration {
    /// The recordings of the workspace in `workspace`, as `recordings` of its `gaslight.yaml` says.
    ///
    /// # Errors
    ///
    /// [`WorkspaceSettingsError::Invalid`] when a setting of `recordings` holds a value that a recording does not take.
    pub(crate) fn new(workspace: &Path, settings: &RecordingSettings) -> Result<Self, WorkspaceSettingsError> {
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
fn compression(settings: &RecordingSettings) -> Result<Compression, WorkspaceSettingsError> {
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
fn invalid(key: &str, reason: &impl ToString) -> WorkspaceSettingsError {
    WorkspaceSettingsError::Invalid {
        key: key.to_owned(),
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_control_api::environment::{ControlSettings, Listeners, TrafficSettings, WorldSettings};

    use super::*;

    /// The directory of the workspace of the tests.
    const WORKSPACE: &str = "gaslight";

    /// The seed of every environment, as `gaslight.yaml` names it, and the seed that a program sets itself.
    const SEED_OF_THE_FILE: u64 = 1337;
    const SEED_OF_THE_PROGRAM: u64 = 7;

    /// The entries that may wait for the recorder, as `gaslight.yaml` names it.
    const QUEUE_ENTRIES: u64 = 20;

    /// The records of one preview of a partition, as `gaslight.yaml` names it.
    const PREVIEW_RECORDS: u32 = 25;

    /// The topics that the traffic keeps for each client, as `gaslight.yaml` names it.
    const CLIENT_TOPICS: usize = 20;

    /// How long a presence stays, as `gaslight.yaml` names it.
    const PRESENCE_GRACE: TimeSpan = TimeSpan::from_secs(30);

    /// The level of Zstandard, as `gaslight.yaml` names it.
    const COMPRESSION_LEVEL: i32 = 9;

    /// The directory of the recordings below the workspace, as `gaslight.yaml` names it.
    const CAPTURES: &str = "captures";

    /// The proxy of the tests, with every default.
    fn staging() -> EngineConfiguration {
        let listeners = Listeners::new(
            "0.0.0.0:9092".parse().unwrap(),
            "0.0.0.0:19092-19191".parse().unwrap(),
            "localhost".parse().unwrap(),
        )
        .unwrap();
        EngineConfiguration::new(listeners)
    }

    #[test]
    fn a_workspace_sets_every_property_that_its_file_names_and_no_other() {
        let settings = WorkspaceSettings {
            seed: Some(SEED_OF_THE_FILE),
            recordings: RecordingSettings {
                queue_entries: Some(QUEUE_ENTRIES),
                ..RecordingSettings::default()
            },
            traffic: TrafficSettings {
                client_topics: Some(CLIENT_TOPICS),
            },
            world: WorldSettings {
                preview_records: Some(PREVIEW_RECORDS),
            },
            control: ControlSettings {
                presence_grace: Some(PRESENCE_GRACE),
                ..ControlSettings::default()
            },
            ..WorkspaceSettings::default()
        };
        let named = NamedWorkspace::new(WorkspaceFiles::in_directory(WORKSPACE), &settings).unwrap();
        let mut staging = staging();
        let mut host = HostConfiguration::default();
        let mut control_plane = ControlServerConfiguration::default();

        named.engines.set(&mut staging);
        named.set_host(&mut host);
        named.set_control_plane(&mut control_plane);

        assert_eq!(staging.seed, Seed::new(SEED_OF_THE_FILE));
        assert_eq!(staging.recorder.queue_entries, QUEUE_ENTRIES);
        assert_eq!(host.traffic.client_topics, CLIENT_TOPICS);
        assert_eq!(host.preview_records, PreviewLimit::new(PREVIEW_RECORDS).unwrap());
        assert_eq!(control_plane.presence_grace, PRESENCE_GRACE);
        // The file names no interval between the pings, so the property stays as it was.
        assert_eq!(control_plane.ping_interval, PingInterval::DEFAULT);
    }

    #[test]
    fn a_file_that_names_no_setting_leaves_what_the_program_set() {
        let named =
            NamedWorkspace::new(WorkspaceFiles::in_directory(WORKSPACE), &WorkspaceSettings::default()).unwrap();
        let mut staging = staging();
        staging.seed = Seed::new(SEED_OF_THE_PROGRAM);

        named.engines.set(&mut staging);

        assert_eq!(staging.seed, Seed::new(SEED_OF_THE_PROGRAM));
    }

    #[test]
    fn a_setting_whose_value_its_configuration_does_not_take_names_its_key() {
        let settings = WorkspaceSettings {
            world: WorldSettings {
                preview_records: Some(0),
            },
            ..WorkspaceSettings::default()
        };

        let refused = NamedWorkspace::new(WorkspaceFiles::in_directory(WORKSPACE), &settings);

        assert_eq!(
            refused,
            Err(WorkspaceSettingsError::Invalid {
                key: "world.preview_records".to_owned(),
                reason: "a preview holds at least one record".to_owned(),
            })
        );
    }

    #[test]
    fn the_program_says_whether_the_workspace_writes_back_before_the_file_does() {
        let on_save = WorkspaceSettings {
            write_back: Some(WriteBack::OnSave),
            ..WorkspaceSettings::default()
        };
        let files = WorkspaceFiles::in_directory(WORKSPACE);
        let access = |files: &WorkspaceFiles, settings: &WorkspaceSettings| {
            NamedWorkspace::new(files.clone(), settings).map(|named| named.access)
        };

        assert_eq!(access(&files, &WorkspaceSettings::default()), Ok(Access::ReadWrite));
        assert_eq!(access(&files, &on_save), Ok(Access::WriteOnSave));
        assert_eq!(access(&files.read_only(), &on_save), Ok(Access::ReadOnly));
    }

    #[test]
    fn the_recordings_of_a_workspace_are_where_and_as_the_file_says() {
        let named = RecordingSettings {
            directory: Some(PathBuf::from(CAPTURES)),
            compression_level: Some(COMPRESSION_LEVEL),
            ..RecordingSettings::default()
        };

        let by_default = RecordingsConfiguration::new(Path::new(WORKSPACE), &RecordingSettings::default()).unwrap();
        let as_the_file_says = RecordingsConfiguration::new(Path::new(WORKSPACE), &named).unwrap();

        assert_eq!(by_default.directory, Path::new("gaslight/recordings"));
        assert_eq!(as_the_file_says.directory, Path::new("gaslight/captures"));
        assert_eq!(
            as_the_file_says.segments.compression,
            Compression::Zstandard {
                level: ZstandardLevel::new(COMPRESSION_LEVEL).unwrap()
            }
        );
    }

    #[test]
    fn a_level_for_the_codec_none_is_refused() {
        let settings = RecordingSettings {
            compression: Some(RecordingCodec::None),
            compression_level: Some(COMPRESSION_LEVEL),
            ..RecordingSettings::default()
        };

        let refused = RecordingsConfiguration::new(Path::new(WORKSPACE), &settings);

        assert!(matches!(
            refused,
            Err(WorkspaceSettingsError::Invalid { key, .. }) if key == "recordings.compression_level"
        ));
    }
}
