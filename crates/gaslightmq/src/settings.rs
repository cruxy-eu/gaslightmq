//! What `gaslight.yaml` of a workspace sets in a process, as `gmq` reads it.
//!
//! A setting can come from several places, and the first one that sets it wins: the program, `gaslight.yaml`, and the
//! built-in default. A program sets a property by changing it, so a property that still holds its default takes what
//! `gaslight.yaml` says, and every other property stays as the program set it.
//! The built-in defaults are those of whoever is configured with the setting, and nothing here repeats them.

use std::path::{Path, PathBuf};

use gaslightmq_control_api::environment::{ByteSize, RecordingCodec, RecordingSettings, WorkspaceSettings};
use gaslightmq_control_api::trigger::Seed;
use gaslightmq_control_server::{ControlServerConfiguration, PingInterval};
use gaslightmq_definition_api::WriteBack;
use gaslightmq_engine::{EngineConfiguration, ReadingConfiguration, RecorderConfiguration};
use gaslightmq_host::{HostConfiguration, PreviewLimit};
use gaslightmq_recording_compression::{Compression, ZstandardLevel};
use gaslightmq_recording_segments::SegmentConfiguration;
use gaslightmq_recording_segments_fs::FileConfiguration;
use gaslightmq_workspace_fs::Access;

use crate::error::HostStartError;
use crate::files::WorkspaceFiles;

/// `recordings.directory`, below the directory of the workspace, until `gaslight.yaml` says another.
const RECORDINGS_DIRECTORY: &str = "recordings";

/// Whether the stores of the workspace write back, and when: what the program says, or `write_back` of
/// `gaslight.yaml`, or each change.
pub(crate) fn access(files: &WorkspaceFiles, settings: &WorkspaceSettings) -> Access {
    files.access.unwrap_or(match settings.write_back {
        None | Some(WriteBack::EachChange) => Access::ReadWrite,
        Some(WriteBack::OnSave) => Access::WriteOnSave,
    })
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
    /// [`HostStartError::InvalidSetting`] when a setting of `recordings` holds a value that a recording does not take.
    pub(crate) fn new(workspace: &Path, settings: &RecordingSettings) -> Result<Self, HostStartError> {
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

/// Sets what `traffic.client_topics` and `world.preview_records` of `gaslight.yaml` say in the configuration of a
/// host, where the program left the default.
///
/// # Errors
///
/// [`HostStartError::InvalidSetting`] when a preview would hold no record.
pub(crate) fn host(configured: &mut HostConfiguration, settings: &WorkspaceSettings) -> Result<(), HostStartError> {
    let default = HostConfiguration::default();
    left_at_default(
        &mut configured.traffic.client_topics,
        &default.traffic.client_topics,
        settings.traffic.client_topics,
    );
    let preview = settings
        .world
        .preview_records
        .map(PreviewLimit::new)
        .transpose()
        .map_err(|error| invalid("world.preview_records", &error))?;
    left_at_default(&mut configured.preview_records, &default.preview_records, preview);
    Ok(())
}

/// Sets what `control.ping_interval` and `control.presence_grace` of `gaslight.yaml` say in the configuration of a
/// control server, where the program left the default. Where the control plane listens, the program says.
///
/// # Errors
///
/// [`HostStartError::InvalidSetting`] when the control plane takes no such interval between its pings.
pub(crate) fn control_plane(
    configured: &mut ControlServerConfiguration,
    settings: &WorkspaceSettings,
) -> Result<(), HostStartError> {
    let default = ControlServerConfiguration::default();
    let interval = settings
        .control
        .ping_interval
        .map(PingInterval::new)
        .transpose()
        .map_err(|error| invalid("control.ping_interval", &error))?;
    left_at_default(&mut configured.ping_interval, &default.ping_interval, interval);
    left_at_default(
        &mut configured.presence_grace,
        &default.presence_grace,
        settings.control.presence_grace,
    );
    Ok(())
}

/// Sets what `seed`, `recordings.queue_*` and `recordings.commit_*` of `gaslight.yaml` say in the configuration of
/// the proxy of an environment, where whoever starts it left the default.
pub(crate) fn engine(configured: &mut EngineConfiguration, settings: &WorkspaceSettings) {
    let default = EngineConfiguration::new(configured.listeners.clone());
    left_at_default(&mut configured.seed, &default.seed, settings.seed.map(Seed::new));
    recorder(&mut configured.recorder, &default.recorder, &settings.recordings);
}

/// Sets what `recordings.queue_*` and `recordings.commit_*` say in the configuration of a recorder.
fn recorder(configured: &mut RecorderConfiguration, default: &RecorderConfiguration, settings: &RecordingSettings) {
    left_at_default(
        &mut configured.queue_entries,
        &default.queue_entries,
        settings.queue_entries,
    );
    left_at_default(
        &mut configured.queue_size,
        &default.queue_size,
        settings.queue_size.map(ByteSize::bytes),
    );
    left_at_default(
        &mut configured.commit_interval,
        &default.commit_interval,
        settings.commit_interval,
    );
    left_at_default(
        &mut configured.commit_size,
        &default.commit_size,
        settings.commit_size.map(ByteSize::bytes),
    );
}

/// Sets `property` to what `gaslight.yaml` says, when it names a `setting` and the program left the property at its
/// `default`. A property that the program changed stays as it is: the program wins over the file.
fn left_at_default<T: PartialEq>(property: &mut T, default: &T, setting: Option<T>) {
    if let Some(setting) = setting
        && property == default
    {
        *property = setting;
    }
}

/// The codec of a new recording, as `recordings.compression` and `recordings.compression_level` say.
fn compression(settings: &RecordingSettings) -> Result<Compression, HostStartError> {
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
fn invalid(key: &str, reason: &impl ToString) -> HostStartError {
    HostStartError::InvalidSetting {
        key: key.to_owned(),
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_control_api::clock::TimeSpan;
    use gaslightmq_control_api::environment::{ControlSettings, Listeners, TrafficSettings, WorldSettings};

    use super::*;

    /// The seed of every environment, as `gaslight.yaml` names it, and the seed that a program sets itself.
    const SEED_OF_THE_FILE: u64 = 1337;
    const SEED_OF_THE_PROGRAM: u64 = 7;

    /// The entries that may wait for the recorder, as `gaslight.yaml` names it.
    const QUEUE_ENTRIES: u64 = 20;

    /// The records of one preview of a partition, as `gaslight.yaml` names it, and as a program sets it itself.
    const PREVIEW_OF_THE_FILE: u32 = 25;
    const PREVIEW_OF_THE_PROGRAM: u32 = 3;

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
    fn a_property_that_the_program_left_at_its_default_takes_what_the_file_says() {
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
                preview_records: Some(PREVIEW_OF_THE_FILE),
            },
            control: ControlSettings {
                presence_grace: Some(PRESENCE_GRACE),
                ..ControlSettings::default()
            },
            ..WorkspaceSettings::default()
        };
        let mut staging = staging();
        let mut of_the_host = HostConfiguration::default();
        let mut of_the_control_plane = ControlServerConfiguration::default();

        engine(&mut staging, &settings);
        host(&mut of_the_host, &settings).unwrap();
        control_plane(&mut of_the_control_plane, &settings).unwrap();

        assert_eq!(staging.seed, Seed::new(SEED_OF_THE_FILE));
        assert_eq!(staging.recorder.queue_entries, QUEUE_ENTRIES);
        assert_eq!(of_the_host.traffic.client_topics, CLIENT_TOPICS);
        assert_eq!(
            of_the_host.preview_records,
            PreviewLimit::new(PREVIEW_OF_THE_FILE).unwrap()
        );
        assert_eq!(of_the_control_plane.presence_grace, PRESENCE_GRACE);
        // The file names no interval between the pings, so the default holds.
        assert_eq!(of_the_control_plane.ping_interval, PingInterval::DEFAULT);
    }

    #[test]
    fn a_property_that_the_program_set_wins_over_the_file() {
        let settings = WorkspaceSettings {
            seed: Some(SEED_OF_THE_FILE),
            world: WorldSettings {
                preview_records: Some(PREVIEW_OF_THE_FILE),
            },
            ..WorkspaceSettings::default()
        };
        let mut staging = staging();
        staging.seed = Seed::new(SEED_OF_THE_PROGRAM);
        let mut of_the_host = HostConfiguration::default();
        of_the_host.preview_records = PreviewLimit::new(PREVIEW_OF_THE_PROGRAM).unwrap();

        engine(&mut staging, &settings);
        host(&mut of_the_host, &settings).unwrap();

        assert_eq!(staging.seed, Seed::new(SEED_OF_THE_PROGRAM));
        assert_eq!(
            of_the_host.preview_records,
            PreviewLimit::new(PREVIEW_OF_THE_PROGRAM).unwrap()
        );
    }

    #[test]
    fn a_setting_whose_value_its_configuration_does_not_take_names_its_key() {
        let settings = WorkspaceSettings {
            world: WorldSettings {
                preview_records: Some(0),
            },
            ..WorkspaceSettings::default()
        };

        let refused = host(&mut HostConfiguration::default(), &settings);

        assert_eq!(
            refused,
            Err(HostStartError::InvalidSetting {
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
        let files = WorkspaceFiles::in_directory("gaslight");

        assert_eq!(access(&files, &WorkspaceSettings::default()), Access::ReadWrite);
        assert_eq!(access(&files, &on_save), Access::WriteOnSave);
        assert_eq!(access(&files.read_only(), &on_save), Access::ReadOnly);
    }

    #[test]
    fn the_recordings_of_a_workspace_are_where_and_as_the_file_says() {
        let named = RecordingSettings {
            directory: Some(PathBuf::from(CAPTURES)),
            compression_level: Some(COMPRESSION_LEVEL),
            ..RecordingSettings::default()
        };

        let by_default = RecordingsConfiguration::new(Path::new("gaslight"), &RecordingSettings::default()).unwrap();
        let as_the_file_says = RecordingsConfiguration::new(Path::new("gaslight"), &named).unwrap();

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

        let refused = RecordingsConfiguration::new(Path::new("gaslight"), &settings);

        assert!(matches!(
            refused,
            Err(HostStartError::InvalidSetting { key, .. }) if key == "recordings.compression_level"
        ));
    }
}
