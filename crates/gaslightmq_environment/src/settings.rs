//! The settings of a workspace, as its `gaslight.yaml` holds them.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

use gaslightmq_clock::TimeSpan;
use gaslightmq_definition_api::WriteBack;

use crate::name::EnvironmentName;
use crate::text::text_form;

/// The settings of a workspace: what its `gaslight.yaml` says about every process that holds the workspace.
///
/// Each setting is `None`, or empty, when the file does not name it: the built-in default then holds, unless a flag,
/// a variable or an environment sets it first. See [`SettingSource`](crate::SettingSource).
/// The defaults are those of whoever is configured with the setting, so nothing here repeats them.
///
/// ```
/// use gaslightmq_definition_api::WriteBack;
/// use gaslightmq_environment::prelude::*;
///
/// let mut settings = WorkspaceSettings::default();
/// assert!(settings.environments.is_empty());
///
/// // `environments: [staging-proxy]`: a start that names no environment starts this one.
/// settings.environments = vec!["staging-proxy".parse()?];
/// settings.write_back = Some(WriteBack::OnSave);
/// # Ok::<(), EnvironmentNameError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceSettings {
    /// `environments`: the environments that a start which names none starts, in their order.
    pub environments: Vec<EnvironmentName>,
    /// `seed`: the seed that the rules of every environment roll their dice with, while no scenario is active.
    pub seed: Option<u64>,
    /// `write_back`: when an edit of the UI reaches the files of the workspace, `each-change` or `on-save`.
    pub write_back: Option<WriteBack>,
    /// `control`: where the control plane listens, and how it keeps its clients.
    pub control: ControlSettings,
    /// `recordings`: where the recordings are, and how they are written and read.
    pub recordings: RecordingSettings,
    /// `traffic`: what the traffic of every environment keeps.
    pub traffic: TrafficSettings,
    /// `world`: what the World of every environment with a broker hands out.
    pub world: WorldSettings,
}

/// What `world` of `gaslight.yaml` says about the World of every environment with a broker.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorldSettings {
    /// `world.preview_records`: the records that one preview of a partition holds at most.
    pub preview_records: Option<u32>,
}

/// What `traffic` of `gaslight.yaml` says about what the traffic of every environment keeps.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrafficSettings {
    /// `traffic.client_topics`: the topics that the traffic keeps for each client, which the Clients view shows.
    pub client_topics: Option<usize>,
}

/// What `control` of `gaslight.yaml` says about the control plane.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ControlSettings {
    /// `control.listen`: where the control plane and the UI listen.
    pub listen: Option<SocketAddr>,
    /// `control.ping_interval`: how often the control plane asks a client of the live stream whether it is there.
    pub ping_interval: Option<TimeSpan>,
    /// `control.presence_grace`: how long a presence stays once its live stream ended.
    pub presence_grace: Option<TimeSpan>,
}

/// What `recordings` of `gaslight.yaml` says: where the recordings of the workspace are, and how they are written
/// and read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordingSettings {
    /// `recordings.directory`: where the recordings are, below the directory of the workspace.
    pub directory: Option<PathBuf>,
    /// `recordings.queue_entries`: the entries that may wait for the recorder.
    pub queue_entries: Option<u64>,
    /// `recordings.queue_size`: the bytes of the frames that may wait with them.
    pub queue_size: Option<ByteSize>,
    /// `recordings.commit_interval`: how long an entry waits at most before it is in the recording for good.
    pub commit_interval: Option<TimeSpan>,
    /// `recordings.commit_size`: the entries and frames that wait for a commit at most, before it comes early.
    pub commit_size: Option<ByteSize>,
    /// `recordings.compression`: the codec of a new recording.
    pub compression: Option<RecordingCodec>,
    /// `recordings.compression_level`: how hard the codec works, in the levels of the codec.
    pub compression_level: Option<i32>,
    /// `recordings.block_size`: the entries and frames of one block, before they are compressed.
    pub block_size: Option<ByteSize>,
    /// `recordings.span_size`: the entries and frames of the blocks that one summary covers.
    pub span_size: Option<ByteSize>,
    /// `recordings.segment_size`: the size at which a data segment is sealed, as it is stored.
    pub segment_size: Option<ByteSize>,
    /// `recordings.index_size`: the size at which an index chunk is full.
    pub index_size: Option<ByteSize>,
    /// `recordings.summary_values`: the values of one field that a summary lists.
    pub summary_values: Option<usize>,
    /// `recordings.reader_memory`: the unpacked blocks that one reader holds at most.
    pub reader_memory: Option<ByteSize>,
    /// `recordings.all_readers_memory`: the unpacked blocks that all readers of the process hold together at most.
    pub all_readers_memory: Option<ByteSize>,
    /// `recordings.read_size`: the bytes that one read of a file that grows asks for at least.
    pub read_size: Option<ByteSize>,
    /// `recordings.read_ahead`: how far ahead of a stream over a sealed file the system reads from the disk.
    pub read_ahead: Option<ByteSize>,
    /// `recordings.open_recordings`: the recordings that stay open for their readers.
    pub open_recordings: Option<usize>,
    /// `recordings.query_calls`: the calls that one answer to a query holds at most.
    pub query_calls: Option<usize>,
}

/// The codec of a new recording: `recordings.compression`.
///
/// | RecordingCodec | Text |
/// |---|---|
/// | [`Zstandard`](Self::Zstandard) | `zstd` |
/// | [`None`](Self::None): the bytes as they are | `none` |
///
/// ```
/// use gaslightmq_environment::prelude::*;
///
/// assert_eq!("zstd".parse::<RecordingCodec>()?, RecordingCodec::Zstandard);
/// assert_eq!(RecordingCodec::None.to_string(), "none");
/// # Ok::<(), RecordingCodecError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecordingCodec {
    /// Zstandard, which works as hard as `recordings.compression_level` says.
    Zstandard,
    /// The bytes as they are.
    None,
}

impl RecordingCodec {
    /// Every codec.
    pub const ALL: [Self; 2] = [Self::Zstandard, Self::None];

    /// The text of the codec in a file: `zstd` or `none`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Zstandard => "zstd",
            Self::None => "none",
        }
    }
}

impl FromStr for RecordingCodec {
    type Err = RecordingCodecError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|codec| codec.name() == text)
            .ok_or_else(|| RecordingCodecError::Unknown { name: text.to_owned() })
    }
}

impl fmt::Display for RecordingCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.name())
    }
}

text_form!(RecordingCodec, RecordingCodecError);

/// Why a text is not a [`RecordingCodec`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordingCodecError {
    /// No codec has this name.
    #[error("no codec is named {name:?}: there are zstd and none")]
    Unknown { name: String },
}

/// A number of bytes, which a file writes as a whole number and its unit: `512B`, `256KiB`, `16MiB`, `1GiB`.
///
/// A unit is a power of 1024: `B`, `KiB`, `MiB`, `GiB` and `TiB`. A space between the number and the unit is optional.
/// A size is written in the largest unit that holds it whole.
///
/// ```
/// use gaslightmq_environment::prelude::*;
///
/// let size: ByteSize = "256MiB".parse()?;
/// assert_eq!(size.bytes(), 256 * 1024 * 1024);
/// assert_eq!(ByteSize::new(1536).to_string(), "1536B");
/// assert_eq!(ByteSize::new(4 << 20).to_string(), "4MiB");
/// # Ok::<(), ByteSizeError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(u64);

/// The units of a [`ByteSize`], the largest first, with the bytes of each.
const UNITS: [(&str, u64); 5] = [
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
    ("B", 1),
];

impl ByteSize {
    /// A size of that many bytes.
    pub const fn new(bytes: u64) -> Self {
        Self(bytes)
    }

    /// The size as a plain number of bytes.
    pub const fn bytes(self) -> u64 {
        self.0
    }
}

impl FromStr for ByteSize {
    type Err = ByteSizeError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        let (number, unit) = text.split_at(digits);
        if number.is_empty() {
            return Err(ByteSizeError::NoNumber { text: text.to_owned() });
        }
        let unit = unit.trim_start_matches(' ');
        if unit.is_empty() {
            return Err(ByteSizeError::NoUnit { text: text.to_owned() });
        }
        let (_, per_unit) =
            UNITS
                .into_iter()
                .find(|(name, _)| *name == unit)
                .ok_or_else(|| ByteSizeError::UnknownUnit {
                    text: text.to_owned(),
                    unit: unit.to_owned(),
                })?;
        number
            .parse::<u64>()
            .ok()
            .and_then(|count| count.checked_mul(per_unit))
            .map(Self)
            .ok_or_else(|| ByteSizeError::TooLarge { text: text.to_owned() })
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (unit, per_unit) = UNITS
            .into_iter()
            .find(|(_, per_unit)| self.0 != 0 && self.0.is_multiple_of(*per_unit))
            .unwrap_or(("B", 1));
        write!(f, "{}{unit}", self.0 / per_unit)
    }
}

text_form!(ByteSize, ByteSizeError);

/// Why a text is not a [`ByteSize`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ByteSizeError {
    /// The text does not start with a whole number.
    #[error("{text:?} is no size: a size is a whole number and a unit, such as 256MiB")]
    NoNumber { text: String },
    /// The number has no unit.
    #[error("{text:?} has no unit: B, KiB, MiB, GiB or TiB")]
    NoUnit { text: String },
    /// The unit is none that a size has.
    #[error("{text:?} has the unit {unit:?}, and a size has B, KiB, MiB, GiB or TiB")]
    UnknownUnit { text: String, unit: String },
    /// The size does not fit in a count of bytes.
    #[error("{text:?} is more bytes than a size holds")]
    TooLarge { text: String },
}

#[cfg(feature = "serde")]
mod form {
    //! The `serde` form of the settings: the keys of `gaslight.yaml`.

    use gaslightmq_definition_api::WriteBack;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{ControlSettings, RecordingSettings, TrafficSettings, WorkspaceSettings, WorldSettings};

    /// The keys of `gaslight.yaml`. Every key is optional, and a key that the file does not know does not read.
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WorkspaceForm {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        environments: Vec<crate::EnvironmentName>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        write_back: Option<WriteBackForm>,
        #[serde(default, skip_serializing_if = "ControlForm::is_empty")]
        control: ControlForm,
        #[serde(default, skip_serializing_if = "RecordingForm::is_empty")]
        recordings: RecordingForm,
        #[serde(default, skip_serializing_if = "TrafficForm::is_empty")]
        traffic: TrafficForm,
        #[serde(default, skip_serializing_if = "WorldForm::is_empty")]
        world: WorldForm,
    }

    /// The keys of `world`.
    #[derive(Default, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WorldForm {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preview_records: Option<u32>,
    }

    impl WorldForm {
        fn is_empty(&self) -> bool {
            *self == Self::default()
        }
    }

    /// A key of `gaslight.yaml` that names something that GaslightMQ does not do yet, such as `control.token`.
    ///
    /// The file may not name it: a setting that changes nothing would let someone believe that it does.
    /// The error says so, and does not take the key for a typo.
    #[derive(Debug, Default, PartialEq)]
    struct NotReadYet;

    impl<'de> Deserialize<'de> for NotReadYet {
        fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            Err(serde::de::Error::custom(
                "this key is not read yet: GaslightMQ does not do what it configures, so leave it out",
            ))
        }
    }

    /// The words of `write_back`.
    #[derive(Clone, Copy, Serialize, Deserialize)]
    #[serde(rename_all = "kebab-case")]
    enum WriteBackForm {
        EachChange,
        OnSave,
    }

    impl From<WriteBackForm> for WriteBack {
        fn from(form: WriteBackForm) -> Self {
            match form {
                WriteBackForm::EachChange => Self::EachChange,
                WriteBackForm::OnSave => Self::OnSave,
            }
        }
    }

    impl From<WriteBack> for WriteBackForm {
        fn from(write_back: WriteBack) -> Self {
            match write_back {
                WriteBack::EachChange => Self::EachChange,
                WriteBack::OnSave => Self::OnSave,
            }
        }
    }

    /// The keys of `control`.
    #[derive(Default, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ControlForm {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        listen: Option<std::net::SocketAddr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ping_interval: Option<gaslightmq_clock::TimeSpan>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        presence_grace: Option<gaslightmq_clock::TimeSpan>,
        #[serde(default, skip_serializing)]
        token: Option<NotReadYet>,
    }

    impl ControlForm {
        fn is_empty(&self) -> bool {
            *self == Self::default()
        }
    }

    /// The keys of `traffic`.
    #[derive(Default, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TrafficForm {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_topics: Option<usize>,
    }

    impl TrafficForm {
        fn is_empty(&self) -> bool {
            *self == Self::default()
        }
    }

    /// The keys of `recordings`, each as [`RecordingSettings`] names it.
    macro_rules! recording_form {
        ($($key:ident: $type:ty),* $(,)?) => {
            #[derive(Default, PartialEq, Serialize, Deserialize)]
            #[serde(deny_unknown_fields)]
            struct RecordingForm {
                $(
                    #[serde(default, skip_serializing_if = "Option::is_none")]
                    $key: Option<$type>,
                )*
            }

            impl RecordingForm {
                fn is_empty(&self) -> bool {
                    *self == Self::default()
                }
            }

            impl From<RecordingForm> for RecordingSettings {
                fn from(form: RecordingForm) -> Self {
                    Self { $($key: form.$key),* }
                }
            }

            impl From<&RecordingSettings> for RecordingForm {
                fn from(settings: &RecordingSettings) -> Self {
                    Self { $($key: settings.$key.clone()),* }
                }
            }
        };
    }

    recording_form! {
        directory: std::path::PathBuf,
        queue_entries: u64,
        queue_size: super::ByteSize,
        commit_interval: gaslightmq_clock::TimeSpan,
        commit_size: super::ByteSize,
        compression: super::RecordingCodec,
        compression_level: i32,
        block_size: super::ByteSize,
        span_size: super::ByteSize,
        segment_size: super::ByteSize,
        index_size: super::ByteSize,
        summary_values: usize,
        reader_memory: super::ByteSize,
        all_readers_memory: super::ByteSize,
        read_size: super::ByteSize,
        read_ahead: super::ByteSize,
        open_recordings: usize,
        query_calls: usize,
    }

    impl Serialize for WorkspaceSettings {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let control = &self.control;
            WorkspaceForm {
                environments: self.environments.clone(),
                seed: self.seed,
                write_back: self.write_back.map(WriteBackForm::from),
                control: ControlForm {
                    listen: control.listen,
                    ping_interval: control.ping_interval,
                    presence_grace: control.presence_grace,
                    token: None,
                },
                recordings: RecordingForm::from(&self.recordings),
                traffic: TrafficForm {
                    client_topics: self.traffic.client_topics,
                },
                world: WorldForm {
                    preview_records: self.world.preview_records,
                },
            }
            .serialize(serializer)
        }
    }

    impl<'de> Deserialize<'de> for WorkspaceSettings {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let form = WorkspaceForm::deserialize(deserializer)?;
            // A key that is not read yet never reads, so the form holds none of them.
            let None = form.control.token else {
                unreachable!("control.token never reads");
            };
            Ok(Self {
                environments: form.environments,
                seed: form.seed,
                write_back: form.write_back.map(WriteBack::from),
                control: ControlSettings {
                    listen: form.control.listen,
                    ping_interval: form.control.ping_interval,
                    presence_grace: form.control.presence_grace,
                },
                recordings: form.recordings.into(),
                traffic: TrafficSettings {
                    client_topics: form.traffic.client_topics,
                },
                world: WorldSettings {
                    preview_records: form.world.preview_records,
                },
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_size_reads_its_number_in_its_unit() {
        for (text, bytes) in [
            ("0B", 0),
            ("512B", 512),
            ("256KiB", 256 << 10),
            ("16 MiB", 16 << 20),
            ("1GiB", 1 << 30),
            ("2TiB", 2 << 40),
        ] {
            assert_eq!(text.parse::<ByteSize>(), Ok(ByteSize::new(bytes)), "{text}");
        }
    }

    #[test]
    fn a_size_writes_the_largest_unit_that_holds_it_whole() {
        for (bytes, text) in [(0, "0B"), (1536, "1536B"), (4 << 20, "4MiB"), (3 << 30, "3GiB")] {
            assert_eq!(ByteSize::new(bytes).to_string(), text);
            assert_eq!(text.parse::<ByteSize>(), Ok(ByteSize::new(bytes)));
        }
    }

    #[test]
    fn a_size_without_a_number_or_a_known_unit_does_not_read() {
        assert_eq!(
            "MiB".parse::<ByteSize>(),
            Err(ByteSizeError::NoNumber { text: "MiB".to_owned() })
        );
        assert_eq!(
            "256".parse::<ByteSize>(),
            Err(ByteSizeError::NoUnit { text: "256".to_owned() })
        );
        let error = "256MB".parse::<ByteSize>().unwrap_err();
        assert_eq!(
            error.to_string(),
            "\"256MB\" has the unit \"MB\", and a size has B, KiB, MiB, GiB or TiB"
        );
        assert_eq!(
            "99999999999TiB".parse::<ByteSize>(),
            Err(ByteSizeError::TooLarge {
                text: "99999999999TiB".to_owned()
            })
        );
    }

    #[test]
    fn a_codec_reads_its_name() {
        for codec in RecordingCodec::ALL {
            assert_eq!(codec.name().parse::<RecordingCodec>(), Ok(codec));
        }
        assert_eq!(
            "lz4".parse::<RecordingCodec>().unwrap_err().to_string(),
            "no codec is named \"lz4\": there are zstd and none"
        );
    }
}
