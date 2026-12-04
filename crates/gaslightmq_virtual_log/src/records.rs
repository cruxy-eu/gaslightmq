//! Where the records of a topic come from, as a world definition writes it: the key `records` of a topic.

use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::str::FromStr;

use gaslightmq_clock::TimeSpan;
use gaslightmq_journal::RecordingId;
use gaslightmq_schema::{Format, SubjectName, Value};

use crate::placeholder::TemplateText;
use crate::template::{Template, TemplateError};
use crate::value_serde::{Read, Written};

/// Where the records of a topic come from: the key `records` of a topic of a world definition.
///
/// A topic has one source: a data file, a recording, or virtual records, and never two of these.
/// `format`, `schema`, `message` and `subject` say how a record is written, whatever its source.
///
/// ```
/// use gaslightmq_virtual_log::{Records, Source};
///
/// let records: Records = serde_json::from_str(
///     r#"{"template": "templates/order.json", "key": "order-{{seq}}", "existing": 100000000, "arriving": "50/s"}"#,
/// )?;
/// let Source::Virtual(virtual_records) = records.source() else { panic!("virtual records") };
/// assert_eq!(virtual_records.existing(), 100_000_000);
/// assert_eq!(records.batch().get(), 100);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RawRecords", into = "RawRecords")]
pub struct Records {
    source: Source,
    format: Format,
    schema: Option<SchemaSource>,
    message: Option<String>,
    subject: Option<SubjectName>,
    batch: BatchSize,
}

/// Where the records of a topic come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// No records of their own: whatever clients produce, written with the schema of the topic.
    Produced,
    /// Exactly the records of a data file of the workspace: the key `file`.
    File(FilePath),
    /// The records that a recording captured: the key `recording`.
    Recording(RecordingId),
    /// Virtual records, which the broker makes up when a consumer asks for them.
    Virtual(VirtualRecords),
}

/// Virtual records: the keys `template`, `key`, `existing`, `arriving` and `linger` of the `records` of a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualRecords {
    template: Option<TemplateSource>,
    key: Option<TemplateText>,
    existing: u64,
    arriving: Option<Rate>,
    linger: Linger,
}

impl VirtualRecords {
    /// Records that `existing` and `arriving` say, without a template and without a key, with the default `linger`.
    ///
    /// # Errors
    ///
    /// [`RecordsError::NoRecords`] when there are no existing records and none arrive, and
    /// [`RecordsError::TooManyExisting`] for more existing records than a log has offsets.
    pub fn new(existing: u64, arriving: Option<Rate>) -> Result<Self, RecordsError> {
        if existing == 0 && arriving.is_none() {
            return Err(RecordsError::NoRecords);
        }
        if i64::try_from(existing).is_err() {
            return Err(RecordsError::TooManyExisting { existing });
        }
        Ok(Self {
            template: None,
            key: None,
            existing,
            arriving,
            linger: Linger::default(),
        })
    }

    /// The same records, from that template.
    #[must_use]
    pub fn with_template(mut self, template: TemplateSource) -> Self {
        self.template = Some(template);
        self
    }

    /// The same records, with that template of the key.
    #[must_use]
    pub fn with_key(mut self, key: TemplateText) -> Self {
        self.key = Some(key);
        self
    }

    /// The same records, with arriving records in batches of that stretch of time.
    #[must_use]
    pub fn with_linger(mut self, linger: Linger) -> Self {
        self.linger = linger;
        self
    }

    /// The template of the value, as a path or as itself, or `None` for records that a schema makes up.
    pub fn template(&self) -> Option<&TemplateSource> {
        self.template.as_ref()
    }

    /// The template of the key, or `None` for records without a key.
    pub fn key(&self) -> Option<&TemplateText> {
        self.key.as_ref()
    }

    /// How many records the topic holds when the World starts, over all its partitions.
    pub fn existing(&self) -> u64 {
        self.existing
    }

    /// How many records arrive while the clock runs, over all partitions, or `None` when none arrive.
    pub fn arriving(&self) -> Option<Rate> {
        self.arriving
    }

    /// The stretch of time whose arriving records form one batch.
    pub fn linger(&self) -> Linger {
        self.linger
    }
}

impl Records {
    /// Records from that source, in the format `json` without a schema, in batches of the default size.
    ///
    /// # Errors
    ///
    /// [`RecordsError::NothingToMakeRecordsFrom`] for virtual records without a template, which need a schema:
    /// see [`with_schema_of`](Records::with_schema_of).
    pub fn new(source: Source) -> Result<Self, RecordsError> {
        Self::with_schema_of(source, Format::Json, None, None)
    }

    /// Records from that source, written in that format with that schema, and for Protobuf as that message.
    ///
    /// # Errors
    ///
    /// A [`RecordsError`] when the format needs a schema that is not there, a Protobuf schema stands in the
    /// definition itself, a message is named for another format than `protobuf`, virtual records have neither
    /// a template nor a schema, or a recording has a schema.
    pub fn with_schema_of(
        source: Source,
        format: Format,
        schema: Option<SchemaSource>,
        message: Option<String>,
    ) -> Result<Self, RecordsError> {
        let records = Self {
            source,
            format,
            schema,
            message,
            subject: None,
            batch: BatchSize::default(),
        };
        records.check()?;
        Ok(records)
    }

    /// The same records, under that subject of the registry.
    #[must_use]
    pub fn with_subject(mut self, subject: SubjectName) -> Self {
        self.subject = Some(subject);
        self
    }

    /// The same records, with that many existing records, or records of a data file, in one batch.
    #[must_use]
    pub fn with_batch(mut self, batch: BatchSize) -> Self {
        self.batch = batch;
        self
    }

    /// Where the records come from.
    pub fn source(&self) -> &Source {
        &self.source
    }

    /// How a record is written.
    pub fn format(&self) -> Format {
        self.format
    }

    /// The schema of the value of a record, as a path or as itself.
    pub fn schema(&self) -> Option<&SchemaSource> {
        self.schema.as_ref()
    }

    /// For Protobuf: the name of the message that a record is, or `None` for the first message of the file.
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// The subject under which the registry has the schema, or `None` for the name of the topic and `-value`.
    pub fn subject(&self) -> Option<&SubjectName> {
        self.subject.as_ref()
    }

    /// How many existing records, or records of a data file, one batch holds.
    pub fn batch(&self) -> BatchSize {
        self.batch
    }

    fn check(&self) -> Result<(), RecordsError> {
        let protobuf = self.format.as_str() == PROTOBUF;
        if self.format != Format::Json && self.schema.is_none() {
            return Err(RecordsError::NoSchema { format: self.format });
        }
        if protobuf && matches!(self.schema, Some(SchemaSource::Inline(_))) {
            return Err(RecordsError::ProtobufInline);
        }
        if self.message.is_some() && !protobuf {
            return Err(RecordsError::MessageWithoutProtobuf { format: self.format });
        }
        if let Source::Virtual(records) = &self.source
            && records.template.is_none()
            && self.schema.is_none()
        {
            return Err(RecordsError::NothingToMakeRecordsFrom);
        }
        if matches!(self.source, Source::Recording(_)) && (self.schema.is_some() || self.format != Format::Json) {
            return Err(RecordsError::NotForThatSource {
                key: if self.schema.is_some() { "schema" } else { "format" },
                from: "a recording",
            });
        }
        Ok(())
    }
}

/// The word of the format whose schema is always a file, and which alone names a message.
const PROTOBUF: &str = "protobuf";

/// What is wrong with [`Records`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordsError {
    /// The records name two sources.
    #[error("the records of a topic come from one source, and these name {first} and {second}")]
    TwoSources {
        /// The first source.
        first: &'static str,
        /// The second source.
        second: &'static str,
    },
    /// A key that its source does not have.
    #[error("`{key}` is no key of records from {from}")]
    NotForThatSource {
        /// The key.
        key: &'static str,
        /// The source, as `a recording`.
        from: &'static str,
    },
    /// Virtual records with neither existing nor arriving records.
    #[error("virtual records have `existing`, `arriving` or both")]
    NoRecords,
    /// More existing records than a log has offsets.
    #[error("{existing} existing records are more than a log has offsets")]
    TooManyExisting {
        /// The number of existing records.
        existing: u64,
    },
    /// Virtual records with neither a template nor a schema.
    #[error("virtual records have a `template` or a `schema` to be made from")]
    NothingToMakeRecordsFrom,
    /// A format that needs a schema, without one.
    #[error("the format `{format}` needs a `schema`")]
    NoSchema {
        /// The format.
        format: Format,
    },
    /// A Protobuf schema that stands in the definition itself.
    #[error("a Protobuf schema is text of its own kind, so `schema` is the path of its file")]
    ProtobufInline,
    /// A message for another format than Protobuf.
    #[error("`message` names a message of Protobuf, and the format is `{format}`")]
    MessageWithoutProtobuf {
        /// The format.
        format: Format,
    },
}

/// The path of a file of the workspace, relative to the directory of the workspace: `templates/order.json`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct FilePath(String);

impl FilePath {
    /// The path, as the definition writes it.
    pub fn new(path: impl Into<String>) -> Self {
        Self(path.into())
    }

    /// The path.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FilePath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The template of virtual records: the path of its file, or the template itself.
///
/// A string is a path, and a map or a list is the template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateSource {
    /// The path of a file of the workspace's `templates/` directory.
    File(FilePath),
    /// The template itself, which a test writes in its world.
    Inline(Template),
}

impl serde::Serialize for TemplateSource {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::File(path) => path.serialize(serializer),
            Self::Inline(template) => Written(template.as_value()).serialize(serializer),
        }
    }
}

impl<'de> serde::Deserialize<'de> for TemplateSource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let Read(value) = Read::deserialize(deserializer)?;
        match value {
            Value::Text(path) => Ok(Self::File(FilePath(path))),
            value @ (Value::Object(_) | Value::List(_)) => Template::new(value)
                .map(Self::Inline)
                .map_err(|error: TemplateError| D::Error::custom(error)),
            _ => Err(D::Error::custom(
                "a template is the path of its file, or a map or a list that is the template",
            )),
        }
    }
}

/// The schema of the records of a topic: the path of its file, or the schema itself.
///
/// A string is a path. A map is the schema: an Avro schema or a JSON Schema, which are JSON documents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaSource {
    /// The path of a file of the workspace's `schemas/` directory.
    File(FilePath),
    /// The schema itself, as a JSON document.
    Inline(Value),
}

impl serde::Serialize for SchemaSource {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::File(path) => path.serialize(serializer),
            Self::Inline(schema) => Written(schema).serialize(serializer),
        }
    }
}

impl<'de> serde::Deserialize<'de> for SchemaSource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let Read(value) = Read::deserialize(deserializer)?;
        match value {
            Value::Text(path) => Ok(Self::File(FilePath(path))),
            value @ Value::Object(_) => Ok(Self::Inline(value)),
            _ => Err(D::Error::custom(
                "a schema is the path of its file, or a map that is the schema",
            )),
        }
    }
}

/// How many records arrive in a topic, over all its partitions: `c` records each `u` milliseconds.
///
/// Its text is a count, a `/` and a unit: `50/s`, `90/m`, `1000/h`.
///
/// ```
/// use gaslightmq_virtual_log::{Rate, RateError};
///
/// let rate: Rate = "50/s".parse()?;
/// assert_eq!((rate.count(), rate.per_millis()), (50, 1000));
/// assert_eq!(rate.to_string(), "50/s");
/// assert!("0/s".parse::<Rate>().is_err());
/// # Ok::<(), RateError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Rate {
    count: NonZeroU64,
    unit: RateUnit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RateUnit {
    Second,
    Minute,
    Hour,
}

impl RateUnit {
    const fn millis(self) -> u64 {
        match self {
            Self::Second => 1000,
            Self::Minute => 60_000,
            Self::Hour => 3_600_000,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Second => "s",
            Self::Minute => "m",
            Self::Hour => "h",
        }
    }
}

impl Rate {
    /// That many records each second.
    pub const fn per_second(count: NonZeroU64) -> Self {
        Self {
            count,
            unit: RateUnit::Second,
        }
    }

    /// That many records each minute.
    pub const fn per_minute(count: NonZeroU64) -> Self {
        Self {
            count,
            unit: RateUnit::Minute,
        }
    }

    /// That many records each hour.
    pub const fn per_hour(count: NonZeroU64) -> Self {
        Self {
            count,
            unit: RateUnit::Hour,
        }
    }

    /// `c`: how many records arrive in each stretch of [`per_millis`](Rate::per_millis).
    pub const fn count(self) -> u64 {
        self.count.get()
    }

    /// `u`: the milliseconds in which [`count`](Rate::count) records arrive.
    pub const fn per_millis(self) -> u64 {
        self.unit.millis()
    }
}

impl fmt::Display for Rate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}/{}", self.count, self.unit.as_str())
    }
}

impl FromStr for Rate {
    type Err = RateError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let not_a_rate = || RateError::NotARate { text: text.to_owned() };
        let (count, unit) = text.split_once('/').ok_or_else(not_a_rate)?;
        let unit = match unit {
            "s" => RateUnit::Second,
            "m" => RateUnit::Minute,
            "h" => RateUnit::Hour,
            _ => return Err(not_a_rate()),
        };
        if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(not_a_rate());
        }
        let count: u64 = count.parse().map_err(|_| not_a_rate())?;
        let count = NonZeroU64::new(count).ok_or_else(|| RateError::Zero { text: text.to_owned() })?;
        Ok(Self { count, unit })
    }
}

impl TryFrom<String> for Rate {
    type Error = RateError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<Rate> for String {
    fn from(rate: Rate) -> Self {
        rate.to_string()
    }
}

/// What is wrong with a [`Rate`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RateError {
    /// The text is no count, `/` and unit.
    #[error("{text:?} is no rate: a rate is a count, a `/` and `s`, `m` or `h`, as `50/s`")]
    NotARate {
        /// The text.
        text: String,
    },
    /// The count is zero.
    #[error("the rate {text:?} has no records: leave `arriving` out for a topic without arriving records")]
    Zero {
        /// The text.
        text: String,
    },
}

/// How many existing records, or records of a data file, one batch holds: the key `batch`, 100 by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct BatchSize(NonZeroU32);

impl BatchSize {
    /// The size of a batch when a definition names none.
    pub const DEFAULT: Self = Self(NonZeroU32::new(100).expect("100 is not zero"));

    /// That many records in one batch.
    ///
    /// # Errors
    ///
    /// [`BatchSizeError`] for zero.
    pub fn new(records: u32) -> Result<Self, BatchSizeError> {
        NonZeroU32::new(records).map(Self).ok_or(BatchSizeError)
    }

    /// How many records.
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl Default for BatchSize {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<u32> for BatchSize {
    type Error = BatchSizeError;

    fn try_from(records: u32) -> Result<Self, Self::Error> {
        Self::new(records)
    }
}

impl From<BatchSize> for u32 {
    fn from(size: BatchSize) -> Self {
        size.get()
    }
}

/// A batch of no records.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a batch holds at least one record")]
pub struct BatchSizeError;

/// The stretch of time whose arriving records form one batch: the key `linger`, `100ms` by default.
///
/// The clock of the World ticks every `linger`, counted from its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "TimeSpan", into = "TimeSpan")]
pub struct Linger(TimeSpan);

impl Linger {
    /// The linger when a definition names none.
    pub const DEFAULT: Self = Self(TimeSpan::from_millis(100));

    /// That stretch of time.
    ///
    /// # Errors
    ///
    /// [`LingerError`] for no time at all.
    pub fn new(span: TimeSpan) -> Result<Self, LingerError> {
        if span == TimeSpan::ZERO {
            Err(LingerError)
        } else {
            Ok(Self(span))
        }
    }

    /// The stretch of time.
    pub const fn span(self) -> TimeSpan {
        self.0
    }

    /// The whole milliseconds, at least one.
    pub(crate) const fn millis(self) -> u64 {
        self.0.as_millis()
    }
}

impl Default for Linger {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<TimeSpan> for Linger {
    type Error = LingerError;

    fn try_from(span: TimeSpan) -> Result<Self, Self::Error> {
        Self::new(span)
    }
}

impl From<Linger> for TimeSpan {
    fn from(linger: Linger) -> Self {
        linger.0
    }
}

/// A linger of no time, in which no batch could form.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`linger` is longer than no time")]
pub struct LingerError;

/// The keys of `records` as a definition writes them, in the order in which GaslightMQ writes them.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRecords {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    file: Option<FilePath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recording: Option<RecordingId>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "format_text")]
    format: Option<Format>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema: Option<SchemaSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "subject_text")]
    subject: Option<SubjectName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template: Option<TemplateSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<TemplateText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    existing: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    arriving: Option<Rate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch: Option<BatchSize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    linger: Option<Linger>,
}

impl TryFrom<RawRecords> for Records {
    type Error = RecordsError;

    fn try_from(raw: RawRecords) -> Result<Self, Self::Error> {
        let virtual_keys = [
            ("template", raw.template.is_some()),
            ("key", raw.key.is_some()),
            ("existing", raw.existing.is_some()),
            ("arriving", raw.arriving.is_some()),
            ("linger", raw.linger.is_some()),
        ];
        let is_virtual = virtual_keys.iter().any(|(_, present)| *present);
        let sources: Vec<&'static str> = [
            ("a data file", raw.file.is_some()),
            ("a recording", raw.recording.is_some()),
            ("virtual records", is_virtual),
        ]
        .into_iter()
        .filter_map(|(source, present)| present.then_some(source))
        .collect();
        if let [first, second, ..] = sources.as_slice() {
            return Err(RecordsError::TwoSources { first, second });
        }
        let source = if let Some(file) = raw.file {
            Source::File(file)
        } else if let Some(recording) = raw.recording {
            if raw.batch.is_some() {
                return Err(RecordsError::NotForThatSource {
                    key: "batch",
                    from: "a recording",
                });
            }
            Source::Recording(recording)
        } else if is_virtual {
            let mut records = VirtualRecords::new(raw.existing.unwrap_or(0), raw.arriving)?;
            records.template = raw.template;
            records.key = raw.key;
            records.linger = raw.linger.unwrap_or_default();
            Source::Virtual(records)
        } else {
            Source::Produced
        };
        let records = Self {
            source,
            format: raw.format.unwrap_or(Format::Json),
            schema: raw.schema,
            message: raw.message,
            subject: raw.subject,
            batch: raw.batch.unwrap_or_default(),
        };
        records.check()?;
        Ok(records)
    }
}

impl From<Records> for RawRecords {
    fn from(records: Records) -> Self {
        let mut raw = RawRecords {
            file: None,
            recording: None,
            format: (records.format != Format::Json).then_some(records.format),
            schema: records.schema,
            message: records.message,
            subject: records.subject,
            template: None,
            key: None,
            existing: None,
            arriving: None,
            batch: (records.batch != BatchSize::default()).then_some(records.batch),
            linger: None,
        };
        match records.source {
            Source::Produced => {}
            Source::File(file) => raw.file = Some(file),
            Source::Recording(recording) => raw.recording = Some(recording),
            Source::Virtual(virtual_records) => {
                raw.template = virtual_records.template;
                raw.key = virtual_records.key;
                raw.existing = (virtual_records.existing != 0).then_some(virtual_records.existing);
                raw.arriving = virtual_records.arriving;
                raw.linger = (virtual_records.linger != Linger::default()).then_some(virtual_records.linger);
            }
        }
        raw
    }
}

/// A [`Format`] as its word: `json`.
mod format_text {
    use gaslightmq_schema::Format;
    use serde::Deserialize as _;

    #[expect(
        clippy::ref_option,
        clippy::trivially_copy_pass_by_ref,
        reason = "the signature that `serde(with)` asks for"
    )]
    pub(super) fn serialize<S: serde::Serializer>(format: &Option<Format>, serializer: S) -> Result<S::Ok, S::Error> {
        match format {
            Some(format) => serializer.serialize_some(format.as_str()),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Format>, D::Error> {
        let word = String::deserialize(deserializer)?;
        word.parse().map(Some).map_err(serde::de::Error::custom)
    }
}

/// A [`SubjectName`] as its text.
mod subject_text {
    use gaslightmq_schema::SubjectName;
    use serde::Deserialize as _;

    #[expect(clippy::ref_option, reason = "the signature that `serde(with)` asks for")]
    pub(super) fn serialize<S: serde::Serializer>(
        subject: &Option<SubjectName>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match subject {
            Some(subject) => serializer.serialize_some(subject.as_str()),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<SubjectName>, D::Error> {
        let text = String::deserialize(deserializer)?;
        SubjectName::new(text).map(Some).map_err(serde::de::Error::custom)
    }
}
