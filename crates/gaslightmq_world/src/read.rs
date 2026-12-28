//! Reading a world definition with the texts of its files into the start of a World.
//!
//! The reading is the validation of a world: whatever does not fit is a [`WorldMisfit`] with the path of its key,
//! and a world that has one does not read.

mod data_file;
mod template_type;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Format, Schema, SchemaId, SubjectName, Subjects};
use gaslightmq_virtual_log::{
    FilePath, Placeholder, RecordValues, Records, SchemaSource, Source, Template, TemplateSource, VirtualRecords,
    VirtualTopic, VirtualTopicError, WorldTopic,
};

use crate::definition::{TopicDefinition, WorldDefinition};
use crate::files::WorldFiles;
use crate::start::{TopicRecords, TopicStart, WorldStart, WorldStartError};
use crate::world::World;

/// A world definition read with the texts of its files: the start of a World, the virtual records of its topics,
/// and its subjects.
///
/// [`WorldDefinition::read`] gives it, and it is the whole of what a broker starts from:
/// the World starts from [`start`](ReadWorld::start), the broker makes the records of each
/// [virtual topic](ReadWorld::virtual_topics), and the registry of the environment serves the
/// [subjects](ReadWorld::subjects).
///
/// A topic whose records come from a recording starts empty here: whoever starts the broker reads the recording.
#[derive(Debug, Clone)]
pub struct ReadWorld {
    start: WorldStart,
    virtual_topics: Vec<VirtualTopic>,
    subjects: Subjects,
}

impl ReadWorld {
    /// The start of the World: its nodes, its topics with their stored logs, and its groups.
    pub fn start(&self) -> &WorldStart {
        &self.start
    }

    /// The virtual records of each topic that has them, in the order of the definition.
    pub fn virtual_topics(&self) -> &[VirtualTopic] {
        &self.virtual_topics
    }

    /// The subjects of the World: one for each topic with a schema, each with the ID of its schema.
    pub fn subjects(&self) -> &Subjects {
        &self.subjects
    }

    /// The three parts, for whoever starts a broker from them.
    pub fn into_parts(self) -> (WorldStart, Vec<VirtualTopic>, Subjects) {
        (self.start, self.virtual_topics, self.subjects)
    }
}

/// Why a world definition does not read: everything that does not fit, each with the path of its key.
///
/// ```
/// use gaslightmq_world::{WorldMisfit, WorldReadError};
///
/// let error = WorldReadError {
///     errors: vec![WorldMisfit {
///         key: "topics[0].records.template".to_owned(),
///         reason: "the file `templates/order.json` is not in the workspace".to_owned(),
///     }],
/// };
/// assert_eq!(
///     error.to_string(),
///     "the world does not read: topics[0].records.template: the file `templates/order.json` is not in the workspace",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the world does not read: {}", each(.errors))]
pub struct WorldReadError {
    /// Everything that does not fit, in the order of the keys of the definition. There is at least one.
    pub errors: Vec<WorldMisfit>,
}

/// One thing of a world definition that does not fit, at the path of its key: `topics[0].records.template`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{key}: {reason}")]
pub struct WorldMisfit {
    /// The path of the key, as the reader of a file writes it.
    pub key: String,
    /// What is wrong there, with the file and the place in it when a file does not fit.
    pub reason: String,
}

/// The misfits, one after the other.
fn each(errors: &[WorldMisfit]) -> String {
    errors.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")
}

impl WorldDefinition {
    /// Reads the world with the texts of the files that it names, into the start of a World.
    ///
    /// The reading is the validation of a world: a file that is not there, a template that does not read, a list
    /// that the world does not name, a schema that a template does not fit and a line of a data file that does not
    /// fit its topic each fail it, with the path of its key, and the file and the place in it.
    /// It says everything that does not fit, and not only the first.
    ///
    /// | Follows from the definition | As |
    /// |---|---|
    /// | The cluster ID | `derive(seed, hash("cluster-id"), hash(name))`, with the name of the world. |
    /// | The ID of each topic | The first topic of its name that the World has. |
    /// | The subjects | One for each topic with a schema, under `subject` or the name of the topic and `-value`. |
    /// | The records of a data file | Stored, in batches of `batch` records, with the partition of each line or the one that Kafka's default partitioner picks from its key. |
    /// | The virtual records | Their template, their schema and the ID of that schema. |
    ///
    /// # Errors
    ///
    /// A [`WorldReadError`] with everything that does not fit.
    pub fn read(&self, files: &WorldFiles) -> Result<ReadWorld, WorldReadError> {
        let mut reading = Reading {
            world: self,
            files,
            errors: Vec::new(),
        };
        let start = reading.structure();
        let sources = reading.sources();
        let subjects = reading.subjects(&sources);
        let (start, virtual_topics) = reading.records(start, sources, &subjects);
        if reading.errors.is_empty()
            && let Err(error) = World::new(start.clone())
        {
            let key = reading.key_of(&error);
            reading.misfit(key, error.to_string());
        }
        if reading.errors.is_empty() {
            Ok(ReadWorld {
                start,
                virtual_topics,
                subjects,
            })
        } else {
            Err(WorldReadError { errors: reading.errors })
        }
    }
}

/// What one topic reads as before the subjects have their IDs.
struct TopicSource<'a> {
    index: usize,
    topic: &'a TopicDefinition,
    partitions: NonZeroU32,
    records: Option<&'a Records>,
    schema: Option<Schema>,
    subject: Option<SubjectName>,
    template: Option<Template>,
    /// Whether everything of the topic fit so far, so that its records can be made.
    fits: bool,
}

/// A reading on its way: the world, its files, and what did not fit so far.
struct Reading<'a> {
    world: &'a WorldDefinition,
    files: &'a WorldFiles,
    errors: Vec<WorldMisfit>,
}

impl<'a> Reading<'a> {
    fn misfit(&mut self, key: impl Into<String>, reason: impl Into<String>) {
        self.errors.push(WorldMisfit {
            key: key.into(),
            reason: reason.into(),
        });
    }

    /// The text of a file that the world names, or `None` with a misfit at `key` when it is not there or no text.
    fn text_of(&mut self, path: &FilePath, key: &str) -> Option<String> {
        let Some(bytes) = self.files.get(path) else {
            self.misfit(key, format!("the file `{path}` is not in the workspace"));
            return None;
        };
        match std::str::from_utf8(bytes) {
            Ok(text) => Some(text.to_owned()),
            Err(invalid) => {
                self.misfit(key, format!("the file `{path}` is no UTF-8 text: {invalid}"));
                None
            }
        }
    }

    /// The nodes, the cluster, the topics without their records, and the groups, with what does not fit.
    fn structure(&mut self) -> WorldStart {
        let world = self.world;
        let seed = world.seed();
        let nodes = world.brokers().ids();
        let mut start = WorldStart::new(seed.cluster_id(Some(world.name().as_str())))
            .with_seed(seed)
            .starting_at(world.start())
            .with_nodes(nodes.iter().copied())
            .with_configs(world.configs().clone());
        // What a broker of Kafka requires of its properties when it starts, with every one of them set.
        if let Err(error) = world.configs().topic_defaults.check_start() {
            self.misfit("configs", error.to_string());
        }
        let mut names = BTreeSet::new();
        for (index, topic) in world.topics().iter().enumerate() {
            let key = format!("topics[{index}]");
            if !names.insert(topic.name()) {
                self.misfit(format!("{key}.name"), format!("topic {} is named twice", topic.name()));
                continue;
            }
            // What Kafka refuses a new topic for when it has read every value of its properties.
            if let Err(error) = topic.configs().check_in(world.configs()) {
                self.misfit(format!("{key}.configs"), error.to_string());
            }
            let replication = topic
                .replication()
                .unwrap_or(world.configs().default_replication_factor);
            if usize::try_from(replication.get()).map_or(true, |replication| replication > nodes.len()) {
                let reason = format!(
                    "topic {} has {replication} replicas, and the cluster has {} broker nodes",
                    topic.name(),
                    nodes.len()
                );
                match topic.replication() {
                    Some(_) => self.misfit(format!("{key}.replication"), reason),
                    None => self.misfit(
                        key.clone(),
                        format!("{reason}: `default.replication.factor` of `configs`"),
                    ),
                }
            }
            let Some(id) = seed.topic_id(topic.name(), 0) else {
                self.misfit(format!("{key}.name"), "the seed derives no topic ID for the topic");
                continue;
            };
            let mut topic_start = TopicStart::new(topic.name().clone(), id).with_configs(topic.configs().clone());
            if let Some(partitions) = topic.partitions() {
                topic_start = topic_start.with_partitions(partitions);
            }
            if let Some(replication) = topic.replication() {
                topic_start = topic_start.with_replication(replication);
            }
            start = start.with_topic(topic_start);
        }
        let mut groups = BTreeSet::new();
        for (index, group) in world.groups().iter().enumerate() {
            if groups.insert(group) {
                start = start.with_group(group.clone());
            } else {
                self.misfit(format!("groups[{index}].name"), format!("group {group} is named twice"));
            }
        }
        start
    }

    /// The schema and the template of every topic, read from their files.
    fn sources(&mut self) -> Vec<TopicSource<'a>> {
        let world = self.world;
        let mut sources = Vec::new();
        for (index, topic) in world.topics().iter().enumerate() {
            let partitions = topic.partitions().unwrap_or(world.configs().num_partitions);
            let Some(partitions) = NonZeroU32::new(partitions.value()) else {
                continue;
            };
            let records = topic.records();
            let key = format!("topics[{index}].records");
            let misfits_before = self.errors.len();
            let schema = records.and_then(|records| self.schema(records, &key));
            let subject = schema.as_ref().and(records).map(|records| {
                records
                    .subject()
                    .cloned()
                    .unwrap_or_else(|| SubjectName::value_of(topic.name().as_str()))
            });
            let template = match records.map(Records::source) {
                Some(Source::Virtual(virtual_records)) => {
                    self.key_lists(virtual_records, &key);
                    let template = self.template(virtual_records, &key);
                    if let Some(template) = &template {
                        self.template_fits(index, template, schema.as_ref(), partitions);
                    }
                    template
                }
                _ => None,
            };
            sources.push(TopicSource {
                index,
                topic,
                partitions,
                records,
                schema,
                subject,
                template,
                fits: self.errors.len() == misfits_before,
            });
        }
        sources
    }

    /// The schema of the records, read in their format, with their message.
    fn schema(&mut self, records: &Records, key: &str) -> Option<Schema> {
        let key = format!("{key}.schema");
        let text = match records.schema()? {
            SchemaSource::File(path) => self.text_of(path, &key)?,
            SchemaSource::Inline(document) => document.to_json(),
        };
        let read = match records.format() {
            Format::Json => Schema::json(&text),
            Format::Avro => Schema::avro(&text),
            Format::Protobuf => Schema::protobuf(&text),
        };
        let in_file = |reason: String| match records.schema() {
            Some(SchemaSource::File(path)) => format!("{path}: {reason}"),
            _ => reason,
        };
        let schema = match read {
            Ok(schema) => schema,
            Err(error) => {
                self.misfit(key, in_file(error.to_string()));
                return None;
            }
        };
        match records.message() {
            None => Some(schema),
            Some(message) => match schema.message(message) {
                Ok(schema) => Some(schema),
                Err(error) => {
                    let key = key.replace(".schema", ".message");
                    self.misfit(key, error.to_string());
                    None
                }
            },
        }
    }

    /// The template of virtual records, read from its file when the definition names one.
    fn template(&mut self, records: &VirtualRecords, key: &str) -> Option<Template> {
        let key = format!("{key}.template");
        match records.template()? {
            TemplateSource::Inline(template) => Some(template.clone()),
            TemplateSource::File(path) => {
                let text = self.text_of(path, &key)?;
                match Template::from_json(&text) {
                    Ok(template) => Some(template),
                    Err(error) => {
                        self.misfit(key, format!("{path}: {error}"));
                        None
                    }
                }
            }
        }
    }

    /// Checks that every `{{pick}}` of the key names a list of the world.
    fn key_lists(&mut self, records: &VirtualRecords, key: &str) {
        let Some(text) = records.key() else {
            return;
        };
        for placeholder in text.placeholders() {
            if let Placeholder::Pick { list } = placeholder
                && self.world.lists().get(list).is_none()
            {
                self.misfit(
                    format!("{key}.key"),
                    format!("`{{{{pick {list}}}}}` names a list that the world does not have"),
                );
            }
        }
    }

    /// Checks that every `{{pick}}` of the template names a list of the world, and that every record of the
    /// template fits the schema, from the types of the template.
    fn template_fits(&mut self, index: usize, template: &Template, schema: Option<&Schema>, partitions: NonZeroU32) {
        let key = format!("topics[{index}].records.template");
        let in_file =
            |reason: String| match self.world.topics()[index]
                .records()
                .and_then(|records| match records.source() {
                    Source::Virtual(virtual_records) => virtual_records.template(),
                    _ => None,
                }) {
                Some(TemplateSource::File(path)) => format!("{path}: {reason}"),
                _ => reason,
            };
        let reason = match template_type::of(template, self.world.lists(), partitions) {
            Ok(value_type) => match schema.map(|schema| schema.fits_every(&value_type)) {
                None | Some(Ok(())) => return,
                Some(Err(misfit)) => misfit.to_string(),
            },
            Err(unknown) => unknown,
        };
        let reason = in_file(reason);
        self.misfit(key, reason);
    }

    /// The subjects of the World: those of every topic with a schema.
    ///
    /// Two topics with one subject name one schema; a topic that names another schema for it does not fit.
    fn subjects(&mut self, sources: &[TopicSource<'_>]) -> Subjects {
        let mut first: BTreeMap<&SubjectName, (usize, &Schema)> = BTreeMap::new();
        let mut subjects = Vec::new();
        for source in sources {
            let (Some(subject), Some(schema)) = (&source.subject, &source.schema) else {
                continue;
            };
            match first.get(subject) {
                Some((earlier, earlier_schema)) if *earlier_schema != schema => {
                    let key = if source.records.and_then(Records::subject).is_some() {
                        format!("topics[{}].records.subject", source.index)
                    } else {
                        format!("topics[{}].records.schema", source.index)
                    };
                    self.misfit(
                        key,
                        format!("the subject `{subject}` has another schema in topics[{earlier}]"),
                    );
                }
                Some(_) => {}
                None => {
                    first.insert(subject, (source.index, schema));
                    subjects.push((subject.clone(), schema.clone()));
                }
            }
        }
        Subjects::new(subjects).unwrap_or_default()
    }

    /// The records of every topic: the stored logs of its data file, or its virtual records.
    fn records(
        &mut self,
        mut start: WorldStart,
        sources: Vec<TopicSource<'_>>,
        subjects: &Subjects,
    ) -> (WorldStart, Vec<VirtualTopic>) {
        let mut virtual_topics = Vec::new();
        for source in sources {
            let Some(records) = source.records.filter(|_| source.fits) else {
                continue;
            };
            let key = format!("topics[{}].records", source.index);
            let schema = match (&source.schema, &source.subject) {
                (Some(schema), Some(subject)) => match subjects.get(subject) {
                    Some(subject) => Some((schema.clone(), subject.id())),
                    None => continue,
                },
                _ => None,
            };
            let topic_records = match records.source() {
                Source::Produced | Source::Recording(_) => continue,
                Source::File(path) => {
                    let Some(text) = self.text_of(path, &format!("{key}.file")) else {
                        continue;
                    };
                    match data_file::read(
                        &text,
                        &data_file::Topic {
                            partitions: source.partitions,
                            schema: schema.as_ref(),
                            batch: records.batch(),
                            start: self.world.start(),
                        },
                    ) {
                        Ok(logs) => TopicRecords::Stored(logs),
                        Err(reason) => {
                            self.misfit(format!("{key}.file"), format!("{path}: {reason}"));
                            continue;
                        }
                    }
                }
                Source::Virtual(virtual_records) => {
                    if source.template.is_none() && schema.is_none() {
                        continue;
                    }
                    match self.virtual_topic(&source, virtual_records, records, schema) {
                        Some(topic) => virtual_topics.push(topic),
                        None => continue,
                    }
                    TopicRecords::Virtual {
                        existing: virtual_records.existing(),
                    }
                }
            };
            if let Some(topic) = start.topics.iter_mut().find(|topic| topic.name == *source.topic.name()) {
                topic.records = topic_records;
            }
        }
        (start, virtual_topics)
    }

    /// The virtual records of a topic, or `None` with a misfit.
    fn virtual_topic(
        &mut self,
        source: &TopicSource<'_>,
        virtual_records: &VirtualRecords,
        records: &Records,
        schema: Option<(Schema, SchemaId)>,
    ) -> Option<VirtualTopic> {
        let key = format!("topics[{}].records", source.index);
        let made = VirtualTopic::new(
            WorldTopic {
                seed: self.world.seed(),
                start: self.world.start(),
                topic: source.topic.name().clone(),
                partitions: source.partitions,
            },
            virtual_records,
            records.batch(),
            RecordValues {
                template: source.template.clone(),
                schema,
            },
            self.world.lists(),
        );
        match made {
            Ok(topic) => Some(topic),
            Err(error) => {
                let place = match &error {
                    VirtualTopicError::UnknownList { path, .. } if path.as_str() == "key" => "key",
                    VirtualTopicError::UnknownList { .. } => "template",
                    VirtualTopicError::BeforeTheEpoch { .. } => "existing",
                    VirtualTopicError::DoesNotFit { .. } | VirtualTopicError::NothingToMakeRecordsFrom => "schema",
                };
                self.misfit(format!("{key}.{place}"), error.to_string());
                None
            }
        }
    }

    /// The key of a definition that the start of a World it gave does not fit.
    fn key_of(&self, error: &WorldStartError) -> String {
        let topic_key = |name: &TopicName| {
            self.world
                .topics()
                .iter()
                .position(|topic| topic.name() == name)
                .map_or_else(|| "topics".to_owned(), |index| format!("topics[{index}]"))
        };
        match error {
            WorldStartError::NoNode | WorldStartError::DuplicateNode { .. } => "brokers".to_owned(),
            WorldStartError::DuplicateGroup { .. } => "groups".to_owned(),
            WorldStartError::InvalidTopicDefaults { .. } => "configs".to_owned(),
            WorldStartError::InvalidTopicConfigs { topic, .. } => format!("{}.configs", topic_key(topic)),
            WorldStartError::DuplicateTopic { topic }
            | WorldStartError::ReplicationAboveNodes { topic, .. }
            | WorldStartError::TooManyRecords { topic, .. } => topic_key(topic),
            WorldStartError::NoSuchPartition { partition }
            | WorldStartError::LogEndsBeforeStart { partition, .. }
            | WorldStartError::BatchOutOfPlace { partition, .. } => topic_key(partition.topic()),
        }
    }
}
