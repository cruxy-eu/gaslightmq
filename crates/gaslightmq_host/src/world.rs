//! What the host says about the World of an environment with a broker.

#[cfg(feature = "simulated")]
use std::num::NonZeroU32;
#[cfg(feature = "simulated")]
use std::sync::Arc;

use gaslightmq_clock::{Instant, Speed, UtcInstant};
#[cfg(feature = "simulated")]
use gaslightmq_incident::PartitionCount;
#[cfg(feature = "simulated")]
use gaslightmq_kernel::{Offset, TopicName};
#[cfg(feature = "simulated")]
use gaslightmq_schema::{Frame, Subjects, Value};
#[cfg(feature = "simulated")]
use gaslightmq_wire::Record;
#[cfg(feature = "simulated")]
use gaslightmq_workspace::Revision;
#[cfg(feature = "simulated")]
use gaslightmq_world::{Brokers, RecordSource, Topic, TopicDefinition, World, WorldDefinition, WorldName, WorldTitle};
#[cfg(feature = "simulated")]
use gaslightmq_world_seed::SeedTakes;

/// Where the clock of an environment with a broker stands, and how fast it runs.
///
/// The clock of the broker is the clock of its whole environment: the proxy, its rules, its scenario and its journal
/// read it. It starts at the `start` of the world definition, and at [`Instant::ZERO`] of the environment.
///
/// ```
/// use gaslightmq_clock::{Duration, Instant, Speed};
/// use gaslightmq_host::prelude::*;
///
/// let clock = ClockState {
///     now: "2026-01-01T00:03:20.000Z".parse().expect("an instant in UTC"),
///     at: Instant::ZERO + Duration::from_secs(200),
///     speed: Speed::times(10),
/// };
/// assert!(!clock.speed.is_paused());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockState {
    /// The instant of the clock in UTC: the `start` of the world, and the time that the clock has run.
    pub now: UtcInstant,
    /// The time that the clock has run since the environment started, as the time of a journal entry and the timing
    /// of a call say it.
    pub at: Instant,
    /// How many times real time the clock runs. [`Speed::PAUSED`] is a clock that stands still.
    pub speed: Speed,
}

/// The World of an environment with a broker, at one instant of its clock: [`Host::world`](crate::Host::world) gives
/// it, as the crate of the World has it.
///
/// Whoever shows it makes a view of its own from it: the World says the nodes, the topics with their partitions and
/// logs, and the groups, and the definition says where the records of each topic come from.
/// A topic that a client created is in the World alone.
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldState {
    /// The world definition that the World started from, or `None` for a World that started empty.
    pub definition: Option<Arc<WorldDefinition>>,
    /// The World at the instant of `clock`: the virtual records that arrived by then lie in its logs.
    pub world: World,
    /// Where the clock of the World stands, and how fast it runs.
    pub clock: ClockState,
}

#[cfg(feature = "simulated")]
impl WorldState {
    /// The World as a world definition under `name`: the starting state that a broker starts from again.
    ///
    /// | The definition holds | And not |
    /// |---|---|
    /// | The seed, the start, the broker nodes and the properties of the cluster. | The clock: a saved world starts at its `start` again. |
    /// | The topics that are there, with the partitions and the replicas that they have now. | The records that clients produced. |
    /// | The properties of each topic, and where its records come from. | The state of the nodes, the leaders and their epochs. |
    /// | The groups that are there, by their IDs. | The members of a group, and its committed offsets. |
    ///
    /// - **The topics of the definition that the World started from come first**, in the order of that definition,
    ///   and the topics that clients created follow in the order of their names.
    /// - **A topic keeps where its records come from** while it is the topic of the definition. A topic that a
    ///   client created starts empty, also under the name of a topic of the definition that is gone.
    /// - **The lists of the definition stay**, because the templates of its topics pick from them.
    pub(crate) fn saved_as(&self, name: WorldName, title: Option<WorldTitle>) -> WorldDefinition {
        let world = &self.world;
        let started_from = self.definition.as_deref();
        let mut saved = WorldDefinition::new(name)
            .with_seed(world.seed())
            .starting_at(world.started_at())
            .with_configs(world.configs().clone());
        if let Some(title) = title {
            saved = saved.with_title(title);
        }
        // The nodes of a World never change, so they are the ones that its definition wrote, in the form that it
        // wrote them in. The empty World has the one node of every world.
        if let Some(definition) = started_from {
            saved = saved
                .with_brokers(definition.brokers().clone())
                .with_lists(definition.lists().clone());
        } else {
            saved = saved.with_brokers(Brokers::default());
        }
        let defined = started_from.map_or(&[][..], WorldDefinition::topics);
        let of_the_definition = defined
            .iter()
            .filter_map(|defined| world.topic(defined.name()).map(|topic| (defined.name(), topic)));
        let created_by_clients = world
            .topics()
            .iter()
            .filter(|(name, _)| !defined.iter().any(|defined| defined.name() == *name));
        for (name, topic) in of_the_definition.chain(created_by_clients) {
            let records = defined
                .iter()
                .find(|defined| defined.name() == name)
                .and_then(TopicDefinition::records)
                .filter(|_| topic.source() != RecordSource::Produced);
            saved = saved.with_topic(saved_topic(name, topic, records.cloned()));
        }
        world
            .groups()
            .keys()
            .fold(saved, |saved, group| saved.with_group(group.clone()))
    }
}

/// A topic of a World as a world definition writes it: its partitions and its replicas as they are now, its
/// properties, and where its records come from.
#[cfg(feature = "simulated")]
fn saved_topic(name: &TopicName, topic: &Topic, records: Option<gaslightmq_virtual_log::Records>) -> TopicDefinition {
    let mut saved = TopicDefinition::new(name.clone()).with_configs(topic.configs().clone());
    let partitions = u32::try_from(topic.partitions().len())
        .ok()
        .and_then(|count| PartitionCount::new(count).ok());
    if let Some(partitions) = partitions {
        saved = saved.with_partitions(partitions);
    }
    let replicas = topic.partitions().first().map(|partition| partition.replicas().len());
    if let Some(replication) = replicas
        .and_then(|replicas| u32::try_from(replicas).ok())
        .and_then(NonZeroU32::new)
    {
        saved = saved.with_replication(replication);
    }
    match records {
        Some(records) => saved.with_records(records),
        None => saved,
    }
}

/// The world that a seed wrote into the workspace: [`Host::seed_world`](crate::Host::seed_world) gives it.
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorldSeeded {
    /// The revision that the new world has.
    pub revision: Revision,
    /// What the world took of the recording. It took the records when the seed asked for them and the recording
    /// holds them: a recording that is metadata-only holds none.
    pub took: SeedTakes,
}

/// The records of a partition of a World from an offset on, with where its log starts and ends:
/// [`Host::preview_records`](crate::Host::preview_records) gives them.
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewedRecords {
    /// The offset at which the log of the partition starts.
    pub log_start: Offset,
    /// The offset after the last record of the log.
    pub end: Offset,
    /// The records from the offset on, in the order of their offsets.
    pub records: Vec<PreviewedRecord>,
}

/// One record of a [preview](PreviewedRecords).
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewedRecord {
    /// The record as a consumer reads it: its offset, its timestamp, its key, its value and its headers.
    pub record: Record,
    /// Whether the broker made the record up, as a virtual record, or holds it.
    pub made_up: bool,
    /// The value of the record, decoded with the format of its topic, or `None` for a record without a value, for a
    /// topic without a format, and for a value that does not decode.
    pub decoded: Option<Value>,
}

/// How the values of the records of a World decode: the definition that the World started from, which says the
/// format of each of its topics, and the subjects of the World with their schemas.
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, Default)]
pub(crate) struct ValueFormats {
    definition: Option<Arc<WorldDefinition>>,
    subjects: Subjects,
}

#[cfg(feature = "simulated")]
impl ValueFormats {
    /// The formats of the topics of `definition`, with the `subjects` that it reads as.
    pub(crate) fn new(definition: Option<Arc<WorldDefinition>>, subjects: Subjects) -> Self {
        Self { definition, subjects }
    }

    /// The world definition that says the formats, when the World started from one.
    pub(crate) fn definition(&self) -> Option<&Arc<WorldDefinition>> {
        self.definition.as_ref()
    }

    /// The value of a record of `topic`, decoded with the format of the topic.
    ///
    /// | The topic | Its value |
    /// |---|---|
    /// | Has a schema. | Starts with the frame of a schema registry, and decodes with the schema of the ID in that frame. |
    /// | Has the format `json` and no schema. | Is JSON text. |
    /// | Has no records in the definition, or is a topic that a client created under the name of one that is gone. | Has no format. |
    ///
    /// `None` for a topic without a format, and for a value that does not decode: a client may write anything.
    pub(crate) fn decode(&self, world: &World, topic: &TopicName, value: &[u8]) -> Option<Value> {
        let of_the_definition = world.topic(topic)?.source() != RecordSource::Produced;
        let defined = self
            .definition
            .as_ref()?
            .topics()
            .iter()
            .find(|defined| defined.name() == topic)?;
        let records = defined.records().filter(|_| of_the_definition)?;
        if records.schema().is_none() {
            return Value::from_json(std::str::from_utf8(value).ok()?).ok();
        }
        let (frame, body) = Frame::read(records.format(), value).ok()?;
        self.subjects.schema(frame.id())?.decode_framed(&frame, body).ok()
    }
}

#[cfg(test)]
#[cfg(feature = "simulated")]
mod tests {
    use gaslightmq_schema::{Schema, SubjectName};
    use gaslightmq_virtual_log::{FilePath, Records, Source, VirtualRecords};
    use gaslightmq_world::{TopicDefinition, WorldFiles};

    use super::*;

    /// The schema of a click, in the file that the world of these tests names.
    const CLICK_SCHEMA: &str = r#"{"type": "object", "properties": {"id": {"type": "string"}}}"#;
    const CLICK_SCHEMA_FILE: &str = "schemas/click.json";

    /// A world with three topics: `clicks` of JSON with a schema, `views` of JSON without one, and `audit.log`,
    /// which holds what clients produce. Returns the formats of its topics, and the World as it starts.
    fn clicks_world() -> (ValueFormats, World) {
        let hundred = || VirtualRecords::new(100, None).unwrap();
        let clicks = Records::with_schema_of(
            Source::Virtual(hundred()),
            gaslightmq_schema::Format::Json,
            Some(gaslightmq_virtual_log::SchemaSource::File(FilePath::new(
                CLICK_SCHEMA_FILE,
            ))),
            None,
        )
        .unwrap();
        let views = Records::new(Source::Virtual(hundred().with_template(
            gaslightmq_virtual_log::TemplateSource::Inline(
                gaslightmq_virtual_log::Template::from_json(r#"{"id": "view-{{seq}}"}"#).unwrap(),
            ),
        )))
        .unwrap();
        let definition = WorldDefinition::new("clicks-world".parse().unwrap())
            .with_topic(TopicDefinition::new("clicks".parse().unwrap()).with_records(clicks))
            .with_topic(TopicDefinition::new("views".parse().unwrap()).with_records(views))
            .with_topic(TopicDefinition::new("audit.log".parse().unwrap()));
        let files = WorldFiles::new().with(FilePath::new(CLICK_SCHEMA_FILE), CLICK_SCHEMA);
        let (start, _, subjects) = definition.read(&files).unwrap().into_parts();
        let world = World::new(start).unwrap();
        (ValueFormats::new(Some(Arc::new(definition)), subjects), world)
    }

    fn topic(name: &str) -> TopicName {
        name.parse().unwrap()
    }

    #[test]
    fn a_value_of_a_topic_with_a_schema_decodes_with_the_schema_of_its_frame() {
        let (formats, world) = clicks_world();
        let click = Value::object([("id", Value::from("click-7"))]);
        let schema = Schema::json(CLICK_SCHEMA).unwrap();
        let subject = formats.subjects.get(&SubjectName::value_of("clicks")).unwrap();
        let mut framed = Vec::new();
        schema.frame(subject.id()).write(&mut framed);
        framed.extend(schema.encode(&click).unwrap());

        assert_eq!(formats.decode(&world, &topic("clicks"), &framed), Some(click));
        // A client may write anything: a value without the frame does not decode.
        assert_eq!(formats.decode(&world, &topic("clicks"), br#"{"id": "click-7"}"#), None);
    }

    #[test]
    fn a_value_of_a_topic_of_json_without_a_schema_is_json_text() {
        let (formats, world) = clicks_world();
        let view = Value::object([("id", Value::from("view-7"))]);

        assert_eq!(
            formats.decode(&world, &topic("views"), br#"{"id": "view-7"}"#),
            Some(view)
        );
        assert_eq!(formats.decode(&world, &topic("views"), b"\xff\x00"), None);
    }

    #[test]
    fn a_topic_without_records_in_the_definition_has_no_format() {
        let (formats, world) = clicks_world();
        let json = br#"{"id": "order-7"}"#;

        assert_eq!(formats.decode(&world, &topic("audit.log"), json), None);
        // A topic that the World does not have, and a World that started empty.
        assert_eq!(formats.decode(&world, &topic("payments"), json), None);
        assert_eq!(ValueFormats::default().decode(&world, &topic("views"), json), None);
    }

    #[test]
    fn a_topic_that_a_client_created_under_the_name_of_one_that_is_gone_has_no_format() {
        let (formats, mut world) = clicks_world();
        let views = topic("views");
        let placement = gaslightmq_world::Placement::RoundRobin {
            partitions: None,
            replication: None,
        };

        world.delete_topic(&views).unwrap();
        world
            .create_topic(views.clone(), gaslightmq_world::TopicConfigs::default(), &placement)
            .unwrap();

        assert_eq!(formats.decode(&world, &views, br#"{"id": "view-7"}"#), None);
    }
}
