//! A seed: what someone asks of one, and the world definition that a recording gives.

use gaslightmq_field::{Field, FieldValue};
use gaslightmq_incident::PartitionCount;
use gaslightmq_index::{FacetValue, Facets};
use gaslightmq_recording::Description;
use gaslightmq_virtual_log::{Records, Source};
use gaslightmq_world::{Brokers, TopicDefinition, WorldDefinition, WorldName, WorldTitle};

use crate::seen::Shown;

/// What a seed takes of its recording.
///
/// A seed asks for it, and the answer says what the seed took: a recording that is metadata-only holds no records,
/// so a seed that asks for them takes the structure alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SeedTakes {
    /// The structure of the cluster alone: its brokers, its topics and its groups. Every topic starts empty.
    Structure,
    /// The structure, and the recorded records: every topic names the recording as the source of its records.
    StructureAndRecords,
}

/// What someone asks of a seed: the name and the title of the new world, and what it takes of the recording.
///
/// [`read`](WorldSeed::read) reads a recording into the world definition that the seed asks for.
///
/// ```
/// use gaslightmq_world_seed::{SeedTakes, WorldSeed};
///
/// let seed = WorldSeed::new("staging-copy".parse().expect("a world name"));
///
/// assert_eq!(seed.title, None);
/// assert_eq!(seed.takes, SeedTakes::Structure);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldSeed {
    /// The name of the new world.
    pub name: WorldName,
    /// The title of the new world, or `None` for a world without one.
    pub title: Option<WorldTitle>,
    /// What the world takes of the recording: its structure, or its structure and its records.
    pub takes: SeedTakes,
}

impl WorldSeed {
    /// A seed of a world of that name, without a title, which takes the structure of the recording alone.
    pub fn new(name: WorldName) -> Self {
        Self {
            name,
            title: None,
            takes: SeedTakes::Structure,
        }
    }

    /// The world definition that this seed asks for, from what a recording says of itself, what its calls showed
    /// of the cluster, and what the facets of its index say that the calls named.
    pub(crate) fn definition(&self, recording: &Description, shown: &Shown, facets: &Facets) -> SeededWorld {
        let took = match self.takes {
            SeedTakes::StructureAndRecords if recording.mode.keeps_records() => SeedTakes::StructureAndRecords,
            SeedTakes::StructureAndRecords | SeedTakes::Structure => SeedTakes::Structure,
        };
        let mut definition = WorldDefinition::new(self.name.clone()).starting_at(recording.started);
        if let Some(title) = &self.title {
            definition = definition.with_title(title.clone());
        }
        if let Ok(brokers) = Brokers::list(shown.brokers.iter().copied()) {
            definition = definition.with_brokers(brokers);
        }
        for value in named(facets, Field::Topic) {
            let FieldValue::Topic(name) = value else {
                continue;
            };
            let Some(topic) = shown.topics.get(name).filter(|topic| !topic.internal) else {
                continue;
            };
            let Ok(partitions) = PartitionCount::new(topic.partitions) else {
                continue;
            };
            let mut defined = TopicDefinition::new(name.clone()).with_partitions(partitions);
            if let Some(replication) = topic.replication {
                defined = defined.with_replication(replication);
            }
            if took == SeedTakes::StructureAndRecords
                && let Ok(from_the_recording) = Records::new(Source::Recording(recording.id()))
            {
                defined = defined.with_records(from_the_recording);
            }
            definition = definition.with_topic(defined);
        }
        for value in named(facets, Field::Group) {
            if let FieldValue::Group(group) = value {
                definition = definition.with_group(group.clone());
            }
        }
        SeededWorld { definition, took }
    }
}

/// The values of `field` that a call named, in their order: those of its facet, each once.
/// An index that does not group by the field says nothing of it.
fn named(facets: &Facets, field: Field) -> Vec<&FieldValue> {
    let mut values: Vec<&FieldValue> = facets.get(field).map_or_default(|facet| {
        let with_a_call = facet.values().iter().filter(|value| value.calls() > 0);
        with_a_call.map(FacetValue::value).collect()
    });
    values.sort();
    values.dedup();
    values
}

/// The world definition that a [seed](WorldSeed) made from a recording, and what it took of the recording.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededWorld {
    /// The world definition: the start, the brokers, the topics and the groups that the recording showed.
    pub definition: WorldDefinition,
    /// What the world took of the recording. It took the records when the seed asked for them and the recording
    /// holds them: a recording that is metadata-only holds none.
    pub took: SeedTakes,
}
