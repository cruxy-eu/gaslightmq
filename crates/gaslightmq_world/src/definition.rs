//! A world definition: the starting state of a World, as a person writes it in the file of a world.

use std::collections::BTreeSet;
use std::num::NonZeroU32;

use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::{FilePath, Lists, Records, SchemaSource, Seed, Source, TemplateSource};

use crate::config::{ClusterConfigs, TopicConfigs};
use crate::name::{WorldName, WorldTitle};
use crate::start::default_start;

/// A world definition: the starting state of a World, under the name of the world.
///
/// It holds what a person writes, and nothing that follows from it: the IDs of the cluster and of the topics,
/// the placement of the replicas and the records come from [reading it](WorldDefinition::read) with the files
/// that it names.
/// Every key has its default, so [`WorldDefinition::new`] is the empty World under a name.
///
/// ```
/// use gaslightmq_incident::PartitionCount;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_virtual_log::Seed;
/// use gaslightmq_world::{Brokers, TopicDefinition, WorldDefinition};
///
/// let orders = TopicName::new("orders").expect("a topic name");
/// let world = WorldDefinition::new("orders-world".parse().expect("a world name"))
///     .with_seed(Seed::new(7))
///     .with_brokers(Brokers::count(3).expect("three broker nodes"))
///     .with_topic(TopicDefinition::new(orders).with_partitions(PartitionCount::new(3).expect("three")));
///
/// assert_eq!(world.brokers().ids(), [BrokerId::from(1), BrokerId::from(2), BrokerId::from(3)]);
/// assert_eq!(world.start().to_string(), "2026-01-01T00:00:00.000Z");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldDefinition {
    name: WorldName,
    title: Option<WorldTitle>,
    seed: Seed,
    start: UtcInstant,
    brokers: Brokers,
    configs: ClusterConfigs,
    lists: Lists,
    topics: Vec<TopicDefinition>,
    groups: Vec<GroupId>,
}

impl WorldDefinition {
    /// The empty World under that name: the seed 0, the start `2026-01-01T00:00:00Z`, one broker node with the ID 1,
    /// every property of the cluster at its default, and no list, no topic and no group.
    pub fn new(name: WorldName) -> Self {
        Self {
            name,
            title: None,
            seed: Seed::default(),
            start: default_start(),
            brokers: Brokers::default(),
            configs: ClusterConfigs::default(),
            lists: Lists::default(),
            topics: Vec::new(),
            groups: Vec::new(),
        }
    }

    /// The same world, with that title.
    #[must_use]
    pub fn with_title(mut self, title: WorldTitle) -> Self {
        self.title = Some(title);
        self
    }

    /// The same world, whose made-up values follow from that seed.
    #[must_use]
    pub fn with_seed(mut self, seed: Seed) -> Self {
        self.seed = seed;
        self
    }

    /// The same world, whose clock starts at that instant.
    #[must_use]
    pub fn starting_at(mut self, start: UtcInstant) -> Self {
        self.start = start;
        self
    }

    /// The same world, with those broker nodes.
    #[must_use]
    pub fn with_brokers(mut self, brokers: Brokers) -> Self {
        self.brokers = brokers;
        self
    }

    /// The same world, with those properties of the cluster.
    #[must_use]
    pub fn with_configs(mut self, configs: ClusterConfigs) -> Self {
        self.configs = configs;
        self
    }

    /// The same world, with those named lists for `{{pick}}`.
    #[must_use]
    pub fn with_lists(mut self, lists: Lists) -> Self {
        self.lists = lists;
        self
    }

    /// The same world, with that topic after the others.
    #[must_use]
    pub fn with_topic(mut self, topic: TopicDefinition) -> Self {
        self.topics.push(topic);
        self
    }

    /// The same world, with these topics in place of the ones it had.
    #[must_use]
    pub fn with_topics(mut self, topics: impl IntoIterator<Item = TopicDefinition>) -> Self {
        self.topics = topics.into_iter().collect();
        self
    }

    /// The same world, with that group after the others.
    #[must_use]
    pub fn with_group(mut self, group: GroupId) -> Self {
        self.groups.push(group);
        self
    }

    /// The name of the world.
    pub fn name(&self) -> &WorldName {
        &self.name
    }

    /// The title of the world, or `None` for a world without one.
    pub fn title(&self) -> Option<&WorldTitle> {
        self.title.as_ref()
    }

    /// The seed of everything that the World makes up.
    pub fn seed(&self) -> Seed {
        self.seed
    }

    /// The instant at which the clock of the World starts.
    pub fn start(&self) -> UtcInstant {
        self.start
    }

    /// The broker nodes.
    pub fn brokers(&self) -> &Brokers {
        &self.brokers
    }

    /// The properties of the cluster.
    pub fn configs(&self) -> &ClusterConfigs {
        &self.configs
    }

    /// The named lists that `{{pick}}` takes from.
    pub fn lists(&self) -> &Lists {
        &self.lists
    }

    /// The topics that are there when the World starts, in the order of the definition.
    pub fn topics(&self) -> &[TopicDefinition] {
        &self.topics
    }

    /// The consumer groups that are there when the World starts, in the order of the definition.
    pub fn groups(&self) -> &[GroupId] {
        &self.groups
    }

    /// Every file that the world names, once, in the order of their paths: the templates, the schemas and the data
    /// files of its topics.
    ///
    /// A world that holds its templates and its schemas itself, and has no data file, names none.
    pub fn files(&self) -> Vec<FilePath> {
        let mut files = BTreeSet::new();
        for records in self.topics.iter().filter_map(TopicDefinition::records) {
            if let Some(SchemaSource::File(path)) = records.schema() {
                files.insert(path.clone());
            }
            match records.source() {
                Source::File(path) => {
                    files.insert(path.clone());
                }
                Source::Virtual(virtual_records) => {
                    if let Some(TemplateSource::File(path)) = virtual_records.template() {
                        files.insert(path.clone());
                    }
                }
                Source::Produced | Source::Recording(_) => {}
            }
        }
        files.into_iter().collect()
    }
}

/// The broker nodes of a world: how many, for the IDs 1, 2, 3 and so on, or the list of their IDs.
///
/// It keeps the form in which the definition writes it, and [`Default`] is one node, with the ID 1.
///
/// ```
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_world::{Brokers, BrokersError};
///
/// let three = Brokers::count(3)?;
/// let listed = Brokers::list([BrokerId::from(0), BrokerId::from(1), BrokerId::from(2)])?;
///
/// assert_eq!(three.ids(), [BrokerId::from(1), BrokerId::from(2), BrokerId::from(3)]);
/// assert_eq!(listed.ids(), [BrokerId::from(0), BrokerId::from(1), BrokerId::from(2)]);
/// assert_eq!(Brokers::count(0), Err(BrokersError::NoNode));
/// # Ok::<(), BrokersError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Brokers {
    /// That many nodes, with the IDs from 1 up.
    Count(NonZeroU32),
    /// The nodes with these IDs, each once.
    List(Vec<BrokerId>),
}

impl Brokers {
    /// That many nodes, with the IDs 1, 2, 3 and so on.
    ///
    /// # Errors
    ///
    /// [`BrokersError::NoNode`] for zero, and [`BrokersError::TooMany`] for more nodes than broker IDs go up to.
    pub fn count(nodes: u32) -> Result<Self, BrokersError> {
        let nodes = NonZeroU32::new(nodes).ok_or(BrokersError::NoNode)?;
        if BrokerId::try_from(nodes.get()).is_err() {
            return Err(BrokersError::TooMany { nodes: nodes.get() });
        }
        Ok(Self::Count(nodes))
    }

    /// The nodes with these IDs, in this order.
    ///
    /// # Errors
    ///
    /// [`BrokersError::NoNode`] for no ID, and [`BrokersError::Duplicate`] for an ID that the list names twice.
    pub fn list(ids: impl IntoIterator<Item = BrokerId>) -> Result<Self, BrokersError> {
        let ids: Vec<BrokerId> = ids.into_iter().collect();
        if ids.is_empty() {
            return Err(BrokersError::NoNode);
        }
        let mut seen = BTreeSet::new();
        if let Some(broker) = ids.iter().find(|id| !seen.insert(**id)) {
            return Err(BrokersError::Duplicate { broker: *broker });
        }
        Ok(Self::List(ids))
    }

    /// The IDs of the nodes.
    pub fn ids(&self) -> Vec<BrokerId> {
        match self {
            Self::Count(nodes) => (1..=nodes.get()).filter_map(|id| BrokerId::try_from(id).ok()).collect(),
            Self::List(ids) => ids.clone(),
        }
    }
}

/// One node, with the ID 1.
impl Default for Brokers {
    fn default() -> Self {
        Self::Count(NonZeroU32::MIN)
    }
}

/// What is wrong with [`Brokers`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokersError {
    /// A World has at least one broker node.
    #[error("a world has at least one broker node")]
    NoNode,
    /// More nodes than broker IDs go up to.
    #[error("{nodes} broker nodes are more than broker IDs go up to")]
    TooMany { nodes: u32 },
    /// An ID that the list names twice.
    #[error("broker {broker} is named twice")]
    Duplicate { broker: BrokerId },
}

/// A topic of a world definition: the key `topics`.
///
/// ```
/// use gaslightmq_incident::PartitionCount;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_world::TopicDefinition;
///
/// let payments = TopicDefinition::new(TopicName::new("payments.settled").expect("a topic name"))
///     .with_partitions(PartitionCount::new(3).expect("three"));
///
/// assert_eq!(payments.partitions().map(PartitionCount::value), Some(3));
/// assert_eq!(payments.records(), None);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicDefinition {
    name: TopicName,
    partitions: Option<PartitionCount>,
    replication: Option<NonZeroU32>,
    configs: TopicConfigs,
    records: Option<Records>,
}

impl TopicDefinition {
    /// A topic with the partitions and the replication of the cluster, its properties, and no records.
    pub fn new(name: TopicName) -> Self {
        Self {
            name,
            partitions: None,
            replication: None,
            configs: TopicConfigs::default(),
            records: None,
        }
    }

    /// The same topic, with that many partitions.
    #[must_use]
    pub fn with_partitions(mut self, partitions: PartitionCount) -> Self {
        self.partitions = Some(partitions);
        self
    }

    /// The same topic, with that many replicas of each partition.
    #[must_use]
    pub fn with_replication(mut self, replication: NonZeroU32) -> Self {
        self.replication = Some(replication);
        self
    }

    /// The same topic, with those properties.
    #[must_use]
    pub fn with_configs(mut self, configs: TopicConfigs) -> Self {
        self.configs = configs;
        self
    }

    /// The same topic, whose records come from there.
    #[must_use]
    pub fn with_records(mut self, records: Records) -> Self {
        self.records = Some(records);
        self
    }

    /// The name of the topic.
    pub fn name(&self) -> &TopicName {
        &self.name
    }

    /// How many partitions it has, or `None` for `num.partitions` of the cluster.
    pub fn partitions(&self) -> Option<PartitionCount> {
        self.partitions
    }

    /// How many replicas each partition has, or `None` for `default.replication.factor` of the cluster.
    pub fn replication(&self) -> Option<NonZeroU32> {
        self.replication
    }

    /// The properties of the topic that differ from those of the cluster.
    pub fn configs(&self) -> &TopicConfigs {
        &self.configs
    }

    /// Where its records come from, or `None` for a topic that starts empty.
    pub fn records(&self) -> Option<&Records> {
        self.records.as_ref()
    }
}
