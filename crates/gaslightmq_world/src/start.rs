//! The start of a World: what a world definition says, as plain values.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use gaslightmq_clock::{UtcInstant, UtcInstantError};
use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::Seed;

use crate::config::{ClusterConfigs, TopicConfigs, TopicConfigsConflict, TopicDefaultsStartError};
use crate::log::StoredBatch;

/// The instant at which the clock of a World starts when its definition names none: `2026-01-01T00:00:00Z`.
const DEFAULT_START_MILLIS: u64 = 1_767_225_600_000;

/// The instant at which the clock of a World starts when its definition names none.
pub(crate) fn default_start() -> UtcInstant {
    UtcInstant::new(DEFAULT_START_MILLIS).unwrap_or(UtcInstant::LAST)
}

/// Reads an instant as a world writes it: in UTC, to the millisecond, as `2026-01-01T00:00:00.000Z`, or to the
/// second, as `2026-01-01T00:00:00Z`.
pub(crate) fn instant_of(text: &str) -> Result<UtcInstant, UtcInstantError> {
    match text.strip_suffix('Z') {
        Some(seconds) if !seconds.contains('.') => format!("{seconds}.000Z").parse().map_err(|error| match error {
            UtcInstantError::NotAnInstant { .. } => UtcInstantError::NotAnInstant { input: text.to_owned() },
            UtcInstantError::BeforeTheEpoch { .. } => UtcInstantError::BeforeTheEpoch { input: text.to_owned() },
            other @ UtcInstantError::AfterYear9999 { .. } => other,
        }),
        _ => text.parse(),
    }
}

/// The start of a World: the broker nodes, the topics and the groups that are there when it starts.
///
/// [`WorldStart::new`] is the start of the empty World, and each `with_` method adds to it.
/// [`World::new`](crate::World::new) checks it, and the rest of the World follows from it.
///
/// ```
/// use gaslightmq_incident::PartitionCount;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_world::{TopicStart, World, WorldStart, WorldStartError};
///
/// let orders = TopicName::new("orders.eu").expect("a topic name");
/// let orders_id = TopicId::new([1; 16]).expect("a topic ID");
/// let six = PartitionCount::new(6).expect("a partition count");
/// let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
///     .with_nodes([BrokerId::from(1), BrokerId::from(2), BrokerId::from(3)])
///     .with_topic(TopicStart::new(orders.clone(), orders_id).with_partitions(six));
/// let world = World::new(start)?;
///
/// assert_eq!(world.topic(&orders).map(|topic| topic.partitions().len()), Some(6));
/// # Ok::<(), WorldStartError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorldStart {
    /// The ID of the cluster.
    pub cluster_id: ClusterId,
    /// The seed of everything that the World makes up, such as the ID of a topic that a client creates.
    pub seed: Seed,
    /// The instant at which the clock of the World starts.
    pub start: UtcInstant,
    /// The IDs of the broker nodes.
    pub nodes: Vec<BrokerId>,
    /// The properties of the cluster.
    pub configs: ClusterConfigs,
    /// The topics that are there when the World starts.
    pub topics: Vec<TopicStart>,
    /// The consumer groups that are there when the World starts, without a member.
    pub groups: Vec<GroupId>,
}

impl WorldStart {
    /// The start of the empty World, with this cluster ID: the seed 0, one node with the ID 1, no topic and no group,
    /// every property of the cluster at its default, and the clock at `2026-01-01T00:00:00Z`.
    pub fn new(cluster_id: ClusterId) -> Self {
        Self {
            cluster_id,
            seed: Seed::default(),
            start: default_start(),
            nodes: vec![BrokerId::from(1)],
            configs: ClusterConfigs::default(),
            topics: Vec::new(),
            groups: Vec::new(),
        }
    }

    /// Everything that the World makes up follows from `seed`.
    #[must_use]
    pub fn with_seed(mut self, seed: Seed) -> Self {
        self.seed = seed;
        self
    }

    /// The World starts with these broker nodes, in place of the one it had.
    #[must_use]
    pub fn with_nodes(mut self, nodes: impl IntoIterator<Item = BrokerId>) -> Self {
        self.nodes = nodes.into_iter().collect();
        self
    }

    /// The clock of the World starts at `start`.
    #[must_use]
    pub fn starting_at(mut self, start: UtcInstant) -> Self {
        self.start = start;
        self
    }

    /// The cluster has these properties.
    #[must_use]
    pub fn with_configs(mut self, configs: ClusterConfigs) -> Self {
        self.configs = configs;
        self
    }

    /// The World starts with this topic too.
    #[must_use]
    pub fn with_topic(mut self, topic: TopicStart) -> Self {
        self.topics.push(topic);
        self
    }

    /// The World starts with this group too, without a member.
    #[must_use]
    pub fn with_group(mut self, group: GroupId) -> Self {
        self.groups.push(group);
        self
    }
}

/// A topic as it is when the World starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicStart {
    /// The name of the topic.
    pub name: TopicName,
    /// The topic ID.
    pub id: TopicId,
    /// How many partitions it has. `None` takes `num.partitions` of the cluster.
    pub partitions: Option<PartitionCount>,
    /// How many replicas each partition has, at most the number of nodes.
    /// `None` takes `default.replication.factor` of the cluster.
    pub replication: Option<NonZeroU32>,
    /// The properties of the topic that differ from those of the cluster.
    pub configs: TopicConfigs,
    /// Where its records come from.
    pub records: TopicRecords,
}

impl TopicStart {
    /// A topic with the partitions and the replication of the cluster, which starts empty.
    pub fn new(name: TopicName, id: TopicId) -> Self {
        Self {
            name,
            id,
            partitions: None,
            replication: None,
            configs: TopicConfigs::default(),
            records: TopicRecords::None,
        }
    }

    /// The topic has this many partitions.
    #[must_use]
    pub fn with_partitions(mut self, partitions: PartitionCount) -> Self {
        self.partitions = Some(partitions);
        self
    }

    /// Each partition of the topic has this many replicas.
    #[must_use]
    pub fn with_replication(mut self, replication: NonZeroU32) -> Self {
        self.replication = Some(replication);
        self
    }

    /// The topic has these properties.
    #[must_use]
    pub fn with_configs(mut self, configs: TopicConfigs) -> Self {
        self.configs = configs;
        self
    }

    /// The records of the topic come from here.
    #[must_use]
    pub fn with_records(mut self, records: TopicRecords) -> Self {
        self.records = records;
        self
    }
}

/// Where the records of a topic come from when the World starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicRecords {
    /// Nowhere: the topic starts empty.
    None,
    /// Virtual records, of which `existing` are there over all the partitions.
    /// They fill the partitions in turn: partition `p` of `P` holds `existing div P` of them,
    /// and one more when `p < existing mod P`.
    Virtual { existing: u64 },
    /// The batches of a data file or a recording, by partition.
    /// A partition that the map leaves out starts empty.
    Stored(BTreeMap<PartitionNumber, StoredLog>),
}

/// The stored log of a partition when the World starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLog {
    /// The first offset of the log.
    pub log_start: Offset,
    /// The offset after the last record of the log.
    pub high_watermark: Offset,
    /// The batches, in the order of their offsets, without overlap, between the start and the end.
    pub batches: Vec<StoredBatch>,
}

/// Why a [`WorldStart`] does not start a World.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorldStartError {
    /// A World has at least one broker node.
    #[error("a World has at least one broker node")]
    NoNode,
    /// Two nodes have the same ID.
    #[error("broker {broker} is named twice")]
    DuplicateNode { broker: BrokerId },
    /// Two topics have the same name.
    #[error("topic {topic} is named twice")]
    DuplicateTopic { topic: TopicName },
    /// Two groups have the same ID.
    #[error("group {group} is named twice")]
    DuplicateGroup { group: GroupId },
    /// A topic has more replicas than the cluster has nodes.
    #[error("topic {topic} has {replication} replicas, and the cluster has {nodes} broker nodes")]
    ReplicationAboveNodes {
        topic: TopicName,
        replication: NonZeroU32,
        nodes: usize,
    },
    /// No broker of Kafka starts with what the brokers set for their topics.
    #[error("the brokers cannot set that for their topics: {error}")]
    InvalidTopicDefaults { error: TopicDefaultsStartError },
    /// The properties of a topic do not go together, or not with those of the cluster: what Kafka refuses a new
    /// topic for when it has read every value.
    #[error("topic {topic} cannot have its properties: {error}")]
    InvalidTopicConfigs {
        topic: TopicName,
        error: TopicConfigsConflict,
    },
    /// A partition would hold more existing records than a log has offsets.
    #[error("topic {topic} has {existing} existing records, more than its partitions have offsets")]
    TooManyRecords { topic: TopicName, existing: u64 },
    /// A stored log belongs to a partition that its topic does not have.
    #[error("{partition} has a stored log, and its topic has no such partition")]
    NoSuchPartition { partition: TopicPartition },
    /// A stored log ends before it starts.
    #[error("the stored log of {partition} ends at {high_watermark}, before its start at {log_start}")]
    LogEndsBeforeStart {
        partition: TopicPartition,
        log_start: Offset,
        high_watermark: Offset,
    },
    /// A stored batch lies outside its log, or over the batch before it.
    #[error("the stored batch of {partition} at offset {offset} lies outside the log or over the batch before it")]
    BatchOutOfPlace { partition: TopicPartition, offset: Offset },
}
