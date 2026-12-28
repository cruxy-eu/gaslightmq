//! The World: the state of a simulated cluster, its start, and how each incident changes it.
//! Also the world definition, the store of the worlds, and reading a definition with its files into the start of a
//! World.
//!
//! | Type | Is |
//! |---|---|
//! | [`WorldDefinition`], [`TopicDefinition`], [`Brokers`] | A world definition, as a person writes it in the file of a world: its topics and its broker nodes. |
//! | [`WorldName`], [`WorldTitle`] | The name and the title of a world. |
//! | [`WorldStore`], [`WorldFiles`] | What keeps the worlds and hands out the files that a world names, and those files. |
//! | [`ReadWorld`] | A world definition read with its files: the start of a World, its virtual topics and its subjects. |
//! | [`World`] | The state of a simulated cluster: nodes, topics, partitions, logs, groups and producers. |
//! | [`WorldStart`], [`TopicStart`], [`TopicRecords`], [`StoredLog`] | The start of a World, as its definition gives it. |
//! | [`Node`], [`NodeState`], [`EndpointState`] | A broker node, whether it is live, unresponsive or down, and whether its endpoint is open. |
//! | [`ClusterConfigs`], [`ClusterProperty`], [`TopicDefaults`], [`TopicConfigs`], [`TimestampType`], [`ConfigType`] | The properties of the cluster and of a topic, as Kafka names them, and the types of their values. |
//! | [`BrokerResourceName`] | The name of a resource that is a broker, as `DescribeConfigs` of Kafka reads the ID of the broker from it. |
//! | [`TopicProperty`], [`PropertySynonym`], [`CreatedTopicProperty`], [`ConfigSource`] | A property of a topic as Kafka describes it, with where its value comes from. |
//! | [`Topic`], [`RecordSource`], [`Placement`] | A topic, where its records come from, and where the replicas of a new topic go. |
//! | [`Partition`], [`EpochStart`] | A partition: replicas, in-sync replicas, leader, leader epochs and log. |
//! | [`Log`], [`Stretch`], [`StoredBatch`] | The log of a partition: its start, its end, and where its records lie. |
//! | [`Group`], [`GroupMembers`], [`ClassicGroup`], [`ConsumerGroup`], [`ConsumerMember`], [`Assignment`] | A consumer group: coordinator, members, generation or epoch, target and current assignments, committed offsets. |
//! | [`Producers`], [`Producer`], [`ProducerBatch`] | The idempotent producers, with their epochs, their sequence numbers and their last batches. |
//!
//! | Error | Says |
//! |---|---|
//! | [`WorldReadError`], [`WorldMisfit`] | Why a world definition does not read: everything that does not fit, each with the path of its key. |
//! | [`WorldNameError`], [`WorldTitleError`], [`BrokersError`] | Why a value of a world definition is not valid. |
//! | [`TopicConfigError`], [`TopicConfigsConflict`], [`NewTopicConfigsError`] | Why a topic cannot set a property, why its properties do not go together, and why a new topic cannot have them, in the words of Kafka. |
//! | [`TopicDefaultsError`], [`TopicDefaultsStartError`] | Why the brokers cannot set a property for their topics, and why no broker of Kafka starts with what they set, in the words of Kafka. |
//! | [`BrokerResourceNameError`] | Why a text is no name of a resource that is a broker, in the words of Kafka. |
//! | [`WorldStartError`] | Why a [`WorldStart`] does not start a World. |
//! | [`ImpossibleIncident`] | Why an incident cannot happen in the World as it is. |
//! | [`TopicCreationError`] | Why the World creates no topic. |
//! | [`PartitionCreationError`] | Why the World adds no partitions to a topic. |
//!
//! The message of every error is complete, so no error has a [`source`](std::error::Error::source).
//!
//! # An incident changes the World
//!
//! ```
//! use gaslightmq_clock::Instant;
//! use gaslightmq_incident::prelude::*;
//! use gaslightmq_kernel::prelude::*;
//! use gaslightmq_world::{NodeState, TopicStart, World, WorldStart};
//!
//! let orders = TopicName::new("orders").expect("a topic name");
//! let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
//!     .with_nodes([BrokerId::from(1), BrokerId::from(2)])
//!     .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16]).expect("a topic ID")));
//! let mut world = World::new(start).expect("a World");
//! let partition = orders.partition(PartitionNumber::from(0));
//!
//! // Broker 1 leads orders/0 and goes down. Nothing takes over.
//! let down = Incident::BrokerGoesDown { broker: BrokerId::from(1), failover: false };
//! let applied = world.apply(down, Instant::ZERO).expect("broker 1 is live");
//! assert_eq!(applied.consequences(), [Consequence::Leaderless { partition: partition.clone() }]);
//! assert_eq!(world.node(BrokerId::from(1)).map(|node| node.state()), Some(NodeState::Down));
//! assert_eq!(world.partition(&partition).and_then(|partition| partition.leader()), None);
//! ```
//!
//! # Features
//!
//! | Feature | Gives |
//! |---|---|
//! | `serde` | The written form of a world definition, as the file of a world holds it. |
//! | `memory` | `MemoryWorldStore`: the worlds in memory, with the files that the store was handed. |
//!
//! # No IO
//!
//! The crate is sans-IO: no IO, no clock and no randomness.
//! Whatever needs the current instant takes it as an argument.
//! The one async code is the module `store`, which awaits the store it is handed, and nothing else.
//! A world reads no file: a [`WorldStore`] hands out the files that a world names.

mod cluster;
mod config;
mod definition;
mod files;
mod group;
mod incident;
mod log;
mod name;
mod number;
mod producer;
mod read;
mod resource;
#[cfg(feature = "serde")]
mod serde;
mod start;
mod store;
mod topic;
mod topic_documentation;
mod topic_property;
mod world;

pub use cluster::{EndpointState, Node, NodeState};
pub use config::{
    ClusterConfigs, ClusterProperty, ConfigSource, ConfigType, ConsumerAssignor, CreatedTopicProperty, MigrationPolicy,
    NewTopicConfigsError, PropertySynonym, TimestampType, TopicConfigError, TopicConfigs, TopicConfigsConflict,
    TopicDefaults, TopicDefaultsError, TopicDefaultsStartError, TopicProperty,
};
pub use definition::{Brokers, BrokersError, TopicDefinition, WorldDefinition};
pub use files::WorldFiles;
pub use group::{
    Assignment, ClassicGroup, ClassicGroupState, ClassicJoin, ClassicMember, ClassicProtocol, CommittedOffset,
    ConsumerGroup, ConsumerGroupState, ConsumerMember, Generation, Group, GroupEpoch, GroupMembers, MemberEpoch,
    MemberState, SubscribedTopic,
};
pub use incident::ImpossibleIncident;
pub use log::{EpochStart, Log, StoredBatch, Stretch};
pub use name::{WorldName, WorldNameError, WorldTitle, WorldTitleError};
pub use producer::{PRODUCER_BATCHES_RETAINED, Producer, ProducerBatch, Producers};
pub use read::{ReadWorld, WorldMisfit, WorldReadError};
pub use resource::{BrokerResourceName, BrokerResourceNameError};
pub use start::{StoredLog, TopicRecords, TopicStart, WorldStart, WorldStartError};
#[cfg(feature = "memory")]
pub use store::MemoryWorldStore;
pub use store::WorldStore;
pub use topic::{Partition, PartitionCreationError, Placement, RecordSource, Topic, TopicCreationError};
pub use world::World;

/// The world definition, its store, and reading it.
///
/// Import it whole wherever code works with world definitions, next to the prelude of the store contract.
pub mod prelude {
    #[cfg(feature = "memory")]
    #[doc(no_inline)]
    pub use crate::MemoryWorldStore;
    #[doc(no_inline)]
    pub use crate::{
        Brokers, BrokersError, ReadWorld, TopicDefinition, WorldDefinition, WorldFiles, WorldMisfit, WorldName,
        WorldNameError, WorldReadError, WorldStore, WorldTitle, WorldTitleError,
    };
}
