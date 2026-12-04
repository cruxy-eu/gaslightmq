//! The World: the state of a simulated cluster, its start, and how each incident changes it.
//!
//! | Type | Is |
//! |---|---|
//! | [`World`] | The state of a simulated cluster: nodes, topics, partitions, logs, groups and producers. |
//! | [`WorldStart`], [`TopicStart`], [`TopicRecords`], [`StoredLog`] | The start of a World, as its definition gives it. |
//! | [`Node`], [`NodeState`], [`EndpointState`] | A broker node, whether it is live, unresponsive or down, and whether its endpoint is open. |
//! | [`ClusterConfigs`], [`TopicConfigs`], [`TimestampType`] | The properties of the cluster and of a topic, as Kafka names them. |
//! | [`Topic`], [`RecordSource`], [`Placement`] | A topic, where its records come from, and where the replicas of a new topic go. |
//! | [`Partition`], [`EpochStart`] | A partition: replicas, in-sync replicas, leader, leader epochs and log. |
//! | [`Log`], [`Stretch`], [`StoredBatch`] | The log of a partition: its start, its end, and where its records lie. |
//! | [`Group`], [`GroupMembers`], [`ClassicGroup`], [`ConsumerGroup`], [`ConsumerMember`], [`Assignment`] | A consumer group: coordinator, members, generation or epoch, target and current assignments, committed offsets. |
//! | [`Producers`], [`Producer`], [`ProducerBatch`] | The idempotent producers, with their epochs, their sequence numbers and their last batches. |
//!
//! | Error | Says |
//! |---|---|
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
//! # No IO
//!
//! The crate is sans-IO: no async code, no IO, no clock and no randomness.
//! Whatever needs the current instant takes it as an argument.

mod cluster;
mod config;
mod group;
mod incident;
mod log;
mod producer;
mod start;
mod topic;
mod world;

pub use cluster::{EndpointState, Node, NodeState};
pub use config::{ClusterConfigs, ConsumerAssignor, MigrationPolicy, TimestampType, TopicConfigs};
pub use group::{
    Assignment, ClassicGroup, ClassicGroupState, ClassicJoin, ClassicMember, ClassicProtocol, CommittedOffset,
    ConsumerGroup, ConsumerGroupState, ConsumerMember, Generation, Group, GroupEpoch, GroupMembers, MemberEpoch,
    MemberState, SubscribedTopic,
};
pub use incident::ImpossibleIncident;
pub use log::{EpochStart, Log, StoredBatch, Stretch};
pub use producer::{PRODUCER_BATCHES_RETAINED, Producer, ProducerBatch, Producers};
pub use start::{StoredLog, TopicRecords, TopicStart, WorldStart, WorldStartError};
pub use topic::{Partition, PartitionCreationError, Placement, RecordSource, Topic, TopicCreationError};
pub use world::World;
