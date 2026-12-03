//! The World: the state of a simulated cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::{Coordinator, Topology};
use gaslightmq_kernel::prelude::*;

use crate::cluster::{ClusterId, EndpointState, Node};
use crate::config::ClusterConfigs;
use crate::group::{Group, coordinator_by_hash};
use crate::log::Log;
use crate::producer::Producers;
use crate::start::{StoredLog, TopicRecords, TopicStart, WorldStart, WorldStartError};
use crate::topic::{Partition, RecordSource, Topic};

/// The state of a simulated cluster: its nodes, its topics with their partitions and logs, its groups and its producers.
///
/// The World is consistent by construction: every call sees the same leaders, offsets and groups.
/// Apart from the clients' own calls, only [incidents](World::apply) change it,
/// and the World never reacts to an incident by itself.
///
/// The World does not own time.
/// Whatever needs the current instant takes it as an argument, on the clock of the World,
/// which starts at [`started_at`](World::started_at).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct World {
    cluster_id: ClusterId,
    started_at: UtcInstant,
    configs: ClusterConfigs,
    nodes: Vec<Node>,
    topics: BTreeMap<TopicName, Topic>,
    groups: BTreeMap<GroupId, Group>,
    producers: Producers,
}

impl World {
    /// The World as `start` says, with the rest following from it.
    ///
    /// - Every broker node is live.
    /// - Replica `i` of partition `p` is on the node at the place `(p + i) mod` the number of nodes,
    ///   with the nodes in the order of their IDs. The first replica leads, with the leader epoch 0,
    ///   and every replica is in sync.
    /// - A log starts at offset 0, and ends after its existing records. A stored log starts and ends where it says.
    /// - A group is empty, and has the coordinator that Kafka's hash of its ID picks.
    /// - No producer has an ID yet.
    ///
    /// # Errors
    ///
    /// [`WorldStartError`] when the start names a node, a topic or a group twice, has no node,
    /// gives a topic more replicas than nodes, or holds a log that does not fit its topic.
    pub fn new(start: WorldStart) -> Result<World, WorldStartError> {
        let WorldStart {
            cluster_id,
            start: started_at,
            nodes,
            configs,
            topics,
            groups,
        } = start;

        let mut ids = BTreeSet::new();
        for broker in &nodes {
            if !ids.insert(*broker) {
                return Err(WorldStartError::DuplicateNode { broker: *broker });
            }
        }
        if ids.is_empty() {
            return Err(WorldStartError::NoNode);
        }
        let mut world = World {
            cluster_id,
            started_at,
            configs,
            nodes: ids.into_iter().map(Node::live).collect(),
            topics: BTreeMap::new(),
            groups: BTreeMap::new(),
            producers: Producers::new(),
        };

        for topic in topics {
            let name = topic.name.clone();
            if world.topics.contains_key(&name) {
                return Err(WorldStartError::DuplicateTopic { topic: name });
            }
            let topic = world.start_topic(topic)?;
            world.topics.insert(name, topic);
        }

        for group in groups {
            if world.groups.contains_key(&group) {
                return Err(WorldStartError::DuplicateGroup { group });
            }
            world.group_or_insert(&group);
        }
        Ok(world)
    }

    /// The empty World, with this cluster ID: the start of [`WorldStart::new`].
    pub fn empty(cluster_id: ClusterId) -> World {
        let node = BrokerId::from(1);
        World {
            cluster_id,
            started_at: WorldStart::new(cluster_id).start,
            configs: ClusterConfigs::default(),
            nodes: vec![Node::live(node)],
            topics: BTreeMap::new(),
            groups: BTreeMap::new(),
            producers: Producers::new(),
        }
    }

    fn start_topic(&self, start: TopicStart) -> Result<Topic, WorldStartError> {
        let TopicStart {
            name,
            id,
            partitions,
            replication,
            configs,
            records,
        } = start;
        let count = partitions.unwrap_or(self.configs.num_partitions).value();
        let replication = replication.unwrap_or(self.configs.default_replication_factor);
        if usize::try_from(replication.get()).map_or(true, |replication| replication > self.nodes.len()) {
            return Err(WorldStartError::ReplicationAboveNodes {
                topic: name,
                replication,
                nodes: self.nodes.len(),
            });
        }

        let (source, logs) = match records {
            TopicRecords::None => (RecordSource::Produced, (0..count).map(|_| Log::empty()).collect()),
            TopicRecords::Virtual { existing } => (RecordSource::Virtual, virtual_logs(&name, count, existing)?),
            TopicRecords::Stored(stored) => (RecordSource::Stored, stored_logs(&name, count, stored)?),
        };
        let partitions = (0..count)
            .zip(logs)
            .map(|(partition, log)| self.place(partition, replication, log))
            .collect();
        Ok(Topic::new(id, configs, source, partitions))
    }

    /// A new partition with the number `partition`, its replicas going round the nodes.
    /// Its in-sync replicas are those on nodes that are not down, and the first of them leads.
    pub(crate) fn place(&self, partition: u32, replication: NonZeroU32, log: Log) -> Partition {
        let count = self.nodes.len();
        let replicas: Vec<BrokerId> = (0..replication.get())
            .filter_map(|replica| usize::try_from(partition.wrapping_add(replica)).ok())
            .map(|place| self.nodes[place % count].id())
            .collect();
        let in_sync = replicas
            .iter()
            .copied()
            .filter(|replica| self.node(*replica).is_some_and(|node| !node.is_down()))
            .collect();
        Partition::new(replicas, in_sync, log)
    }

    /// The cluster ID.
    pub fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    /// The instant at which the clock of the World started.
    pub fn started_at(&self) -> UtcInstant {
        self.started_at
    }

    /// The properties of the cluster.
    pub fn configs(&self) -> &ClusterConfigs {
        &self.configs
    }

    /// The broker nodes, in the order of their IDs.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// The node with this ID.
    pub fn node(&self, broker: BrokerId) -> Option<&Node> {
        self.nodes.iter().find(|node| node.id() == broker)
    }

    pub(crate) fn node_mut(&mut self, broker: BrokerId) -> Option<&mut Node> {
        self.nodes.iter_mut().find(|node| node.id() == broker)
    }

    /// The controller that an answer names: the live node with the lowest ID, or `None` when no node is live.
    /// It is also the node that answers on the bootstrap endpoint.
    pub fn controller(&self) -> Option<BrokerId> {
        self.nodes.iter().find(|node| node.is_live()).map(Node::id)
    }

    /// The bootstrap endpoint is open while a node is live or unresponsive.
    pub fn bootstrap(&self) -> EndpointState {
        if self.nodes.iter().all(Node::is_down) {
            EndpointState::Closed
        } else {
            EndpointState::Open
        }
    }

    /// Every topic, by name.
    pub fn topics(&self) -> &BTreeMap<TopicName, Topic> {
        &self.topics
    }

    /// The topic with this name.
    pub fn topic(&self, topic: &TopicName) -> Option<&Topic> {
        self.topics.get(topic)
    }

    pub(crate) fn topic_mut(&mut self, topic: &TopicName) -> Option<&mut Topic> {
        self.topics.get_mut(topic)
    }

    pub(crate) fn topics_mut(&mut self) -> &mut BTreeMap<TopicName, Topic> {
        &mut self.topics
    }

    /// The partition of a topic.
    pub fn partition(&self, partition: &TopicPartition) -> Option<&Partition> {
        self.topic(partition.topic())?.partition(partition.partition())
    }

    /// The partition of a topic, to append to its log.
    ///
    /// A partition changes its replicas, its leader and its epochs only through incidents,
    /// and its log only by appending at the end.
    pub fn partition_mut(&mut self, partition: &TopicPartition) -> Option<&mut Partition> {
        self.topics
            .get_mut(partition.topic())?
            .partition_mut(partition.partition())
    }

    /// Every group, by ID.
    pub fn groups(&self) -> &BTreeMap<GroupId, Group> {
        &self.groups
    }

    /// The group with this ID.
    pub fn group(&self, group: &GroupId) -> Option<&Group> {
        self.groups.get(group)
    }

    /// The group with this ID, to change its members and offsets.
    pub fn group_mut(&mut self, group: &GroupId) -> Option<&mut Group> {
        self.groups.get_mut(group)
    }

    /// The group that a request names, which the World adds when nothing named it before.
    ///
    /// The first time that something names a group, the group gets its coordinator, by the rule with which Kafka
    /// picks one: Kafka's hash of the group ID picks one of the nodes, in the order of their IDs.
    /// The same group gets the same coordinator in every run, and keeps it until a "coordinator moves" incident.
    pub fn group_or_insert(&mut self, group: &GroupId) -> &mut Group {
        let nodes: Vec<BrokerId> = self.nodes.iter().map(Node::id).collect();
        // A World has a node, so the hash always picks one.
        let coordinator = coordinator_by_hash(group, &nodes).unwrap_or(BrokerId::from(0));
        self.groups
            .entry(group.clone())
            .or_insert_with(|| Group::empty(coordinator))
    }

    pub(crate) fn groups_mut(&mut self) -> &mut BTreeMap<GroupId, Group> {
        &mut self.groups
    }

    /// The idempotent producers.
    pub fn producers(&self) -> &Producers {
        &self.producers
    }

    /// The idempotent producers, to give one an ID or to change its sequence numbers.
    pub fn producers_mut(&mut self) -> &mut Producers {
        &mut self.producers
    }
}

/// What an incident expands with: what a node leads, and which groups it coordinates.
impl Topology for World {
    fn partitions_led_by(&self, broker: BrokerId) -> Vec<TopicPartition> {
        self.topics
            .iter()
            .flat_map(|(name, topic)| {
                topic
                    .partitions()
                    .iter()
                    .zip(0u32..)
                    .filter(|(partition, _)| partition.leader() == Some(broker))
                    .filter_map(|(_, number)| PartitionNumber::new(number).ok())
                    .map(|number| name.partition(number))
            })
            .collect()
    }

    fn coordinators_hosted_by(&self, broker: BrokerId) -> Vec<Coordinator> {
        self.groups
            .iter()
            .filter(|(_, group)| group.coordinator() == broker)
            .map(|(id, _)| Coordinator::Group(id.clone()))
            .collect()
    }
}

/// The logs of a topic with `existing` virtual records over `count` partitions.
fn virtual_logs(topic: &TopicName, count: u32, existing: u64) -> Result<Vec<Log>, WorldStartError> {
    let partitions = u64::from(count);
    (0..partitions)
        .map(|partition| {
            let records = existing / partitions + u64::from(partition < existing % partitions);
            Offset::new(records)
                .map(Log::virtual_records)
                .map_err(|_| WorldStartError::TooManyRecords {
                    topic: topic.clone(),
                    existing,
                })
        })
        .collect()
}

/// The logs of a topic with stored batches, checked against its `count` partitions.
fn stored_logs(
    topic: &TopicName,
    count: u32,
    mut stored: BTreeMap<PartitionNumber, StoredLog>,
) -> Result<Vec<Log>, WorldStartError> {
    if let Some(number) = stored.keys().find(|number| number.value() >= count) {
        return Err(WorldStartError::NoSuchPartition {
            partition: topic.partition(*number),
        });
    }
    let mut logs = Vec::new();
    for number in (0..count).filter_map(|number| PartitionNumber::new(number).ok()) {
        let Some(log) = stored.remove(&number) else {
            logs.push(Log::empty());
            continue;
        };
        let partition = topic.partition(number);
        if log.high_watermark < log.log_start {
            return Err(WorldStartError::LogEndsBeforeStart {
                partition,
                log_start: log.log_start,
                high_watermark: log.high_watermark,
            });
        }
        let mut next = log.log_start;
        for batch in &log.batches {
            let end = batch.next_offset().filter(|end| *end <= log.high_watermark);
            match end {
                Some(end) if batch.base_offset() >= next => next = end,
                _ => {
                    return Err(WorldStartError::BatchOutOfPlace {
                        partition,
                        offset: batch.base_offset(),
                    });
                }
            }
        }
        logs.push(Log::stored(log.log_start, log.high_watermark, log.batches));
    }
    Ok(logs)
}
