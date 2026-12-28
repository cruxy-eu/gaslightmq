//! The World: the state of a simulated cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::{Coordinator, PartitionCount, Topology};
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::Seed;

use crate::cluster::{EndpointState, Node};
use crate::config::ClusterConfigs;
use crate::config::TopicConfigs;
use crate::group::{Group, coordinator_by_hash};
use crate::log::Log;
use crate::producer::Producers;
use crate::start::{StoredLog, TopicRecords, TopicStart, WorldStart, WorldStartError};
use crate::topic::{Partition, PartitionCreationError, Placement, RecordSource, Topic, TopicCreationError};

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
    seed: Seed,
    started_at: UtcInstant,
    configs: ClusterConfigs,
    nodes: Vec<Node>,
    topics: BTreeMap<TopicName, Topic>,
    /// How many topic IDs the World made up for each name: one for every topic that it had, also the ones that are
    /// gone, and one for every topic that a client only had checked.
    named: BTreeMap<TopicName, u64>,
    groups: BTreeMap<GroupId, Group>,
    /// The offsets that clients committed under the empty group ID, once one did.
    unnamed_group: Option<Group>,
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
    /// gives a topic properties that Kafka refuses together or more replicas than nodes, or holds a log that does
    /// not fit its topic.
    pub fn new(start: WorldStart) -> Result<World, WorldStartError> {
        let WorldStart {
            cluster_id,
            seed,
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
        // A broker of Kafka checks its own properties when it starts, before it has a topic.
        configs
            .topic_defaults
            .check_start()
            .map_err(|error| WorldStartError::InvalidTopicDefaults { error })?;
        let mut world = World {
            cluster_id,
            seed,
            started_at,
            configs,
            nodes: ids.into_iter().map(Node::live).collect(),
            topics: BTreeMap::new(),
            named: BTreeMap::new(),
            groups: BTreeMap::new(),
            unnamed_group: None,
            producers: Producers::new(),
        };

        for topic in topics {
            let name = topic.name.clone();
            if world.topics.contains_key(&name) {
                return Err(WorldStartError::DuplicateTopic { topic: name });
            }
            let topic = world.start_topic(topic)?;
            *world.named.entry(name.clone()).or_default() += 1;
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
            seed: Seed::default(),
            started_at: WorldStart::new(cluster_id).start,
            configs: ClusterConfigs::default(),
            nodes: vec![Node::live(node)],
            topics: BTreeMap::new(),
            named: BTreeMap::new(),
            groups: BTreeMap::new(),
            unnamed_group: None,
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
        // Kafka checks the properties of a topic before its partitions and its replicas.
        if let Err(error) = configs.check_in(&self.configs) {
            return Err(WorldStartError::InvalidTopicConfigs { topic: name, error });
        }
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
        let replicas = self.round_robin(partition, replication);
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

    /// The seed of everything that the World makes up.
    pub fn seed(&self) -> Seed {
        self.seed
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

    /// How many topics of this name the World had before, also the ones that are gone since, and the ones that a
    /// client only had [checked](Self::make_up_topic_id).
    ///
    /// The ID of a topic that someone creates follows from it and from the seed, so the same topic gets the same ID
    /// in every run: see [`Seed::topic_id`].
    pub fn earlier_topics(&self, topic: &TopicName) -> u64 {
        self.named.get(topic).copied().unwrap_or(0)
    }

    /// The topic of the World whose name differs from `topic` only in a `.` where the other has a `_`, or the other
    /// way round. Kafka keeps such names apart, because the names of its metrics cannot tell them apart.
    pub fn colliding_topic(&self, topic: &TopicName) -> Option<&TopicName> {
        let folded = fold_collision(topic);
        self.topics
            .keys()
            .find(|existing| *existing != topic && fold_collision(existing) == folded)
    }

    /// Make up the ID of a topic that a client has checked and the World does not create.
    ///
    /// Kafka answers such a check with an ID that no topic ever gets. The ID is the one that the next topic of that
    /// name would get, and it counts as a topic that the World had: the next check and the next topic get another.
    /// `None` in the one case out of 2¹²² in which the ID would be all zeros.
    pub fn make_up_topic_id(&mut self, topic: &TopicName) -> Option<TopicId> {
        let id = self.seed.topic_id(topic, self.earlier_topics(topic));
        *self.named.entry(topic.clone()).or_default() += 1;
        id
    }

    /// Whether [`create_topic`](Self::create_topic) would create the topic, without creating it.
    ///
    /// # Errors
    ///
    /// [`TopicCreationError`] when the World has the topic already, when its name collides with the name of another
    /// topic, or when its partitions or its replicas do not fit the cluster.
    pub fn check_topic(&self, topic: &TopicName, placement: &Placement) -> Result<(), TopicCreationError> {
        self.replicas_of_new_topic(topic, placement).map(|_| ())
    }

    /// Create a topic, its replicas placed as `placement` says, and with an empty log on each partition.
    ///
    /// Its ID follows from the seed of the World, the name of the topic and how many topics of that name the World
    /// had before, so the same topic gets the same ID in every run.
    /// Its in-sync replicas are its replicas on nodes that are not down, and the first of them leads, with the
    /// leader epoch 0.
    ///
    /// # Errors
    ///
    /// [`TopicCreationError`] when the World has the topic already, when its name collides with the name of another
    /// topic, or when its partitions or its replicas do not fit the cluster. The World stays as it was.
    pub fn create_topic(
        &mut self,
        topic: TopicName,
        configs: TopicConfigs,
        placement: &Placement,
    ) -> Result<&Topic, TopicCreationError> {
        let replicas = self.replicas_of_new_topic(&topic, placement)?;
        let id = self
            .seed
            .topic_id(&topic, self.earlier_topics(&topic))
            .ok_or_else(|| TopicCreationError::NoTopicId { topic: topic.clone() })?;
        let partitions = replicas
            .into_iter()
            .map(|replicas| self.partition_on(replicas))
            .collect();
        *self.named.entry(topic.clone()).or_default() += 1;
        let created = Topic::new(id, configs, RecordSource::Produced, partitions);
        Ok(self.topics.entry(topic).or_insert(created))
    }

    /// Delete a topic, with its logs, the offsets that groups committed on it and the sequence numbers of producers on
    /// it. It returns the topic that is gone, or `None` when the World has no such topic.
    pub fn delete_topic(&mut self, topic: &TopicName) -> Option<Topic> {
        let deleted = self.topics.remove(topic)?;
        for group in self.groups.values_mut().chain(&mut self.unnamed_group) {
            group.forget_topic(topic);
        }
        self.producers.forget_topic(topic);
        Some(deleted)
    }

    /// Whether [`add_partitions`](Self::add_partitions) would add them, without adding them.
    ///
    /// # Errors
    ///
    /// [`PartitionCreationError`] as [`add_partitions`](Self::add_partitions) says.
    pub fn check_partitions(
        &self,
        topic: &TopicName,
        count: PartitionCount,
        assigned: Option<&[Vec<BrokerId>]>,
    ) -> Result<(), PartitionCreationError> {
        self.replicas_of_new_partitions(topic, count, assigned).map(|_| ())
    }

    /// Let the topic have `count` partitions in all, each new one empty.
    ///
    /// The replicas of the new partitions go round the nodes as at the start of a World, or where `assigned`
    /// says: one list for each new partition, the preferred leader first, as many replicas as the topic has.
    ///
    /// # Errors
    ///
    /// [`PartitionCreationError`] when the World has no such topic, when `count` is not more than the topic has,
    /// or when the assigned replicas do not fit. The World stays as it was.
    pub fn add_partitions(
        &mut self,
        topic: &TopicName,
        count: PartitionCount,
        assigned: Option<&[Vec<BrokerId>]>,
    ) -> Result<(), PartitionCreationError> {
        let replicas = self.replicas_of_new_partitions(topic, count, assigned)?;
        let added: Vec<Partition> = replicas
            .into_iter()
            .map(|replicas| self.partition_on(replicas))
            .collect();
        if let Some(topic) = self.topics.get_mut(topic) {
            topic.partitions_mut().extend(added);
        }
        Ok(())
    }

    /// A new partition with an empty log on these replicas.
    /// Its in-sync replicas are those on nodes that are not down, and the first of them leads.
    fn partition_on(&self, replicas: Vec<BrokerId>) -> Partition {
        let in_sync = replicas
            .iter()
            .copied()
            .filter(|replica| self.node(*replica).is_some_and(|node| !node.is_down()))
            .collect();
        Partition::new(replicas, in_sync, Log::empty())
    }

    /// The replicas of each partition of a new topic.
    fn replicas_of_new_topic(
        &self,
        topic: &TopicName,
        placement: &Placement,
    ) -> Result<Vec<Vec<BrokerId>>, TopicCreationError> {
        if self.topics.contains_key(topic) {
            return Err(TopicCreationError::Exists { topic: topic.clone() });
        }
        if let Some(existing) = self.colliding_topic(topic) {
            return Err(TopicCreationError::Collides {
                topic: topic.clone(),
                existing: existing.clone(),
            });
        }
        match placement {
            Placement::RoundRobin {
                partitions,
                replication,
            } => {
                let partitions = partitions.unwrap_or(self.configs.num_partitions).value();
                let replication = replication.unwrap_or(self.configs.default_replication_factor);
                let nodes = self.nodes.len();
                if usize::try_from(replication.get()).map_or(true, |replication| replication > nodes) {
                    return Err(TopicCreationError::InvalidReplication {
                        topic: topic.clone(),
                        reason: format!(
                            "the replication factor of {replication} cannot be reached, because the cluster has \
                             {nodes} broker nodes"
                        ),
                    });
                }
                Ok((0..partitions)
                    .map(|partition| self.round_robin(partition, replication))
                    .collect())
            }
            Placement::Assigned(assigned) => {
                if assigned.is_empty() {
                    return Err(TopicCreationError::InvalidPartitions {
                        topic: topic.clone(),
                        reason: "it has no partition".to_owned(),
                    });
                }
                if u64::try_from(assigned.len()).map_or(true, |count| count > u64::from(PartitionCount::MAX.value())) {
                    return Err(TopicCreationError::InvalidPartitions {
                        topic: topic.clone(),
                        reason: "Kafka numbers no more partitions".to_owned(),
                    });
                }
                let replication = assigned.first().map_or(0, Vec::len);
                self.check_assigned(assigned, replication)
                    .map_err(|reason| TopicCreationError::InvalidAssignment {
                        topic: topic.clone(),
                        reason,
                    })?;
                Ok(assigned.clone())
            }
        }
    }

    /// The replicas of each partition that a topic gets to have `count` partitions in all.
    fn replicas_of_new_partitions(
        &self,
        topic: &TopicName,
        count: PartitionCount,
        assigned: Option<&[Vec<BrokerId>]>,
    ) -> Result<Vec<Vec<BrokerId>>, PartitionCreationError> {
        let existing = self
            .topics
            .get(topic)
            .ok_or_else(|| PartitionCreationError::NoSuchTopic { topic: topic.clone() })?;
        let current = u32::try_from(existing.partitions().len()).unwrap_or(u32::MAX);
        let asked = count.value();
        if asked <= current {
            return Err(PartitionCreationError::InvalidPartitions {
                topic: topic.clone(),
                asked,
                reason: format!("the topic has {current} partitions already"),
            });
        }
        let replication = existing
            .partitions()
            .first()
            .map_or(1, |partition| partition.replicas().len());
        let Some(assigned) = assigned else {
            let replication = u32::try_from(replication)
                .ok()
                .and_then(NonZeroU32::new)
                .unwrap_or(NonZeroU32::MIN);
            return Ok((current..asked)
                .map(|partition| self.round_robin(partition, replication))
                .collect());
        };
        let added = asked - current;
        if u32::try_from(assigned.len()).ok() != Some(added) {
            return Err(PartitionCreationError::InvalidAssignment {
                topic: topic.clone(),
                reason: format!("{} replica lists for {added} new partitions", assigned.len()),
            });
        }
        self.check_assigned(assigned, replication)
            .map_err(|reason| PartitionCreationError::InvalidAssignment {
                topic: topic.clone(),
                reason,
            })?;
        Ok(assigned.to_vec())
    }

    /// The replicas of partition `partition`, going round the nodes in the order of their IDs.
    fn round_robin(&self, partition: u32, replication: NonZeroU32) -> Vec<BrokerId> {
        let count = self.nodes.len();
        (0..replication.get())
            .filter_map(|replica| usize::try_from(partition.wrapping_add(replica)).ok())
            .map(|place| self.nodes[place % count].id())
            .collect()
    }

    /// Why replicas that a client placed cannot go there: each list has `replication` replicas, on nodes of the
    /// cluster, and none twice.
    fn check_assigned(&self, assigned: &[Vec<BrokerId>], replication: usize) -> Result<(), String> {
        for (partition, replicas) in assigned.iter().enumerate() {
            if replicas.is_empty() {
                return Err(format!("the partition at place {partition} has no replica"));
            }
            if replicas.len() != replication {
                return Err(format!(
                    "the partition at place {partition} has {} replicas, and the others have {replication}",
                    replicas.len()
                ));
            }
            for (place, replica) in replicas.iter().enumerate() {
                if self.node(*replica).is_none() {
                    return Err(format!("the cluster has no broker {replica}"));
                }
                if replicas[..place].contains(replica) {
                    return Err(format!(
                        "the partition at place {partition} names broker {replica} twice"
                    ));
                }
            }
        }
        Ok(())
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
        let coordinator = coordinator_by_hash(group.as_str(), &nodes).unwrap_or(BrokerId::from(0));
        self.groups
            .entry(group.clone())
            .or_insert_with(|| Group::empty(coordinator))
    }

    /// The group without a name: the offsets that clients committed under the empty group ID.
    ///
    /// Kafka takes the empty group ID for offsets, as the clients from before groups used it, and lets no member
    /// join under it. `None` while no client named it.
    pub fn unnamed_group(&self) -> Option<&Group> {
        self.unnamed_group.as_ref()
    }

    /// The group without a name, which the World adds when no client named it before.
    ///
    /// Its coordinator is the node that Kafka's hash of the empty group ID picks, as for
    /// [every group](Self::group_or_insert): the first one, in the order of the IDs.
    pub fn unnamed_group_or_insert(&mut self) -> &mut Group {
        let nodes: Vec<BrokerId> = self.nodes.iter().map(Node::id).collect();
        // A World has a node, so the hash always picks one.
        let coordinator = coordinator_by_hash("", &nodes).unwrap_or(BrokerId::from(0));
        self.unnamed_group.get_or_insert_with(|| Group::empty(coordinator))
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

/// The name as Kafka compares it with the names of other topics: with every `.` as a `_`.
fn fold_collision(topic: &TopicName) -> String {
    topic.as_str().replace('.', "_")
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
