//! How each incident changes the World.
//!
//! An incident changes the World in two steps.
//! The first reads the World and plans every change, of the incident and of its consequences, or finds why the
//! incident cannot happen. The second makes the changes, and cannot fail.
//! An incident therefore happens as a whole, or the World stays as it was.

use gaslightmq_clock::{Instant, UtcInstant};
use gaslightmq_incident::{Consequence, Coordinator, ExpandedIncident, Incident, IncidentKind};
use gaslightmq_kernel::prelude::*;

use crate::cluster::NodeState;
use crate::group::CommittedOffset;
use crate::log::Log;
use crate::topic::RecordSource;
use crate::world::World;

/// Why an incident cannot happen in the World as it is.
///
/// The World stays as it was.
///
/// ```
/// use gaslightmq_clock::Instant;
/// use gaslightmq_incident::prelude::*;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_world::{ImpossibleIncident, World};
///
/// let mut world = World::empty(ClusterId::from_bytes([0; 16]));
/// let down = Incident::BrokerGoesDown { broker: BrokerId::from(9), failover: false };
/// let error = world.apply(down, Instant::ZERO).unwrap_err();
/// assert_eq!(error.to_string(), "broker-goes-down cannot happen: the cluster has no broker 9");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{incident} cannot happen: {reason}")]
pub struct ImpossibleIncident {
    /// The kind of the incident.
    pub incident: IncidentKind,
    /// Why it cannot happen, such as "the cluster has no broker 9".
    pub reason: String,
}

/// One change to the World, with everything decided.
enum Change {
    Node {
        broker: BrokerId,
        state: NodeState,
    },
    Leader {
        partition: TopicPartition,
        leader: Option<BrokerId>,
        epoch: LeaderEpoch,
    },
    Coordinator {
        group: GroupId,
        to: BrokerId,
    },
    /// The coordinator of the offsets that clients keep under the empty group ID.
    UnnamedCoordinator {
        to: BrokerId,
    },
    Rebalance {
        group: GroupId,
    },
    PartitionsAdded {
        topic: TopicName,
        count: u32,
    },
    TopicDeleted {
        topic: TopicName,
    },
    RecordsAppended {
        partition: TopicPartition,
        records: u64,
        at: UtcInstant,
    },
    LogStart {
        partition: TopicPartition,
        offset: Offset,
    },
    LogEnd {
        partition: TopicPartition,
        offset: Offset,
        epoch: LeaderEpoch,
    },
    Committed {
        group: GroupId,
        partition: TopicPartition,
        offset: Offset,
    },
}

/// What a plan looks up while it plans an incident: the World, and a node that the incident takes down before its
/// consequences follow.
struct Planner<'a> {
    world: &'a World,
    incident: IncidentKind,
    gone: Option<BrokerId>,
}

impl World {
    /// Apply an incident with its consequences, at `now` on the clock of the World.
    ///
    /// The World adds the consequences from its own topology, and applies the incident and its consequences in one
    /// step. It returns the incident with its consequences, as the journal records them.
    ///
    /// | Incident | The World afterwards |
    /// |---|---|
    /// | Leader moves | The named broker leads the partition, or the first in-sync replica that is live and does not lead it. The leader epoch is one higher. |
    /// | Broker goes down | The node is down, and in sync for no partition. Every partition it led has no leader and the next epoch, and every group it coordinates has no coordinator that answers. With failover, each of those moves instead, and so do the offsets that clients keep under the empty group ID. |
    /// | Broker goes unresponsive | The node takes requests and never answers. It keeps its partitions and groups. |
    /// | Broker comes back | The node is live, and in sync for its partitions again. Leaders and coordinators stay. |
    /// | Rebalance | A classic group prepares a rebalance, and a group of the consumer protocol gets its next epoch. |
    /// | Coordinator moves | The named broker coordinates the group, or the next live node after the coordinator. |
    /// | Partition added | The topic has `count` more partitions, empty, with replicas as at the start of a World. |
    /// | Topic deleted | The topic is gone, with its logs, the offsets that groups committed on it and the sequence numbers of producers on it. |
    /// | Records appended | The next `count` arriving virtual records of the partition are there at once, at `now`. |
    /// | Records expired | The log starts at the named offset. |
    /// | Log truncated | The log ends at the named offset, and the leader epoch is one higher. |
    /// | Committed offset reset | The group has the named offset as its committed offset on the partition. |
    /// | Producer fenced | Never happens: it arrives with transactions. |
    ///
    /// # Errors
    ///
    /// [`ImpossibleIncident`] when the incident or one of its consequences cannot happen in the World as it is,
    /// such as one that names a broker, a topic, a partition or a group that the World does not have.
    /// The World then stays as it was.
    pub fn apply(&mut self, incident: Incident, now: Instant) -> Result<ExpandedIncident, ImpossibleIncident> {
        let expanded = incident.expand(&*self);
        let changes = self.plan(&expanded, now)?;
        for change in changes {
            self.change(change);
        }
        Ok(expanded)
    }

    fn plan(&self, expanded: &ExpandedIncident, now: Instant) -> Result<Vec<Change>, ImpossibleIncident> {
        let incident = expanded.incident();
        let mut planner = Planner {
            world: self,
            incident: incident.kind(),
            gone: None,
        };
        let mut changes = vec![planner.incident(incident, now)?];
        if let Incident::BrokerGoesDown { broker, .. } = incident {
            planner.gone = Some(*broker);
        }
        for consequence in expanded.consequences() {
            changes.extend(planner.consequence(consequence, now)?);
        }
        // The offsets under the empty group ID fail over with the groups of the node. No incident names them, so
        // they stay where they are when no other node is live.
        if let Incident::BrokerGoesDown { broker, failover: true } = incident
            && self.unnamed_group().is_some_and(|group| group.coordinator() == *broker)
            && let Some(to) = planner.next_live_after(*broker)
        {
            changes.push(Change::UnnamedCoordinator { to });
        }
        Ok(changes)
    }

    fn change(&mut self, change: Change) {
        match change {
            Change::Node { broker, state } => self.change_node(broker, state),
            Change::Leader {
                partition,
                leader,
                epoch,
            } => {
                if let Some(partition) = self.partition_mut(&partition) {
                    partition.elect(leader, epoch);
                }
            }
            Change::Coordinator { group, to } => {
                if let Some(group) = self.group_mut(&group) {
                    group.move_to(to);
                }
            }
            Change::UnnamedCoordinator { to } => {
                if let Some(group) = self.unnamed_group_mut() {
                    group.move_to(to);
                }
            }
            Change::Rebalance { group } => {
                if let Some(group) = self.group_mut(&group) {
                    group.rebalance();
                }
            }
            Change::PartitionsAdded { topic, count } => self.add_partitions_by_incident(&topic, count),
            Change::TopicDeleted { topic } => {
                self.delete_topic(&topic);
            }
            Change::RecordsAppended { partition, records, at } => {
                if let Some(partition) = self.partition_mut(&partition) {
                    partition.log_mut().append_arriving(records, Some(at));
                }
            }
            Change::LogStart { partition, offset } => {
                if let Some(partition) = self.partition_mut(&partition) {
                    partition.log_mut().start_at(offset);
                }
            }
            Change::LogEnd {
                partition,
                offset,
                epoch,
            } => {
                if let Some(partition) = self.partition_mut(&partition) {
                    partition.truncate(offset, epoch);
                }
            }
            Change::Committed {
                group,
                partition,
                offset,
            } => {
                if let Some(group) = self.group_mut(&group) {
                    group.commit(partition, CommittedOffset::new(offset));
                }
            }
        }
    }

    fn change_node(&mut self, broker: BrokerId, state: NodeState) {
        if let Some(node) = self.node_mut(broker) {
            node.set_state(state);
        }
        for topic in self.topics_mut().values_mut() {
            for partition in topic.partitions_mut() {
                match state {
                    NodeState::Down => partition.fall_out_of_sync(broker),
                    NodeState::Live | NodeState::Unresponsive => partition.come_in_sync(broker),
                }
            }
        }
    }

    fn add_partitions_by_incident(&mut self, topic: &TopicName, count: u32) {
        let Some(existing) = self.topic(topic) else {
            return;
        };
        let first = u32::try_from(existing.partitions().len()).unwrap_or(u32::MAX);
        let replication = existing
            .partitions()
            .first()
            .and_then(|partition| u32::try_from(partition.replicas().len()).ok())
            .and_then(std::num::NonZeroU32::new)
            .unwrap_or(std::num::NonZeroU32::MIN);
        let added: Vec<_> = (first..first.saturating_add(count))
            .map(|number| self.place(number, replication, Log::empty()))
            .collect();
        if let Some(topic) = self.topic_mut(topic) {
            topic.partitions_mut().extend(added);
        }
    }
}

impl Planner<'_> {
    fn impossible(&self, reason: impl Into<String>) -> ImpossibleIncident {
        ImpossibleIncident {
            incident: self.incident,
            reason: reason.into(),
        }
    }

    /// Whether the node is live, counting the node that the incident takes down as down.
    fn is_live(&self, broker: BrokerId) -> bool {
        self.gone != Some(broker) && self.world.node(broker).is_some_and(crate::Node::is_live)
    }

    fn node_state(&self, broker: BrokerId) -> Result<NodeState, ImpossibleIncident> {
        self.world
            .node(broker)
            .map(crate::Node::state)
            .ok_or_else(|| self.impossible(format!("the cluster has no broker {broker}")))
    }

    fn partition(&self, partition: &TopicPartition) -> Result<&crate::Partition, ImpossibleIncident> {
        let topic = self.topic(partition.topic())?;
        topic.partition(partition.partition()).ok_or_else(|| {
            self.impossible(format!(
                "topic {} has no partition {}",
                partition.topic(),
                partition.partition()
            ))
        })
    }

    fn topic(&self, topic: &TopicName) -> Result<&crate::Topic, ImpossibleIncident> {
        self.world
            .topic(topic)
            .ok_or_else(|| self.impossible(format!("the cluster has no topic {topic}")))
    }

    fn group(&self, group: &GroupId) -> Result<&crate::Group, ImpossibleIncident> {
        self.world
            .group(group)
            .ok_or_else(|| self.impossible(format!("the cluster has no group {group}")))
    }

    fn next_epoch(&self, partition: &TopicPartition) -> Result<LeaderEpoch, ImpossibleIncident> {
        self.partition(partition)?
            .next_epoch()
            .ok_or_else(|| self.impossible(format!("{partition} has the highest leader epoch already")))
    }

    fn incident(&self, incident: &Incident, now: Instant) -> Result<Change, ImpossibleIncident> {
        match incident {
            Incident::LeaderMoves { partition, to } => self.leader_moves(partition, *to),
            Incident::BrokerGoesDown { broker, .. } => match self.node_state(*broker)? {
                NodeState::Down => Err(self.impossible(format!("broker {broker} is down already"))),
                NodeState::Live | NodeState::Unresponsive => Ok(Change::Node {
                    broker: *broker,
                    state: NodeState::Down,
                }),
            },
            Incident::BrokerGoesUnresponsive { broker } => match self.node_state(*broker)? {
                NodeState::Live => Ok(Change::Node {
                    broker: *broker,
                    state: NodeState::Unresponsive,
                }),
                NodeState::Unresponsive => Err(self.impossible(format!("broker {broker} is unresponsive already"))),
                NodeState::Down => Err(self.impossible(format!("broker {broker} is down"))),
            },
            Incident::BrokerComesBack { broker } => match self.node_state(*broker)? {
                NodeState::Live => Err(self.impossible(format!("broker {broker} is live"))),
                NodeState::Unresponsive | NodeState::Down => Ok(Change::Node {
                    broker: *broker,
                    state: NodeState::Live,
                }),
            },
            Incident::Rebalance { group } => {
                if self.group(group)?.has_members() {
                    Ok(Change::Rebalance { group: group.clone() })
                } else {
                    Err(self.impossible(format!("group {group} has no member")))
                }
            }
            Incident::CoordinatorMoves { coordinator, to } => self.coordinator_moves(coordinator, *to),
            Incident::PartitionAdded { topic, count } => {
                let partitions = self.topic(topic)?.partitions().len();
                let highest = u64::try_from(partitions).unwrap_or(u64::MAX) + u64::from(count.value());
                // Partition numbers go from 0 up to the highest i32.
                if highest > 1 << 31 {
                    return Err(self.impossible(format!("topic {topic} would have more partitions than Kafka numbers")));
                }
                Ok(Change::PartitionsAdded {
                    topic: topic.clone(),
                    count: count.value(),
                })
            }
            Incident::TopicDeleted { topic } => {
                self.topic(topic)?;
                Ok(Change::TopicDeleted { topic: topic.clone() })
            }
            Incident::RecordsAppended { partition, count } => self.records_appended(partition, count.value(), now),
            Incident::RecordsExpired { partition, to } => {
                self.offset_in_log(partition, *to)?;
                Ok(Change::LogStart {
                    partition: partition.clone(),
                    offset: *to,
                })
            }
            Incident::LogTruncated { partition, to } => {
                self.offset_in_log(partition, *to)?;
                Ok(Change::LogEnd {
                    partition: partition.clone(),
                    offset: *to,
                    epoch: self.next_epoch(partition)?,
                })
            }
            Incident::CommittedOffsetReset { group, partition, to } => {
                self.group(group)?;
                self.partition(partition)?;
                Ok(Change::Committed {
                    group: group.clone(),
                    partition: partition.clone(),
                    offset: *to,
                })
            }
            Incident::ProducerFenced { .. } => Err(self.impossible("a World has no transactions in the first version")),
        }
    }

    /// The change that a consequence makes, or `None` for one that follows from the state of a node alone.
    fn consequence(&self, consequence: &Consequence, now: Instant) -> Result<Option<Change>, ImpossibleIncident> {
        match consequence {
            Consequence::Leaderless { partition } => Ok(Some(Change::Leader {
                partition: partition.clone(),
                leader: None,
                epoch: self.next_epoch(partition)?,
            })),
            // The coordinator stays where it is, and answers nobody while its node is down.
            Consequence::CoordinatorUnavailable { coordinator } => match coordinator {
                Coordinator::Group(group) => self.group(group).map(|_| None),
                Coordinator::Transaction(id) => Err(self.no_transaction(id)),
            },
            Consequence::Incident(incident) => self.incident(incident, now).map(Some),
        }
    }

    fn no_transaction(&self, id: &TransactionalId) -> ImpossibleIncident {
        self.impossible(format!(
            "the cluster has no transactional ID {id}: a World has no transactions in the first version"
        ))
    }

    fn leader_moves(&self, partition: &TopicPartition, to: Option<BrokerId>) -> Result<Change, ImpossibleIncident> {
        let current = self.partition(partition)?;
        let leader = if let Some(broker) = to {
            self.node_state(broker)?;
            let replica = current.in_sync_replicas().contains(&broker);
            if !(replica && self.is_live(broker)) {
                return Err(self.impossible(format!("broker {broker} is no live replica of {partition}")));
            }
            broker
        } else {
            current
                .in_sync_replicas()
                .iter()
                .copied()
                .find(|replica| Some(*replica) != current.leader() && self.is_live(*replica))
                .ok_or_else(|| self.impossible(format!("{partition} has no other in-sync replica that is live")))?
        };
        Ok(Change::Leader {
            partition: partition.clone(),
            leader: Some(leader),
            epoch: self.next_epoch(partition)?,
        })
    }

    fn coordinator_moves(&self, coordinator: &Coordinator, to: Option<BrokerId>) -> Result<Change, ImpossibleIncident> {
        let group = match coordinator {
            Coordinator::Group(group) => group,
            Coordinator::Transaction(id) => return Err(self.no_transaction(id)),
        };
        let current = self.group(group)?.coordinator();
        let to = if let Some(broker) = to {
            self.node_state(broker)?;
            if !self.is_live(broker) {
                return Err(self.impossible(format!("broker {broker} is not live")));
            }
            broker
        } else {
            self.next_live_after(current)
                .ok_or_else(|| self.impossible(format!("no node other than broker {current} is live")))?
        };
        Ok(Change::Coordinator {
            group: group.clone(),
            to,
        })
    }

    /// The next live node after `current`, in the order of the IDs, going round: where a coordinator moves to when
    /// nobody says where.
    fn next_live_after(&self, current: BrokerId) -> Option<BrokerId> {
        let nodes = self.world.nodes();
        let after = nodes.iter().position(|node| node.id() > current).unwrap_or(0);
        nodes
            .iter()
            .cycle()
            .skip(after)
            .take(nodes.len())
            .map(crate::Node::id)
            .find(|node| *node != current && self.is_live(*node))
    }

    fn records_appended(
        &self,
        partition: &TopicPartition,
        records: u64,
        now: Instant,
    ) -> Result<Change, ImpossibleIncident> {
        let topic = self.topic(partition.topic())?;
        let log = self.partition(partition)?.log();
        if topic.source() != RecordSource::Virtual {
            return Err(self.impossible(format!("topic {} has no template and no schema", partition.topic())));
        }
        if !log.has_virtual_records() {
            return Err(self.impossible(format!(
                "{partition} was added by an incident, and has no virtual records"
            )));
        }
        if log.high_watermark().checked_add(records).is_none() {
            return Err(self.impossible(format!("{partition} would end beyond the highest offset")));
        }
        let millis = self.world.started_at().unix_millis() + now.as_nanos() / 1_000_000;
        let at =
            UtcInstant::new(millis).map_err(|error| self.impossible(format!("the time of the records: {error}")))?;
        Ok(Change::RecordsAppended {
            partition: partition.clone(),
            records,
            at,
        })
    }

    fn offset_in_log(&self, partition: &TopicPartition, offset: Offset) -> Result<(), ImpossibleIncident> {
        let log = self.partition(partition)?.log();
        if log.holds_position(offset) {
            Ok(())
        } else {
            Err(self.impossible(format!(
                "offset {offset} lies outside the log of {partition}, from {} to {}",
                log.log_start(),
                log.high_watermark()
            )))
        }
    }
}
