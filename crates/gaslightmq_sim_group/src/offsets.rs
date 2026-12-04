//! `OffsetCommit` and `OffsetFetch`: the offsets that a group committed.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use gaslightmq_wire::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions, OffsetFetchResponseTopic,
    OffsetFetchResponseTopics,
};
use gaslightmq_wire::messages::{
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, TopicName as WireTopicName,
};
use gaslightmq_world::{ClassicGroupState, Group, GroupMembers, World};

use crate::arrived::Arrived;
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::heartbeat::known_member;
use crate::response::{code, generation, text};

impl<C> GroupCoordinator<C> {
    /// `OffsetCommit`: the group commits offsets.
    ///
    /// As a broker of Kafka does, a member commits in its own generation, and a client outside the group commits
    /// with generation `-1` and no member ID while the group has no members.
    /// A commit of a group that never existed with a generation is `ILLEGAL_GENERATION`, and from version 9
    /// `GROUP_ID_NOT_FOUND`. A partition that the World does not have is `UNKNOWN_TOPIC_OR_PARTITION`.
    pub fn commit_offsets(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &OffsetCommitRequest,
    ) -> OffsetCommitResponse {
        let allowed = self.may_commit(world, arrived, request);
        let topics = request
            .topics
            .iter()
            .map(|topic| {
                let partitions = topic
                    .partitions
                    .iter()
                    .map(|partition| {
                        let index = partition.partition_index;
                        let error = match &allowed {
                            Ok(id) => commit(world, id, &topic.name, index, partition.committed_offset).err(),
                            Err(error) => Some(*error),
                        };
                        OffsetCommitResponsePartition::default()
                            .with_partition_index(index)
                            .with_error_code(code(error))
                    })
                    .collect();
                OffsetCommitResponseTopic::default()
                    .with_name(topic.name.clone())
                    .with_partitions(partitions)
            })
            .collect();
        OffsetCommitResponse::default().with_topics(topics)
    }

    /// The group, when the request may commit its offsets: Kafka's `validateOffsetCommit` of a classic group.
    fn may_commit(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &OffsetCommitRequest,
    ) -> Result<GroupId, ErrorCode> {
        let id = coordinated(world, arrived.node, &request.group_id)?;
        let asked = request.generation_id_or_member_epoch;
        let member = MemberId::from_wire(&request.member_id).map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let instance = request
            .group_instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
            .map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let group = world.group_or_insert(&id);
        if !group.exists() && asked >= 0 {
            return Err(if arrived.version >= 9 {
                ErrorCode::GROUP_ID_NOT_FOUND
            } else {
                ErrorCode::ILLEGAL_GENERATION
            });
        }
        let classic = match group.members() {
            None => None,
            Some(GroupMembers::Classic(classic)) => Some(classic),
            // The consumer protocol arrives later. Until then, only a commit from outside the group goes in.
            Some(GroupMembers::Consumer(consumer)) if asked < 0 && consumer.members.is_empty() => return Ok(id),
            Some(GroupMembers::Consumer(_)) => return Err(ErrorCode::UNKNOWN_MEMBER_ID),
        };
        let empty = classic.is_none_or(|classic| classic.members.is_empty());
        if asked < 0 && empty {
            return Ok(id);
        }
        let Some(classic) = classic else {
            return Err(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        if asked >= 0 || member.is_some() || instance.is_some() {
            let member = member.ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
            known_member(classic, &member, instance.as_ref())?;
            if generation(classic.generation) != asked {
                return Err(ErrorCode::ILLEGAL_GENERATION);
            }
            if let Some(run) = self.groups.get_mut(&id)
                && run.hosted_on.is_some()
                && let Some(known) = classic.members.get(&member)
            {
                run.sessions.insert(member, arrived.at + known.session_timeout);
            }
        } else if !empty {
            return Err(ErrorCode::UNKNOWN_MEMBER_ID);
        }
        if classic.state == ClassicGroupState::CompletingRebalance {
            return Err(ErrorCode::REBALANCE_IN_PROGRESS);
        }
        Ok(id)
    }

    /// `OffsetFetch`: the offsets that a group committed, on the partitions that the request names, or on every
    /// partition with an offset. A partition without an offset has offset `-1`.
    ///
    /// Up to version 7 the request asks about one group, and from version 8 about several,
    /// each answered on its own: a group that this node does not coordinate is `NOT_COORDINATOR`.
    pub fn fetch_offsets(
        &self,
        world: &mut World,
        arrived: &Arrived,
        request: &OffsetFetchRequest,
    ) -> OffsetFetchResponse {
        let version = arrived.version;
        if version >= 8 {
            let groups = request
                .groups
                .iter()
                .map(|asked| {
                    let topics = asked.topics.as_ref().map(|topics| {
                        topics
                            .iter()
                            .map(|topic| (topic.name.clone(), topic.partition_indexes.clone()))
                            .collect()
                    });
                    let (error, topics) = match fetched(world, arrived.node, &asked.group_id, topics) {
                        Ok(topics) => (None, topics),
                        Err(error) => (Some(error), Vec::new()),
                    };
                    let topics = topics
                        .into_iter()
                        .map(|TopicOffsets { name, partitions }| {
                            let partitions = partitions
                                .into_iter()
                                .map(|(partition, offset)| {
                                    OffsetFetchResponsePartitions::default()
                                        .with_partition_index(partition)
                                        .with_committed_offset(offset)
                                })
                                .collect();
                            OffsetFetchResponseTopics::default()
                                .with_name(name)
                                .with_partitions(partitions)
                        })
                        .collect();
                    OffsetFetchResponseGroup::default()
                        .with_group_id(asked.group_id.clone())
                        .with_topics(topics)
                        .with_error_code(code(error))
                })
                .collect();
            return OffsetFetchResponse::default().with_groups(groups);
        }

        let asked: Option<Vec<(WireTopicName, Vec<i32>)>> = request.topics.as_ref().map(|topics| {
            topics
                .iter()
                .map(|topic| (topic.name.clone(), topic.partition_indexes.clone()))
                .collect()
        });
        let (error, topics) = match fetched(world, arrived.node, &request.group_id, asked.clone()) {
            Ok(topics) => (None, topics),
            // Version 1 has no error of the group: each partition carries it.
            Err(error) if version < 2 => {
                let topics = asked
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(name, partitions)| {
                        let partitions = partitions
                            .into_iter()
                            .map(|partition| {
                                OffsetFetchResponsePartition::default()
                                    .with_partition_index(partition)
                                    .with_committed_offset(-1)
                                    .with_error_code(code(Some(error)))
                            })
                            .collect();
                        OffsetFetchResponseTopic::default()
                            .with_name(name)
                            .with_partitions(partitions)
                    })
                    .collect();
                return OffsetFetchResponse::default().with_topics(topics);
            }
            Err(error) => (Some(error), Vec::new()),
        };
        let topics = topics
            .into_iter()
            .map(|TopicOffsets { name, partitions }| {
                let partitions = partitions
                    .into_iter()
                    .map(|(partition, offset)| {
                        OffsetFetchResponsePartition::default()
                            .with_partition_index(partition)
                            .with_committed_offset(offset)
                    })
                    .collect();
                OffsetFetchResponseTopic::default()
                    .with_name(name)
                    .with_partitions(partitions)
            })
            .collect();
        OffsetFetchResponse::default()
            .with_topics(topics)
            .with_error_code(code(error))
    }
}

/// The committed offsets of a group on the partitions of one topic: `-1` for a partition without one.
struct TopicOffsets {
    name: WireTopicName,
    partitions: Vec<(i32, i64)>,
}

/// The committed offsets of a group, by topic and partition, on the partitions `asked`, or on all of them.
///
/// # Errors
///
/// The error of [`coordinated`].
fn fetched(
    world: &mut World,
    node: BrokerId,
    group: &str,
    asked: Option<Vec<(WireTopicName, Vec<i32>)>>,
) -> Result<Vec<TopicOffsets>, ErrorCode> {
    let id = coordinated(world, node, group)?;
    let committed = world.group(&id).map(Group::committed).cloned().unwrap_or_default();
    let offset = |topic: &str, partition: i32| -> i64 {
        let Ok(topic) = TopicName::new(topic) else { return -1 };
        let Ok(partition) = PartitionNumber::try_from(partition) else {
            return -1;
        };
        committed
            .get(&topic.partition(partition))
            .map_or(-1, |offset| Offset::to_wire(Some(*offset)))
    };
    if let Some(asked) = asked {
        return Ok(asked
            .into_iter()
            .map(|(name, partitions)| {
                let partitions = partitions
                    .into_iter()
                    .map(|partition| (partition, offset(&name, partition)))
                    .collect();
                TopicOffsets { name, partitions }
            })
            .collect());
    }
    let mut topics: BTreeMap<String, Vec<(i32, i64)>> = BTreeMap::new();
    for (partition, offset) in &committed {
        let number = i32::try_from(partition.partition().value()).unwrap_or(i32::MAX);
        topics
            .entry(partition.topic().as_str().to_owned())
            .or_default()
            .push((number, Offset::to_wire(Some(*offset))));
    }
    Ok(topics
        .into_iter()
        .map(|(name, partitions)| TopicOffsets {
            name: WireTopicName(text(&name)),
            partitions,
        })
        .collect())
}

/// Commit `offset` on a partition of the World, or forget the offset for a negative one.
///
/// # Errors
///
/// `UNKNOWN_TOPIC_OR_PARTITION` for a partition that the World does not have.
fn commit(world: &mut World, group: &GroupId, topic: &str, partition: i32, offset: i64) -> Result<(), ErrorCode> {
    let unknown = ErrorCode::UNKNOWN_TOPIC_OR_PARTITION;
    let topic = TopicName::new(topic).map_err(|_| unknown)?;
    let partition = PartitionNumber::try_from(partition).map_err(|_| unknown)?;
    let partition = topic.partition(partition);
    if world.partition(&partition).is_none() {
        return Err(unknown);
    }
    let group = world.group_or_insert(group);
    match Offset::from_wire(offset) {
        Ok(Some(offset)) => group.commit(partition, offset),
        _ => group.uncommit(&partition),
    }
    Ok(())
}
