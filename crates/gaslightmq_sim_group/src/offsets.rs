//! `OffsetCommit` and `OffsetFetch`: the offsets that a group committed.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use gaslightmq_wire::messages::offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic};
use gaslightmq_wire::messages::offset_fetch_request::OffsetFetchRequestGroup;
use gaslightmq_wire::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions, OffsetFetchResponseTopic,
    OffsetFetchResponseTopics,
};
use gaslightmq_wire::messages::{
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, TopicName as WireTopicName,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::{ClassicGroupState, CommittedOffset, ConsumerGroup, Group, GroupMembers, Topic, World};

use crate::arrived::Arrived;
use crate::consumer_heartbeat::wire_epoch;
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::heartbeat::known_member;
use crate::response::{code, generation, text};

/// Whose offsets a request is about: those of a group, or those that clients keep under the empty group ID.
///
/// Kafka takes the empty group ID for offsets, as the clients from before groups used it, and for nothing that a
/// member does: no member joins under it. An `OffsetCommit` and an `OffsetFetch` name it, and so do the requests
/// that describe, list and delete the group that holds those offsets.
pub(crate) enum Owner {
    /// A group, by its ID.
    Group(GroupId),
    /// The empty group ID.
    NoGroup,
}

impl Owner {
    /// Whose offsets a request that names `group` is about, when `node` coordinates them.
    ///
    /// # Errors
    ///
    /// The errors of [`coordinated`]: `NOT_COORDINATOR` on a node that does not coordinate them.
    pub(crate) fn named(world: &mut World, node: BrokerId, group: &str) -> Result<Owner, ErrorCode> {
        if !group.is_empty() {
            return coordinated(world, node, group).map(Owner::Group);
        }
        if world.unnamed_group_or_insert().coordinator() == node {
            Ok(Owner::NoGroup)
        } else {
            Err(ErrorCode::NOT_COORDINATOR)
        }
    }

    /// The group ID, as a request writes it.
    pub(crate) fn id(&self) -> &str {
        match self {
            Owner::Group(id) => id.as_str(),
            Owner::NoGroup => "",
        }
    }

    /// The group that holds the offsets, when the World has it.
    pub(crate) fn known<'w>(&self, world: &'w World) -> Option<&'w Group> {
        match self {
            Owner::Group(id) => world.group(id),
            Owner::NoGroup => world.unnamed_group(),
        }
    }

    /// The group that holds the offsets, which the World adds when nothing named it before.
    pub(crate) fn group<'w>(&self, world: &'w mut World) -> &'w mut Group {
        match self {
            Owner::Group(id) => world.group_or_insert(id),
            Owner::NoGroup => world.unnamed_group_or_insert(),
        }
    }

    /// The offsets, by partition.
    fn committed(&self, world: &World) -> BTreeMap<TopicPartition, CommittedOffset> {
        self.known(world).map(Group::committed).cloned().unwrap_or_default()
    }
}

/// A commit that the coordinator takes.
struct Allowed {
    /// Whose offsets the commit is about.
    owner: Owner,
    /// The epoch of the commit, when its member left that epoch behind: each partition is then held against it.
    older: Option<OlderEpoch>,
}

/// The epoch of a commit of a member of the consumer protocol that is in a later epoch by now.
struct OlderEpoch {
    member: MemberId,
    epoch: i32,
}

impl OlderEpoch {
    /// Kafka's `createAssignmentEpochValidator`: the member had `partition` of the topic `name` by the epoch of the
    /// commit, and has it still or still has to give it up.
    ///
    /// # Errors
    ///
    /// For a partition that the member does not have, or was given after the epoch of the commit:
    /// `STALE_MEMBER_EPOCH`, or `ILLEGAL_GENERATION` for a member of the classic protocol.
    fn given_by_then(&self, world: &World, owner: &Owner, name: &TopicName, partition: i32) -> Result<(), ErrorCode> {
        let member = match owner {
            Owner::Group(id) => world
                .group(id)
                .and_then(Group::consumer)
                .and_then(|group| group.members.get(&self.member)),
            Owner::NoGroup => None,
        };
        let Some(member) = member else {
            return Err(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let given_in = world.topic(name).map(Topic::id).and_then(|topic| {
            let partition = PartitionNumber::try_from(partition).ok()?;
            member.assigned_in(topic, partition)
        });
        let by_then = given_in.is_some_and(|given_in| i64::from(self.epoch) >= i64::from(given_in.0));
        if by_then {
            Ok(())
        } else if member.uses_classic_protocol() {
            Err(ErrorCode::ILLEGAL_GENERATION)
        } else {
            Err(ErrorCode::STALE_MEMBER_EPOCH)
        }
    }
}

impl GroupCoordinator {
    /// `OffsetCommit`: the group commits offsets.
    ///
    /// As a broker of Kafka does, a member commits in its own generation or epoch, and a client outside the group
    /// commits with generation `-1` and no member ID while the group has no members.
    /// A member of a group of the consumer protocol also commits in an epoch that it left behind, on the partitions
    /// that it was given by then: one partition that it was given later, or does not have, refuses the whole commit.
    /// A commit of a group that never existed with a generation is `ILLEGAL_GENERATION`, and from version 9
    /// `GROUP_ID_NOT_FOUND`. A partition that the World does not have is `UNKNOWN_TOPIC_OR_PARTITION`.
    /// From version 10 a request names its topics by their IDs, and an ID that no topic has is `UNKNOWN_TOPIC_ID`.
    /// Metadata longer than `offset.metadata.max.bytes` is `OFFSET_METADATA_TOO_LARGE`, and the other offsets of the
    /// request are committed.
    ///
    /// A broker of Kafka refuses the partitions that it does not have itself, and asks its coordinator about the rest.
    /// So the answer names a topic once, with its refused partitions first. With nothing refused the answer is the one
    /// of the coordinator, which names a topic as often as the request does. With nothing left the coordinator is not
    /// asked: no group comes of the commit, and the session of its member stays as it was.
    pub fn commit_offsets(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &OffsetCommitRequest,
    ) -> OffsetCommitResponse {
        let by_id = arrived.version >= TOPICS_BY_ID_FROM;
        // A broker of Kafka answers what it refuses itself, and asks the coordinator about the partitions that are
        // left, topic by topic of the request.
        let mut refused = Vec::new();
        let mut left = Vec::new();
        for topic in &request.topics {
            let named = if by_id {
                topic_with_id(world, topic.topic_id.into_bytes())
            } else {
                TopicName::new(topic.name.as_str())
                    .ok()
                    .filter(|name| world.topic(name).is_some())
            };
            let Some(name) = named else {
                let no_topic = if by_id {
                    ErrorCode::UNKNOWN_TOPIC_ID
                } else {
                    ErrorCode::UNKNOWN_TOPIC_OR_PARTITION
                };
                // The topic is in the answer even when the request names no partition of it.
                let answered = answered_topic(&mut refused, by_id, topic);
                for partition in &topic.partitions {
                    answered
                        .partitions
                        .push(answered_partition(partition.partition_index, Some(no_topic)));
                }
                continue;
            };
            let mut known = Vec::new();
            for partition in &topic.partitions {
                let in_the_world = PartitionNumber::try_from(partition.partition_index)
                    .is_ok_and(|number| world.partition(&name.partition(number)).is_some());
                if in_the_world {
                    known.push(partition);
                } else {
                    answered_topic(&mut refused, by_id, topic)
                        .partitions
                        .push(answered_partition(
                            partition.partition_index,
                            Some(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION),
                        ));
                }
            }
            if !known.is_empty() {
                left.push((topic, name, known));
            }
        }
        // With nothing left, a broker of Kafka never asks the coordinator: the group stays as it was, and so does the
        // session of its member.
        if left.is_empty() {
            return OffsetCommitResponse::default().with_topics(refused);
        }

        // The coordinator of Kafka checks every partition of a commit in an older epoch before it writes an offset:
        // the first partition that fails refuses the commit, and no offset of it is committed.
        let allowed = self.may_commit(world, arrived, request).and_then(|allowed| {
            let Some(older) = &allowed.older else {
                return Ok(allowed);
            };
            let asked = left
                .iter()
                .flat_map(|(_, name, partitions)| partitions.iter().map(move |partition| (name, *partition)));
            for (name, partition) in asked {
                // Kafka refuses metadata that is too long before it looks at the epoch of the partition.
                if metadata_fits(world, partition) {
                    older.given_by_then(world, &allowed.owner, name, partition.partition_index)?;
                }
            }
            Ok(allowed)
        });
        let mut committed = Vec::with_capacity(left.len());
        for (topic, name, partitions) in left {
            let partitions = partitions
                .into_iter()
                .map(|partition| {
                    let error = match &allowed {
                        Ok(allowed) => commit(world, &allowed.owner, name.as_str(), arrived.version, partition).err(),
                        Err(error) => Some(*error),
                    };
                    answered_partition(partition.partition_index, error)
                })
                .collect();
            committed.push(
                OffsetCommitResponseTopic::default()
                    .with_name(topic.name.clone())
                    .with_topic_id(topic.topic_id)
                    .with_partitions(partitions),
            );
        }
        OffsetCommitResponse::default().with_topics(merged(by_id, refused, committed))
    }

    /// Whose offsets the request commits, when it may commit them: Kafka's `validateOffsetCommit`.
    fn may_commit(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &OffsetCommitRequest,
    ) -> Result<Allowed, ErrorCode> {
        let owner = Owner::named(world, arrived.node, &request.group_id)?;
        let asked = request.generation_id_or_member_epoch;
        let member = MemberId::from_wire(&request.member_id).map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let instance = request
            .group_instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
            .map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let group = owner.group(world);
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
            Some(GroupMembers::Consumer(consumer)) => {
                let older = consumer_may_commit(consumer, member.as_ref(), asked, arrived.version)?;
                return Ok(Allowed { owner, older });
            }
        };
        let empty = classic.is_none_or(|classic| classic.members.is_empty());
        if asked < 0 && empty {
            return Ok(Allowed { owner, older: None });
        }
        let Some(classic) = classic else {
            return Err(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let committing = if asked >= 0 || member.is_some() || instance.is_some() {
            let member = member.ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
            known_member(classic, &member, instance.as_ref())?;
            if generation(classic.generation) != asked {
                return Err(ErrorCode::ILLEGAL_GENERATION);
            }
            Some(member)
        } else if empty {
            None
        } else {
            return Err(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        if classic.state == ClassicGroupState::CompletingRebalance {
            return Err(ErrorCode::REBALANCE_IN_PROGRESS);
        }
        // A commit that the coordinator takes keeps the session of its member, as a heartbeat does. One that it
        // refuses does not.
        if let Some(member) = committing
            && let Owner::Group(id) = &owner
            && let Some(run) = self.groups.get_mut(id)
            && run.hosted_on.is_some()
            && let Some(known) = classic.members.get(&member)
        {
            run.sessions.insert(member, arrived.at + known.session_timeout);
        }
        Ok(Allowed { owner, older: None })
    }

    /// `OffsetFetch`: the offsets that a group committed, on the partitions that the request names, or on every
    /// partition with an offset. A partition without an offset has offset `-1`.
    ///
    /// Up to version 7 the request asks about one group, and from version 8 about several,
    /// each answered on its own: a group that this node does not coordinate is `NOT_COORDINATOR`.
    /// From version 10 a request names its topics by their IDs, and the answer does too: an ID that no topic has is
    /// `UNKNOWN_TOPIC_ID`, behind the topics that the group was asked about by an ID that one has.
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
                .map(|asked| offsets_of_group(world, arrived, asked))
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
                    .map(|(partition, committed)| {
                        let (offset, epoch, metadata) = fetched_fields(version, committed);
                        OffsetFetchResponsePartition::default()
                            .with_partition_index(partition)
                            .with_committed_offset(offset)
                            .with_committed_leader_epoch(epoch)
                            .with_metadata(Some(metadata))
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

/// The first version of `OffsetCommit` and of `OffsetFetch` that names a topic by its ID, and no longer by its name.
const TOPICS_BY_ID_FROM: i16 = 10;

/// The topic of the World with this ID, or `None` when the World has none.
fn topic_with_id(world: &World, id: [u8; 16]) -> Option<TopicName> {
    world
        .topics()
        .iter()
        .find(|(_, topic)| *topic.id().as_bytes() == id)
        .map(|(name, _)| name.clone())
}

/// The topic of an answer to `OffsetCommit` that answers `topic` of the request: the one among `answered`, or a new
/// one behind them. From [`TOPICS_BY_ID_FROM`] a topic is the same by its ID, and before that by its name.
fn answered_topic<'a>(
    answered: &'a mut Vec<OffsetCommitResponseTopic>,
    by_id: bool,
    topic: &OffsetCommitRequestTopic,
) -> &'a mut OffsetCommitResponseTopic {
    let same = |known: &OffsetCommitResponseTopic| {
        if by_id {
            known.topic_id == topic.topic_id
        } else {
            known.name == topic.name
        }
    };
    let at = answered.iter().position(same).unwrap_or_else(|| {
        answered.push(
            OffsetCommitResponseTopic::default()
                .with_name(topic.name.clone())
                .with_topic_id(topic.topic_id),
        );
        answered.len() - 1
    });
    &mut answered[at]
}

/// What an answer to `OffsetCommit` says of one partition.
fn answered_partition(partition: i32, error: Option<ErrorCode>) -> OffsetCommitResponsePartition {
    OffsetCommitResponsePartition::default()
        .with_partition_index(partition)
        .with_error_code(code(error))
}

/// The topics of an answer to `OffsetCommit`: what the broker `refused` itself, and what the coordinator `committed`
/// or refused.
///
/// As a broker of Kafka does, an answer with nothing refused is the one of the coordinator, which names a topic as
/// often as the request does. Any other answer names a topic once: the refused topics first, each with the partitions
/// of the coordinator behind the refused ones, and then the topics of the coordinator alone.
fn merged(
    by_id: bool,
    mut refused: Vec<OffsetCommitResponseTopic>,
    committed: Vec<OffsetCommitResponseTopic>,
) -> Vec<OffsetCommitResponseTopic> {
    if refused.is_empty() {
        return committed;
    }
    for topic in committed {
        let same = |known: &OffsetCommitResponseTopic| {
            if by_id {
                known.topic_id == topic.topic_id
            } else {
                known.name == topic.name
            }
        };
        match refused.iter().position(same) {
            Some(at) => refused[at].partitions.extend(topic.partitions),
            None => refused.push(topic),
        }
    }
    refused
}

/// The answer of `OffsetFetch` for one of the groups of a request, from version 8.
///
/// From [`TOPICS_BY_ID_FROM`] the request names its topics by their IDs, and the answer does too.
fn offsets_of_group(world: &mut World, arrived: &Arrived, asked: &OffsetFetchRequestGroup) -> OffsetFetchResponseGroup {
    let version = arrived.version;
    let by_id = version >= TOPICS_BY_ID_FROM;
    // A topic that the request names by an ID that no topic has is answered behind the others.
    let mut unknown = Vec::new();
    let topics = asked.topics.as_ref().map(|topics| {
        let mut named = Vec::new();
        for topic in topics {
            let name = if by_id {
                topic_with_id(world, topic.topic_id.into_bytes()).map(|name| WireTopicName(text(name.as_str())))
            } else {
                Some(topic.name.clone())
            };
            match name {
                Some(name) => named.push((name, topic.partition_indexes.clone())),
                None => unknown.push(topic),
            }
        }
        named
    });
    let member = asked.member_id.as_deref();
    let fetched = fetched(world, arrived.node, &asked.group_id, topics)
        .and_then(|topics| consumer_may_fetch(world, &asked.group_id, member, asked.member_epoch).map(|()| topics));
    let (error, topics) = match fetched {
        Ok(topics) => (None, topics),
        Err(error) => (Some(error), Vec::new()),
    };
    let mut answered: Vec<OffsetFetchResponseTopics> = topics
        .into_iter()
        .filter_map(|TopicOffsets { name, partitions }| {
            let partitions = partitions
                .into_iter()
                .map(|(partition, committed)| {
                    let (offset, epoch, metadata) = fetched_fields(version, committed);
                    OffsetFetchResponsePartitions::default()
                        .with_partition_index(partition)
                        .with_committed_offset(offset)
                        .with_committed_leader_epoch(epoch)
                        .with_metadata(Some(metadata))
                })
                .collect();
            if !by_id {
                return Some(
                    OffsetFetchResponseTopics::default()
                        .with_name(name)
                        .with_partitions(partitions),
                );
            }
            // An answer by ID has no name to fall back on: as a broker of Kafka does, it leaves out a topic whose ID
            // it cannot tell, and never writes the ID of no topic.
            let id = TopicName::new(name.as_str())
                .ok()
                .and_then(|name| world.topic(&name).map(Topic::id))?;
            Some(
                OffsetFetchResponseTopics::default()
                    .with_name(name)
                    .with_topic_id(id.as_bytes().to_vec().try_into().ok()?)
                    .with_partitions(partitions),
            )
        })
        .collect();
    if error.is_none() {
        answered.extend(unknown.into_iter().map(|topic| {
            let partitions = topic
                .partition_indexes
                .iter()
                .map(|partition| {
                    OffsetFetchResponsePartitions::default()
                        .with_partition_index(*partition)
                        .with_committed_offset(-1)
                        .with_error_code(code(Some(ErrorCode::UNKNOWN_TOPIC_ID)))
                })
                .collect();
            OffsetFetchResponseTopics::default()
                .with_topic_id(topic.topic_id)
                .with_partitions(partitions)
        }));
    }
    OffsetFetchResponseGroup::default()
        .with_group_id(asked.group_id.clone())
        .with_topics(answered)
        .with_error_code(code(error))
}

/// The committed offsets of a group on the partitions of one topic, and `None` for a partition without one.
struct TopicOffsets {
    name: WireTopicName,
    partitions: Vec<(i32, Option<CommittedOffset>)>,
}

/// The offset, the leader epoch and the metadata that a fetch answers for a partition: `-1`, `-1` and an empty
/// string for a partition without an offset, and from version 5 the leader epoch of the commit.
fn fetched_fields(version: i16, committed: Option<CommittedOffset>) -> (i64, i32, StrBytes) {
    let Some(committed) = committed else {
        return (-1, -1, StrBytes::default());
    };
    let epoch = if version >= 5 {
        LeaderEpoch::to_wire(committed.leader_epoch)
    } else {
        -1
    };
    (
        Offset::to_wire(Some(committed.offset)),
        epoch,
        text(&committed.metadata),
    )
}

/// Kafka's `validateOffsetCommit` of a group of the consumer protocol: a client outside the group commits with the
/// epoch `-1` while the group has no members, and a member commits in its own epoch, from version 9.
/// A member also commits in an epoch that it left behind: that epoch comes back, to hold each partition against.
///
/// # Errors
///
/// `UNKNOWN_MEMBER_ID` for a member that the group does not have, `UNSUPPORTED_VERSION` for a member of the consumer
/// protocol that commits with a version before 9, and `STALE_MEMBER_EPOCH` for a member of the consumer protocol that
/// commits in an epoch that it has not reached, or `ILLEGAL_GENERATION` for a member of the classic protocol.
fn consumer_may_commit(
    group: &ConsumerGroup,
    member: Option<&MemberId>,
    asked: i32,
    version: i16,
) -> Result<Option<OlderEpoch>, ErrorCode> {
    if asked < 0 && group.members.is_empty() {
        return Ok(None);
    }
    let (id, known) = member
        .and_then(|member| group.members.get_key_value(member))
        .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
    if !known.uses_classic_protocol() && version < 9 {
        return Err(ErrorCode::UNSUPPORTED_VERSION);
    }
    let epoch = wire_epoch(known);
    if asked == epoch {
        return Ok(None);
    }
    if asked > epoch {
        return Err(if known.uses_classic_protocol() {
            ErrorCode::ILLEGAL_GENERATION
        } else {
            ErrorCode::STALE_MEMBER_EPOCH
        });
    }
    Ok(Some(OlderEpoch {
        member: id.clone(),
        epoch: asked,
    }))
}

/// Kafka's `validateOffsetFetch` of a group of the consumer protocol: a client outside the group fetches with no
/// member and the epoch `-1`, and a member fetches in its own epoch. A group of the classic protocol takes every
/// fetch.
///
/// # Errors
///
/// `UNKNOWN_MEMBER_ID` for a member that the group does not have, and `STALE_MEMBER_EPOCH` for a member that fetches
/// in another epoch.
fn consumer_may_fetch(world: &World, group: &str, member: Option<&str>, epoch: i32) -> Result<(), ErrorCode> {
    let Some(consumer) = GroupId::new(group)
        .ok()
        .and_then(|id| world.group(&id))
        .and_then(Group::consumer)
    else {
        return Ok(());
    };
    if epoch < 0 && member.is_none() {
        return Ok(());
    }
    let known = member
        .and_then(|member| MemberId::new(member).ok())
        .and_then(|member| consumer.members.get(&member))
        .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
    if wire_epoch(known) != epoch {
        return Err(if known.uses_classic_protocol() {
            ErrorCode::ILLEGAL_GENERATION
        } else {
            ErrorCode::STALE_MEMBER_EPOCH
        });
    }
    Ok(())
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
    let committed = Owner::named(world, node, group)?.committed(world);
    let offset = |topic: &str, partition: i32| -> Option<CommittedOffset> {
        let topic = TopicName::new(topic).ok()?;
        let partition = PartitionNumber::try_from(partition).ok()?;
        committed.get(&topic.partition(partition)).cloned()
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
    let mut topics: BTreeMap<String, Vec<(i32, Option<CommittedOffset>)>> = BTreeMap::new();
    for (partition, offset) in committed {
        let number = i32::try_from(partition.partition().value()).unwrap_or(i32::MAX);
        topics
            .entry(partition.topic().as_str().to_owned())
            .or_default()
            .push((number, Some(offset)));
    }
    Ok(topics
        .into_iter()
        .map(|(name, partitions)| TopicOffsets {
            name: WireTopicName(text(&name)),
            partitions,
        })
        .collect())
}

/// Whether the metadata beside the offset of `asked` is no longer than `offset.metadata.max.bytes`.
fn metadata_fits(world: &World, asked: &OffsetCommitRequestPartition) -> bool {
    let metadata = asked.committed_metadata.as_deref().unwrap_or_default();
    // Kafka counts the metadata as Java counts the length of a string, in UTF-16 code units.
    let max = usize::try_from(world.configs().offset_metadata_max_bytes).unwrap_or(usize::MAX);
    metadata.encode_utf16().count() <= max
}

/// Commit the offset of `asked` on a partition of the World, with its leader epoch from version 6 and its metadata,
/// or forget the offset for a negative one.
///
/// # Errors
///
/// `UNKNOWN_TOPIC_OR_PARTITION` for a partition that the World does not have, and `OFFSET_METADATA_TOO_LARGE` for
/// metadata that is longer than `offset.metadata.max.bytes`.
fn commit(
    world: &mut World,
    owner: &Owner,
    topic: &str,
    version: i16,
    asked: &OffsetCommitRequestPartition,
) -> Result<(), ErrorCode> {
    let (partition, offset) = (asked.partition_index, asked.committed_offset);
    let unknown = ErrorCode::UNKNOWN_TOPIC_OR_PARTITION;
    let topic = TopicName::new(topic).map_err(|_| unknown)?;
    let partition = PartitionNumber::try_from(partition).map_err(|_| unknown)?;
    let partition = topic.partition(partition);
    if world.partition(&partition).is_none() {
        return Err(unknown);
    }
    if !metadata_fits(world, asked) {
        return Err(ErrorCode::OFFSET_METADATA_TOO_LARGE);
    }
    let metadata = asked.committed_metadata.as_deref().unwrap_or_default();
    let group = owner.group(world);
    match Offset::from_wire(offset) {
        Ok(Some(offset)) => {
            let leader_epoch = if version >= 6 {
                LeaderEpoch::from_wire(asked.committed_leader_epoch).ok().flatten()
            } else {
                None
            };
            let committed = CommittedOffset {
                offset,
                leader_epoch,
                metadata: metadata.to_owned(),
            };
            group.commit(partition, committed);
        }
        _ => group.uncommit(&partition),
    }
    Ok(())
}
