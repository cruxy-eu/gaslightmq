//! Members of the classic protocol in a group of the consumer protocol: their `JoinGroup`, `SyncGroup`, `Heartbeat`
//! and `LeaveGroup`, as Kafka's group coordinator translates them.
//!
//! A member of the classic protocol never waits here. Its `JoinGroup` is answered at once, with its epoch as the
//! generation, and its `SyncGroup` with the partitions that it has, as the consumer protocol of Kafka writes them.
//! A heartbeat tells it to join again when the group has a new epoch or when it has partitions to give up or to take.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{HeartbeatRequest, JoinGroupResponse, SyncGroupRequest, SyncGroupResponse};
use gaslightmq_world::{ClassicJoin, ClusterConfigs, ConsumerGroup, ConsumerMember, Group, MemberState, World};

use crate::answer::Settled;
use crate::arrived::Arrived;
use crate::assignor::assign;
use crate::consumer::{ConsumerCoordination, subscribed_of, topics_of};
use crate::consumer_heartbeat::{preferred_assignor, wire_epoch};
use crate::coordinator::GroupCoordinator;
use crate::embedded;
use crate::join::Joining;
use crate::migration::CONSUMER_PROTOCOL_TYPE;
use crate::reconcile::reconcile;
use crate::response::{join_error, sync_error, text};

/// Whether `id` is a group of the consumer protocol with members, which members of the classic protocol join as
/// Kafka translates them.
pub(crate) fn hosts_classic_members(world: &World, id: &GroupId) -> bool {
    world
        .group(id)
        .and_then(Group::consumer)
        .is_some_and(|group| !group.members.is_empty())
}

/// What the group knows of a member of the classic protocol that joins.
enum Known {
    New,
    Member(Box<ConsumerMember>),
    /// A static member that joins under a new member ID takes the partitions and the target of the member that its
    /// instance had, each partition from the epoch in which that member was given it.
    Replaces(MemberId, Box<ConsumerMember>),
}

impl GroupCoordinator {
    /// Kafka's `classicGroupJoinToConsumerGroup`: a member of the classic protocol joins a group of the consumer
    /// protocol, and is answered at once.
    #[expect(
        clippy::too_many_lines,
        reason = "the steps of Kafka's classicGroupJoinToConsumerGroup, in its order: the member, its subscription, \
                  the epoch, the target and the reconciliation"
    )]
    pub(crate) fn join_consumer_group(
        &mut self,
        world: &mut World,
        id: &GroupId,
        arrived: &Arrived,
        joining: &Joining,
        member: Option<MemberId>,
        settled: &mut Settled,
    ) -> JoinGroupResponse {
        let version = joining.version;
        let asked = MemberId::to_wire(member.as_ref()).to_owned();
        let refuse = |error| join_error(version, error, &asked);
        let topics = topics_of(world);
        let configs = world.configs().clone();
        let Some(group) = world.group_mut(id).and_then(Group::consumer_mut) else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let Self {
            consumers, member_ids, ..
        } = self;
        let run = consumers
            .entry(id.clone())
            .or_insert_with(|| ConsumerCoordination::hosted_on(Some(arrived.node)));
        let unknown = member.is_none();
        let member_id = member.unwrap_or_else(|| member_ids.next_uuid(|taken| group.members.contains_key(taken)));
        let names = joining.protocols.iter().map(|protocol| protocol.name.as_str());
        if !group.supports_classic_protocols(&joining.protocol_type, names) {
            return refuse(ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
        }
        if version >= 4 && unknown && joining.instance.is_none() {
            return join_error(version, ErrorCode::MEMBER_ID_REQUIRED, member_id.as_str());
        }

        let known = match &joining.instance {
            None => match group.members.get(&member_id) {
                None => Known::New,
                Some(existing) if existing.uses_classic_protocol() => Known::Member(Box::new(existing.clone())),
                Some(_) => return refuse(ErrorCode::UNKNOWN_MEMBER_ID),
            },
            Some(instance) => match (group.static_member(instance).cloned(), unknown) {
                (None, true) => Known::New,
                (Some(old), true) => {
                    let replaced = group.members.get(&old).cloned().unwrap_or_default();
                    Known::Replaces(old, Box::new(replaced))
                }
                (None, false) => return refuse(ErrorCode::UNKNOWN_MEMBER_ID),
                (Some(old), false) if old != member_id => return refuse(ErrorCode::FENCED_INSTANCE_ID),
                (Some(old), false) => match group.members.get(&old) {
                    Some(existing) => Known::Member(Box::new(existing.clone())),
                    None => return refuse(ErrorCode::UNKNOWN_MEMBER_ID),
                },
            },
        };
        let Some(subscription) = joining
            .protocols
            .first()
            .and_then(|protocol| embedded::subscription(&protocol.metadata).ok())
        else {
            return refuse(ErrorCode::UNKNOWN_SERVER_ERROR);
        };
        let before = group.clone();
        let existing = match known {
            Known::New => None,
            Known::Member(existing) => Some(*existing),
            Known::Replaces(old, replaced) => {
                group.members.remove(&old);
                run.forget_member(&old);
                let fresh = ConsumerMember {
                    assigned: replaced.assigned,
                    assignment_epochs: replaced.assignment_epochs,
                    target: replaced.target,
                    ..ConsumerMember::default()
                };
                Some(fresh)
            }
        };

        // 1. The member, with what its join says of it.
        let mut updated = existing.clone().unwrap_or_default();
        if joining.instance.is_some() {
            updated.instance.clone_from(&joining.instance);
        }
        if let Some(rack) = &subscription.rack_id {
            updated.rack = Some(rack.to_string());
        }
        updated.rebalance_timeout = joining.rebalance_timeout;
        updated.subscribed_topics = subscription
            .topics
            .iter()
            .filter_map(|topic| TopicName::new(topic.as_str()).ok())
            .collect();
        updated.client.clone_from(&joining.client);
        updated.host = joining.host.map(gaslightmq_field::ClientHost::ip);
        updated.classic = Some(ClassicJoin {
            session_timeout: joining.session_timeout,
            protocols: joining.protocols.clone(),
        });
        let mut bump = existing.as_ref().is_none_or(|existing| {
            existing.subscribed_topics != updated.subscribed_topics
                || existing.subscribed_regex != updated.subscribed_regex
        });
        group.members.insert(member_id.clone(), updated);

        // 2. The epoch of the group.
        let subscribed = subscribed_of(group, &topics);
        bump |= subscribed != group.subscribed;
        if bump {
            group.bump();
            group.subscribed = subscribed;
        }

        // 3. The target assignment of the epoch, once the group computes one.
        retarget_when_due(group, &configs, arrived.at);

        // 4. The member moves toward its target, with the partitions that it says it owns.
        let Some(current) = group.members.get(&member_id).cloned() else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let owned = embedded::owned_partitions(&subscription, &topics);
        let reconciled = if current.reconciled_to(group.assignment_epoch) {
            current.clone()
        } else {
            reconcile(&current, group.assignment_epoch, Some(&owned), |topic, partition| {
                group.owned(topic, partition)
            })
        };
        run.track_revocation(&member_id, Some(&current), &reconciled, arrived.at);
        let epoch = wire_epoch(&reconciled);
        group.members.insert(member_id.clone(), reconciled);
        if *group != before {
            settled.groups_changed = true;
        }
        run.joins.remove(&member_id);
        run.sessions
            .insert(member_id.clone(), arrived.at + joining.session_timeout);
        run.syncs
            .insert(member_id.clone(), arrived.at + joining.rebalance_timeout);

        let protocol = joining.protocols.first().map(|protocol| text(&protocol.name));
        JoinGroupResponse::default()
            .with_member_id(text(member_id.as_str()))
            .with_generation_id(epoch)
            .with_protocol_type((version >= 7).then(|| text(CONSUMER_PROTOCOL_TYPE)))
            .with_protocol_name(protocol)
    }

    /// Kafka's `classicGroupSyncToConsumerGroup`: a member of the classic protocol asks for its partitions.
    pub(crate) fn sync_consumer_group(
        &mut self,
        world: &mut World,
        id: &GroupId,
        arrived: &Arrived,
        request: &SyncGroupRequest,
    ) -> SyncGroupResponse {
        let topics = topics_of(world);
        let Some(group) = world.group(id).and_then(Group::consumer) else {
            return sync_error(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let member = match classic_member(group, &request.member_id, request.group_instance_id.as_deref()) {
            Ok(member) => member,
            Err(error) => return sync_error(error),
        };
        let Some(classic) = &member.classic else {
            return sync_error(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        if request.generation_id != wire_epoch(member) {
            return sync_error(ErrorCode::ILLEGAL_GENERATION);
        }
        let type_differs = request
            .protocol_type
            .as_deref()
            .is_some_and(|protocol_type| protocol_type != CONSUMER_PROTOCOL_TYPE);
        let name_unknown = request
            .protocol_name
            .as_deref()
            .is_some_and(|name| !classic.protocols.iter().any(|protocol| protocol.name == name));
        if type_differs || name_unknown {
            return sync_error(ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
        }
        if group.epoch.0 > member.epoch.0 && member.state != MemberState::UnrevokedPartitions {
            return sync_error(ErrorCode::REBALANCE_IN_PROGRESS);
        }
        let version = classic
            .protocols
            .first()
            .and_then(|protocol| embedded::version(&protocol.metadata).ok())
            .unwrap_or_default();
        let assignment = embedded::encode_assignment(&member.assigned, version, &topics);
        let session = arrived.at + classic.session_timeout;
        if let Some(run) = self.consumers.get_mut(id)
            && let Ok(Some(member_id)) = MemberId::from_wire(&request.member_id)
        {
            run.syncs.remove(&member_id);
            run.sessions.insert(member_id, session);
        }
        let (protocol_type, protocol_name) = if arrived.version >= 5 {
            (request.protocol_type.clone(), request.protocol_name.clone())
        } else {
            (None, None)
        };
        SyncGroupResponse::default()
            .with_protocol_type(protocol_type)
            .with_protocol_name(protocol_name)
            .with_assignment(assignment)
    }

    /// Kafka's `classicGroupHeartbeatToConsumerGroup`: a member of the classic protocol is alive, and hears
    /// `REBALANCE_IN_PROGRESS` when it has to join again: the group has a new epoch, the member has partitions to
    /// give up, or the partitions that it waits for are free.
    ///
    /// # Errors
    ///
    /// The error code of the answer.
    pub(crate) fn beat_in_consumer_group(
        &mut self,
        world: &World,
        id: &GroupId,
        at: Instant,
        request: &HeartbeatRequest,
    ) -> Result<(), ErrorCode> {
        let group = world
            .group(id)
            .and_then(Group::consumer)
            .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        let member = classic_member(group, &request.member_id, request.group_instance_id.as_deref())?;
        let classic = member.classic.as_ref().ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        if request.generation_id != wire_epoch(member) {
            return Err(ErrorCode::ILLEGAL_GENERATION);
        }
        let member_id = MemberId::from_wire(&request.member_id)
            .ok()
            .flatten()
            .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        let run = self
            .consumers
            .entry(id.clone())
            .or_insert_with(|| ConsumerCoordination::hosted_on(None));
        run.sessions.insert(member_id.clone(), at + classic.session_timeout);
        let rejoin = member.epoch.0 < group.epoch.0
            || member.state == MemberState::UnrevokedPartitions
            || (member.state == MemberState::UnreleasedPartitions && !waits_on_unreleased(group, member));
        if rejoin {
            run.joins.entry(member_id).or_insert(at + member.rebalance_timeout);
            return Err(ErrorCode::REBALANCE_IN_PROGRESS);
        }
        Ok(())
    }

    /// Kafka's `classicGroupLeaveToConsumerGroup`: members of the classic protocol leave, or static members by their
    /// group instance ID. The group takes its next epoch once, without all of them.
    pub(crate) fn leave_consumer_group(
        &mut self,
        world: &mut World,
        id: &GroupId,
        leaving: &[(String, Option<String>)],
        settled: &mut Settled,
    ) -> Vec<Option<ErrorCode>> {
        let topics = topics_of(world);
        let Some(group) = world.group_mut(id).and_then(Group::consumer_mut) else {
            return leaving.iter().map(|_| Some(ErrorCode::UNKNOWN_MEMBER_ID)).collect();
        };
        let mut left = Vec::new();
        let errors = leaving
            .iter()
            .map(|(member, instance)| {
                let known = match instance {
                    None => {
                        let known = classic_member(group, member, None)?;
                        known.classic.as_ref().ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
                        MemberId::from_wire(member).ok().flatten()
                    }
                    Some(instance) => {
                        let instance = GroupInstanceId::new(instance).map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
                        let known = group
                            .static_member(&instance)
                            .cloned()
                            .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
                        if !member.is_empty() {
                            if known.as_str() != member {
                                return Err(ErrorCode::FENCED_INSTANCE_ID);
                            }
                            let uses_classic = group
                                .members
                                .get(&known)
                                .is_some_and(ConsumerMember::uses_classic_protocol);
                            if !uses_classic {
                                return Err(ErrorCode::UNKNOWN_MEMBER_ID);
                            }
                        }
                        Some(known)
                    }
                };
                left.extend(known);
                Ok(())
            })
            .map(Result::err)
            .collect();
        if !left.is_empty() {
            let run = self
                .consumers
                .entry(id.clone())
                .or_insert_with(|| ConsumerCoordination::hosted_on(None));
            for member in &left {
                group.members.remove(member);
                run.forget_member(member);
            }
            group.bump_after_members_left();
            group.subscribed = subscribed_of(group, &topics);
            settled.groups_changed = true;
        }
        errors
    }
}

/// Kafka's `validateConsumerGroupMember`: the member by its member ID, and a static member that names its own.
///
/// # Errors
///
/// `UNKNOWN_MEMBER_ID` for a member that the group does not have, and `FENCED_INSTANCE_ID` for a static member whose
/// instance has another member ID now.
fn classic_member<'a>(
    group: &'a ConsumerGroup,
    member: &str,
    instance: Option<&str>,
) -> Result<&'a ConsumerMember, ErrorCode> {
    let member = MemberId::from_wire(member)
        .ok()
        .flatten()
        .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
    if let Some(instance) = instance {
        let instance = GroupInstanceId::new(instance).map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let known = group.static_member(&instance).ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        if *known != member {
            return Err(ErrorCode::FENCED_INSTANCE_ID);
        }
    }
    group.members.get(&member).ok_or(ErrorCode::UNKNOWN_MEMBER_ID)
}

/// Kafka's `waitingOnUnreleasedPartition`: whether a partition of the member's target that it does not have yet is
/// still another member's.
fn waits_on_unreleased(group: &ConsumerGroup, member: &ConsumerMember) -> bool {
    member
        .target
        .iter()
        .any(|(topic, partition)| !member.assigned.contains(topic, partition) && group.owned(topic, partition))
}

/// Kafka's `maybeUpdateTargetAssignment`: the target assignment of every member for the epoch of the group, when the
/// group has an epoch that its target assignment has not taken yet.
///
/// A group computes a target assignment at most once in `group.consumer.assignment.interval.ms`. Until that long
/// after the one before, the group keeps the target assignment of its older epoch: every member keeps its target,
/// and a member that joined since has none.
pub(crate) fn retarget_when_due(group: &mut ConsumerGroup, configs: &ClusterConfigs, now: Instant) {
    if !group.assignment_is_due(configs.group_consumer_assignment_interval, now) {
        return;
    }
    let assignor = preferred_assignor(group, &configs.group_consumer_assignors);
    let mut targets = assign(assignor, &group.members, &group.subscribed);
    for (member, known) in &mut group.members {
        known.target = targets.remove(member).unwrap_or_default();
    }
    group.assignment_epoch = group.epoch;
    group.assigned_at = Some(now);
}
