//! `ConsumerGroupHeartbeat`: a member of the consumer protocol joins its group, stays in it, takes its assignment and
//! leaves, as Kafka's group coordinator has it.

use gaslightmq_field::ClientHost;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::consumer_group_heartbeat_request::TopicPartitions as OwnedTopic;
use gaslightmq_wire::messages::consumer_group_heartbeat_response::{Assignment as WireAssignment, TopicPartitions};
use gaslightmq_wire::messages::{ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse};
use gaslightmq_world::{
    Assignment, ClusterConfigs, ConsumerAssignor, ConsumerGroup, ConsumerMember, Group, MemberEpoch, World,
};

use crate::answer::{Answered, Settled};
use crate::arrived::Arrived;
use crate::classic_members::retarget_when_due;
use crate::consumer::{ConsumerCoordination, subscribed_of, subscription_regex, topics_of};
use crate::coordinator::{GroupCoordinator, coordinated, millis};
use crate::reconcile::reconcile;
use crate::response::{code, text};

/// The epoch with which a member leaves its group.
pub(crate) const LEAVE_EPOCH: i32 = -1;
/// The epoch with which a static member leaves its group for now, and keeps its place.
pub(crate) const LEAVE_STATIC_EPOCH: i32 = -2;
/// The first version of `ConsumerGroupHeartbeat` in which the client makes up its member ID.
const CLIENT_MEMBER_ID_VERSION: i16 = 1;
/// What a heartbeat writes for a rebalance timeout that did not change.
const UNCHANGED_TIMEOUT: i32 = -1;

/// Why a heartbeat is refused: the error code and the message of the answer.
pub(crate) struct Refusal {
    pub error: ErrorCode,
    pub message: Option<String>,
}

impl Refusal {
    pub(crate) fn of(error: ErrorCode) -> Self {
        Self { error, message: None }
    }

    pub(crate) fn with(error: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            error,
            message: Some(message.into()),
        }
    }
}

impl GroupCoordinator {
    /// `ConsumerGroupHeartbeat`: a member of the consumer protocol joins its group with the epoch `0`, stays in it,
    /// says which partitions it has, and leaves it with the epoch `-1`, or for now with `-2` as a static member.
    ///
    /// As a broker of Kafka does:
    ///
    /// - The answer gives the member its epoch, `group.consumer.heartbeat.interval.ms`, and its assignment when it
    ///   joined, sent every field, or has other partitions now. Its session lasts `group.consumer.session.timeout.ms`
    ///   from each heartbeat.
    /// - The group takes its next epoch when a member joins or leaves, a member subscribes to other topics, or a
    ///   topic that a member subscribes to gets other partitions. The assignor that most members ask for, or the
    ///   first of `group.consumer.assignors`, then gives every member its target: at once in a group that has no
    ///   target assignment yet, and otherwise with the first heartbeat that arrives
    ///   `group.consumer.assignment.interval.ms` after the target assignment before. Until then the group is
    ///   `Assigning`, and a member that joined takes the epoch of the older target assignment, without partitions.
    /// - A member gives up the partitions that its target no longer has before it takes the next epoch, and takes a
    ///   partition only once no other member has it. A member that does not give up its partitions within its
    ///   rebalance timeout is fenced.
    /// - A member whose epoch the coordinator does not know is `FENCED_MEMBER_EPOCH`, an unknown member
    ///   `UNKNOWN_MEMBER_ID`, and a static member whose instance another member has `UNRELEASED_INSTANCE_ID`.
    ///   An empty group of the classic protocol becomes a group of the consumer protocol, and one with members is
    ///   `GROUP_ID_NOT_FOUND`.
    pub fn consumer_group_heartbeat(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &ConsumerGroupHeartbeatRequest,
    ) -> Answered<ConsumerGroupHeartbeatResponse> {
        let mut settled = Settled::nothing();
        let response = match self.consumer_beat(world, arrived, request, &mut settled) {
            Ok(response) => response,
            Err(refusal) => ConsumerGroupHeartbeatResponse::default()
                .with_error_code(code(Some(refusal.error)))
                .with_error_message(refusal.message.as_deref().map(text)),
        };
        Answered { response, settled }
    }

    fn consumer_beat(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &ConsumerGroupHeartbeatRequest,
        settled: &mut Settled,
    ) -> Result<ConsumerGroupHeartbeatResponse, Refusal> {
        let configs = world.configs().clone();
        validate(request, arrived.version, &configs.group_consumer_assignors)?;
        let id = coordinated(world, arrived.node, &request.group_id).map_err(Refusal::of)?;
        self.reconcile(world, &id, arrived.at, settled);
        let instance = request
            .instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
            .map_err(|error| Refusal::with(ErrorCode::INVALID_REQUEST, error.to_string()))?;
        if matches!(request.member_epoch, LEAVE_EPOCH | LEAVE_STATIC_EPOCH) {
            self.consumer_leave(world, &id, arrived, request, instance, settled)?;
            return Ok(ConsumerGroupHeartbeatResponse::default()
                .with_member_id(Some(request.member_id.clone()))
                .with_member_epoch(request.member_epoch));
        }
        self.consumer_join_or_stay(world, &id, arrived, request, instance, &configs, settled)
    }

    /// A member joins with the epoch `0`, or stays with its epoch.
    #[expect(
        clippy::too_many_lines,
        reason = "the steps of Kafka's consumerGroupHeartbeat, in its order: the member, its subscription, the epoch, \
                  the target and the reconciliation"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "what the heartbeat arrived with, and what it changes"
    )]
    fn consumer_join_or_stay(
        &mut self,
        world: &mut World,
        id: &GroupId,
        arrived: &Arrived,
        request: &ConsumerGroupHeartbeatRequest,
        instance: Option<GroupInstanceId>,
        configs: &ClusterConfigs,
        settled: &mut Settled,
    ) -> Result<ConsumerGroupHeartbeatResponse, Refusal> {
        let joining = request.member_epoch == 0;
        let topics = topics_of(world);
        let owned = request.topic_partitions.as_deref().map(owned_assignment);
        if joining {
            self.upgrade(world, id, arrived.node, arrived.at, settled)?;
        }
        let missing = not_found(world, id, false);
        let found = world.group_mut(id).and_then(|group| {
            if joining {
                group.consumer_or_insert()
            } else {
                group.consumer_mut()
            }
        });
        let Some(group) = found else {
            return Err(missing);
        };
        let Self {
            groups,
            consumers,
            member_ids,
        } = self;
        // A group of the classic protocol without members became this group.
        groups.remove(id);
        let run = consumers
            .entry(id.clone())
            .or_insert_with(|| ConsumerCoordination::hosted_on(Some(arrived.node)));
        let before = group.clone();

        let member_id = match MemberId::from_wire(&request.member_id) {
            Ok(Some(member)) => member,
            Ok(None) if joining => member_ids.next_uuid(|taken| group.members.contains_key(taken)),
            _ => return Err(Refusal::with(ErrorCode::UNKNOWN_MEMBER_ID, "MemberId can't be empty.")),
        };
        let existing = existing_member(group, id, &member_id, instance.as_ref(), request, owned.as_ref())?;
        let existing = match existing {
            Existing::New => None,
            Existing::Known(member) => Some(member),
            Existing::Replaces { old, member } => {
                group.members.remove(&old);
                run.forget_member(&old);
                Some(member)
            }
        };

        // 1. The member, with what the heartbeat says of it.
        let mut updated = existing.clone().unwrap_or_default();
        if instance.is_some() {
            updated.instance = instance;
        }
        if let Some(rack) = &request.rack_id {
            updated.rack = Some(rack.to_string());
        }
        if request.rebalance_timeout_ms != UNCHANGED_TIMEOUT {
            updated.rebalance_timeout = millis(request.rebalance_timeout_ms).unwrap_or_default();
        }
        if let Some(assignor) = request.server_assignor.as_deref() {
            updated.server_assignor = ConsumerAssignor::named(assignor);
        }
        if let Some(names) = &request.subscribed_topic_names {
            updated.subscribed_topics = names
                .iter()
                .filter_map(|name| TopicName::new(name.as_str()).ok())
                .collect();
        }
        if let Some(regex) = request.subscribed_topic_regex.as_deref() {
            updated.subscribed_regex = Some(regex.to_owned()).filter(|regex| !regex.is_empty());
        }
        updated.client.clone_from(&arrived.client);
        updated.host = arrived.host.map(ClientHost::ip);
        let mut bump = existing.as_ref().is_none_or(|existing| {
            existing.subscribed_topics != updated.subscribed_topics
                || existing.subscribed_regex != updated.subscribed_regex
        });
        group.members.insert(member_id.clone(), updated);

        // 2. The epoch of the group, when the subscriptions or their topics changed.
        let subscribed = subscribed_of(group, &topics);
        bump |= subscribed != group.subscribed;
        if bump {
            group.bump();
            group.subscribed = subscribed;
        }

        // 3. The target assignment of the epoch, once the group computes one.
        retarget_when_due(group, configs, arrived.at);

        // 4. The member moves toward its target.
        let Some(current) = group.members.get(&member_id).cloned() else {
            return Err(unknown_member(&member_id, id));
        };
        let reconciled = if current.reconciled_to(group.assignment_epoch) {
            current.clone()
        } else {
            reconcile(&current, group.assignment_epoch, owned.as_ref(), |topic, partition| {
                group.owned(topic, partition)
            })
        };
        run.track_revocation(&member_id, Some(&current), &reconciled, arrived.at);
        run.sessions
            .insert(member_id.clone(), arrived.at + configs.group_consumer_session_timeout);
        let assigned_before = existing.map_or_default(|existing| existing.assigned);
        let full = request.rebalance_timeout_ms != UNCHANGED_TIMEOUT
            && (request.subscribed_topic_names.is_some() || request.subscribed_topic_regex.is_some())
            && request.topic_partitions.is_some();
        let assignment =
            (joining || full || assigned_before != reconciled.assigned).then(|| wire_assignment(&reconciled.assigned));
        let epoch = wire_epoch(&reconciled);
        group.members.insert(member_id.clone(), reconciled);
        if *group != before {
            settled.groups_changed = true;
        }

        let interval = i32::try_from(configs.group_consumer_heartbeat_interval.as_millis()).unwrap_or(i32::MAX);
        Ok(ConsumerGroupHeartbeatResponse::default()
            .with_member_id(Some(text(member_id.as_str())))
            .with_member_epoch(epoch)
            .with_heartbeat_interval_ms(interval)
            .with_assignment(assignment))
    }

    /// A member leaves with the epoch `-1`, and a static member leaves for now with `-2`.
    fn consumer_leave(
        &mut self,
        world: &mut World,
        id: &GroupId,
        arrived: &Arrived,
        request: &ConsumerGroupHeartbeatRequest,
        instance: Option<GroupInstanceId>,
        settled: &mut Settled,
    ) -> Result<(), Refusal> {
        let missing = not_found(world, id, true);
        let Some(group) = world.group_mut(id).and_then(Group::consumer_mut) else {
            return Err(missing);
        };
        let run = self
            .consumers
            .entry(id.clone())
            .or_insert_with(|| ConsumerCoordination::hosted_on(None));
        let member_id = MemberId::from_wire(&request.member_id).ok().flatten();
        let leaving = match instance {
            None => member_id
                .filter(|member| group.members.contains_key(member))
                .ok_or_else(|| unknown_member_text(&request.member_id, id))?,
            Some(instance) => {
                let known = group
                    .static_member(&instance)
                    .cloned()
                    .ok_or_else(|| unknown_instance(&instance))?;
                if member_id.as_ref() != Some(&known) {
                    return Err(fenced_instance(&request.member_id, &instance, &known));
                }
                if request.member_epoch == LEAVE_STATIC_EPOCH {
                    if let Some(member) = group.members.get_mut(&known) {
                        member.left_temporarily = true;
                        member.pending_revocation = Assignment::new();
                        // As in Kafka, the member that comes back has its partitions from epoch 0, under its new
                        // member ID: a commit under the old one is refused.
                        let assigned = &member.assigned;
                        member
                            .assignment_epochs
                            .retain(|(topic, partition), _| assigned.contains(*topic, *partition));
                        for epoch in member.assignment_epochs.values_mut() {
                            *epoch = MemberEpoch(0);
                        }
                    }
                    run.revocations.remove(&known);
                    settled.groups_changed = true;
                    return Ok(());
                }
                known
            }
        };
        self.fence_member(world, id, &leaving, arrived.at, settled);
        Ok(())
    }
}

/// What the group knows of the member that sends a heartbeat.
enum Existing {
    /// A member that joins for the first time.
    New,
    /// A member of the group.
    Known(ConsumerMember),
    /// A static member that joins again under a new member ID: it takes the place and the partitions of the member
    /// that its instance left as.
    Replaces { old: MemberId, member: ConsumerMember },
}

/// Kafka's `getOrMaybeSubscribeDynamicConsumerGroupMember` and `getOrMaybeSubscribeStaticConsumerGroupMember`:
/// the member as the group knows it.
fn existing_member(
    group: &ConsumerGroup,
    id: &GroupId,
    member_id: &MemberId,
    instance: Option<&GroupInstanceId>,
    request: &ConsumerGroupHeartbeatRequest,
    owned: Option<&Assignment>,
) -> Result<Existing, Refusal> {
    let joining = request.member_epoch == 0;
    let Some(instance) = instance else {
        return match group.members.get(member_id) {
            Some(member) if joining => Ok(Existing::Known(member.clone())),
            Some(member) => {
                check_epoch(member, request.member_epoch, owned)?;
                Ok(Existing::Known(member.clone()))
            }
            None if joining => Ok(Existing::New),
            None => Err(unknown_member(member_id, id)),
        };
    };
    let known = group.static_member(instance).cloned();
    if joining {
        let Some(known) = known else {
            return Ok(Existing::New);
        };
        let Some(member) = group.members.get(&known) else {
            return Ok(Existing::New);
        };
        if !member.left_temporarily {
            return Err(Refusal::with(
                ErrorCode::UNRELEASED_INSTANCE_ID,
                format!(
                    "Static member {member_id} with instance id {instance} cannot join the group because the \
                     instance id is owned by {known} member."
                ),
            ));
        }
        let mut member = member.clone();
        member.epoch = MemberEpoch(0);
        member.previous_epoch = MemberEpoch(0);
        member.left_temporarily = false;
        if known == *member_id {
            return Ok(Existing::Known(member));
        }
        return Ok(Existing::Replaces { old: known, member });
    }
    let known = known.ok_or_else(|| unknown_instance(instance))?;
    if known != *member_id {
        return Err(fenced_instance(member_id.as_str(), instance, &known));
    }
    let member = group.members.get(&known).ok_or_else(|| unknown_member(member_id, id))?;
    check_epoch(member, request.member_epoch, owned)?;
    Ok(Existing::Known(member.clone()))
}

/// Kafka's `throwIfMemberEpochIsInvalid`: a member comes with its epoch, or with the one before when it was not told
/// of its new epoch and has no partition that it was not given.
fn check_epoch(member: &ConsumerMember, received: i32, owned: Option<&Assignment>) -> Result<(), Refusal> {
    let known = wire_epoch(member);
    let fenced = |relation: &str| {
        Refusal::with(
            ErrorCode::FENCED_MEMBER_EPOCH,
            format!(
                "The consumer group member has a {relation} member epoch ({received}) than the one known by the \
                 group coordinator ({known}). The member must abandon all its partitions and rejoin."
            ),
        )
    };
    if received > known {
        return Err(fenced("greater"));
    }
    if received < known {
        let previous = i32::try_from(member.previous_epoch.0).unwrap_or(i32::MAX);
        let subset = owned.is_some_and(|owned| {
            owned
                .iter()
                .all(|(topic, partition)| member.assigned.contains(topic, partition))
        });
        if received != previous || !subset {
            return Err(fenced("smaller"));
        }
    }
    Ok(())
}

/// Kafka's `throwIfConsumerGroupHeartbeatRequestIsInvalid`.
fn validate(
    request: &ConsumerGroupHeartbeatRequest,
    version: i16,
    assignors: &[ConsumerAssignor],
) -> Result<(), Refusal> {
    let invalid = |message: &str| Err(Refusal::with(ErrorCode::INVALID_REQUEST, message));
    let epoch = request.member_epoch;
    if (version >= CLIENT_MEMBER_ID_VERSION || epoch > 0 || epoch == LEAVE_EPOCH) && request.member_id.is_empty() {
        return invalid("MemberId can't be empty.");
    }
    if request.group_id.is_empty() {
        return invalid("GroupId can't be empty.");
    }
    if request.instance_id.as_ref().is_some_and(|instance| instance.is_empty()) {
        return invalid("InstanceId can't be empty.");
    }
    if request.rack_id.as_ref().is_some_and(|rack| rack.is_empty()) {
        return invalid("RackId can't be empty.");
    }
    if epoch == 0 {
        if request.rebalance_timeout_ms == UNCHANGED_TIMEOUT {
            return invalid("RebalanceTimeoutMs must be provided in first request.");
        }
        if request.topic_partitions.as_ref().is_none_or(|owned| !owned.is_empty()) {
            return invalid("TopicPartitions must be empty when (re-)joining.");
        }
        if request.subscribed_topic_names.is_none() && request.subscribed_topic_regex.is_none() {
            return invalid("Either SubscribedTopicNames or SubscribedTopicRegex must be non-null when (re-)joining.");
        }
    } else if epoch == LEAVE_STATIC_EPOCH {
        if request.instance_id.is_none() {
            return invalid("InstanceId can't be null.");
        }
    } else if epoch < LEAVE_STATIC_EPOCH {
        return invalid("MemberEpoch is invalid.");
    }
    if let Some(regex) = request.subscribed_topic_regex.as_deref()
        && let Err(reason) = subscription_regex(regex)
    {
        return Err(Refusal::with(
            ErrorCode::INVALID_REGULAR_EXPRESSION,
            format!("SubscribedTopicRegex `{regex}` is not a valid regular expression: {reason}."),
        ));
    }
    if let Some(assignor) = request.server_assignor.as_deref()
        && !assignors.iter().any(|known| known.name() == assignor)
    {
        let supported: Vec<&str> = assignors.iter().map(|known| known.name()).collect();
        return Err(Refusal::with(
            ErrorCode::UNSUPPORTED_ASSIGNOR,
            format!(
                "ServerAssignor {assignor} is not supported. Supported assignors: {}.",
                supported.join(", ")
            ),
        ));
    }
    Ok(())
}

/// The assignor of the group: the one that most members ask for, of two as popular the one that
/// `group.consumer.assignors` lists first, and the first that it lists when no member asks for one.
pub(crate) fn preferred_assignor(group: &ConsumerGroup, assignors: &[ConsumerAssignor]) -> ConsumerAssignor {
    let mut preferred = assignors.first().copied().unwrap_or(ConsumerAssignor::Uniform);
    let mut most = 0;
    for assignor in assignors {
        let asked = group
            .members
            .values()
            .filter(|member| member.server_assignor == Some(*assignor))
            .count();
        if asked > most {
            most = asked;
            preferred = *assignor;
        }
    }
    preferred
}

/// The epoch of a member as the protocol writes it: `-2` for a static member that left for now.
pub(crate) fn wire_epoch(member: &ConsumerMember) -> i32 {
    if member.left_temporarily {
        LEAVE_STATIC_EPOCH
    } else {
        i32::try_from(member.epoch.0).unwrap_or(i32::MAX)
    }
}

/// The partitions that a heartbeat says that the member has.
fn owned_assignment(owned: &[OwnedTopic]) -> Assignment {
    owned
        .iter()
        .filter_map(|topic| TopicId::from_wire(*topic.topic_id.as_bytes()).map(|id| (id, &topic.partitions)))
        .flat_map(|(id, partitions)| {
            partitions.iter().filter_map(move |partition| {
                PartitionNumber::try_from(*partition)
                    .ok()
                    .map(|partition| (id, partition))
            })
        })
        .collect()
}

/// An assignment as the answer to a heartbeat writes it.
fn wire_assignment(assignment: &Assignment) -> WireAssignment {
    let topics = assignment
        .topics()
        .map(|(topic, partitions)| {
            TopicPartitions::default()
                .with_topic_id(topic.as_bytes().to_vec().try_into().unwrap_or_default())
                .with_partitions(partitions.iter().map(|partition| i32::from(*partition)).collect())
        })
        .collect();
    WireAssignment::default().with_topic_partitions(topics)
}

/// The refusal of a heartbeat that names a group of the consumer protocol that is not there.
///
/// Kafka words a group that is not there at all in two ways: `Consumer group X not found.` to a member that sends a
/// heartbeat, and `Group X not found.` to one that leaves.
fn not_found(world: &World, id: &GroupId, leaving: bool) -> Refusal {
    let message = if world.group(id).is_some_and(Group::exists) {
        format!("Group {id} is not a consumer group.")
    } else if leaving {
        format!("Group {id} not found.")
    } else {
        format!("Consumer group {id} not found.")
    };
    Refusal::with(ErrorCode::GROUP_ID_NOT_FOUND, message)
}

fn unknown_member(member: &MemberId, group: &GroupId) -> Refusal {
    unknown_member_text(member.as_str(), group)
}

fn unknown_member_text(member: &str, group: &GroupId) -> Refusal {
    Refusal::with(
        ErrorCode::UNKNOWN_MEMBER_ID,
        format!("Member {member} is not a member of group {group}."),
    )
}

fn unknown_instance(instance: &GroupInstanceId) -> Refusal {
    Refusal::with(
        ErrorCode::UNKNOWN_MEMBER_ID,
        format!("Instance id {instance} is unknown."),
    )
}

fn fenced_instance(member: &str, instance: &GroupInstanceId, known: &MemberId) -> Refusal {
    Refusal::with(
        ErrorCode::FENCED_INSTANCE_ID,
        format!("The static member {member} with instance id {instance} is fenced by existing member {known}."),
    )
}
