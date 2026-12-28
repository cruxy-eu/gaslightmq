//! A group with members migrates between the protocols, as `group.consumer.migration.policy` allows:
//! a classic group becomes a consumer group when a member of the consumer protocol joins it, and a consumer group
//! becomes classic again when its last member of the consumer protocol leaves.

use std::collections::BTreeMap;

use bytes::Bytes;
use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{
    ClassicGroup, ClassicGroupState, ClassicJoin, ClassicMember, ConsumerGroup, ConsumerMember, Generation, Group,
    GroupEpoch, GroupMembers, MemberEpoch, MemberState, Node, SubscribedTopic, World,
};

use crate::answer::{Answer, Settled};
use crate::consumer::{ConsumerCoordination, remove_member, subscribed_of, topics_of};
use crate::consumer_heartbeat::Refusal;
use crate::coordination::{Coordination, Step, Timeouts};
use crate::coordinator::GroupCoordinator;
use crate::embedded;
use crate::response::{join_error, sync_error};

/// The protocol type of a group whose members are consumers.
pub(crate) const CONSUMER_PROTOCOL_TYPE: &str = "consumer";

impl GroupCoordinator {
    /// Kafka's `convertToConsumerGroup`: a group of the classic protocol with members becomes a group of the consumer
    /// protocol, when `group.consumer.migration.policy` allows it and its members are consumers. A group without
    /// members, or of the consumer protocol already, stays as it is.
    ///
    /// Each member keeps its generation as its epoch, and the partitions that it was assigned as its target.
    /// The calls that wait for the classic rebalance hear `REBALANCE_IN_PROGRESS`, and join again.
    ///
    /// # Errors
    ///
    /// `GROUP_ID_NOT_FOUND` when the group may not become a group of the consumer protocol, or when a member embeds a
    /// subscription or an assignment that Kafka cannot read.
    pub(crate) fn upgrade(
        &mut self,
        world: &mut World,
        id: &GroupId,
        node: BrokerId,
        now: Instant,
        settled: &mut Settled,
    ) -> Result<(), Refusal> {
        let Some(classic) = world
            .group(id)
            .and_then(Group::classic)
            .filter(|group| !group.members.is_empty())
        else {
            return Ok(());
        };
        let policy = world.configs().group_consumer_migration_policy;
        if !policy.upgrades() || classic.protocol_type != CONSUMER_PROTOCOL_TYPE {
            return Err(Refusal::with(
                ErrorCode::GROUP_ID_NOT_FOUND,
                format!("Group {id} is not a consumer group."),
            ));
        }
        let topics = topics_of(world);
        let consumer = consumer_of(classic, &topics).map_err(|reason| {
            Refusal::with(
                ErrorCode::GROUP_ID_NOT_FOUND,
                format!(
                    "Cannot upgrade classic group {id} to consumer group because the embedded consumer protocol is \
                     malformed: {reason}."
                ),
            )
        })?;

        if let Some(run) = self.groups.remove(id) {
            for waiting in run.join_calls {
                let response = join_error(
                    waiting.version,
                    ErrorCode::REBALANCE_IN_PROGRESS,
                    waiting.member.as_str(),
                );
                settled.answers.push(Answer::Join {
                    group: id.clone(),
                    member: waiting.member,
                    response,
                });
            }
            for waiting in run.sync_calls {
                settled.answers.push(Answer::Sync {
                    group: id.clone(),
                    member: waiting.member,
                    response: sync_error(ErrorCode::REBALANCE_IN_PROGRESS),
                });
            }
        }
        let mut run = ConsumerCoordination::hosted_on(Some(node));
        let session_timeout = world.configs().group_consumer_session_timeout;
        run.load(&consumer, session_timeout, now);
        self.consumers.insert(id.clone(), run);
        if let Some(group) = world.group_mut(id) {
            *group.members_mut() = Some(GroupMembers::Consumer(consumer));
        }
        settled.groups_changed = true;
        Ok(())
    }

    /// Kafka's `consumerGroupFenceMember`: the member leaves its group of the consumer protocol.
    ///
    /// When the members that stay all speak the classic protocol and `group.consumer.migration.policy` allows it,
    /// the group becomes a group of the classic protocol, and rebalances. Otherwise it takes its next epoch.
    pub(crate) fn fence_member(
        &mut self,
        world: &mut World,
        id: &GroupId,
        member: &MemberId,
        now: Instant,
        settled: &mut Settled,
    ) {
        let topics = topics_of(world);
        let policy = world.configs().group_consumer_migration_policy;
        let Some(group) = world.group_mut(id).and_then(Group::consumer_mut) else {
            return;
        };
        if !group.members.contains_key(member) {
            return;
        }
        settled.groups_changed = true;
        let mut staying = group.members.iter().filter(|(other, _)| *other != member).peekable();
        let downgrades =
            policy.downgrades() && staying.peek().is_some() && staying.all(|(_, other)| other.uses_classic_protocol());
        if downgrades {
            let classic = classic_of(group, member, &topics);
            if let Some(group) = world.group_mut(id) {
                *group.members_mut() = Some(GroupMembers::Classic(classic));
            }
            self.consumers.remove(id);
            self.rebalance_downgraded(world, id, now, settled);
            return;
        }
        let run = self
            .consumers
            .entry(id.clone())
            .or_insert_with(|| ConsumerCoordination::hosted_on(None));
        remove_member(group, run, member, &topics);
    }

    /// The group that became classic again rebalances: Kafka's `prepareRebalance`, with every session from now.
    fn rebalance_downgraded(&mut self, world: &mut World, id: &GroupId, now: Instant, settled: &mut Settled) {
        let timeouts = Timeouts::of(world.configs());
        let host = world
            .group(id)
            .map(Group::coordinator)
            .and_then(|coordinator| world.node(coordinator))
            .filter(|node| !node.is_down())
            .map(Node::id);
        let Some(group) = world.group_mut(id).and_then(Group::classic_mut) else {
            return;
        };
        self.groups.insert(id.clone(), Coordination::hosted_on(host));
        let Some(run) = self.groups.get_mut(id) else {
            return;
        };
        let members: Vec<MemberId> = group.members.keys().cloned().collect();
        let mut step = Step::new(id, group, run, timeouts, now, settled);
        for member in &members {
            step.heard_from(member);
        }
        step.prepare_rebalance(false);
    }
}

/// Kafka's `ConsumerGroup.fromClassicGroup`: the members of a classic group as members of the consumer protocol, in
/// the epoch of its generation, with the partitions that they were assigned.
///
/// # Errors
///
/// Why the subscription or the assignment of a member cannot be read, as text.
fn consumer_of(classic: &ClassicGroup, topics: &BTreeMap<TopicName, SubscribedTopic>) -> Result<ConsumerGroup, String> {
    let epoch = classic.generation.0;
    let protocol = classic
        .protocol
        .as_deref()
        .ok_or_else(|| "the group has chosen no protocol yet".to_owned())?;
    let mut consumer = ConsumerGroup {
        epoch: GroupEpoch(epoch),
        assignment_epoch: GroupEpoch(epoch),
        ..ConsumerGroup::default()
    };
    for (id, member) in &classic.members {
        let metadata = member
            .metadata(protocol)
            .ok_or_else(|| format!("member {id} does not speak {protocol}"))?;
        let subscription = embedded::subscription(metadata)?;
        let assigned = embedded::assigned_partitions(&embedded::assignment(&member.assignment)?, topics);
        consumer.members.insert(
            id.clone(),
            ConsumerMember {
                epoch: MemberEpoch(epoch),
                previous_epoch: MemberEpoch(epoch),
                state: MemberState::Stable,
                instance: member.instance.clone(),
                rack: subscription.rack_id.as_ref().map(ToString::to_string),
                client: member.client.clone(),
                host: member.host,
                rebalance_timeout: member.rebalance_timeout,
                subscribed_topics: subscription
                    .topics
                    .iter()
                    .filter_map(|topic| TopicName::new(topic.as_str()).ok())
                    .collect(),
                target: assigned.clone(),
                // As in Kafka, the member was given its partitions in the generation of the group.
                assignment_epochs: assigned
                    .iter()
                    .map(|partition| (partition, MemberEpoch(epoch)))
                    .collect(),
                assigned,
                classic: Some(ClassicJoin {
                    session_timeout: member.session_timeout,
                    protocols: member.protocols.clone(),
                }),
                ..ConsumerMember::default()
            },
        );
    }
    consumer.subscribed = subscribed_of(&consumer, topics);
    Ok(consumer)
}

/// Kafka's `ClassicGroup.fromConsumerGroup`: the members of a consumer group but `leaving`, as members of the classic
/// protocol in the generation of its epoch, each with its target assignment at the version of its subscription.
fn classic_of(
    consumer: &ConsumerGroup,
    leaving: &MemberId,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> ClassicGroup {
    let mut classic = ClassicGroup {
        generation: Generation(consumer.epoch.0),
        state: ClassicGroupState::Stable,
        protocol_type: CONSUMER_PROTOCOL_TYPE.to_owned(),
        ..ClassicGroup::default()
    };
    for (id, member) in consumer.members.iter().filter(|(id, _)| *id != leaving) {
        let joined = member.classic.clone().unwrap_or_default();
        classic.add(
            id.clone(),
            ClassicMember {
                instance: member.instance.clone(),
                client: member.client.clone(),
                host: member.host,
                session_timeout: joined.session_timeout,
                rebalance_timeout: member.rebalance_timeout,
                protocols: joined.protocols,
                assignment: Bytes::new(),
            },
        );
    }
    classic.protocol = classic.chosen_protocol();
    let protocol = classic.protocol.clone().unwrap_or_default();
    for (id, member) in &mut classic.members {
        let version = member
            .metadata(&protocol)
            .and_then(|metadata| embedded::version(metadata).ok())
            .unwrap_or_default();
        if let Some(known) = consumer.members.get(id) {
            member.assignment = embedded::encode_assignment(&known.target, version, topics);
        }
    }
    classic
}
