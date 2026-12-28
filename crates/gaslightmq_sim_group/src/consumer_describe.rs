//! `ConsumerGroupDescribe`: what a coordinator tells about its groups of the consumer protocol.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::consumer_group_describe_response::{
    Assignment as WireAssignment, DescribedGroup, Member, TopicPartitions,
};
use gaslightmq_wire::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, TopicName as WireTopicName,
};
use gaslightmq_world::{Assignment, ConsumerGroup, ConsumerMember, Group, GroupMembers, World};

use crate::arrived::Arrived;
use crate::consumer_heartbeat::{preferred_assignor, wire_epoch};
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::describe::{GROUP_OPERATIONS, OPERATIONS_NOT_ASKED};
use crate::response::{code, text};

/// What a member of the consumer protocol is, as `ConsumerGroupDescribe` writes it from version 1.
const CONSUMER_MEMBER: i8 = 1;
/// What a member of the classic protocol is, as `ConsumerGroupDescribe` writes it from version 1.
const CLASSIC_MEMBER: i8 = 0;
/// What version 0 writes in its place: nothing, which the codec keeps as the default `-1`.
const UNKNOWN_MEMBER: i8 = -1;

impl GroupCoordinator {
    /// `ConsumerGroupDescribe`: the state, the epochs, the assignor and the members of each group that the request
    /// names, with the current and the target assignment of each member.
    ///
    /// As a broker of Kafka does, a group that is not there or that speaks the classic protocol is
    /// `GROUP_ID_NOT_FOUND`, and a group that the node does not coordinate `NOT_COORDINATOR`.
    /// A request that asks for them is told the operations of each group that is answered without an error.
    pub fn describe_consumer_groups(
        &self,
        world: &mut World,
        arrived: &Arrived,
        request: &ConsumerGroupDescribeRequest,
    ) -> ConsumerGroupDescribeResponse {
        let operations = if request.include_authorized_operations {
            GROUP_OPERATIONS
        } else {
            OPERATIONS_NOT_ASKED
        };
        let names: BTreeMap<TopicId, TopicName> = world
            .topics()
            .iter()
            .map(|(name, topic)| (topic.id(), name.clone()))
            .collect();
        let groups = request
            .group_ids
            .iter()
            .map(|asked| {
                let described = DescribedGroup::default().with_group_id(asked.clone());
                let id = match coordinated(world, arrived.node, asked) {
                    Ok(id) => id,
                    Err(error) => return described.with_error_code(code(Some(error))),
                };
                let message = match world.group(&id).filter(|group| group.exists()).map(Group::members) {
                    Some(Some(GroupMembers::Consumer(group))) => {
                        let assignors = &world.configs().group_consumer_assignors;
                        let assignor = preferred_assignor(group, assignors).name();
                        return describe(arrived.version, described, group, assignor, &names)
                            .with_authorized_operations(operations);
                    }
                    Some(_) => format!("Group {id} is not a consumer group."),
                    None => format!("Group {id} not found."),
                };
                described
                    .with_error_code(code(Some(ErrorCode::GROUP_ID_NOT_FOUND)))
                    .with_error_message(Some(text(&message)))
            })
            .collect();
        ConsumerGroupDescribeResponse::default().with_groups(groups)
    }
}

/// A group of the consumer protocol, as `ConsumerGroupDescribe` tells it.
fn describe(
    version: i16,
    described: DescribedGroup,
    group: &ConsumerGroup,
    assignor: &str,
    names: &BTreeMap<TopicId, TopicName>,
) -> DescribedGroup {
    let members = group
        .members
        .iter()
        .map(|(id, member)| {
            Member::default()
                .with_member_id(text(id.as_str()))
                .with_instance_id(member.instance.as_ref().map(|instance| text(instance.as_str())))
                .with_rack_id(member.rack.as_deref().map(text))
                .with_member_epoch(wire_epoch(member))
                .with_client_id(text(member.client.as_ref().map_or("", ClientId::as_str)))
                .with_client_host(text(&member.host.map_or_else(String::new, |host| format!("/{host}"))))
                .with_subscribed_topic_names(
                    member
                        .subscribed_topics
                        .iter()
                        .map(|name| WireTopicName(text(name.as_str())))
                        .collect(),
                )
                // A member without a regular expression has the empty one, as Kafka keeps it.
                .with_subscribed_topic_regex(Some(text(member.subscribed_regex.as_deref().unwrap_or_default())))
                // The member still has the partitions that it has to give up, until it says that it gave them up.
                .with_assignment(wire_assignment(&held(member), names))
                .with_target_assignment(wire_assignment(&member.target, names))
                .with_member_type(match (version >= 1, member.uses_classic_protocol()) {
                    (false, _) => UNKNOWN_MEMBER,
                    (true, true) => CLASSIC_MEMBER,
                    (true, false) => CONSUMER_MEMBER,
                })
        })
        .collect();
    described
        .with_group_state(text(group.state().name()))
        .with_group_epoch(epoch(group.epoch.0))
        .with_assignment_epoch(epoch(group.assignment_epoch.0))
        .with_assignor_name(text(assignor))
        .with_members(members)
}

/// The partitions that the member has, with those that it still has to give up.
fn held(member: &ConsumerMember) -> Assignment {
    member.assigned.iter().chain(member.pending_revocation.iter()).collect()
}

fn epoch(epoch: u32) -> i32 {
    i32::try_from(epoch).unwrap_or(i32::MAX)
}

/// An assignment with the names of its topics, as `ConsumerGroupDescribe` writes it.
/// A topic that the World no longer has is left out, as Kafka leaves it out.
fn wire_assignment(assignment: &Assignment, names: &BTreeMap<TopicId, TopicName>) -> WireAssignment {
    let topics = assignment
        .topics()
        .filter_map(|(topic, partitions)| {
            let name = names.get(&topic)?;
            Some(
                TopicPartitions::default()
                    .with_topic_id(topic.as_bytes().to_vec().try_into().unwrap_or_default())
                    .with_topic_name(WireTopicName(text(name.as_str())))
                    .with_partitions(partitions.iter().map(|partition| i32::from(*partition)).collect()),
            )
        })
        .collect();
    WireAssignment::default().with_topic_partitions(topics)
}
