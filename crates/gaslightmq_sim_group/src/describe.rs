//! `DescribeGroups` and `ListGroups`: what a coordinator tells about its groups.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use gaslightmq_wire::messages::list_groups_response::ListedGroup;
use gaslightmq_wire::messages::{
    DescribeGroupsRequest, DescribeGroupsResponse, GroupId as WireGroupId, ListGroupsRequest, ListGroupsResponse,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::{ClassicGroup, ClassicGroupState, Group, GroupMembers, World};

use crate::arrived::Arrived;
use crate::coordinator::GroupCoordinator;
use crate::offsets::Owner;
use crate::response::{code, text};

/// The operations that a client may do on a group of a cluster without an authorizer: `READ`, `DELETE`, `DESCRIBE`,
/// `DESCRIBE_CONFIGS` and `ALTER_CONFIGS`, as the bits of Kafka's `AclOperation` codes 3, 6, 8, 10 and 11.
/// They are the operations that Kafka's `AclEntry.supportedOperations` has for a group.
pub(crate) const GROUP_OPERATIONS: i32 = (1 << 3) | (1 << 6) | (1 << 8) | (1 << 10) | (1 << 11);

/// What `DescribeGroups` writes when nobody asked for the authorized operations: Kafka's `Integer.MIN_VALUE`.
pub(crate) const OPERATIONS_NOT_ASKED: i32 = i32::MIN;

/// The state of a group, as Kafka names it.
fn state(group: &Group) -> &'static str {
    match group.members() {
        Some(GroupMembers::Classic(classic)) => classic_state(classic),
        Some(GroupMembers::Consumer(consumer)) => consumer.state().name(),
        None => "Empty",
    }
}

fn classic_state(group: &ClassicGroup) -> &'static str {
    if group.members.is_empty() {
        return "Empty";
    }
    match group.state {
        ClassicGroupState::Stable => "Stable",
        ClassicGroupState::PreparingRebalance => "PreparingRebalance",
        ClassicGroupState::CompletingRebalance => "CompletingRebalance",
    }
}

impl GroupCoordinator {
    /// `DescribeGroups`: the state, the protocol and the members of each group that the request names.
    ///
    /// As a broker of Kafka does, a group tells the metadata and the assignment of its members only while it is
    /// stable. A group that does not exist is `Dead`, and from version 6 `GROUP_ID_NOT_FOUND`.
    /// A request that asks for them is told the operations of each group that is answered without an error.
    /// The empty group ID names the group of the offsets that clients keep under it: an empty group without a
    /// protocol, once a client committed one.
    pub fn describe_groups(
        &self,
        world: &mut World,
        arrived: &Arrived,
        request: &DescribeGroupsRequest,
    ) -> DescribeGroupsResponse {
        let version = arrived.version;
        let operations = if version >= 3 && request.include_authorized_operations {
            GROUP_OPERATIONS
        } else {
            OPERATIONS_NOT_ASKED
        };
        let groups = request
            .groups
            .iter()
            .map(|asked| {
                let described = DescribedGroup::default().with_group_id(asked.clone());
                let owner = match Owner::named(world, arrived.node, asked) {
                    Ok(owner) => owner,
                    Err(error) => return described.with_error_code(code(Some(error))),
                };
                let id = owner.id();
                let described = match owner.known(world).filter(|group| group.exists()) {
                    None => not_found(version, described, &format!("Group {id} not found.")),
                    Some(group) => match group.members() {
                        Some(GroupMembers::Classic(classic)) => describe(version, described, classic),
                        Some(GroupMembers::Consumer(_)) => {
                            not_found(version, described, &format!("Group {id} is not a classic group."))
                        }
                        // A group that only committed offsets is an empty group without a protocol.
                        None => described.with_group_state(text("Empty")),
                    },
                };
                // A broker of Kafka tells the operations of a group that it answered without an error, and of no
                // other.
                if described.error_code == code(None) {
                    described.with_authorized_operations(operations)
                } else {
                    described
                }
            })
            .collect();
        DescribeGroupsResponse::default().with_groups(groups)
    }

    /// `ListGroups`: the groups that the node coordinates, of the states and the types that the request filters on.
    ///
    /// As a broker of Kafka does, it lists the group of the offsets that clients keep under the empty group ID with
    /// the others, once a client committed one.
    pub fn list_groups(&self, world: &World, arrived: &Arrived, request: &ListGroupsRequest) -> ListGroupsResponse {
        let version = arrived.version;
        let wanted = |filter: &[StrBytes], value: &str| {
            filter.is_empty() || filter.iter().any(|asked| asked.eq_ignore_ascii_case(value))
        };
        let unnamed = world.unnamed_group().map(|group| ("", group));
        let named = world.groups().iter().map(|(id, group)| (id.as_str(), group));
        let groups = unnamed
            .into_iter()
            .chain(named)
            .filter(|(_, group)| group.coordinator() == arrived.node && group.exists())
            .filter_map(|(id, group)| {
                let (protocol_type, kind) = match group.members() {
                    Some(GroupMembers::Classic(classic)) => (classic.protocol_type.as_str(), "classic"),
                    Some(GroupMembers::Consumer(_)) => ("consumer", "consumer"),
                    None => ("", "classic"),
                };
                let state = state(group);
                if (version >= 4 && !wanted(&request.states_filter, state))
                    || (version >= 5 && !wanted(&request.types_filter, kind))
                {
                    return None;
                }
                let listed = ListedGroup::default()
                    .with_group_id(WireGroupId(text(id)))
                    .with_protocol_type(text(protocol_type));
                let listed = if version >= 4 {
                    listed.with_group_state(text(state))
                } else {
                    listed
                };
                Some(if version >= 5 {
                    listed.with_group_type(text(kind))
                } else {
                    listed
                })
            })
            .collect();
        ListGroupsResponse::default().with_groups(groups)
    }
}

/// A group that `DescribeGroups` does not find: `Dead`, and from version 6 `GROUP_ID_NOT_FOUND`.
fn not_found(version: i16, described: DescribedGroup, message: &str) -> DescribedGroup {
    let described = described.with_group_state(text("Dead"));
    if version >= 6 {
        described
            .with_error_code(code(Some(ErrorCode::GROUP_ID_NOT_FOUND)))
            .with_error_message(Some(text(message)))
    } else {
        described
    }
}

/// A group of the classic protocol, as `DescribeGroups` tells it.
fn describe(version: i16, described: DescribedGroup, group: &ClassicGroup) -> DescribedGroup {
    let stable = group.state == ClassicGroupState::Stable && !group.members.is_empty();
    let protocol = if stable { group.protocol.as_deref() } else { None };
    let members = group
        .members
        .iter()
        .map(|(id, member)| {
            let described = DescribedGroupMember::default()
                .with_member_id(text(id.as_str()))
                .with_group_instance_id(
                    member
                        .instance
                        .as_ref()
                        .filter(|_| version >= 4)
                        .map(|instance| text(instance.as_str())),
                )
                .with_client_id(text(member.client.as_ref().map_or("", ClientId::as_str)))
                .with_client_host(text(&member.host.map_or_else(String::new, |host| format!("/{host}"))));
            match protocol {
                Some(protocol) => described
                    .with_member_metadata(member.metadata(protocol).cloned().unwrap_or_default())
                    .with_member_assignment(member.assignment.clone()),
                None => described,
            }
        })
        .collect();
    described
        .with_group_state(text(classic_state(group)))
        .with_protocol_type(text(&group.protocol_type))
        .with_protocol_data(text(protocol.unwrap_or_default()))
        .with_members(members)
}
