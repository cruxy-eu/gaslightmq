//! `Heartbeat`: a member of a group of the classic protocol says that it is alive.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{HeartbeatRequest, HeartbeatResponse};
use gaslightmq_world::{ClassicGroup, ClassicGroupState, Group, World};

use crate::arrived::Arrived;
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::response::{code, generation};

impl GroupCoordinator {
    /// `Heartbeat`: the member is alive, and its session runs from now.
    ///
    /// As a broker of Kafka does, the answer tells a member of a group that rebalances to join again with
    /// `REBALANCE_IN_PROGRESS`, a member that the group does not know with `UNKNOWN_MEMBER_ID`,
    /// and a member of an earlier generation with `ILLEGAL_GENERATION`.
    pub fn heartbeat(&mut self, world: &mut World, arrived: &Arrived, request: &HeartbeatRequest) -> HeartbeatResponse {
        let error = self.beat(world, arrived, request).err();
        HeartbeatResponse::default().with_error_code(code(error))
    }

    fn beat(&mut self, world: &mut World, arrived: &Arrived, request: &HeartbeatRequest) -> Result<(), ErrorCode> {
        let id = coordinated(world, arrived.node, &request.group_id)?;
        if world.group(&id).and_then(Group::consumer).is_some() {
            return self.beat_in_consumer_group(world, &id, arrived.at, request);
        }
        let member = MemberId::from_wire(&request.member_id)
            .ok()
            .flatten()
            .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        let instance = request
            .group_instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
            .map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
        let group = world
            .group(&id)
            .and_then(|group| group.classic())
            .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
        known_member(group, &member, instance.as_ref())?;
        if generation(group.generation) != request.generation_id {
            return Err(ErrorCode::ILLEGAL_GENERATION);
        }
        if let Some(run) = self.groups.get_mut(&id)
            && run.hosted_on.is_some()
            && let Some(joined) = group.members.get(&member)
        {
            run.sessions.insert(member, arrived.at + joined.session_timeout);
        }
        match group.state {
            ClassicGroupState::PreparingRebalance => Err(ErrorCode::REBALANCE_IN_PROGRESS),
            ClassicGroupState::CompletingRebalance | ClassicGroupState::Stable => Ok(()),
        }
    }
}

/// Kafka's `validateExistingMember`: the member is in the group, and a static member names its own member ID.
///
/// # Errors
///
/// `UNKNOWN_MEMBER_ID` for a member that the group does not have, and `FENCED_INSTANCE_ID` for a static member
/// whose instance has another member ID now.
pub(crate) fn known_member(
    group: &ClassicGroup,
    member: &MemberId,
    instance: Option<&GroupInstanceId>,
) -> Result<(), ErrorCode> {
    match instance {
        None if group.members.contains_key(member) => Ok(()),
        None => Err(ErrorCode::UNKNOWN_MEMBER_ID),
        Some(instance) => match group.static_member(instance) {
            None => Err(ErrorCode::UNKNOWN_MEMBER_ID),
            Some(known) if known != member => Err(ErrorCode::FENCED_INSTANCE_ID),
            Some(_) => Ok(()),
        },
    }
}
