//! `LeaveGroup`: members leave a group of the classic protocol.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{LeaveGroupRequest, LeaveGroupResponse, leave_group_response::MemberResponse};
use gaslightmq_world::{Group, World};

use crate::answer::{Answered, Settled};
use crate::arrived::Arrived;
use crate::coordination::{Coordination, Step, Timeouts};
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::response::{code, text};

/// A member that asks to leave, as the request names it.
struct Leaving {
    member: String,
    instance: Option<String>,
}

impl GroupCoordinator {
    /// `LeaveGroup`: the members leave the group, and the group rebalances without them.
    ///
    /// Up to version 2 one member leaves, by its member ID. From version 3 several leave, and a static member
    /// may leave by its group instance ID alone. A call that a member that left still waits on hears
    /// `UNKNOWN_MEMBER_ID`.
    pub fn leave(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &LeaveGroupRequest,
    ) -> Answered<LeaveGroupResponse> {
        let version = arrived.version;
        let leaving: Vec<Leaving> = if version <= 2 {
            vec![Leaving {
                member: request.member_id.to_string(),
                instance: None,
            }]
        } else {
            request
                .members
                .iter()
                .map(|member| Leaving {
                    member: member.member_id.to_string(),
                    instance: member.group_instance_id.as_deref().map(str::to_owned),
                })
                .collect()
        };
        let mut settled = Settled::nothing();
        let errors = match coordinated(world, arrived.node, &request.group_id) {
            Err(error) => {
                return Answered {
                    response: LeaveGroupResponse::default().with_error_code(code(Some(error))),
                    settled,
                };
            }
            Ok(id) => self.leave_group(world, &id, arrived, &leaving, &mut settled),
        };
        let response = if version <= 2 {
            LeaveGroupResponse::default().with_error_code(code(errors.first().copied().flatten()))
        } else {
            let members = leaving
                .iter()
                .zip(&errors)
                .map(|(leaving, error)| {
                    MemberResponse::default()
                        .with_member_id(text(&leaving.member))
                        .with_group_instance_id(leaving.instance.as_deref().map(text))
                        .with_error_code(code(*error))
                })
                .collect();
            LeaveGroupResponse::default().with_members(members)
        };
        Answered { response, settled }
    }

    /// The error of each member that asks to leave, or `None` for one that left.
    fn leave_group(
        &mut self,
        world: &mut World,
        id: &GroupId,
        arrived: &Arrived,
        leaving: &[Leaving],
        settled: &mut Settled,
    ) -> Vec<Option<ErrorCode>> {
        self.reconcile(world, id, arrived.at, settled);
        if world.group(id).and_then(Group::consumer).is_some() {
            let leaving: Vec<(String, Option<String>)> = leaving
                .iter()
                .map(|leaving| (leaving.member.clone(), leaving.instance.clone()))
                .collect();
            return self.leave_consumer_group(world, id, &leaving, settled);
        }
        let timeouts = Timeouts::of(world.configs());
        let Some(group) = world.group_mut(id).and_then(|group| group.classic_mut()) else {
            return leaving.iter().map(|_| Some(ErrorCode::UNKNOWN_MEMBER_ID)).collect();
        };
        let run = self
            .groups
            .entry(id.clone())
            .or_insert_with(|| Coordination::hosted_on(Some(arrived.node)));
        let mut step = Step::new(id, group, run, timeouts, arrived.at, settled);
        leaving
            .iter()
            .map(|leaving| leave_one(&mut step, leaving).err())
            .collect()
    }
}

/// One member leaves: by its member ID, or as a static member by its group instance ID.
fn leave_one(step: &mut Step<'_>, leaving: &Leaving) -> Result<(), ErrorCode> {
    let member = MemberId::from_wire(&leaving.member).ok().flatten();
    let instance = leaving
        .instance
        .as_deref()
        .map(GroupInstanceId::new)
        .transpose()
        .map_err(|_| ErrorCode::UNKNOWN_MEMBER_ID)?;
    let member = match (instance, member) {
        (None, None) => return Err(ErrorCode::UNKNOWN_MEMBER_ID),
        (None, Some(member)) => {
            if step.run.pending.remove(&member).is_some() {
                step.maybe_complete_join();
                return Ok(());
            }
            if !step.group.members.contains_key(&member) {
                return Err(ErrorCode::UNKNOWN_MEMBER_ID);
            }
            member
        }
        (Some(instance), member) => {
            let known = step
                .group
                .static_member(&instance)
                .cloned()
                .ok_or(ErrorCode::UNKNOWN_MEMBER_ID)?;
            if member.is_some_and(|member| member != known) {
                return Err(ErrorCode::FENCED_INSTANCE_ID);
            }
            known
        }
    };
    step.remove_member(&member);
    Ok(())
}
