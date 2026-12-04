//! `SyncGroup`: a member asks for its assignment, and the leader hands out the assignments.

use std::collections::BTreeMap;

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{SyncGroupRequest, SyncGroupResponse};
use gaslightmq_world::{ClassicGroup, ClassicGroupState, Group, World};

use crate::answer::{Handled, Reply, Settled, Wait, WaitsFor};
use crate::arrived::Arrived;
use crate::coordination::{Coordination, Step, Timeouts};
use crate::coordinator::{GroupCoordinator, coordinated};
use crate::heartbeat::known_member;
use crate::response::{generation, sync_answer, sync_error};

impl GroupCoordinator {
    /// `SyncGroup`: the member asks for its assignment of the current generation.
    ///
    /// The leader brings the assignments of every member, and every member that waits for its own gets it then.
    /// Another member waits for the leader, until the members that have not asked are dropped
    /// after the rebalance timeout of the group.
    /// As a broker of Kafka does, a group that rebalances answers `REBALANCE_IN_PROGRESS`,
    /// and a member of an earlier generation `ILLEGAL_GENERATION`.
    pub fn sync(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &SyncGroupRequest,
    ) -> Handled<SyncGroupResponse> {
        let Arrived { node, version, at, .. } = *arrived;
        let id = match coordinated(world, node, &request.group_id) {
            Ok(id) => id,
            Err(error) => {
                return Handled {
                    reply: Reply::Now(sync_error(error)),
                    settled: Settled::nothing(),
                };
            }
        };
        let mut settled = Settled::nothing();
        self.reconcile(world, &id, at, &mut settled);
        if world.group(&id).and_then(Group::consumer).is_some() {
            return Handled {
                reply: Reply::Now(self.sync_consumer_group(world, &id, arrived, request)),
                settled,
            };
        }
        let timeouts = Timeouts::of(world.configs());
        let refuse = |error, settled| Handled {
            reply: Reply::Now(sync_error(error)),
            settled,
        };

        let Some(member) = MemberId::from_wire(&request.member_id).ok().flatten() else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID, settled);
        };
        let Ok(instance) = request
            .group_instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
        else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID, settled);
        };
        let Some(group) = world.group_mut(&id).and_then(|group| group.classic_mut()) else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID, settled);
        };
        if let Err(error) = may_sync(group, &member, instance.as_ref(), version, request) {
            return refuse(error, settled);
        }

        let run = self
            .groups
            .entry(id.clone())
            .or_insert_with(|| Coordination::hosted_on(Some(node)));
        if let Some(sync) = &mut run.sync {
            sync.pending.remove(&member);
            if sync.pending.is_empty() {
                run.sync = None;
            }
        }
        let leads = group.leader.as_ref() == Some(&member);
        let mut step = Step::new(&id, group, run, timeouts, at, &mut settled);
        match step.group.state {
            ClassicGroupState::PreparingRebalance => {
                return refuse(ErrorCode::REBALANCE_IN_PROGRESS, settled);
            }
            ClassicGroupState::Stable => {
                step.heard_from(&member);
                let assignment = step
                    .group
                    .members
                    .get(&member)
                    .map_or_else(bytes::Bytes::new, |known| known.assignment.clone());
                let response = sync_answer(version, step.group, assignment);
                return Handled {
                    reply: Reply::Now(response),
                    settled,
                };
            }
            ClassicGroupState::CompletingRebalance => {}
        }
        step.heard_from(&member);
        step.wait_for_assignment(member.clone(), version);
        if leads {
            let assignments: BTreeMap<MemberId, bytes::Bytes> = request
                .assignments
                .iter()
                .filter_map(|assignment| {
                    let member = MemberId::new(assignment.member_id.as_str()).ok()?;
                    Some((member, assignment.assignment.clone()))
                })
                .collect();
            step.assign(assignments);
        }
        let generation_now = step.group.generation;
        let at_hand = step.sync_at_hand.take();
        run.end_step();
        let reply = if let Some(response) = at_hand {
            Reply::Now(response)
        } else {
            Reply::Waits(Wait {
                waits_for: WaitsFor::Assignment {
                    group: id,
                    generation: generation_now,
                },
                member,
                until: run.sync.as_ref().map_or(Instant::MAX, |sync| sync.deadline),
            })
        };
        Handled { reply, settled }
    }
}

/// Kafka's `validateSyncGroup`: a member of the group, in its generation, of the protocol of the group.
///
/// # Errors
///
/// `UNKNOWN_MEMBER_ID` or `FENCED_INSTANCE_ID` for a member that the group does not know as such,
/// `ILLEGAL_GENERATION` for another generation, and `INCONSISTENT_GROUP_PROTOCOL` from version 5 for another
/// protocol type or protocol.
fn may_sync(
    group: &ClassicGroup,
    member: &MemberId,
    instance: Option<&GroupInstanceId>,
    version: i16,
    request: &SyncGroupRequest,
) -> Result<(), ErrorCode> {
    known_member(group, member, instance)?;
    if generation(group.generation) != request.generation_id {
        return Err(ErrorCode::ILLEGAL_GENERATION);
    }
    let other_type = request
        .protocol_type
        .as_deref()
        .is_some_and(|protocol_type| protocol_type != group.protocol_type);
    let other_protocol = request
        .protocol_name
        .as_deref()
        .is_some_and(|protocol| Some(protocol) != group.protocol.as_deref());
    if version >= 5 && (other_type || other_protocol) {
        return Err(ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
    }
    Ok(())
}
