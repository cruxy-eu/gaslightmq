//! What the broker routes to the coordinators of its groups: `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`,
//! `OffsetCommit`, `OffsetFetch`, `DescribeGroups` and `ListGroups`, and the calls of members that wait.

use std::collections::{BTreeMap, BTreeSet};

use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::{Answer, Arrived, Settled};
use gaslightmq_wire::Request;
use gaslightmq_wire::messages::{
    ApiKey, DescribeGroupsRequest, HeartbeatRequest, JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest,
    OffsetCommitRequest, OffsetFetchRequest, SyncGroupRequest,
};
use gaslightmq_wire::protocol::Encodable;
use gaslightmq_world::World;

use crate::answer::{Reply, Unanswered};
use crate::broker::{Broker, Output, Wait};
use crate::timers::Holder;

/// The call with which a member of a group waits: a member waits with one of each at most, as in Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MemberCall {
    /// A `JoinGroup`, for the next generation.
    Join,
    /// A `SyncGroup`, for the assignment of the generation.
    Sync,
}

/// A call of a member that waits: who holds it, the node that took it, and the request, to answer at its version.
#[derive(Debug)]
struct Kept {
    holder: Holder,
    node: BrokerId,
    request: Request,
}

/// The calls of the members of groups that wait for their answers, by group, member and call.
#[derive(Debug, Default)]
pub(crate) struct GroupCalls(BTreeMap<(GroupId, MemberId, MemberCall), Kept>);

impl Broker {
    /// The answer of `node` to a request about a group, now or later.
    pub(crate) fn answer_about_the_groups(
        &mut self,
        node: BrokerId,
        holder: Holder,
        request: &Request,
    ) -> Result<Reply, Unanswered> {
        let api = request.api();
        let now = self.clock_now();
        let settled = self.groups.advance_to(&mut self.world, now);
        self.settle_groups(settled);
        let arrived = Arrived {
            node,
            version: api.version,
            client: request.client_id().and_then(|client| ClientId::new(client).ok()),
            host: self.host_of(holder.connection),
            at: now,
        };
        let reply = match api.known() {
            Some(ApiKey::JoinGroup) => self.join(&arrived, holder, request)?,
            Some(ApiKey::SyncGroup) => self.sync(&arrived, holder, request)?,
            Some(ApiKey::Heartbeat) => {
                let body: HeartbeatRequest = request.body().map_err(Unanswered::closed)?;
                now_with(request, &self.groups.heartbeat(&mut self.world, &arrived, &body))?
            }
            Some(ApiKey::LeaveGroup) => {
                let body: LeaveGroupRequest = request.body().map_err(Unanswered::closed)?;
                let left = self.groups.leave(&mut self.world, &arrived, &body);
                self.settle_groups(left.settled);
                now_with(request, &left.response)?
            }
            Some(ApiKey::OffsetCommit) => {
                let body: OffsetCommitRequest = request.body().map_err(Unanswered::closed)?;
                now_with(request, &self.groups.commit_offsets(&mut self.world, &arrived, &body))?
            }
            Some(ApiKey::OffsetFetch) => {
                let body: OffsetFetchRequest = request.body().map_err(Unanswered::closed)?;
                now_with(request, &self.groups.fetch_offsets(&mut self.world, &arrived, &body))?
            }
            Some(ApiKey::DescribeGroups) => {
                let body: DescribeGroupsRequest = request.body().map_err(Unanswered::closed)?;
                now_with(request, &self.groups.describe_groups(&mut self.world, &arrived, &body))?
            }
            Some(ApiKey::ListGroups) => {
                let body: ListGroupsRequest = request.body().map_err(Unanswered::closed)?;
                now_with(request, &self.groups.list_groups(&self.world, &arrived, &body))?
            }
            _ => return Err(Unanswered::closed(format_args!("the broker does not speak {api}"))),
        };
        self.schedule_groups();
        Ok(reply)
    }

    fn join(&mut self, arrived: &Arrived, holder: Holder, request: &Request) -> Result<Reply, Unanswered> {
        let body: JoinGroupRequest = request.body().map_err(Unanswered::closed)?;
        let group = GroupId::new(body.group_id.as_str()).ok();
        let before = group
            .as_ref()
            .map_or_else(BTreeSet::new, |group| members_of(&self.world, group));
        let handled = self.groups.join(&mut self.world, arrived, &body);
        self.settle_groups(handled.settled);
        match handled.reply {
            gaslightmq_sim_group::Reply::Now(response) => now_with(request, &response),
            gaslightmq_sim_group::Reply::Waits(_) => {
                let member = group
                    .as_ref()
                    .and_then(|group| self.joining_member(group, &body, &before));
                if let (Some(group), Some(member)) = (group, member) {
                    self.keep(group, member, MemberCall::Join, holder, arrived.node, request);
                }
                Ok(Reply::Later)
            }
        }
    }

    fn sync(&mut self, arrived: &Arrived, holder: Holder, request: &Request) -> Result<Reply, Unanswered> {
        let body: SyncGroupRequest = request.body().map_err(Unanswered::closed)?;
        let handled = self.groups.sync(&mut self.world, arrived, &body);
        self.settle_groups(handled.settled);
        match handled.reply {
            gaslightmq_sim_group::Reply::Now(response) => now_with(request, &response),
            gaslightmq_sim_group::Reply::Waits(_) => {
                let group = GroupId::new(body.group_id.as_str()).ok();
                let member = MemberId::new(body.member_id.as_str()).ok();
                if let (Some(group), Some(member)) = (group, member) {
                    self.keep(group, member, MemberCall::Sync, holder, arrived.node, request);
                }
                Ok(Reply::Later)
            }
        }
    }

    /// The member whose `JoinGroup` waits: the member that the request names, or the one that it made.
    fn joining_member(
        &self,
        group: &GroupId,
        body: &JoinGroupRequest,
        before: &BTreeSet<MemberId>,
    ) -> Option<MemberId> {
        if let Ok(Some(member)) = MemberId::from_wire(&body.member_id) {
            return Some(member);
        }
        let classic = self.world.group(group)?.classic()?;
        if let Some(instance) = body.group_instance_id.as_deref() {
            let instance = GroupInstanceId::new(instance).ok()?;
            return classic.static_member(&instance).cloned();
        }
        classic.members.keys().find(|member| !before.contains(*member)).cloned()
    }

    /// Keep the call of a member that waits. A call that the member waited with before is dropped, as Kafka drops
    /// it: it gets no answer.
    fn keep(
        &mut self,
        group: GroupId,
        member: MemberId,
        call: MemberCall,
        holder: Holder,
        node: BrokerId,
        request: &Request,
    ) {
        self.group_calls.0.insert(
            (group, member, call),
            Kept {
                holder,
                node,
                request: request.clone(),
            },
        );
    }

    /// Answer the calls that a step of the coordinators settled, and say when the groups changed.
    pub(crate) fn settle_groups(&mut self, settled: Settled) {
        if settled.groups_changed {
            self.world_changed();
        }
        for answer in settled.answers {
            let key = match &answer {
                Answer::Join { group, member, .. } => (group.clone(), member.clone(), MemberCall::Join),
                Answer::Sync { group, member, .. } => (group.clone(), member.clone(), MemberCall::Sync),
            };
            let Some(kept) = self.group_calls.0.remove(&key) else {
                continue;
            };
            if !self.still_answers(kept.node) {
                continue;
            }
            let built = match &answer {
                Answer::Join { response, .. } => kept.request.response(response),
                Answer::Sync { response, .. } => kept.request.response(response),
            };
            let answer = match built {
                Ok(response) => Self::truth(response),
                Err(error) => Self::failure(Unanswered::not_built(error)),
            };
            self.settle(Output::Answer {
                call: kept.holder.call,
                answer,
            });
        }
    }

    /// Forget the calls of members that `gone` picks: nobody waits for their answers any more.
    /// The coordinators forget a member's calls once the broker keeps none of them.
    pub(crate) fn forget_group_calls(&mut self, gone: impl Fn(&Holder) -> bool) {
        let forgotten: Vec<(GroupId, MemberId, MemberCall)> = self
            .group_calls
            .0
            .iter()
            .filter(|(_, kept)| gone(&kept.holder))
            .map(|(key, _)| key.clone())
            .collect();
        for key in &forgotten {
            self.group_calls.0.remove(key);
        }
        for (group, member, _) in forgotten {
            let keeps_another = self
                .group_calls
                .0
                .keys()
                .any(|(other_group, other_member, _)| *other_group == group && *other_member == member);
            if !keeps_another {
                self.groups.forget(&group, &member);
            }
        }
    }

    /// Wait for the next deadline of the coordinators, in place of the one that the broker waited for.
    pub(crate) fn schedule_groups(&mut self) {
        self.timers.take(|wait| matches!(wait, Wait::Groups));
        if let Some(at) = self.groups.waits_until() {
            self.timers.wait(at, None, Wait::Groups);
        }
    }
}

/// The members of a classic group, as the World holds them.
fn members_of(world: &World, group: &GroupId) -> BTreeSet<MemberId> {
    world
        .group(group)
        .and_then(gaslightmq_world::Group::classic)
        .map_or_else(BTreeSet::new, |classic| classic.members.keys().cloned().collect())
}

/// The reply now, with `body` as the response of `request`.
fn now_with(request: &Request, body: &impl Encodable) -> Result<Reply, Unanswered> {
    request.response(body).map(Reply::Now).map_err(Unanswered::not_built)
}
