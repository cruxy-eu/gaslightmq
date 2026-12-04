//! What the broker routes to the coordinators of its groups: `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`,
//! `ConsumerGroupHeartbeat`, `ConsumerGroupDescribe`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups`
//! and `DeleteGroups`, and the calls of members that wait.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::{Answer, Arrived, Reply as GroupReply, Settled, Wait, WaitsFor};
use gaslightmq_wire::Request;
use gaslightmq_wire::messages::{
    ApiKey, ConsumerGroupDescribeRequest, ConsumerGroupHeartbeatRequest, DeleteGroupsRequest, DescribeGroupsRequest,
    HeartbeatRequest, JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest, OffsetCommitRequest, OffsetFetchRequest,
    SyncGroupRequest,
};
use gaslightmq_wire::protocol::Encodable;

use crate::answer::{Reply, Unanswered};
use crate::broker::{Broker, Output, Waiting};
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
            Some(ApiKey::ConsumerGroupHeartbeat) => {
                let body: ConsumerGroupHeartbeatRequest = request.body().map_err(Unanswered::closed)?;
                let beat = self.groups.consumer_group_heartbeat(&mut self.world, &arrived, &body);
                self.settle_groups(beat.settled);
                now_with(request, &beat.response)?
            }
            Some(ApiKey::ConsumerGroupDescribe) => {
                let body: ConsumerGroupDescribeRequest = request.body().map_err(Unanswered::closed)?;
                now_with(
                    request,
                    &self.groups.describe_consumer_groups(&mut self.world, &arrived, &body),
                )?
            }
            Some(ApiKey::DeleteGroups) => {
                let body: DeleteGroupsRequest = request.body().map_err(Unanswered::closed)?;
                let deleted = self.groups.delete_groups(&mut self.world, &arrived, &body);
                self.settle_groups(deleted.settled);
                now_with(request, &deleted.response)?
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
        let handled = self.groups.join(&mut self.world, arrived, &body);
        self.settle_groups(handled.settled);
        match handled.reply {
            GroupReply::Now(response) => now_with(request, &response),
            GroupReply::Waits(wait) => {
                self.keep(wait, MemberCall::Join, holder, arrived.node, request);
                Ok(Reply::Later)
            }
        }
    }

    fn sync(&mut self, arrived: &Arrived, holder: Holder, request: &Request) -> Result<Reply, Unanswered> {
        let body: SyncGroupRequest = request.body().map_err(Unanswered::closed)?;
        let handled = self.groups.sync(&mut self.world, arrived, &body);
        self.settle_groups(handled.settled);
        match handled.reply {
            GroupReply::Now(response) => now_with(request, &response),
            GroupReply::Waits(wait) => {
                self.keep(wait, MemberCall::Sync, holder, arrived.node, request);
                Ok(Reply::Later)
            }
        }
    }

    /// Keep the call of a member that waits. A call that the member waited with before is dropped, as Kafka drops
    /// it: it gets no answer.
    fn keep(&mut self, wait: Wait, call: MemberCall, holder: Holder, node: BrokerId, request: &Request) {
        let group = match wait.waits_for {
            WaitsFor::Members { group } | WaitsFor::Assignment { group, .. } => group,
        };
        self.group_calls.0.insert(
            (group, wait.member, call),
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
        self.timers.take(|wait| matches!(wait, Waiting::Groups));
        if let Some(at) = self.groups.waits_until() {
            self.timers.wait(at, None, Waiting::Groups);
        }
    }
}

/// The reply now, with `body` as the response of `request`.
fn now_with(request: &Request, body: &impl Encodable) -> Result<Reply, Unanswered> {
    request.response(body).map(Reply::Now).map_err(Unanswered::not_built)
}
