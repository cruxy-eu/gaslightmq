//! The coordinators of the nodes of a simulated cluster.

use std::collections::BTreeMap;

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{ClassicGroupState, Group, MemberState, Node, World};

use crate::answer::Settled;
use crate::consumer::{ConsumerCoordination, ConsumerDeadline};
use crate::coordination::{Coordination, Deadline, Step, Timeouts};
use crate::member_id::MemberIds;
use crate::response::join_error;
use crate::response::sync_error;

/// The group coordinators of every node of a simulated cluster.
///
/// The World says which node coordinates a group, and holds its members, its generation, its assignments and its
/// committed offsets. The coordinator keeps the rest: the calls that wait, the sessions of the members and the
/// deadlines of a rebalance. A node that does not coordinate a group answers `NOT_COORDINATOR`.
///
/// A `JoinGroup` or a `SyncGroup` that has to wait gets its answer in a later step, as an [`Answer`](crate::Answer)
/// for its group and its member. Whoever keeps the calls knows which call of the member that is, and says
/// with [`forget`](Self::forget) when nobody waits for it anymore.
///
/// - **Time passes when the coordinator is told.**
///   Every request carries the instant at which it arrived, and [`advance_to`](Self::advance_to) ends every wait
///   and every session that is over by then, in the order of their instants.
///   Whoever drives the coordinator advances it to an instant before it hands over a request of that instant.
/// - **An incident changes the World behind the coordinator's back.**
///   After every incident, [`incident_applied`](Self::incident_applied) reads what changed:
///   a group whose coordinator moved answers its waiting calls with `NOT_COORDINATOR`,
///   a group whose coordinator went down has no sessions until it is back,
///   and a group that an incident rebalances waits for its members to join again.
#[derive(Debug, Clone)]
pub struct GroupCoordinator {
    /// The groups of the classic protocol.
    pub(crate) groups: BTreeMap<GroupId, Coordination>,
    /// The groups of the consumer protocol.
    pub(crate) consumers: BTreeMap<GroupId, ConsumerCoordination>,
    pub(crate) member_ids: MemberIds,
}

/// A deadline of a group of either protocol.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Due {
    Classic(Deadline),
    Consumer(ConsumerDeadline),
}

impl Default for GroupCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl GroupCoordinator {
    /// Coordinators that hold no call and no deadline yet.
    pub fn new() -> Self {
        Self {
            groups: BTreeMap::new(),
            consumers: BTreeMap::new(),
            member_ids: MemberIds::default(),
        }
    }

    /// The node that a `FindCoordinator` for `group` names, or `None` when the node that coordinates the group is down,
    /// which a `FindCoordinator` answers with `COORDINATOR_NOT_AVAILABLE`.
    ///
    /// The first request that names a group gives it its coordinator, as [`World::group_or_insert`] says.
    pub fn find_coordinator(&self, world: &mut World, group: &GroupId) -> Option<BrokerId> {
        let coordinator = world.group_or_insert(group).coordinator();
        world.node(coordinator).filter(|node| !node.is_down()).map(Node::id)
    }

    /// The next instant at which a wait or a session ends, or `None` when nothing waits.
    pub fn waits_until(&self) -> Option<Instant> {
        self.next_due().map(|(at, _, _)| at)
    }

    /// Every deadline of every group, the first one first: by its instant, then by its group.
    fn next_due(&self) -> Option<(Instant, GroupId, Due)> {
        let classic = self.groups.iter().filter_map(|(id, run)| {
            run.next_deadline()
                .map(|(at, deadline)| (at, id.clone(), Due::Classic(deadline)))
        });
        let consumer = self.consumers.iter().filter_map(|(id, run)| {
            run.next_deadline()
                .map(|(at, deadline)| (at, id.clone(), Due::Consumer(deadline)))
        });
        classic.chain(consumer).min()
    }

    /// Move the coordinators to `now`: end every wait and every session that is over by then, in the order of their
    /// instants, and answer the calls that waited for them.
    pub fn advance_to(&mut self, world: &mut World, now: Instant) -> Settled {
        let mut settled = Settled::nothing();
        let timeouts = Timeouts::of(world.configs());
        while let Some((at, id, due)) = self.next_due().filter(|(at, _, _)| *at <= now) {
            match due {
                Due::Classic(deadline) => {
                    let Some(run) = self.groups.get_mut(&id) else { break };
                    let Some(group) = world.group_mut(&id).and_then(|group| group.classic_mut()) else {
                        self.groups.remove(&id);
                        continue;
                    };
                    Step::new(&id, group, run, timeouts, at, &mut settled).expire(deadline);
                }
                Due::Consumer(deadline) => self.expire_consumer(world, &id, at, deadline, &mut settled),
            }
        }
        settled
    }

    /// What happens when a deadline of a group of the consumer protocol comes: the member is fenced.
    fn expire_consumer(
        &mut self,
        world: &mut World,
        id: &GroupId,
        at: Instant,
        deadline: ConsumerDeadline,
        settled: &mut Settled,
    ) {
        let Some(run) = self.consumers.get_mut(id) else { return };
        let Some(group) = world.group(id).and_then(Group::consumer) else {
            self.consumers.remove(id);
            return;
        };
        let member = match deadline {
            ConsumerDeadline::Session(member) => {
                run.sessions.remove(&member);
                member
            }
            ConsumerDeadline::Sync(member) => {
                run.syncs.remove(&member);
                member
            }
            ConsumerDeadline::Join(member) => {
                run.joins.remove(&member);
                member
            }
            ConsumerDeadline::Revocation(member) => {
                let revocation = run.revocations.remove(&member);
                let late = group.members.get(&member).is_some_and(|known| {
                    known.state == MemberState::UnrevokedPartitions
                        && revocation.is_some_and(|revocation| revocation.epoch == known.epoch)
                });
                if !late {
                    return;
                }
                member
            }
        };
        self.fence_member(world, id, &member, at, settled);
    }

    /// Read what an incident changed in the World at `now`, and answer the calls that it ended.
    pub fn incident_applied(&mut self, world: &mut World, now: Instant) -> Settled {
        let mut settled = Settled::nothing();
        let ids: Vec<GroupId> = world.groups().keys().cloned().collect();
        for id in &ids {
            self.reconcile(world, id, now, &mut settled);
        }
        self.groups
            .retain(|id, _| world.group(id).is_some_and(|group| group.consumer().is_none()));
        self.consumers
            .retain(|id, _| world.group(id).is_some_and(|group| group.consumer().is_some()));
        settled
    }

    /// Forget the waiting calls of `member` of `group`: nobody waits for their answers anymore.
    /// The member stays in its group, as in Kafka, until it leaves or its session ends.
    pub fn forget(&mut self, group: &GroupId, member: &MemberId) {
        if let Some(run) = self.groups.get_mut(group) {
            run.forget_calls_of(member);
        }
    }

    /// Bring the coordination of `id` in line with the World:
    /// a coordinator that moved, went down or came back, and a rebalance that an incident started.
    pub(crate) fn reconcile(&mut self, world: &mut World, id: &GroupId, now: Instant, settled: &mut Settled) {
        let timeouts = Timeouts::of(world.configs());
        let Some(coordinator) = world.group(id).map(gaslightmq_world::Group::coordinator) else {
            return;
        };
        let host = world.node(coordinator).filter(|node| !node.is_down()).map(Node::id);
        if let Some(group) = world.group(id).and_then(Group::consumer) {
            let session_timeout = world.configs().group_consumer_session_timeout;
            let run = self
                .consumers
                .entry(id.clone())
                .or_insert_with(|| ConsumerCoordination::hosted_on(None));
            if run.hosted_on != host {
                *run = ConsumerCoordination::hosted_on(host);
                if host.is_some() {
                    run.load(group, session_timeout, now);
                }
            }
            return;
        }
        let Some(group) = world.group_mut(id).and_then(|group| group.classic_mut()) else {
            return;
        };
        let run = self
            .groups
            .entry(id.clone())
            .or_insert_with(|| Coordination::hosted_on(None));
        if run.hosted_on != host {
            let joins = std::mem::take(&mut run.join_calls);
            let syncs = std::mem::take(&mut run.sync_calls);
            if host.is_some() {
                for waiting in joins {
                    let response = join_error(waiting.version, ErrorCode::NOT_COORDINATOR, waiting.member.as_str());
                    settled.answers.push(crate::Answer::Join {
                        group: id.clone(),
                        member: waiting.member,
                        response,
                    });
                }
                for waiting in syncs {
                    settled.answers.push(crate::Answer::Sync {
                        group: id.clone(),
                        member: waiting.member,
                        response: sync_error(ErrorCode::NOT_COORDINATOR),
                    });
                }
            }
            *run = Coordination::hosted_on(host);
            if host.is_some() {
                Step::new(id, group, run, timeouts, now, settled).load();
            }
        } else if host.is_some() && group.state == ClassicGroupState::PreparingRebalance && run.join.is_none() {
            Step::new(id, group, run, timeouts, now, settled).rebalance_started();
        }
    }
}

/// The group that a request names, when `node` coordinates it.
///
/// # Errors
///
/// `INVALID_GROUP_ID` for a group ID that Kafka does not take, and `NOT_COORDINATOR` on a node that does not
/// coordinate the group.
pub(crate) fn coordinated(world: &mut World, node: BrokerId, group: &str) -> Result<GroupId, ErrorCode> {
    let id = GroupId::new(group).map_err(|_| ErrorCode::INVALID_GROUP_ID)?;
    if world.group_or_insert(&id).coordinator() == node {
        Ok(id)
    } else {
        Err(ErrorCode::NOT_COORDINATOR)
    }
}

/// A timeout in milliseconds as the Kafka protocol writes it, or `None` for a negative one.
pub(crate) fn millis(millis: i32) -> Option<gaslightmq_clock::Duration> {
    u64::try_from(millis).ok().map(gaslightmq_clock::Duration::from_millis)
}
