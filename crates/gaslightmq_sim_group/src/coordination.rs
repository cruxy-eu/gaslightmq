//! The coordination of one group of the classic protocol: what only lasts while a broker runs,
//! and the transitions of Kafka's group coordinator.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{JoinGroupResponse, SyncGroupResponse};
use gaslightmq_world::{ClassicGroup, ClassicGroupState, ClusterConfigs};

use crate::answer::{Answer, Settled};
use crate::response::{join_answer, join_error, sync_answer, sync_error};

/// The properties of the cluster that group coordination reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timeouts {
    /// `group.initial.rebalance.delay.ms`.
    pub initial_delay: Duration,
    /// `group.min.session.timeout.ms`.
    pub min_session: Duration,
    /// `group.max.session.timeout.ms`.
    pub max_session: Duration,
}

impl Timeouts {
    pub(crate) fn of(configs: &ClusterConfigs) -> Self {
        Self {
            initial_delay: configs.group_initial_rebalance_delay,
            min_session: configs.group_min_session_timeout,
            max_session: configs.group_max_session_timeout,
        }
    }
}

/// A `JoinGroup` or a `SyncGroup` that waits.
#[derive(Debug, Clone)]
pub(crate) struct WaitingCall {
    pub member: MemberId,
    /// Whether the call is the request at hand, which is answered as its reply and not as an [`Answer`].
    pub at_hand: bool,
    pub version: i16,
}

/// A rebalance that waits for the members to join.
#[derive(Debug, Clone)]
pub(crate) struct JoinPhase {
    pub deadline: Instant,
    /// The first rebalance of an empty group waits for more members, as `group.initial.rebalance.delay.ms` says.
    pub initial: Option<InitialDelay>,
}

/// Kafka's initial delayed join: the first rebalance of an empty group waits `group.initial.rebalance.delay.ms`,
/// and waits that long again while new members come, until the rebalance timeout of the group is over.
#[derive(Debug, Clone)]
pub(crate) struct InitialDelay {
    pub remaining: Duration,
    pub member_added: bool,
}

/// The members that have not asked for their assignment since the generation started,
/// and when they have to have asked.
#[derive(Debug, Clone)]
pub(crate) struct SyncPhase {
    pub deadline: Instant,
    pub pending: BTreeSet<MemberId>,
}

/// What ends at an instant.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Deadline {
    /// The rebalance stops waiting for members.
    Join,
    /// The members that did not ask for their assignment leave.
    Sync,
    /// A member that sent no heartbeat leaves.
    Session(MemberId),
    /// A member ID that was handed out and never joined is forgotten.
    Pending(MemberId),
}

/// The coordination of one group: the calls that wait and the deadlines.
#[derive(Debug, Clone)]
pub(crate) struct Coordination {
    /// The node whose coordinator holds the group, or `None` while that node is down and nobody does.
    pub hosted_on: Option<BrokerId>,
    pub join: Option<JoinPhase>,
    pub sync: Option<SyncPhase>,
    pub sessions: BTreeMap<MemberId, Instant>,
    /// The member IDs that a `MEMBER_ID_REQUIRED` handed out, until the member joins with it.
    pub pending: BTreeMap<MemberId, Instant>,
    /// The members that joined in the current rebalance.
    pub joined: BTreeSet<MemberId>,
    /// The members that asked for their assignment and wait for the leader.
    pub awaiting_sync: BTreeSet<MemberId>,
    pub join_calls: Vec<WaitingCall>,
    pub sync_calls: Vec<WaitingCall>,
}

impl Coordination {
    pub(crate) fn hosted_on(host: Option<BrokerId>) -> Self {
        Self {
            hosted_on: host,
            join: None,
            sync: None,
            sessions: BTreeMap::new(),
            pending: BTreeMap::new(),
            joined: BTreeSet::new(),
            awaiting_sync: BTreeSet::new(),
            join_calls: Vec::new(),
            sync_calls: Vec::new(),
        }
    }

    /// The next deadline, while a coordinator holds the group.
    pub(crate) fn next_deadline(&self) -> Option<(Instant, Deadline)> {
        self.hosted_on?;
        let join = self.join.iter().map(|phase| (phase.deadline, Deadline::Join));
        let sync = self.sync.iter().map(|phase| (phase.deadline, Deadline::Sync));
        let sessions = self
            .sessions
            .iter()
            .map(|(member, at)| (*at, Deadline::Session(member.clone())));
        let pending = self
            .pending
            .iter()
            .map(|(member, at)| (*at, Deadline::Pending(member.clone())));
        join.chain(sync).chain(sessions).chain(pending).min()
    }

    /// Forget what only a member had.
    pub(crate) fn forget_member(&mut self, member: &MemberId) {
        self.sessions.remove(member);
        self.joined.remove(member);
        self.awaiting_sync.remove(member);
        if let Some(sync) = &mut self.sync {
            sync.pending.remove(member);
        }
    }

    /// Give what a member had to its new member ID.
    pub(crate) fn rename_member(&mut self, from: &MemberId, to: &MemberId) {
        if let Some(at) = self.sessions.remove(from) {
            self.sessions.insert(to.clone(), at);
        }
        if self.joined.remove(from) {
            self.joined.insert(to.clone());
        }
        if self.awaiting_sync.remove(from) {
            self.awaiting_sync.insert(to.clone());
        }
        if let Some(sync) = &mut self.sync
            && sync.pending.remove(from)
        {
            sync.pending.insert(to.clone());
        }
    }

    /// Forget the calls of `member`. The member keeps its place in the group.
    pub(crate) fn forget_calls_of(&mut self, member: &MemberId) {
        self.join_calls.retain(|waiting| waiting.member != *member);
        self.sync_calls.retain(|waiting| waiting.member != *member);
    }

    /// The step is over: a call at hand that still waits is answered in a later step.
    pub(crate) fn end_step(&mut self) {
        for waiting in self.join_calls.iter_mut().chain(self.sync_calls.iter_mut()) {
            waiting.at_hand = false;
        }
    }
}

/// One step of the coordination of one group, at one instant.
pub(crate) struct Step<'a> {
    pub id: &'a GroupId,
    pub group: &'a mut ClassicGroup,
    pub run: &'a mut Coordination,
    pub timeouts: Timeouts,
    pub now: Instant,
    pub settled: &'a mut Settled,
    /// The answer to the `JoinGroup` at hand, when the step gave it.
    pub join_at_hand: Option<JoinGroupResponse>,
    /// The answer to the `SyncGroup` at hand, when the step gave it.
    pub sync_at_hand: Option<SyncGroupResponse>,
}

impl<'a> Step<'a> {
    pub(crate) fn new(
        id: &'a GroupId,
        group: &'a mut ClassicGroup,
        run: &'a mut Coordination,
        timeouts: Timeouts,
        now: Instant,
        settled: &'a mut Settled,
    ) -> Self {
        Self {
            id,
            group,
            run,
            timeouts,
            now,
            settled,
            join_at_hand: None,
            sync_at_hand: None,
        }
    }

    fn answer_join(&mut self, waiting: WaitingCall, response: JoinGroupResponse) {
        if waiting.at_hand {
            self.join_at_hand = Some(response);
        } else {
            self.settled.answers.push(Answer::Join {
                group: self.id.clone(),
                member: waiting.member,
                response,
            });
        }
    }

    fn answer_sync(&mut self, waiting: WaitingCall, response: SyncGroupResponse) {
        if waiting.at_hand {
            self.sync_at_hand = Some(response);
        } else {
            self.settled.answers.push(Answer::Sync {
                group: self.id.clone(),
                member: waiting.member,
                response,
            });
        }
    }

    /// Answer the waiting calls of `member` with `error`.
    pub(crate) fn fail_calls_of(&mut self, member: &MemberId, error: ErrorCode) {
        let (joins, rest): (Vec<_>, Vec<_>) = mem::take(&mut self.run.join_calls)
            .into_iter()
            .partition(|waiting| waiting.member == *member);
        self.run.join_calls = rest;
        for waiting in joins {
            let response = join_error(waiting.version, error, waiting.member.as_str());
            self.answer_join(waiting, response);
        }
        let (syncs, rest): (Vec<_>, Vec<_>) = mem::take(&mut self.run.sync_calls)
            .into_iter()
            .partition(|waiting| waiting.member == *member);
        self.run.sync_calls = rest;
        for waiting in syncs {
            self.answer_sync(waiting, sync_error(error));
        }
    }

    /// The `JoinGroup` at hand of `member` waits, in place of one that the member sent before.
    pub(crate) fn wait_to_join(&mut self, member: MemberId, version: i16) {
        self.run.joined.insert(member.clone());
        self.run.join_calls.retain(|waiting| waiting.member != member);
        self.run.join_calls.push(WaitingCall {
            member,
            at_hand: true,
            version,
        });
    }

    /// The `SyncGroup` at hand of `member` waits, in place of one that the member sent before.
    pub(crate) fn wait_for_assignment(&mut self, member: MemberId, version: i16) {
        self.run.awaiting_sync.insert(member.clone());
        self.run.sync_calls.retain(|waiting| waiting.member != member);
        self.run.sync_calls.push(WaitingCall {
            member,
            at_hand: true,
            version,
        });
    }

    /// The member is alive: its session runs from now.
    pub(crate) fn heard_from(&mut self, member: &MemberId) {
        if let Some(joined) = self.group.members.get(member) {
            self.run
                .sessions
                .insert(member.clone(), self.now + joined.session_timeout);
        }
    }

    /// Kafka's `prepareRebalance`: every member has to join again.
    ///
    /// A first rebalance of an empty group waits `group.initial.rebalance.delay.ms` for more members,
    /// and any other waits for the longest rebalance timeout of the members at most.
    pub(crate) fn prepare_rebalance(&mut self, initial: bool) {
        if self.group.state == ClassicGroupState::CompletingRebalance {
            for waiting in mem::take(&mut self.run.sync_calls) {
                self.answer_sync(waiting, sync_error(ErrorCode::REBALANCE_IN_PROGRESS));
            }
            self.run.awaiting_sync.clear();
        }
        self.run.sync = None;
        let timeout = self.group.rebalance_timeout();
        self.run.join = Some(if initial {
            JoinPhase {
                deadline: self.now + self.timeouts.initial_delay,
                initial: Some(InitialDelay {
                    remaining: timeout.saturating_sub(self.timeouts.initial_delay),
                    member_added: false,
                }),
            }
        } else {
            JoinPhase {
                deadline: self.now + timeout,
                initial: None,
            }
        });
        self.group.state = ClassicGroupState::PreparingRebalance;
        self.settled.groups_changed = true;
        self.maybe_complete_join();
    }

    /// A rebalance that the World started, by an incident: as Kafka's `prepareRebalance`, after the state changed.
    pub(crate) fn rebalance_started(&mut self) {
        for waiting in mem::take(&mut self.run.sync_calls) {
            self.answer_sync(waiting, sync_error(ErrorCode::REBALANCE_IN_PROGRESS));
        }
        self.run.awaiting_sync.clear();
        self.run.sync = None;
        self.run.joined.clear();
        self.run.join = Some(JoinPhase {
            deadline: self.now + self.group.rebalance_timeout(),
            initial: None,
        });
        self.maybe_complete_join();
    }

    /// A coordinator takes the group over: every session starts now,
    /// and a group that was in a rebalance starts it again.
    pub(crate) fn load(&mut self) {
        let members: Vec<MemberId> = self.group.members.keys().cloned().collect();
        for member in &members {
            self.heard_from(member);
        }
        if self.group.state != ClassicGroupState::Stable {
            self.group.state = ClassicGroupState::PreparingRebalance;
            self.run.join = Some(JoinPhase {
                deadline: self.now + self.group.rebalance_timeout(),
                initial: None,
            });
            self.settled.groups_changed = true;
        }
    }

    /// A rebalance ends as soon as every member joined and no member ID that was handed out is still to come,
    /// except the first rebalance of an empty group, which waits for its delay.
    pub(crate) fn maybe_complete_join(&mut self) {
        if self.group.state != ClassicGroupState::PreparingRebalance {
            return;
        }
        if self.run.join.as_ref().is_some_and(|phase| phase.initial.is_some()) {
            return;
        }
        let all_joined = self.group.members.keys().all(|member| self.run.joined.contains(member));
        if all_joined && self.run.pending.is_empty() {
            self.complete_join();
        }
    }

    /// Kafka's `completeClassicGroupJoin`: the members that did not join leave,
    /// and the group starts its next generation with the others.
    fn complete_join(&mut self) {
        let absent: Vec<MemberId> = self
            .group
            .members
            .keys()
            .filter(|member| !self.run.joined.contains(*member))
            .cloned()
            .collect();
        for member in &absent {
            self.fail_calls_of(member, ErrorCode::UNKNOWN_MEMBER_ID);
            self.group.remove(member);
            self.run.forget_member(member);
        }
        self.group.next_generation();
        self.run.join = None;
        self.run.joined.clear();
        self.settled.groups_changed = true;
        if self.group.members.is_empty() {
            return;
        }
        let members: Vec<MemberId> = self.group.members.keys().cloned().collect();
        for member in &members {
            self.heard_from(member);
        }
        for waiting in mem::take(&mut self.run.join_calls) {
            let response = join_answer(waiting.version, self.group, &waiting.member, false);
            self.answer_join(waiting, response);
        }
        self.run.sync = Some(SyncPhase {
            deadline: self.now + self.group.rebalance_timeout(),
            pending: members.into_iter().collect(),
        });
    }

    /// The leader assigned the partitions: every member that waits gets its assignment.
    pub(crate) fn assign(&mut self, assignments: BTreeMap<MemberId, Bytes>) {
        self.group.assign(assignments);
        self.run.awaiting_sync.clear();
        self.settled.groups_changed = true;
        for waiting in mem::take(&mut self.run.sync_calls) {
            let assignment = self
                .group
                .members
                .get(&waiting.member)
                .map_or_else(Bytes::new, |member| member.assignment.clone());
            self.heard_from(&waiting.member);
            let response = sync_answer(waiting.version, self.group, assignment);
            self.answer_sync(waiting, response);
        }
    }

    /// Kafka's `removeMemberAndUpdateGroup`: the member leaves, its waiting calls hear that it is unknown,
    /// and the group rebalances, or ends the rebalance that waited for it.
    pub(crate) fn remove_member(&mut self, member: &MemberId) {
        self.fail_calls_of(member, ErrorCode::UNKNOWN_MEMBER_ID);
        self.group.remove(member);
        self.run.forget_member(member);
        self.settled.groups_changed = true;
        match self.group.state {
            ClassicGroupState::Stable | ClassicGroupState::CompletingRebalance => self.prepare_rebalance(false),
            ClassicGroupState::PreparingRebalance => self.maybe_complete_join(),
        }
    }

    /// What happens when `deadline` comes.
    pub(crate) fn expire(&mut self, deadline: Deadline) {
        match deadline {
            Deadline::Join => self.join_deadline(),
            Deadline::Sync => self.sync_deadline(),
            Deadline::Session(member) => {
                // A member that waits for its join or its assignment cannot send a heartbeat, and stays.
                if self.run.joined.contains(&member) || self.run.awaiting_sync.contains(&member) {
                    self.run.sessions.remove(&member);
                } else {
                    self.remove_member(&member);
                }
            }
            Deadline::Pending(member) => {
                self.run.pending.remove(&member);
                self.maybe_complete_join();
            }
        }
    }

    fn join_deadline(&mut self) {
        let Some(phase) = &mut self.run.join else { return };
        if let Some(initial) = &mut phase.initial
            && initial.member_added
            && !initial.remaining.is_zero()
        {
            let delay = self.timeouts.initial_delay.min(initial.remaining);
            initial.remaining = initial.remaining.saturating_sub(self.timeouts.initial_delay);
            initial.member_added = false;
            phase.deadline = self.now + delay;
            return;
        }
        phase.initial = None;
        self.complete_join();
    }

    /// Kafka's pending sync: the members that did not ask for their assignment within the rebalance timeout leave,
    /// and the group rebalances.
    fn sync_deadline(&mut self) {
        let Some(sync) = self.run.sync.take() else { return };
        if sync.pending.is_empty() || self.group.state == ClassicGroupState::PreparingRebalance {
            return;
        }
        for member in &sync.pending {
            self.fail_calls_of(member, ErrorCode::UNKNOWN_MEMBER_ID);
            self.group.remove(member);
            self.run.forget_member(member);
        }
        self.settled.groups_changed = true;
        self.prepare_rebalance(false);
    }
}
