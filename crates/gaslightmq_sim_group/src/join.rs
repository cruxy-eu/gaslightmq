//! `JoinGroup`: a member joins a group of the classic protocol, and waits for the next generation.

use gaslightmq_clock::Duration;
use gaslightmq_field::ClientHost;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{JoinGroupRequest, JoinGroupResponse};
use gaslightmq_world::{ClassicGroupState, ClassicMember, ClassicProtocol, World};

use crate::answer::{Handled, Reply, Settled, Wait, WaitsFor};
use crate::arrived::Arrived;
use crate::classic_members::hosts_classic_members;
use crate::coordination::{Coordination, Step, Timeouts};
use crate::coordinator::{GroupCoordinator, coordinated, millis};
use crate::heartbeat::known_member;
use crate::member_id::MemberIds;
use crate::response::{join_answer, join_error};

/// What a `JoinGroup` says about the member that joins.
pub(crate) struct Joining {
    pub version: i16,
    pub client: Option<ClientId>,
    pub host: Option<ClientHost>,
    pub instance: Option<GroupInstanceId>,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
    pub protocol_type: String,
    pub protocols: Vec<ClassicProtocol>,
}

impl Joining {
    fn member(&self) -> ClassicMember {
        ClassicMember {
            instance: self.instance.clone(),
            client: self.client.clone(),
            host: self.host.map(ClientHost::ip),
            session_timeout: self.session_timeout,
            rebalance_timeout: self.rebalance_timeout,
            protocols: self.protocols.clone(),
            ..ClassicMember::default()
        }
    }
}

impl GroupCoordinator {
    /// `JoinGroup`: a member joins the group, or joins it again, and waits for the next generation.
    ///
    /// As a broker of Kafka does:
    ///
    /// - A member without a member ID gets one. From version 4, a member that is not static gets it with
    ///   `MEMBER_ID_REQUIRED`, and joins with it in a second request.
    /// - A static member that joins again without its member ID gets a new one and keeps its place.
    ///   A call that its old member ID still waits on hears `FENCED_INSTANCE_ID`.
    /// - A join waits until every member joined, for the longest rebalance timeout of the members at most.
    ///   The first rebalance of an empty group waits `group.initial.rebalance.delay.ms` for more members.
    /// - A session timeout outside `group.min.session.timeout.ms` and `group.max.session.timeout.ms` is
    ///   `INVALID_SESSION_TIMEOUT`, and a protocol that the group does not speak is `INCONSISTENT_GROUP_PROTOCOL`.
    pub fn join(
        &mut self,
        world: &mut World,
        arrived: &Arrived,
        request: &JoinGroupRequest,
    ) -> Handled<JoinGroupResponse> {
        let Arrived {
            node,
            version,
            ref client,
            host,
            at,
        } = *arrived;
        let refuse = |error| Handled {
            reply: Reply::Now(join_error(version, error, &request.member_id)),
            settled: Settled::nothing(),
        };
        let id = match coordinated(world, node, &request.group_id) {
            Ok(id) => id,
            Err(error) => return refuse(error),
        };
        let mut settled = Settled::nothing();
        self.reconcile(world, &id, at, &mut settled);
        let timeouts = Timeouts::of(world.configs());

        let session_timeout = millis(request.session_timeout_ms);
        let Some(session_timeout) =
            session_timeout.filter(|timeout| (timeouts.min_session..=timeouts.max_session).contains(timeout))
        else {
            return refuse(ErrorCode::INVALID_SESSION_TIMEOUT);
        };
        let rebalance_timeout = if version >= 1 {
            millis(request.rebalance_timeout_ms).unwrap_or_default()
        } else {
            session_timeout
        };
        let Ok(member) = MemberId::from_wire(&request.member_id) else {
            return refuse(ErrorCode::UNKNOWN_MEMBER_ID);
        };
        let Ok(instance) = request
            .group_instance_id
            .as_deref()
            .map(GroupInstanceId::new)
            .transpose()
        else {
            return refuse(ErrorCode::INVALID_CONFIG);
        };
        let joining = Joining {
            version,
            client: client.clone(),
            host,
            instance,
            session_timeout,
            rebalance_timeout,
            protocol_type: request.protocol_type.to_string(),
            protocols: protocols_of(request),
        };

        if hosts_classic_members(world, &id) {
            let response = self.join_consumer_group(world, &id, arrived, &joining, member, &mut settled);
            return Handled {
                reply: Reply::Now(response),
                settled,
            };
        }
        let Some(group) = world.group_mut(&id).and_then(|group| group.classic_or_insert()) else {
            // A group of the consumer protocol with members takes no member of the classic protocol.
            return refuse(ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
        };
        if !speaks(group, &joining) {
            return refuse(ErrorCode::INCONSISTENT_GROUP_PROTOCOL);
        }
        let Self {
            groups,
            consumers,
            member_ids,
        } = self;
        // A group of the consumer protocol without members became this group.
        consumers.remove(&id);
        let run = groups
            .entry(id.clone())
            .or_insert_with(|| Coordination::hosted_on(Some(node)));
        let mut step = Step::new(&id, group, run, timeouts, at, &mut settled);
        let now = match member {
            None => join_new(&mut step, member_ids, &joining),
            Some(member) => join_known(&mut step, member, &joining),
        };
        let at_hand = now.or(step.join_at_hand.take());
        let waiting = run
            .join_calls
            .iter()
            .find(|call| call.at_hand)
            .map(|call| call.member.clone());
        run.end_step();
        let until = run
            .join
            .as_ref()
            .map_or(gaslightmq_clock::Instant::MAX, |phase| phase.deadline);
        let reply = match (at_hand, waiting) {
            (Some(response), _) => Reply::Now(response),
            (None, Some(member)) => Reply::Waits(Wait {
                waits_for: WaitsFor::Members { group: id },
                member,
                until,
            }),
            // A join that is not answered waits as a member, so this does not happen.
            (None, None) => Reply::Now(join_error(version, ErrorCode::UNKNOWN_MEMBER_ID, &request.member_id)),
        };
        Handled { reply, settled }
    }
}

/// The protocols that a `JoinGroup` offers, in the order that the member prefers them.
fn protocols_of(request: &JoinGroupRequest) -> Vec<ClassicProtocol> {
    request
        .protocols
        .iter()
        .map(|protocol| ClassicProtocol {
            name: protocol.name.to_string(),
            metadata: protocol.metadata.clone(),
        })
        .collect()
}

/// Kafka's `supportsProtocols`: an empty group takes any protocol type with a protocol,
/// and a group with members takes a member of its protocol type that speaks a protocol that every member speaks.
fn speaks(group: &gaslightmq_world::ClassicGroup, joining: &Joining) -> bool {
    if joining.protocol_type.is_empty() || joining.protocols.is_empty() {
        return false;
    }
    if group.members.is_empty() {
        return true;
    }
    group.protocol_type == joining.protocol_type
        && joining.protocols.iter().any(|protocol| {
            group
                .members
                .values()
                .all(|member| member.metadata(&protocol.name).is_some())
        })
}

/// A member without a member ID joins. `Some` answers at once, and `None` waits.
fn join_new(step: &mut Step<'_>, ids: &mut MemberIds, joining: &Joining) -> Option<JoinGroupResponse> {
    let taken = |id: &MemberId| step.group.members.contains_key(id) || step.run.pending.contains_key(id);
    if let Some(instance) = &joining.instance {
        let new = ids.next(instance.as_str(), taken);
        if let Some(old) = step.group.static_member(instance).cloned() {
            return rejoin_static(step, &old, new, joining);
        }
        add_and_rebalance(step, new, joining);
        return None;
    }
    let prefix = joining.client.as_ref().map_or("", ClientId::as_str);
    let new = ids.next(prefix, taken);
    if joining.version >= 4 {
        step.run.pending.insert(new.clone(), step.now + joining.session_timeout);
        return Some(join_error(joining.version, ErrorCode::MEMBER_ID_REQUIRED, new.as_str()));
    }
    add_and_rebalance(step, new, joining);
    None
}

/// Kafka's `addMemberThenRebalanceOrCompleteJoin`.
fn add_and_rebalance(step: &mut Step<'_>, member: MemberId, joining: &Joining) {
    let was_empty = step.group.members.is_empty();
    if was_empty {
        step.group.protocol_type.clone_from(&joining.protocol_type);
    }
    step.group.add(member.clone(), joining.member());
    step.wait_to_join(member, joining.version);
    step.settled.groups_changed = true;
    if was_empty || step.group.state != ClassicGroupState::PreparingRebalance {
        step.prepare_rebalance(was_empty);
        return;
    }
    let first_generation = step.group.generation.0 == 0;
    if let Some(initial) = step.run.join.as_mut().and_then(|phase| phase.initial.as_mut())
        && first_generation
    {
        initial.member_added = true;
    }
    step.maybe_complete_join();
}

/// A member with a member ID joins again. `Some` answers at once, and `None` waits.
fn join_known(step: &mut Step<'_>, member: MemberId, joining: &Joining) -> Option<JoinGroupResponse> {
    if step.run.pending.remove(&member).is_some() {
        add_and_rebalance(step, member, joining);
        return None;
    }
    if let Err(error) = known_member(step.group, &member, joining.instance.as_ref()) {
        return Some(join_error(joining.version, error, member.as_str()));
    }
    let leads = step.group.leader.as_ref() == Some(&member);
    let same = step
        .group
        .members
        .get(&member)
        .is_some_and(|known| known.protocols == joining.protocols);
    match step.group.state {
        ClassicGroupState::PreparingRebalance => {
            update(step, &member, joining);
            step.wait_to_join(member, joining.version);
            step.maybe_complete_join();
            None
        }
        ClassicGroupState::CompletingRebalance if same => {
            Some(join_answer(joining.version, step.group, &member, false))
        }
        ClassicGroupState::Stable if same && !leads => {
            step.heard_from(&member);
            Some(join_answer(joining.version, step.group, &member, false))
        }
        ClassicGroupState::CompletingRebalance | ClassicGroupState::Stable => {
            update(step, &member, joining);
            step.wait_to_join(member, joining.version);
            step.prepare_rebalance(false);
            None
        }
    }
}

/// A static member joins again without its member ID: it gets `new` in place of `old`, and keeps its place.
fn rejoin_static(step: &mut Step<'_>, old: &MemberId, new: MemberId, joining: &Joining) -> Option<JoinGroupResponse> {
    step.fail_calls_of(old, ErrorCode::FENCED_INSTANCE_ID);
    step.group.replace(old, new.clone());
    step.run.rename_member(old, &new);
    step.settled.groups_changed = true;
    let same = step
        .group
        .members
        .get(&new)
        .is_some_and(|known| known.protocols == joining.protocols);
    if let Some(known) = step.group.members.get_mut(&new) {
        known.session_timeout = joining.session_timeout;
        known.rebalance_timeout = joining.rebalance_timeout;
    }
    let leads = step.group.leader.as_ref() == Some(&new);
    match step.group.state {
        // A leader that cannot be told to skip its assignment has to assign again.
        ClassicGroupState::Stable if same && (!leads || joining.version >= 9) => {
            step.heard_from(&new);
            Some(join_answer(joining.version, step.group, &new, true))
        }
        ClassicGroupState::Stable | ClassicGroupState::CompletingRebalance => {
            update(step, &new, joining);
            step.wait_to_join(new, joining.version);
            step.prepare_rebalance(false);
            None
        }
        ClassicGroupState::PreparingRebalance => {
            update(step, &new, joining);
            step.wait_to_join(new, joining.version);
            step.maybe_complete_join();
            None
        }
    }
}

/// The member speaks these protocols from now on, with these timeouts.
fn update(step: &mut Step<'_>, member: &MemberId, joining: &Joining) {
    if let Some(known) = step.group.members.get_mut(member) {
        known.protocols.clone_from(&joining.protocols);
        known.session_timeout = joining.session_timeout;
        known.rebalance_timeout = joining.rebalance_timeout;
        step.settled.groups_changed = true;
    }
}
