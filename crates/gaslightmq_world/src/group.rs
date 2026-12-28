//! Consumer groups: their coordinator, their members and their committed offsets.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use bytes::Bytes;
use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;

use crate::config::ConsumerAssignor;

/// A generation of a group of the classic protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation(pub u32);

impl Generation {
    /// The generation after this one.
    #[must_use]
    pub fn next(self) -> Generation {
        Generation(self.0.saturating_add(1))
    }
}

/// The epoch of a group of the consumer protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupEpoch(pub u32);

/// The epoch of a member of a group of the consumer protocol: the group epoch that it last took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberEpoch(pub u32);

/// Where a group of the classic protocol stands in its rebalance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum ClassicGroupState {
    /// Every member has its assignment for the current generation.
    #[default]
    Stable,
    /// Every member is told to join again. The group gets its next generation once they have.
    PreparingRebalance,
    /// Every member has joined, and the group waits for the leader's assignment.
    CompletingRebalance,
}

/// What a group committed on a partition: the offset from which it goes on consuming,
/// with the leader epoch and the metadata that the commit carried.
///
/// A consumer of Kafka validates its position with the leader epoch, and tools read the metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedOffset {
    pub offset: Offset,
    /// The leader epoch of the record before the offset, when the client knew it.
    pub leader_epoch: Option<LeaderEpoch>,
    /// What the client wrote with the commit. Kafka keeps no metadata as an empty string.
    pub metadata: String,
}

impl CommittedOffset {
    /// The offset without a leader epoch and without metadata, as a reset of the offsets commits it.
    pub fn new(offset: Offset) -> Self {
        Self {
            offset,
            leader_epoch: None,
            metadata: String::new(),
        }
    }
}

/// A protocol that a member of the classic protocol speaks, with what it says in it.
///
/// For a consumer, the name is an assignor, such as `range`, and the metadata is its subscription.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicProtocol {
    pub name: String,
    pub metadata: Bytes,
}

/// A member of a group of the classic protocol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicMember {
    /// The `group.instance.id` of a static member.
    pub instance: Option<GroupInstanceId>,
    /// The client ID of the client that joined.
    pub client: Option<ClientId>,
    /// The address of the host that the client joined from, when the broker knows it.
    pub host: Option<IpAddr>,
    /// How long the member stays after its last heartbeat.
    pub session_timeout: Duration,
    /// How long the member may take to join again once a rebalance starts.
    pub rebalance_timeout: Duration,
    /// The protocols that the member speaks, in the order that it prefers them.
    pub protocols: Vec<ClassicProtocol>,
    /// The assignment that the leader gave the member in the current generation. Empty until then.
    pub assignment: Bytes,
}

impl ClassicMember {
    /// The metadata that the member sent with the protocol `name`, when it speaks it.
    pub fn metadata(&self, name: &str) -> Option<&Bytes> {
        self.protocols
            .iter()
            .find(|protocol| protocol.name == name)
            .map(|protocol| &protocol.metadata)
    }
}

/// The members of a group of the classic protocol, and its generation.
///
/// A group without members is what Kafka calls an empty group.
/// It keeps its generation and its protocol type, and has no protocol and no leader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicGroup {
    pub generation: Generation,
    pub state: ClassicGroupState,
    pub members: BTreeMap<MemberId, ClassicMember>,
    /// The protocol type that the members joined with, such as `consumer`. Empty while no member ever joined.
    pub protocol_type: String,
    /// The protocol that the group chose for its generation, from those that every member speaks.
    pub protocol: Option<String>,
    /// The member that assigns the partitions in this generation.
    pub leader: Option<MemberId>,
}

impl ClassicGroup {
    /// The member with the `group.instance.id` `instance`.
    pub fn static_member(&self, instance: &GroupInstanceId) -> Option<&MemberId> {
        self.members
            .iter()
            .find(|(_, member)| member.instance.as_ref() == Some(instance))
            .map(|(id, _)| id)
    }

    /// The longest rebalance timeout of the members: how long a rebalance of the group waits at most.
    pub fn rebalance_timeout(&self) -> Duration {
        self.members
            .values()
            .map(|member| member.rebalance_timeout)
            .max()
            .unwrap_or_default()
    }

    /// Add a member. The first member of a group without a leader leads it.
    pub fn add(&mut self, id: MemberId, member: ClassicMember) {
        if self.leader.is_none() {
            self.leader = Some(id.clone());
        }
        self.members.insert(id, member);
    }

    /// Remove a member. A leader that leaves leaves the group without one, until the next generation picks one.
    pub fn remove(&mut self, id: &MemberId) -> Option<ClassicMember> {
        if self.leader.as_ref() == Some(id) {
            self.leader = None;
        }
        self.members.remove(id)
    }

    /// Give a static member the new member ID `to`, as Kafka does when the instance joins again without its old ID.
    /// The member keeps its assignment, and leads when it led.
    pub fn replace(&mut self, from: &MemberId, to: MemberId) {
        if let Some(member) = self.members.remove(from) {
            if self.leader.as_ref() == Some(from) {
                self.leader = Some(to.clone());
            }
            self.members.insert(to, member);
        }
    }

    /// Start the next generation with the members that the group has, as Kafka does when every member joined.
    ///
    /// The generation is one higher.
    /// A group with members chooses the protocol that most members prefer among those that all of them speak,
    /// keeps its leader or makes the first member lead, and waits for the leader's assignment.
    /// A group without members has no protocol and no leader, and is stable.
    pub fn next_generation(&mut self) {
        self.generation = self.generation.next();
        for member in self.members.values_mut() {
            member.assignment = Bytes::new();
        }
        if self.members.is_empty() {
            self.protocol = None;
            self.leader = None;
            self.state = ClassicGroupState::Stable;
            return;
        }
        self.protocol = self.chosen_protocol();
        if !self
            .leader
            .as_ref()
            .is_some_and(|leader| self.members.contains_key(leader))
        {
            self.leader = self.members.keys().next().cloned();
        }
        self.state = ClassicGroupState::CompletingRebalance;
    }

    /// The protocol that the members choose: each member votes for the first protocol that it prefers among those
    /// that every member speaks. The protocol with the most votes wins, and of two with as many, the one that comes
    /// first in a vote.
    pub fn chosen_protocol(&self) -> Option<String> {
        let mut votes: Vec<(&str, usize)> = Vec::new();
        for member in self.members.values() {
            let choice = member.protocols.iter().find(|protocol| {
                self.members
                    .values()
                    .all(|other| other.metadata(&protocol.name).is_some())
            });
            if let Some(choice) = choice {
                match votes.iter_mut().find(|(name, _)| *name == choice.name) {
                    Some((_, count)) => *count += 1,
                    None => votes.push((&choice.name, 1)),
                }
            }
        }
        let most = votes.iter().map(|(_, count)| *count).max()?;
        votes
            .into_iter()
            .find(|(_, count)| *count == most)
            .map(|(name, _)| name.to_owned())
    }

    /// Store the assignments of the leader, and become stable.
    /// A member that the leader gave nothing gets an empty assignment, and an assignment for no member is dropped.
    pub fn assign(&mut self, mut assignments: BTreeMap<MemberId, Bytes>) {
        for (id, member) in &mut self.members {
            member.assignment = assignments.remove(id).unwrap_or_default();
        }
        self.state = ClassicGroupState::Stable;
    }
}

/// The partitions of topics, by the ID of each topic: what a member of the consumer protocol is assigned.
///
/// The consumer protocol names a topic by its ID, so a topic that is deleted and created again under its name is
/// another topic.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assignment(BTreeMap<TopicId, BTreeSet<PartitionNumber>>);

impl Assignment {
    /// No partition.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the assignment holds no partition.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How many partitions the assignment holds.
    pub fn len(&self) -> usize {
        self.0.values().map(BTreeSet::len).sum()
    }

    /// Whether the assignment holds `partition` of `topic`.
    pub fn contains(&self, topic: TopicId, partition: PartitionNumber) -> bool {
        self.0
            .get(&topic)
            .is_some_and(|partitions| partitions.contains(&partition))
    }

    /// Add `partition` of `topic`.
    pub fn insert(&mut self, topic: TopicId, partition: PartitionNumber) {
        self.0.entry(topic).or_default().insert(partition);
    }

    /// Remove `partition` of `topic`. A topic without partitions leaves the assignment.
    pub fn remove(&mut self, topic: TopicId, partition: PartitionNumber) {
        if let Some(partitions) = self.0.get_mut(&topic) {
            partitions.remove(&partition);
            if partitions.is_empty() {
                self.0.remove(&topic);
            }
        }
    }

    /// The topics of the assignment, each with its partitions, in the order of the topic IDs.
    pub fn topics(&self) -> impl Iterator<Item = (TopicId, &BTreeSet<PartitionNumber>)> {
        self.0.iter().map(|(topic, partitions)| (*topic, partitions))
    }

    /// Every partition of the assignment, in the order of the topic IDs and of the partition numbers.
    pub fn iter(&self) -> impl Iterator<Item = (TopicId, PartitionNumber)> + '_ {
        self.0
            .iter()
            .flat_map(|(topic, partitions)| partitions.iter().map(|partition| (*topic, *partition)))
    }
}

impl FromIterator<(TopicId, PartitionNumber)> for Assignment {
    fn from_iter<I: IntoIterator<Item = (TopicId, PartitionNumber)>>(partitions: I) -> Self {
        let mut assignment = Assignment::new();
        for (topic, partition) in partitions {
            assignment.insert(topic, partition);
        }
        assignment
    }
}

/// Where a member of the consumer protocol stands in taking its target assignment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum MemberState {
    /// The member has every partition of its target that it can have, in the epoch of the target.
    #[default]
    Stable,
    /// The member has to give up partitions first, and stays in its epoch until it says that it did.
    UnrevokedPartitions,
    /// The member is in the epoch of its target, and waits for partitions that other members still have to give up.
    UnreleasedPartitions,
}

/// A member of a group of the consumer protocol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsumerMember {
    /// The epoch of the member: the epoch of the target assignment that it last took.
    pub epoch: MemberEpoch,
    /// The epoch of the member before its last one. A member that comes with it and with no partition that it was
    /// not given was not told of its new epoch, and is not fenced.
    pub previous_epoch: MemberEpoch,
    pub state: MemberState,
    /// Whether the member is a static member that left for now, with the epoch `-2`.
    /// It keeps its place and its partitions until its instance comes back or its session ends.
    pub left_temporarily: bool,
    /// The `group.instance.id` of a static member.
    pub instance: Option<GroupInstanceId>,
    /// The `client.rack` of the member.
    pub rack: Option<String>,
    /// The client ID of the client of the member.
    pub client: Option<ClientId>,
    /// The address of the host of the client, when the broker knows it.
    pub host: Option<IpAddr>,
    /// How long the member may take to give up partitions before it is fenced.
    pub rebalance_timeout: Duration,
    /// The topics that the member subscribes to by name.
    pub subscribed_topics: BTreeSet<TopicName>,
    /// The regular expression with which the member subscribes to the topics whose names it matches.
    pub subscribed_regex: Option<String>,
    /// The assignor that the member asks for.
    pub server_assignor: Option<ConsumerAssignor>,
    /// The partitions that the member has, and was told it has.
    pub assigned: Assignment,
    /// The partitions that the member has to give up before it takes its next epoch.
    pub pending_revocation: Assignment,
    /// The epoch in which the member was given each partition that it has, or still has to give up.
    /// A commit in an epoch that the member left behind is taken for a partition that it was given by then.
    pub assignment_epochs: BTreeMap<(TopicId, PartitionNumber), MemberEpoch>,
    /// The partitions that the target assignment of the group gives the member.
    pub target: Assignment,
    /// What a member of the classic protocol joined with, or `None` for a member of the consumer protocol.
    pub classic: Option<ClassicJoin>,
}

/// What a member of the classic protocol in a group of the consumer protocol joined with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicJoin {
    /// How long the member stays after its last heartbeat.
    pub session_timeout: Duration,
    /// The protocols that the member speaks, in the order that it prefers them.
    pub protocols: Vec<ClassicProtocol>,
}

impl ConsumerMember {
    /// Whether the member speaks the classic protocol: `JoinGroup`, `SyncGroup` and `Heartbeat`.
    pub fn uses_classic_protocol(&self) -> bool {
        self.classic.is_some()
    }

    /// The epoch in which the member was given `partition` of `topic`, or `None` for a partition that it does not
    /// have and does not still have to give up.
    pub fn assigned_in(&self, topic: TopicId, partition: PartitionNumber) -> Option<MemberEpoch> {
        if self.assigned.contains(topic, partition) || self.pending_revocation.contains(topic, partition) {
            self.assignment_epochs.get(&(topic, partition)).copied()
        } else {
            None
        }
    }

    /// Whether the member has every partition of the target assignment of `epoch`, in that epoch.
    pub fn reconciled_to(&self, epoch: GroupEpoch) -> bool {
        self.state == MemberState::Stable && !self.left_temporarily && self.epoch == MemberEpoch(epoch.0)
    }
}

/// A topic that the members of a group subscribe to, as the World had it when the group took its epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscribedTopic {
    pub id: TopicId,
    pub partitions: u32,
}

/// Where a group of the consumer protocol stands, as Kafka names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConsumerGroupState {
    /// The group has no member.
    Empty,
    /// The group has an epoch that its target assignment has not taken yet.
    Assigning,
    /// A member does not have its target assignment yet.
    Reconciling,
    /// Every member has its target assignment.
    Stable,
}

impl ConsumerGroupState {
    /// The name that Kafka gives the state.
    pub fn name(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Assigning => "Assigning",
            Self::Reconciling => "Reconciling",
            Self::Stable => "Stable",
        }
    }
}

/// The members of a group of the consumer protocol, its epoch and its target assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroup {
    /// The epoch of the group. It is one higher whenever the members, their subscriptions or the partitions of the
    /// topics that they subscribe to change. A new group is at [`ConsumerGroup::FIRST_EPOCH`].
    pub epoch: GroupEpoch,
    /// The epoch of the group for which the target assignment was computed. A group without members has nothing
    /// to assign, so its target assignment is the one of its epoch: when it is new, and when its last member left.
    pub assignment_epoch: GroupEpoch,
    /// When the target assignment was computed, on the clock of the World. `None` in a group for which none was
    /// computed since it was new or since its last member left: the next one is computed at once.
    pub assigned_at: Option<Instant>,
    pub members: BTreeMap<MemberId, ConsumerMember>,
    /// The topics that the members subscribe to, by name, as the World had them when the group took its epoch.
    pub subscribed: BTreeMap<TopicName, SubscribedTopic>,
}

impl Default for ConsumerGroup {
    /// A new group, without members: at the first epoch, with the target assignment of that epoch.
    fn default() -> Self {
        Self {
            epoch: Self::FIRST_EPOCH,
            assignment_epoch: Self::FIRST_EPOCH,
            assigned_at: None,
            members: BTreeMap::new(),
            subscribed: BTreeMap::new(),
        }
    }
}

impl ConsumerGroup {
    /// The epoch of a new group, as Kafka starts one: the first member that joins brings it to the epoch after.
    pub const FIRST_EPOCH: GroupEpoch = GroupEpoch(1);

    /// Where the group stands.
    pub fn state(&self) -> ConsumerGroupState {
        if self.members.is_empty() {
            ConsumerGroupState::Empty
        } else if self.epoch > self.assignment_epoch {
            ConsumerGroupState::Assigning
        } else if self
            .members
            .values()
            .all(|member| member.reconciled_to(self.assignment_epoch))
        {
            ConsumerGroupState::Stable
        } else {
            ConsumerGroupState::Reconciling
        }
    }

    /// The member with the `group.instance.id` `instance`.
    pub fn static_member(&self, instance: &GroupInstanceId) -> Option<&MemberId> {
        self.members
            .iter()
            .find(|(_, member)| member.instance.as_ref() == Some(instance))
            .map(|(id, _)| id)
    }

    /// Whether a member has `partition` of `topic`, or still has to give it up.
    pub fn owned(&self, topic: TopicId, partition: PartitionNumber) -> bool {
        self.members.values().any(|member| {
            member.assigned.contains(topic, partition) || member.pending_revocation.contains(topic, partition)
        })
    }

    /// Whether a member of the classic protocol of `protocol_type` that speaks `protocols` may join the group, as
    /// Kafka's `supportsClassicProtocols` says: a group without members takes any protocol type with a protocol,
    /// and a group with members a member of the type `consumer` that speaks a protocol that every member of the
    /// classic protocol speaks.
    pub fn supports_classic_protocols<'a>(
        &self,
        protocol_type: &str,
        mut protocols: impl Iterator<Item = &'a str>,
    ) -> bool {
        if self.members.is_empty() {
            return !protocol_type.is_empty() && protocols.next().is_some();
        }
        protocol_type == "consumer"
            && protocols.any(|name| {
                self.members
                    .values()
                    .filter_map(|member| member.classic.as_ref())
                    .all(|classic| classic.protocols.iter().any(|protocol| protocol.name == name))
            })
    }

    /// The epoch after the current one.
    pub fn bump(&mut self) {
        self.epoch = GroupEpoch(self.epoch.0.saturating_add(1));
    }

    /// The epoch after the current one, once members left the group.
    ///
    /// As in Kafka, a group that they left empty has the target assignment of its new epoch at once: nothing is left
    /// to assign. It is as a new group then, and computes its next target assignment at once.
    pub fn bump_after_members_left(&mut self) {
        self.bump();
        if self.members.is_empty() {
            self.assignment_epoch = self.epoch;
            self.assigned_at = None;
        }
    }

    /// Whether the group computes the target assignment of its epoch at `now`, as Kafka's
    /// `maybeUpdateTargetAssignment` decides: when its target assignment is of an older epoch, and `interval` passed
    /// since that one was computed. `interval` is `group.consumer.assignment.interval.ms`, and none is waited for
    /// when it is zero.
    pub fn assignment_is_due(&self, interval: Duration, now: Instant) -> bool {
        self.epoch > self.assignment_epoch
            && self
                .assigned_at
                .is_none_or(|assigned_at| interval.is_zero() || now >= assigned_at + interval)
    }
}

/// The protocol of a group, with the members that speak it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupMembers {
    /// The classic protocol: `JoinGroup`, `SyncGroup` and `Heartbeat`.
    Classic(ClassicGroup),
    /// The consumer protocol: `ConsumerGroupHeartbeat`.
    Consumer(ConsumerGroup),
}

impl GroupMembers {
    /// How many members the group has.
    pub fn len(&self) -> usize {
        match self {
            Self::Classic(group) => group.members.len(),
            Self::Consumer(group) => group.members.len(),
        }
    }

    /// Whether the group has no member.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A consumer group of the World.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    coordinator: BrokerId,
    members: Option<GroupMembers>,
    committed: BTreeMap<TopicPartition, CommittedOffset>,
}

impl Group {
    /// An empty group, coordinated by `coordinator`.
    pub(crate) fn empty(coordinator: BrokerId) -> Self {
        Self {
            coordinator,
            members: None,
            committed: BTreeMap::new(),
        }
    }

    /// The node that coordinates the group.
    /// It stays the coordinator while it is down, and the group then has no coordinator that answers.
    pub fn coordinator(&self) -> BrokerId {
        self.coordinator
    }

    /// The protocol of the group with its members, or `None` for a group that no member ever joined.
    pub fn members(&self) -> Option<&GroupMembers> {
        self.members.as_ref()
    }

    /// The protocol of the group with its members, to change.
    pub fn members_mut(&mut self) -> &mut Option<GroupMembers> {
        &mut self.members
    }

    /// The group of the classic protocol, or `None` for a group that no member joined or that speaks the consumer protocol.
    pub fn classic(&self) -> Option<&ClassicGroup> {
        match &self.members {
            Some(GroupMembers::Classic(group)) => Some(group),
            _ => None,
        }
    }

    /// The group of the classic protocol, to change, or `None` for a group that no member joined
    /// or that speaks the consumer protocol.
    pub fn classic_mut(&mut self) -> Option<&mut ClassicGroup> {
        match &mut self.members {
            Some(GroupMembers::Classic(group)) => Some(group),
            _ => None,
        }
    }

    /// The group of the classic protocol, to change. A group that no member joined yet becomes one,
    /// and so does a group of the consumer protocol without members, as in Kafka.
    /// `None` for a group of the consumer protocol with members.
    pub fn classic_or_insert(&mut self) -> Option<&mut ClassicGroup> {
        if matches!(&self.members, Some(GroupMembers::Consumer(group)) if group.members.is_empty()) {
            self.members = None;
        }
        let members = self
            .members
            .get_or_insert_with(|| GroupMembers::Classic(ClassicGroup::default()));
        match members {
            GroupMembers::Classic(group) => Some(group),
            GroupMembers::Consumer(_) => None,
        }
    }

    /// The group of the consumer protocol, or `None` for a group that no member joined or that speaks the classic
    /// protocol.
    pub fn consumer(&self) -> Option<&ConsumerGroup> {
        match &self.members {
            Some(GroupMembers::Consumer(group)) => Some(group),
            _ => None,
        }
    }

    /// The group of the consumer protocol, to change, or `None` for a group that no member joined or that speaks
    /// the classic protocol.
    pub fn consumer_mut(&mut self) -> Option<&mut ConsumerGroup> {
        match &mut self.members {
            Some(GroupMembers::Consumer(group)) => Some(group),
            _ => None,
        }
    }

    /// The group of the consumer protocol, to change. A group that no member joined yet becomes one,
    /// and so does a group of the classic protocol without members, as in Kafka.
    /// `None` for a group of the classic protocol with members.
    pub fn consumer_or_insert(&mut self) -> Option<&mut ConsumerGroup> {
        if matches!(&self.members, Some(GroupMembers::Classic(group)) if group.members.is_empty()) {
            self.members = None;
        }
        let members = self
            .members
            .get_or_insert_with(|| GroupMembers::Consumer(ConsumerGroup::default()));
        match members {
            GroupMembers::Consumer(group) => Some(group),
            GroupMembers::Classic(_) => None,
        }
    }

    /// Delete the group, as `DeleteGroups` does: its members and its committed offsets go.
    /// It keeps its coordinator, and is no longer there for Kafka.
    pub fn delete(&mut self) {
        self.members = None;
        self.committed.clear();
    }

    /// Whether the group is there for Kafka: a member joined it once, or it committed an offset.
    /// A group that a request only named is not.
    pub fn exists(&self) -> bool {
        self.members.is_some() || !self.committed.is_empty()
    }

    /// Whether the group has a member.
    pub fn has_members(&self) -> bool {
        self.members.as_ref().is_some_and(|members| !members.is_empty())
    }

    /// The offsets that the group committed, by partition.
    pub fn committed(&self) -> &BTreeMap<TopicPartition, CommittedOffset> {
        &self.committed
    }

    /// Commit `offset` on `partition`: the offset from which the group goes on consuming it.
    pub fn commit(&mut self, partition: TopicPartition, offset: CommittedOffset) {
        self.committed.insert(partition, offset);
    }

    /// Forget the offset that the group committed on `partition`, as a commit of no offset does.
    pub fn uncommit(&mut self, partition: &TopicPartition) {
        self.committed.remove(partition);
    }

    pub(crate) fn move_to(&mut self, coordinator: BrokerId) {
        self.coordinator = coordinator;
    }

    /// Start a rebalance: tell every member of the classic protocol to join again, or give the group its next epoch.
    pub(crate) fn rebalance(&mut self) {
        match &mut self.members {
            Some(GroupMembers::Classic(group)) => group.state = ClassicGroupState::PreparingRebalance,
            Some(GroupMembers::Consumer(group)) => group.bump(),
            None => {}
        }
    }

    /// Forget the committed offsets on the partitions of `topic`.
    pub(crate) fn forget_topic(&mut self, topic: &TopicName) {
        self.committed.retain(|partition, _| partition.topic() != topic);
    }
}

/// The node that Kafka's hash of the group ID picks among `nodes`, in the order of their IDs.
///
/// Kafka takes the hash of the group ID as Java computes the hash of a string, makes it positive as its
/// `Utils.abs` does, and takes the rest after a division by the number of partitions of `__consumer_offsets`.
/// A World counts its nodes in place of those partitions.
pub(crate) fn coordinator_by_hash(group: &str, nodes: &[BrokerId]) -> Option<BrokerId> {
    let hash = group
        .encode_utf16()
        .fold(0i32, |hash, unit| hash.wrapping_mul(31).wrapping_add(i32::from(unit)));
    let positive = if hash == i32::MIN { 0 } else { hash.unsigned_abs() };
    let count = u32::try_from(nodes.len()).ok().filter(|count| *count > 0)?;
    let index = usize::try_from(positive % count).ok()?;
    nodes.get(index).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(ids: &[u16]) -> Vec<BrokerId> {
        ids.iter().copied().map(BrokerId::from).collect()
    }

    #[test]
    fn the_hash_of_a_group_is_the_hash_of_a_java_string() {
        // "payments".hashCode() is 1382682413 in Java, and 1382682413 mod 3 is 2: the third node.
        let payments = GroupId::new("payments").unwrap();
        assert_eq!(
            coordinator_by_hash(payments.as_str(), &nodes(&[1, 2, 3])),
            Some(BrokerId::from(3))
        );
        assert_eq!(
            coordinator_by_hash(payments.as_str(), &nodes(&[1])),
            Some(BrokerId::from(1))
        );
        assert_eq!(coordinator_by_hash(payments.as_str(), &[]), None);

        // "analytics-etl".hashCode() is -1345886506, which Kafka's Utils.abs makes 1345886506. Mod 3 is 1.
        let analytics = GroupId::new("analytics-etl").unwrap();
        assert_eq!(
            coordinator_by_hash(analytics.as_str(), &nodes(&[1, 2, 3])),
            Some(BrokerId::from(2))
        );
    }
}
