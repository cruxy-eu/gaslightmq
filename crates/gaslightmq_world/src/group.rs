//! Consumer groups: their coordinator, their members and their committed offsets.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::Duration;

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;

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
        self.protocol = self.choose_protocol();
        if !self
            .leader
            .as_ref()
            .is_some_and(|leader| self.members.contains_key(leader))
        {
            self.leader = self.members.keys().next().cloned();
        }
        self.state = ClassicGroupState::CompletingRebalance;
    }

    /// Each member votes for the first protocol that it prefers among those that every member speaks.
    /// The protocol with the most votes wins, and of two with as many, the one that comes first in a vote.
    fn choose_protocol(&self) -> Option<String> {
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

/// A member of a group of the consumer protocol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsumerMember {
    /// The group epoch that the member took with its last heartbeat.
    pub epoch: MemberEpoch,
    /// The partitions that the member consumes.
    pub assignment: Vec<TopicPartition>,
}

/// The members of a group of the consumer protocol, and its epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsumerGroup {
    pub epoch: GroupEpoch,
    pub members: BTreeMap<MemberId, ConsumerMember>,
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

    /// The group of the classic protocol, to change. A group that no member joined yet becomes one.
    /// `None` for a group of the consumer protocol.
    pub fn classic_or_insert(&mut self) -> Option<&mut ClassicGroup> {
        let members = self
            .members
            .get_or_insert_with(|| GroupMembers::Classic(ClassicGroup::default()));
        match members {
            GroupMembers::Classic(group) => Some(group),
            GroupMembers::Consumer(_) => None,
        }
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
            Some(GroupMembers::Consumer(group)) => group.epoch = GroupEpoch(group.epoch.0.saturating_add(1)),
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
pub(crate) fn coordinator_by_hash(group: &GroupId, nodes: &[BrokerId]) -> Option<BrokerId> {
    let hash = group
        .as_str()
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
            coordinator_by_hash(&payments, &nodes(&[1, 2, 3])),
            Some(BrokerId::from(3))
        );
        assert_eq!(coordinator_by_hash(&payments, &nodes(&[1])), Some(BrokerId::from(1)));
        assert_eq!(coordinator_by_hash(&payments, &[]), None);

        // "analytics-etl".hashCode() is -1345886506, which Kafka's Utils.abs makes 1345886506. Mod 3 is 1.
        let analytics = GroupId::new("analytics-etl").unwrap();
        assert_eq!(
            coordinator_by_hash(&analytics, &nodes(&[1, 2, 3])),
            Some(BrokerId::from(2))
        );
    }
}
