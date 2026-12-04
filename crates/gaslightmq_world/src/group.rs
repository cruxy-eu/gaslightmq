//! Consumer groups: their coordinator, their members and their committed offsets.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;

/// A generation of a group of the classic protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation(pub u32);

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

/// A member of a group of the classic protocol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicMember {
    /// The `group.instance.id` of a static member.
    pub instance: Option<GroupInstanceId>,
}

/// The members of a group of the classic protocol, and its generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClassicGroup {
    pub generation: Generation,
    pub state: ClassicGroupState,
    pub members: BTreeMap<MemberId, ClassicMember>,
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
    committed: BTreeMap<TopicPartition, Offset>,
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

    /// Whether the group has a member.
    pub fn has_members(&self) -> bool {
        self.members.as_ref().is_some_and(|members| !members.is_empty())
    }

    /// The offsets that the group committed, by partition.
    pub fn committed(&self) -> &BTreeMap<TopicPartition, Offset> {
        &self.committed
    }

    /// The offsets that the group committed, to change.
    pub fn committed_mut(&mut self) -> &mut BTreeMap<TopicPartition, Offset> {
        &mut self.committed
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
