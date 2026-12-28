//! How a member of the consumer protocol moves toward its target assignment: Kafka's `CurrentAssignmentBuilder`.
//!
//! A member gives up the partitions that its target no longer has before it takes the next epoch,
//! and takes a partition of its target only once no other member has it or still has to give it up.

use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{Assignment, ConsumerMember, GroupEpoch, MemberEpoch, MemberState};

/// The member after it reconciles with its target assignment of `target_epoch`, as Kafka's
/// `CurrentAssignmentBuilder` computes it.
///
/// `owned` is what the member says that it has, or `None` when the heartbeat did not say.
/// `taken` says whether a member of the group has a partition, or still has to give it up.
pub(crate) fn reconcile(
    member: &ConsumerMember,
    target_epoch: GroupEpoch,
    owned: Option<&Assignment>,
    taken: impl Fn(TopicId, PartitionNumber) -> bool,
) -> ConsumerMember {
    let target_epoch = MemberEpoch(target_epoch.0);
    match member.state {
        MemberState::Stable if member.epoch == target_epoch => member.clone(),
        MemberState::Stable | MemberState::UnreleasedPartitions => next_assignment(member, target_epoch, owned, taken),
        MemberState::UnrevokedPartitions => {
            if owns_any(owned, &member.pending_revocation) {
                return member.clone();
            }
            // The member gave up what it had to. It moves on from the epoch that it is in, and stays in that one
            // while its target has more for it to give up.
            next_assignment(member, target_epoch, owned, taken)
        }
    }
}

/// Kafka's `computeNextAssignment`, from the epoch that the member is in.
fn next_assignment(
    member: &ConsumerMember,
    target_epoch: MemberEpoch,
    owned: Option<&Assignment>,
    taken: impl Fn(TopicId, PartitionNumber) -> bool,
) -> ConsumerMember {
    let mut assigned = Assignment::new();
    let mut pending_revocation = Assignment::new();
    for (topic, partition) in member.assigned.iter() {
        if member.target.contains(topic, partition) {
            assigned.insert(topic, partition);
        } else {
            pending_revocation.insert(topic, partition);
        }
    }
    let mut pending_assignment = Assignment::new();
    let mut unreleased = false;
    for (topic, partition) in member.target.iter() {
        if assigned.contains(topic, partition) {
            continue;
        }
        if taken(topic, partition) {
            unreleased = true;
        } else {
            pending_assignment.insert(topic, partition);
        }
    }

    let mut next = member.clone();
    next.previous_epoch = member.epoch;
    if !pending_revocation.is_empty() && owns_any(owned, &pending_revocation) {
        // The member gives up partitions first, and stays in its epoch until it says that it did.
        // It was given each of them, and each that it keeps, in the epoch that it was given it in.
        next.state = MemberState::UnrevokedPartitions;
        next.assigned = assigned;
        next.pending_revocation = pending_revocation;
        return next;
    }
    // The member keeps a partition from the epoch that it was given it in, and is given a new one in the epoch of
    // the target.
    next.assignment_epochs
        .retain(|(topic, partition), _| assigned.contains(*topic, *partition));
    for (topic, partition) in pending_assignment.iter() {
        assigned.insert(topic, partition);
        next.assignment_epochs.insert((topic, partition), target_epoch);
    }
    next.state = if unreleased {
        MemberState::UnreleasedPartitions
    } else {
        MemberState::Stable
    };
    next.epoch = target_epoch;
    next.assigned = assigned;
    next.pending_revocation = Assignment::new();
    next
}

/// Whether the member still has one of `partitions`, as it says. A member that did not say still has them.
pub(crate) fn owns_any(owned: Option<&Assignment>, partitions: &Assignment) -> bool {
    owned.is_none_or(|owned| {
        partitions
            .iter()
            .any(|(topic, partition)| owned.contains(topic, partition))
    })
}
