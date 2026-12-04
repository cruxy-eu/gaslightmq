//! The assignors of the consumer protocol that a broker of Kafka has built in: `uniform` and `range`.
//!
//! Both give each member only partitions of topics that it subscribes to, and both are sticky:
//! a member keeps the partitions of its last target that it may keep, so that few partitions move.
//! Both decide in the order of the member IDs, the topic names and the partition numbers, so the same group gets the
//! same assignment in every run.

use std::collections::{BTreeMap, BTreeSet};

use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{Assignment, ConsumerAssignor, ConsumerMember, SubscribedTopic};

use crate::consumer::member_topics;

/// A partition of a topic, by its name, in the order in which the assignors hand partitions out.
type Slot = (TopicName, PartitionNumber);

/// The target assignment of every member of a group, by `assignor`, over the topics that the members subscribe to.
pub(crate) fn assign(
    assignor: ConsumerAssignor,
    members: &BTreeMap<MemberId, ConsumerMember>,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> BTreeMap<MemberId, Assignment> {
    let names: BTreeMap<TopicId, &TopicName> = topics.iter().map(|(name, topic)| (topic.id, name)).collect();
    let inputs: Vec<Input> = members
        .iter()
        .map(|(id, member)| {
            let subscribed = member_topics(member, topics);
            let previous = member
                .target
                .iter()
                .filter_map(|(topic, partition)| {
                    let name = *names.get(&topic)?;
                    let known = topics.get(name)?;
                    (partition.value() < known.partitions && subscribed.contains(name))
                        .then(|| (name.clone(), partition))
                })
                .collect();
            Input {
                id: id.clone(),
                subscribed,
                previous,
            }
        })
        .collect();
    let held = match assignor {
        ConsumerAssignor::Uniform => uniform(&inputs, topics),
        ConsumerAssignor::Range => range(&inputs, topics),
    };
    held.into_iter()
        .map(|(id, slots)| {
            let assignment = slots
                .into_iter()
                .filter_map(|(name, partition)| topics.get(&name).map(|topic| (topic.id, partition)))
                .collect();
            (id, assignment)
        })
        .collect()
}

/// What an assignor knows of a member: the topics that it subscribes to, and the partitions of its last target that
/// it may keep.
struct Input {
    id: MemberId,
    subscribed: BTreeSet<TopicName>,
    previous: BTreeSet<Slot>,
}

/// Every partition of `topic`.
fn partitions_of(topic: &SubscribedTopic) -> impl Iterator<Item = PartitionNumber> {
    (0..topic.partitions).filter_map(|partition| PartitionNumber::try_from(partition).ok())
}

/// `uniform`: every member gets as many partitions as every other member that could take them, give or take one.
///
/// Each member keeps the partitions of its last target. Every other partition goes to the member with the fewest
/// partitions that subscribes to its topic. Then, while a member has two partitions more than another that could
/// take one of them, the last of those moves.
fn uniform(inputs: &[Input], topics: &BTreeMap<TopicName, SubscribedTopic>) -> BTreeMap<MemberId, BTreeSet<Slot>> {
    let mut held: BTreeMap<MemberId, BTreeSet<Slot>> =
        inputs.iter().map(|input| (input.id.clone(), BTreeSet::new())).collect();
    let mut taken: BTreeSet<Slot> = BTreeSet::new();
    for input in inputs {
        for slot in &input.previous {
            if taken.insert(slot.clone())
                && let Some(slots) = held.get_mut(&input.id)
            {
                slots.insert(slot.clone());
            }
        }
    }
    for (name, topic) in topics {
        for partition in partitions_of(topic) {
            let slot = (name.clone(), partition);
            if taken.contains(&slot) {
                continue;
            }
            let fewest = inputs
                .iter()
                .filter(|input| input.subscribed.contains(name))
                .min_by_key(|input| (held.get(&input.id).map_or(0, BTreeSet::len), input.id.clone()));
            if let Some(input) = fewest
                && let Some(slots) = held.get_mut(&input.id)
            {
                slots.insert(slot.clone());
                taken.insert(slot);
            }
        }
    }
    while let Some((from, to, slot)) = next_move(inputs, &held) {
        if let Some(slots) = held.get_mut(&from) {
            slots.remove(&slot);
        }
        if let Some(slots) = held.get_mut(&to) {
            slots.insert(slot);
        }
    }
    held
}

/// The partition that moves next, to balance the members: from the member with the most partitions to the member
/// with the fewest that subscribes to its topic, when the first has at least two more.
fn next_move(inputs: &[Input], held: &BTreeMap<MemberId, BTreeSet<Slot>>) -> Option<(MemberId, MemberId, Slot)> {
    let count = |id: &MemberId| held.get(id).map_or(0, BTreeSet::len);
    let mut donors: Vec<&Input> = inputs.iter().collect();
    donors.sort_by(|a, b| count(&b.id).cmp(&count(&a.id)).then_with(|| a.id.cmp(&b.id)));
    let mut receivers: Vec<&Input> = inputs.iter().collect();
    receivers.sort_by(|a, b| count(&a.id).cmp(&count(&b.id)).then_with(|| a.id.cmp(&b.id)));
    for donor in &donors {
        for receiver in &receivers {
            if count(&donor.id) < count(&receiver.id) + 2 {
                break;
            }
            let slot = held
                .get(&donor.id)
                .and_then(|slots| slots.iter().rev().find(|(name, _)| receiver.subscribed.contains(name)));
            if let Some(slot) = slot {
                return Some((donor.id.clone(), receiver.id.clone(), slot.clone()));
            }
        }
    }
    None
}

/// `range`: for each topic, the members that subscribe to it get ranges of its partitions, in the order of their
/// member IDs. Of `n` partitions and `m` members, each member gets `n / m`, and the first `n % m` one more.
///
/// Each member keeps the partitions of its last target that its share allows, and the others fill the shares in the
/// order of the partitions.
fn range(inputs: &[Input], topics: &BTreeMap<TopicName, SubscribedTopic>) -> BTreeMap<MemberId, BTreeSet<Slot>> {
    let mut held: BTreeMap<MemberId, BTreeSet<Slot>> =
        inputs.iter().map(|input| (input.id.clone(), BTreeSet::new())).collect();
    for (name, topic) in topics {
        let subscribers: Vec<&Input> = inputs.iter().filter(|input| input.subscribed.contains(name)).collect();
        let Ok(count) = u32::try_from(subscribers.len()) else {
            continue;
        };
        if count == 0 {
            continue;
        }
        let share = |index: usize| {
            let extra = u32::try_from(index).is_ok_and(|index| index < topic.partitions % count);
            topic.partitions / count + u32::from(extra)
        };
        let mut taken: BTreeSet<PartitionNumber> = BTreeSet::new();
        let mut got: Vec<u32> = vec![0; subscribers.len()];
        for (index, input) in subscribers.iter().enumerate() {
            let kept = input
                .previous
                .iter()
                .filter(|(topic_name, _)| topic_name == name)
                .map(|(_, partition)| *partition);
            for partition in kept {
                if got[index] < share(index)
                    && taken.insert(partition)
                    && let Some(slots) = held.get_mut(&input.id)
                {
                    slots.insert((name.clone(), partition));
                    got[index] += 1;
                }
            }
        }
        let mut free = partitions_of(topic).filter(|partition| !taken.contains(partition));
        for (index, input) in subscribers.iter().enumerate() {
            while got[index] < share(index) {
                let Some(partition) = free.next() else { break };
                if let Some(slots) = held.get_mut(&input.id) {
                    slots.insert((name.clone(), partition));
                }
                got[index] += 1;
            }
        }
    }
    held
}

#[cfg(test)]
mod tests {
    use gaslightmq_world::ConsumerMember;

    use super::*;

    fn topic(id: u8, partitions: u32) -> SubscribedTopic {
        SubscribedTopic {
            id: TopicId::new([id; 16]).expect("a topic ID that is not zero"),
            partitions,
        }
    }

    fn subscriber(topics: &[&str]) -> ConsumerMember {
        ConsumerMember {
            subscribed_topics: topics
                .iter()
                .map(|name| TopicName::new(*name).expect("a topic name"))
                .collect(),
            ..ConsumerMember::default()
        }
    }

    fn member(id: &str) -> MemberId {
        MemberId::new(id).expect("a member ID")
    }

    fn partitions(assignment: &Assignment) -> Vec<u32> {
        assignment.iter().map(|(_, partition)| partition.value()).collect()
    }

    #[test]
    fn uniform_balances_and_keeps_what_a_member_had() {
        let orders = TopicName::new("orders").expect("a topic name");
        let topics = BTreeMap::from([(orders, topic(1, 6))]);
        let mut members = BTreeMap::from([(member("a"), subscriber(&["orders"]))]);

        let first = assign(ConsumerAssignor::Uniform, &members, &topics);
        assert_eq!(partitions(&first[&member("a")]), [0, 1, 2, 3, 4, 5]);

        if let Some(a) = members.get_mut(&member("a")) {
            a.target = first[&member("a")].clone();
        }
        members.insert(member("b"), subscriber(&["orders"]));
        let second = assign(ConsumerAssignor::Uniform, &members, &topics);
        assert_eq!(partitions(&second[&member("a")]), [0, 1, 2]);
        assert_eq!(partitions(&second[&member("b")]), [3, 4, 5]);
    }

    #[test]
    fn uniform_gives_a_partition_only_to_a_member_that_subscribes_to_its_topic() {
        let orders = TopicName::new("orders").expect("a topic name");
        let refunds = TopicName::new("refunds").expect("a topic name");
        let topics = BTreeMap::from([(orders, topic(1, 4)), (refunds, topic(2, 2))]);
        let members = BTreeMap::from([
            (member("a"), subscriber(&["orders", "refunds"])),
            (member("b"), subscriber(&["orders"])),
        ]);

        let target = assign(ConsumerAssignor::Uniform, &members, &topics);
        assert_eq!(target[&member("a")].len(), 3);
        assert_eq!(target[&member("b")].len(), 3);
        let refunds_id = TopicId::new([2; 16]).expect("a topic ID");
        assert!(target[&member("b")].iter().all(|(topic, _)| topic != refunds_id));
    }

    #[test]
    fn range_hands_out_ranges_in_the_order_of_the_members() {
        let orders = TopicName::new("orders").expect("a topic name");
        let topics = BTreeMap::from([(orders, topic(1, 5))]);
        let members = BTreeMap::from([
            (member("a"), subscriber(&["orders"])),
            (member("b"), subscriber(&["orders"])),
        ]);

        let target = assign(ConsumerAssignor::Range, &members, &topics);
        assert_eq!(partitions(&target[&member("a")]), [0, 1, 2]);
        assert_eq!(partitions(&target[&member("b")]), [3, 4]);
    }
}
