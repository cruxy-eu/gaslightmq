//! The consumer protocol that a member of the classic protocol embeds in its `JoinGroup` and its `SyncGroup`:
//! its subscription and its assignment, as Kafka's `ConsumerProtocol` reads and writes them.
//!
//! Each starts with its version, and the fields of that version follow.

use std::collections::BTreeMap;

use bytes::{Buf, Bytes, BytesMut};
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::consumer_protocol_assignment::TopicPartition as AssignedTopic;
use gaslightmq_wire::messages::{ConsumerProtocolAssignment, ConsumerProtocolSubscription, TopicName as WireTopicName};
use gaslightmq_wire::protocol::{Decodable, Encodable};
use gaslightmq_world::{Assignment, SubscribedTopic};

use crate::response::text;

/// The highest version of the subscription and of the assignment that Kafka reads and writes.
const HIGHEST_VERSION: i16 = 3;

/// The version at the start of embedded bytes, as Kafka's `deserializeVersion` reads it.
///
/// # Errors
///
/// Why the bytes hold no version, as text.
pub(crate) fn version(bytes: &[u8]) -> Result<i16, String> {
    let mut buffer = bytes;
    if buffer.remaining() < 2 {
        return Err("Buffer underflow while parsing consumer protocol's header".to_owned());
    }
    let version = buffer.get_i16();
    if version < 0 {
        return Err(format!("Unsupported version: {version}"));
    }
    Ok(version)
}

/// The subscription that a member embeds in a protocol of its `JoinGroup`. A version that Kafka does not know yet is
/// read as the highest that it knows.
///
/// # Errors
///
/// Why the bytes hold no subscription, as text.
pub(crate) fn subscription(metadata: &Bytes) -> Result<ConsumerProtocolSubscription, String> {
    let version = version(metadata)?;
    let mut body = metadata.slice(2..);
    ConsumerProtocolSubscription::decode(&mut body, version.min(HIGHEST_VERSION)).map_err(|error| error.to_string())
}

/// The partitions of an assignment that a `SyncGroup` carries, by topic name.
///
/// # Errors
///
/// Why the bytes hold no assignment, as text.
pub(crate) fn assignment(bytes: &Bytes) -> Result<ConsumerProtocolAssignment, String> {
    let version = version(bytes)?;
    let mut body = bytes.slice(2..);
    ConsumerProtocolAssignment::decode(&mut body, version.min(HIGHEST_VERSION)).map_err(|error| error.to_string())
}

/// `assignment` as a `SyncGroup` carries it, at `version`, with the names of its topics.
/// A topic that the World no longer has is left out.
pub(crate) fn encode_assignment(
    assignment: &Assignment,
    version: i16,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> Bytes {
    let names: BTreeMap<TopicId, &TopicName> = topics.iter().map(|(name, topic)| (topic.id, name)).collect();
    let assigned = assignment
        .topics()
        .filter_map(|(topic, partitions)| {
            let name = names.get(&topic)?;
            Some(
                AssignedTopic::default()
                    .with_topic(WireTopicName(text(name.as_str())))
                    .with_partitions(partitions.iter().map(|partition| i32::from(*partition)).collect()),
            )
        })
        .collect();
    let version = version.clamp(0, HIGHEST_VERSION);
    let mut buffer = BytesMut::new();
    buffer.extend_from_slice(&version.to_be_bytes());
    // An assignment of topics and partitions always encodes.
    let _ = ConsumerProtocolAssignment::default()
        .with_assigned_partitions(assigned)
        .encode(&mut buffer, version);
    buffer.freeze()
}

/// Partitions by topic name, as the World names those topics: a topic that it does not have is left out.
pub(crate) fn by_id<'a>(
    partitions: impl Iterator<Item = (&'a str, &'a [i32])>,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> Assignment {
    partitions
        .filter_map(|(name, partitions)| {
            let topic = TopicName::new(name).ok().and_then(|name| topics.get(&name))?;
            Some((topic.id, partitions))
        })
        .flat_map(|(id, partitions)| {
            partitions.iter().filter_map(move |partition| {
                PartitionNumber::try_from(*partition)
                    .ok()
                    .map(|partition| (id, partition))
            })
        })
        .collect()
}

/// The partitions of an assignment, by topic ID.
pub(crate) fn assigned_partitions(
    assignment: &ConsumerProtocolAssignment,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> Assignment {
    by_id(
        assignment
            .assigned_partitions
            .iter()
            .map(|topic| (topic.topic.as_str(), topic.partitions.as_slice())),
        topics,
    )
}

/// The partitions that a subscription says that the member owns, by topic ID.
pub(crate) fn owned_partitions(
    subscription: &ConsumerProtocolSubscription,
    topics: &BTreeMap<TopicName, SubscribedTopic>,
) -> Assignment {
    by_id(
        subscription
            .owned_partitions
            .iter()
            .map(|topic| (topic.topic.as_str(), topic.partitions.as_slice())),
        topics,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_assignment_reads_back_as_it_was_written() {
        let orders = TopicName::new("orders").expect("a topic name");
        let id = TopicId::new([1; 16]).expect("a topic ID");
        let topics = BTreeMap::from([(orders, SubscribedTopic { id, partitions: 4 })]);
        let written: Assignment = [0, 2]
            .into_iter()
            .map(|partition| (id, PartitionNumber::try_from(partition).expect("a partition")))
            .collect();

        let bytes = encode_assignment(&written, 1, &topics);
        assert_eq!(version(&bytes), Ok(1));
        let read = assignment(&bytes).expect("an assignment");
        assert_eq!(assigned_partitions(&read, &topics), written);
    }

    #[test]
    fn bytes_without_a_version_are_malformed() {
        assert!(assignment(&Bytes::new()).is_err());
    }
}
