//! What every call of the log asks of the World first: the topic a request names, and the partition that the node leads.

use gaslightmq_clock::{Instant, UtcInstant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{Partition, World};

/// The number that Kafka writes for "no offset", "no timestamp" and "no epoch".
pub(crate) const NONE: i64 = -1;

/// The code of `error` on the wire.
pub(crate) fn code(error: ErrorCode) -> i16 {
    ErrorCode::to_wire(Some(error))
}

/// The topic of the World with this name, or `None` when the World has none.
pub(crate) fn topic_named(world: &World, name: &str) -> Option<TopicName> {
    TopicName::new(name).ok().filter(|name| world.topic(name).is_some())
}

/// The topic of the World with this ID, or `None` when the World has none.
pub(crate) fn topic_with_id(world: &World, id: &[u8; 16]) -> Option<TopicName> {
    world
        .topics()
        .iter()
        .find(|(_, topic)| topic.id().as_bytes() == id)
        .map(|(name, _)| name.clone())
}

/// The partition `partition` of `topic`, or `None` when the number is no partition number.
pub(crate) fn partition_of(topic: &TopicName, partition: i32) -> Option<TopicPartition> {
    PartitionNumber::try_from(partition)
        .ok()
        .map(|number| topic.partition(number))
}

/// The partition, when `node` leads it under the epoch that the client knows, as a broker of Kafka checks:
///
/// - a partition that the World does not have is `UNKNOWN_TOPIC_OR_PARTITION`;
/// - a node that holds no replica of it, or does not lead it, is `NOT_LEADER_OR_FOLLOWER`;
/// - an epoch that the client knows, older than that of the partition, is `FENCED_LEADER_EPOCH`, and a newer one is
///   `UNKNOWN_LEADER_EPOCH`. A client that knows no epoch sends `-1`, and is not checked.
pub(crate) fn led_by<'w>(
    world: &'w World,
    node: BrokerId,
    partition: &TopicPartition,
    known_epoch: i32,
) -> Result<&'w Partition, ErrorCode> {
    let found = world
        .partition(partition)
        .ok_or(ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)?;
    if !found.replicas().contains(&node) {
        return Err(ErrorCode::NOT_LEADER_OR_FOLLOWER);
    }
    if let Ok(Some(known)) = LeaderEpoch::from_wire(known_epoch) {
        if known < found.leader_epoch() {
            return Err(ErrorCode::FENCED_LEADER_EPOCH);
        }
        if known > found.leader_epoch() {
            return Err(ErrorCode::UNKNOWN_LEADER_EPOCH);
        }
    }
    if found.leader() != Some(node) {
        return Err(ErrorCode::NOT_LEADER_OR_FOLLOWER);
    }
    Ok(found)
}

/// The partition, when `node` reads it for a consumer: as its leader, or, when `followers_serve`, as a replica that is
/// in sync with it.
///
/// A broker of Kafka serves the Fetch of a consumer from its own copy of the log, whether it leads the partition or
/// follows it, from the version of Fetch in which a consumer may read from the closest replica (KIP-392): its
/// `KafkaApis.handleFetchRequest` gives such a Fetch the metadata of its client, and a Fetch with it is not for the
/// leader alone (`FetchParams.fetchOnlyLeader`). The epoch that the client knows is checked first, on a follower as
/// on the leader.
///
/// A World holds one log for a partition, which is what the leader and every replica in sync with it hold. It cannot
/// tell what a replica that fell behind holds, so such a replica refuses as a node that does not lead, and the
/// consumer turns to the leader.
pub(crate) fn read_by<'w>(
    world: &'w World,
    node: BrokerId,
    partition: &TopicPartition,
    known_epoch: i32,
    followers_serve: bool,
) -> Result<&'w Partition, ErrorCode> {
    match led_by(world, node, partition, known_epoch) {
        Err(ErrorCode::NOT_LEADER_OR_FOLLOWER) if followers_serve => world
            .partition(partition)
            .filter(|found| found.in_sync_replicas().contains(&node))
            .ok_or(ErrorCode::NOT_LEADER_OR_FOLLOWER),
        answer => answer,
    }
}

/// The leader and its epoch, as an answer names the current leader of a partition: `-1` for each that is not there.
pub(crate) fn current_leader(world: &World, partition: &TopicPartition) -> (i32, i32) {
    world.partition(partition).map_or((-1, -1), |found| {
        let leader = BrokerId::to_wire(found.leader());
        let epoch = if found.leader().is_some() {
            i32::from(found.leader_epoch())
        } else {
            -1
        };
        (leader, epoch)
    })
}

/// The epoch that the record at `offset` was written under, as Kafka's cache of leader epochs says:
/// the last epoch that starts at or before it.
pub(crate) fn epoch_for_offset(partition: &Partition, offset: Offset) -> Option<LeaderEpoch> {
    partition
        .leader_epochs()
        .iter()
        .rev()
        .find(|start| start.start_offset <= offset)
        .map(|start| start.epoch)
}

/// The end of `requested` in the log, as Kafka's cache of leader epochs answers `OffsetForLeaderEpoch`:
/// the epoch at or before `requested` that the log knows, and the offset at which the next epoch starts.
///
/// The current epoch ends at the end of the log. An epoch older than every epoch the log knows ends where the oldest
/// starts. `None` for no epoch, and for one newer than the current epoch.
pub(crate) fn end_of_epoch(partition: &Partition, requested: LeaderEpoch) -> Option<(LeaderEpoch, Offset)> {
    let epochs = partition.leader_epochs();
    if epochs.last().is_some_and(|last| last.epoch == requested) {
        return Some((requested, partition.log().high_watermark()));
    }
    let higher = epochs.iter().find(|start| start.epoch > requested)?;
    let floor = epochs.iter().rev().find(|start| start.epoch <= requested);
    Some((floor.map_or(requested, |start| start.epoch), higher.start_offset))
}

/// The time of `at` on the clock of the World, which starts at the start of the World.
pub(crate) fn utc_at(world: &World, at: Instant) -> UtcInstant {
    let since_start = u64::try_from(at.duration_since(Instant::ZERO).as_millis()).unwrap_or(u64::MAX);
    UtcInstant::new(world.started_at().unix_millis().saturating_add(since_start)).unwrap_or(UtcInstant::LAST)
}
