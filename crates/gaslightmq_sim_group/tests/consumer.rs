//! The consumer group protocol, driven by hand on a virtual clock.
//!
//! The members make up their member IDs and send version 1, as a consumer of Kafka 4 does.

use gaslightmq_clock::{Duration, Instant};
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::{Arrived, GroupCoordinator};
use gaslightmq_wire::messages::consumer_group_heartbeat_request::TopicPartitions;
use gaslightmq_wire::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, DeleteGroupsRequest,
    GroupId as WireGroupId, JoinGroupRequest, OffsetCommitRequest, OffsetCommitResponse, TopicName as WireTopicName,
    join_group_request::JoinGroupRequestProtocol,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::{
    ClusterConfigs, ConsumerGroup, ConsumerGroupState, Group, GroupEpoch, MemberEpoch, MigrationPolicy, TopicStart,
    World, WorldStart,
};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const HEARTBEAT_VERSION: i16 = 1;
const DESCRIBE_VERSION: i16 = 1;
const DELETE_VERSION: i16 = 2;
const COMMIT_VERSION: i16 = 9;
/// The member IDs that the consumers make up, as Kafka's `Uuid.toString` writes them.
const FIRST_MEMBER: &str = "Zm9vYmFyYmF6cXV4MTIzNA";
const SECOND_MEMBER: &str = "cXV4YmF6YmFyZm9vNDMyMQ";
const THIRD_MEMBER: &str = "YmF6cXV4Zm9vYmFyNTY3OA";
const FOURTH_MEMBER: &str = "YmFyZm9vcXV4YmF6ODc2NQ";
/// The `client.id` of the consumers of the group `payments`.
const PAYMENTS_CONSUMER: &str = "consumer-payments-1";
/// `max.poll.interval.ms` of the consumers: how long a member may take to give up partitions.
const REBALANCE_TIMEOUT: Duration = Duration::from_secs(300);
/// `group.consumer.session.timeout.ms` of a World that sets none.
const SESSION_TIMEOUT: Duration = Duration::from_secs(45);
/// `group.consumer.heartbeat.interval.ms` of a World that sets none.
const HEARTBEAT_INTERVAL_MS: i32 = 5_000;
/// `group.consumer.assignment.interval.ms` of a World that sets none: how long after it computed a target assignment
/// a group computes the next one.
const ASSIGNMENT_INTERVAL: Duration = Duration::from_secs(1);
const ORDERS_ID: [u8; 16] = [1; 16];
const ORDERS_PARTITIONS: u32 = 4;
/// The `group.instance.id` of a static member.
const STATIC_INSTANCE: &str = "payments-host-a";
/// The epoch of a member that says it is in its group, and the one with which a member leaves.
const IN_THE_GROUP: i32 = 1;
const LEAVING: i32 = -1;
/// The epochs of the group `payments`: a new group of Kafka is at epoch 1, its first member brings it to the next
/// one, and each member that joins after it to the one after.
const NEW_GROUP: i32 = 1;
const WITH_ONE_MEMBER: i32 = 2;
const WITH_TWO_MEMBERS: i32 = 3;
const WITH_FOUR_MEMBERS: i32 = 5;
/// The offsets that a member commits: one that the coordinator takes, and one that it refuses.
const TAKEN_OFFSET: i64 = 42;
const REFUSED_OFFSET: i64 = 43;
/// The operations that Kafka allows on a group of a cluster without an authorizer, as the bits of `READ`, `DELETE`,
/// `DESCRIBE`, `DESCRIBE_CONFIGS` and `ALTER_CONFIGS`, and what an answer writes where it tells none.
const EVERY_GROUP_OPERATION: i32 = (1 << 3) | (1 << 6) | (1 << 8) | (1 << 10) | (1 << 11);
const NO_OPERATIONS_TOLD: i32 = i32::MIN;

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

fn payments_group() -> WireGroupId {
    WireGroupId(StrBytes::from_static_str("payments"))
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

/// A World of one node with the topic `orders`.
fn orders_world() -> anyhow::Result<World> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    Ok(World::new(WorldStart::new(CLUSTER).with_topic(orders))?)
}

fn arrived_at(at: Instant) -> anyhow::Result<Arrived> {
    Ok(Arrived {
        node: BrokerId::from(1),
        version: HEARTBEAT_VERSION,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at,
    })
}

fn seconds(seconds: u64) -> Instant {
    Instant::ZERO + Duration::from_secs(seconds)
}

/// The first heartbeat of a member that subscribes to `orders`: the epoch 0, and every field.
fn join(member: &str) -> ConsumerGroupHeartbeatRequest {
    ConsumerGroupHeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_member_id(text(member))
        .with_member_epoch(0)
        .with_rebalance_timeout_ms(millis(REBALANCE_TIMEOUT))
        .with_subscribed_topic_names(Some(vec![WireTopicName(StrBytes::from_static_str("orders"))]))
        .with_topic_partitions(Some(Vec::new()))
}

/// A heartbeat in `epoch` that says that the member has `owned` of `orders`, and nothing else that changed.
fn beat(member: &str, epoch: i32, owned: &[i32]) -> anyhow::Result<ConsumerGroupHeartbeatRequest> {
    let topics = if owned.is_empty() {
        Vec::new()
    } else {
        vec![
            TopicPartitions::default()
                .with_topic_id(ORDERS_ID.to_vec().try_into()?)
                .with_partitions(owned.to_vec()),
        ]
    };
    Ok(ConsumerGroupHeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_member_id(text(member))
        .with_member_epoch(epoch)
        .with_rebalance_timeout_ms(-1)
        .with_topic_partitions(Some(topics)))
}

/// The partitions of `orders` that an answer assigns, or `None` when it assigns nothing new.
fn assigned(response: &ConsumerGroupHeartbeatResponse) -> Option<Vec<i32>> {
    response.assignment.as_ref().map(|assignment| {
        assignment
            .topic_partitions
            .iter()
            .filter(|topic| topic.topic_id.as_bytes() == &ORDERS_ID)
            .flat_map(|topic| topic.partitions.clone())
            .collect()
    })
}

fn consumer_group(world: &World) -> anyhow::Result<ConsumerGroup> {
    world
        .group(&GroupId::new("payments")?)
        .and_then(|group| group.consumer())
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("payments is a group of the consumer protocol"))
}

#[test]
fn one_member_joins_and_gets_every_partition() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();

    let joined = coordinator.consumer_group_heartbeat(&mut world, &arrived_at(Instant::ZERO)?, &join(FIRST_MEMBER));

    let response = joined.response;
    assert_eq!(response.error_code, ErrorCode::to_wire(None), "{response:?}");
    assert_eq!(response.member_id.as_deref(), Some(FIRST_MEMBER));
    // A new group of Kafka is at epoch 1, and its first member brings it to the next one.
    assert_eq!(response.member_epoch, 2);
    assert_eq!(response.heartbeat_interval_ms, HEARTBEAT_INTERVAL_MS);
    assert_eq!(assigned(&response), Some(vec![0, 1, 2, 3]));
    assert!(joined.settled.groups_changed);

    let group = consumer_group(&world)?;
    assert_eq!(group.epoch, GroupEpoch(2));
    assert_eq!(group.assignment_epoch, GroupEpoch(2));
    assert_eq!(group.state(), ConsumerGroupState::Stable);
    assert_eq!(coordinator.waits_until(), Some(Instant::ZERO + SESSION_TIMEOUT));
    Ok(())
}

#[test]
fn a_member_gives_up_partitions_before_another_takes_them() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let mut heartbeat = |world: &mut World, at: u64, request: &ConsumerGroupHeartbeatRequest| {
        let response = coordinator
            .consumer_group_heartbeat(world, &arrived_at(seconds(at))?, request)
            .response;
        assert_eq!(response.error_code, ErrorCode::to_wire(None), "{response:?}");
        anyhow::Ok(response)
    };
    heartbeat(&mut world, 0, &join(FIRST_MEMBER))?;

    // The second member joins a second later, when `group.consumer.assignment.interval.ms` has passed: the group
    // takes epoch 3, and the target splits the partitions.
    // The partitions of its target are the first member's still, so it takes the epoch and none of them.
    let second = heartbeat(&mut world, 1, &join(SECOND_MEMBER))?;
    assert_eq!(second.member_epoch, 3);
    assert_eq!(assigned(&second), Some(vec![]));
    assert_eq!(consumer_group(&world)?.state(), ConsumerGroupState::Reconciling);

    // The first member has to give up two partitions, and stays in epoch 2 until it did.
    let first = heartbeat(&mut world, 2, &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?)?;
    assert_eq!(first.member_epoch, 2);
    assert_eq!(assigned(&first), Some(vec![0, 1]));

    // The second member still waits for them.
    let second = heartbeat(&mut world, 3, &beat(SECOND_MEMBER, 3, &[])?)?;
    assert_eq!(second.member_epoch, 3);
    assert_eq!(assigned(&second), None);

    // The first member gave them up: it takes epoch 3.
    let first = heartbeat(&mut world, 4, &beat(FIRST_MEMBER, 2, &[0, 1])?)?;
    assert_eq!(first.member_epoch, 3);
    assert_eq!(assigned(&first), None);

    // Now the second member gets them.
    let second = heartbeat(&mut world, 5, &beat(SECOND_MEMBER, 3, &[])?)?;
    assert_eq!(second.member_epoch, 3);
    assert_eq!(assigned(&second), Some(vec![2, 3]));
    let group = consumer_group(&world)?;
    assert_eq!(group.state(), ConsumerGroupState::Stable);
    assert_eq!(group.epoch, GroupEpoch(3));
    Ok(())
}

#[test]
fn a_member_that_gave_up_partitions_and_has_more_to_give_up_stays_in_its_epoch() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    // The second member joins when the group computes its next target assignment, and the first one has half of its
    // partitions to give up.
    let shared_at = Instant::ZERO + ASSIGNMENT_INTERVAL;
    let shared = arrived_at(shared_at)?;
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(SECOND_MEMBER));
    let first = coordinator
        .consumer_group_heartbeat(
            &mut world,
            &shared,
            &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0, 1, 2, 3])?,
        )
        .response;
    assert_eq!(
        (first.member_epoch, assigned(&first)),
        (WITH_ONE_MEMBER, Some(vec![0, 1]))
    );

    // Two more members join before it gave them up, and the next target assignment leaves it one partition.
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(THIRD_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(FOURTH_MEMBER));
    let crowded = arrived_at(shared_at + ASSIGNMENT_INTERVAL)?;

    // It gave up what it had to, and has one more partition to give up: as in Kafka, it stays in its epoch.
    let first = coordinator
        .consumer_group_heartbeat(&mut world, &crowded, &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0, 1])?)
        .response;
    assert_eq!(first.error_code, ErrorCode::to_wire(None), "{first:?}");
    assert_eq!((first.member_epoch, assigned(&first)), (WITH_ONE_MEMBER, Some(vec![0])));

    // Once it gave that one up too, it takes the epoch of the target assignment.
    let first = coordinator
        .consumer_group_heartbeat(&mut world, &crowded, &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0])?)
        .response;
    assert_eq!((first.member_epoch, assigned(&first)), (WITH_FOUR_MEMBERS, None));
    Ok(())
}

#[test]
fn a_member_that_joins_before_the_next_target_assignment_waits_for_it_without_partitions() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));

    // The group computed the target assignment of its first member just now, and computes the next one
    // `group.consumer.assignment.interval.ms` later. The second member takes the epoch of the one that is there, and
    // no partition.
    let second = coordinator
        .consumer_group_heartbeat(&mut world, &start, &join(SECOND_MEMBER))
        .response;
    assert_eq!(second.error_code, ErrorCode::to_wire(None), "{second:?}");
    assert_eq!(
        (second.member_epoch, assigned(&second)),
        (WITH_ONE_MEMBER, Some(vec![]))
    );
    let group = consumer_group(&world)?;
    assert_eq!((group.epoch, group.assignment_epoch), (GroupEpoch(3), GroupEpoch(2)));
    assert_eq!(group.state(), ConsumerGroupState::Assigning);

    // A heartbeat that arrives before the interval passed changes nothing.
    let just_before = arrived_at(Instant::ZERO + ASSIGNMENT_INTERVAL.saturating_sub(Duration::from_millis(1)))?;
    let first = coordinator
        .consumer_group_heartbeat(
            &mut world,
            &just_before,
            &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0, 1, 2, 3])?,
        )
        .response;
    assert_eq!((first.member_epoch, assigned(&first)), (WITH_ONE_MEMBER, None));
    assert_eq!(consumer_group(&world)?.state(), ConsumerGroupState::Assigning);

    // The first heartbeat after it computes the target assignment of both members. The second member takes its
    // epoch, and waits for the partitions that the first one still has.
    let due = arrived_at(Instant::ZERO + ASSIGNMENT_INTERVAL)?;
    let second = coordinator
        .consumer_group_heartbeat(&mut world, &due, &beat(SECOND_MEMBER, WITH_ONE_MEMBER, &[])?)
        .response;
    assert_eq!((second.member_epoch, assigned(&second)), (WITH_TWO_MEMBERS, None));
    let group = consumer_group(&world)?;
    assert_eq!((group.epoch, group.assignment_epoch), (GroupEpoch(3), GroupEpoch(3)));
    assert_eq!(group.state(), ConsumerGroupState::Reconciling);
    Ok(())
}

#[test]
fn a_group_whose_last_member_left_computes_its_next_target_assignment_at_once() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, LEAVING, &[])?);

    // The group is as a new one: it waits for no interval, though it computed a target assignment just now.
    let joined = coordinator
        .consumer_group_heartbeat(&mut world, &start, &join(SECOND_MEMBER))
        .response;
    assert_eq!(joined.error_code, ErrorCode::to_wire(None), "{joined:?}");
    assert_eq!(assigned(&joined), Some(vec![0, 1, 2, 3]));
    let group = consumer_group(&world)?;
    assert_eq!(group.epoch, group.assignment_epoch);
    assert_eq!(group.state(), ConsumerGroupState::Stable);
    Ok(())
}

#[test]
fn a_group_waits_for_no_assignment_interval_of_zero() -> anyhow::Result<()> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    let at_once = ClusterConfigs {
        group_consumer_assignment_interval: Duration::ZERO,
        ..ClusterConfigs::default()
    };
    let mut world = World::new(WorldStart::new(CLUSTER).with_configs(at_once).with_topic(orders))?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));

    let second = coordinator
        .consumer_group_heartbeat(&mut world, &start, &join(SECOND_MEMBER))
        .response;
    assert_eq!(
        (second.member_epoch, assigned(&second)),
        (WITH_TWO_MEMBERS, Some(vec![]))
    );
    assert_eq!(consumer_group(&world)?.state(), ConsumerGroupState::Reconciling);
    Ok(())
}

#[test]
fn a_member_whose_session_ends_leaves_the_group() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    coordinator.consumer_group_heartbeat(&mut world, &arrived_at(Instant::ZERO)?, &join(FIRST_MEMBER));

    let just_before = Instant::ZERO + SESSION_TIMEOUT.saturating_sub(Duration::from_millis(1));
    let settled = coordinator.advance_to(&mut world, just_before);
    assert!(!settled.groups_changed);
    assert_eq!(consumer_group(&world)?.members.len(), 1);

    let settled = coordinator.advance_to(&mut world, Instant::ZERO + SESSION_TIMEOUT);
    assert!(settled.groups_changed);
    let group = consumer_group(&world)?;
    assert!(group.members.is_empty());
    assert_eq!(group.epoch, GroupEpoch(3));
    assert_eq!(
        group.assignment_epoch,
        GroupEpoch(3),
        "nothing is left to assign in a group without members"
    );
    assert_eq!(group.state(), ConsumerGroupState::Empty);
    assert_eq!(coordinator.waits_until(), None);

    // The member that comes back too late is not known.
    let late = coordinator.consumer_group_heartbeat(
        &mut world,
        &arrived_at(Instant::ZERO + SESSION_TIMEOUT)?,
        &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?,
    );
    assert_eq!(late.response.error_code, ErrorCode::UNKNOWN_MEMBER_ID.value());
    Ok(())
}

#[test]
fn a_member_that_leaves_frees_its_partitions() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    // The second member joins when the group computes its next target assignment, which splits the partitions.
    let shared_at = Instant::ZERO + ASSIGNMENT_INTERVAL;
    let shared = arrived_at(shared_at)?;
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(SECOND_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &shared, &beat(FIRST_MEMBER, 2, &[0, 1])?);

    let left = coordinator.consumer_group_heartbeat(&mut world, &shared, &beat(FIRST_MEMBER, -1, &[])?);
    assert_eq!(left.response.error_code, ErrorCode::to_wire(None));
    assert_eq!(left.response.member_epoch, -1);
    assert!(left.settled.groups_changed);
    assert_eq!(consumer_group(&world)?.epoch, GroupEpoch(4));

    // The member that stays takes the next epoch, and every partition, once the group computes its target assignment
    // again.
    let alone = arrived_at(shared_at + ASSIGNMENT_INTERVAL)?;
    let stays = coordinator.consumer_group_heartbeat(&mut world, &alone, &beat(SECOND_MEMBER, 3, &[])?);
    assert_eq!(stays.response.member_epoch, 4);
    assert_eq!(assigned(&stays.response), Some(vec![0, 1, 2, 3]));
    Ok(())
}

#[test]
fn a_member_with_an_epoch_that_the_group_does_not_know_is_fenced() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));

    let ahead = coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, 7, &[])?);
    assert_eq!(ahead.response.error_code, ErrorCode::FENCED_MEMBER_EPOCH.value());
    assert!(!ahead.settled.groups_changed);

    let unknown = coordinator.consumer_group_heartbeat(&mut world, &start, &beat(SECOND_MEMBER, 2, &[])?);
    assert_eq!(unknown.response.error_code, ErrorCode::UNKNOWN_MEMBER_ID.value());
    Ok(())
}

#[test]
fn a_group_that_is_not_there_is_refused_in_the_words_of_kafka() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;

    // Kafka has other words for a member that sends a heartbeat than for one that leaves.
    for (epoch, words) in [
        (IN_THE_GROUP, "Consumer group payments not found."),
        (LEAVING, "Group payments not found."),
    ] {
        let refused = coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, epoch, &[])?);
        assert_eq!(
            (refused.response.error_code, refused.response.error_message.as_deref()),
            (ErrorCode::GROUP_ID_NOT_FOUND.value(), Some(words))
        );
    }
    Ok(())
}

#[test]
fn a_regular_expression_that_is_broken_is_refused_in_the_words_of_kafka() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;

    // What the RE2/J of a broker of Kafka says of each.
    for (regex, words) in [
        ("orders(", "missing closing )"),
        ("orders)", "regexp/syntax: internal error"),
        ("orders[", "missing closing ]"),
        ("orders\\", "trailing backslash at end of expression"),
        ("*orders", "missing argument to repetition operator"),
    ] {
        let subscribes = join(FIRST_MEMBER)
            .with_subscribed_topic_names(None)
            .with_subscribed_topic_regex(Some(text(regex)));
        let refused = coordinator.consumer_group_heartbeat(&mut world, &start, &subscribes);
        assert_eq!(
            (refused.response.error_code, refused.response.error_message.as_deref()),
            (
                ErrorCode::INVALID_REGULAR_EXPRESSION.value(),
                Some(format!("SubscribedTopicRegex `{regex}` is not a valid regular expression: {words}.").as_str())
            )
        );
    }
    Ok(())
}

#[test]
fn a_member_that_does_not_give_up_its_partitions_in_time_is_fenced() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    // The second member joins when the group computes its next target assignment, and the first one has partitions
    // to give up from then.
    let shared_at = Instant::ZERO + ASSIGNMENT_INTERVAL;
    let shared = arrived_at(shared_at)?;
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(SECOND_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &shared, &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?);

    // The first member keeps sending heartbeats, and never gives up the partitions.
    let mut at = shared_at;
    while at < shared_at + REBALANCE_TIMEOUT.saturating_sub(Duration::from_secs(10)) {
        at += Duration::from_secs(10);
        coordinator.advance_to(&mut world, at);
        let arrived = arrived_at(at)?;
        coordinator.consumer_group_heartbeat(&mut world, &arrived, &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?);
        coordinator.consumer_group_heartbeat(&mut world, &arrived, &beat(SECOND_MEMBER, 3, &[])?);
    }
    assert_eq!(consumer_group(&world)?.members.len(), 2);

    let settled = coordinator.advance_to(&mut world, shared_at + REBALANCE_TIMEOUT);
    assert!(settled.groups_changed);
    let group = consumer_group(&world)?;
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [SECOND_MEMBER]
    );
    Ok(())
}

#[test]
fn a_static_member_leaves_for_now_and_comes_back_with_its_partitions() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    let join_static = |member: &str| join(member).with_instance_id(Some(text(STATIC_INSTANCE)));
    let joined = coordinator.consumer_group_heartbeat(&mut world, &start, &join_static(FIRST_MEMBER));
    assert_eq!(assigned(&joined.response), Some(vec![0, 1, 2, 3]));

    // Another process with the same instance cannot join while the member is there.
    let twin = coordinator.consumer_group_heartbeat(&mut world, &start, &join_static(SECOND_MEMBER));
    assert_eq!(twin.response.error_code, ErrorCode::UNRELEASED_INSTANCE_ID.value());

    // The member leaves for now, with the epoch -2.
    let away = beat(FIRST_MEMBER, -2, &[])?.with_instance_id(Some(text(STATIC_INSTANCE)));
    let left = coordinator.consumer_group_heartbeat(&mut world, &start, &away);
    assert_eq!(
        left.response.error_code,
        ErrorCode::to_wire(None),
        "{:?}",
        left.response
    );
    assert_eq!(left.response.member_epoch, -2);
    let group = consumer_group(&world)?;
    assert_eq!(group.epoch, GroupEpoch(2), "the group keeps its epoch");

    // It comes back under a new member ID, and takes its place and its partitions in the same epoch.
    let back = coordinator.consumer_group_heartbeat(&mut world, &start, &join_static(SECOND_MEMBER));
    assert_eq!(
        back.response.error_code,
        ErrorCode::to_wire(None),
        "{:?}",
        back.response
    );
    assert_eq!(back.response.member_epoch, 2);
    assert_eq!(assigned(&back.response), Some(vec![0, 1, 2, 3]));
    let group = consumer_group(&world)?;
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [SECOND_MEMBER]
    );
    assert_eq!(group.epoch, GroupEpoch(2));
    Ok(())
}

#[test]
fn describe_tells_the_epochs_the_assignor_and_the_assignments() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(SECOND_MEMBER));

    let request = ConsumerGroupDescribeRequest::default()
        .with_group_ids(vec![
            payments_group(),
            WireGroupId(StrBytes::from_static_str("refunds")),
        ])
        .with_include_authorized_operations(true);
    let described = coordinator.describe_consumer_groups(
        &mut world,
        &Arrived {
            version: DESCRIBE_VERSION,
            ..start
        },
        &request,
    );

    // The second member joined before the group computes its next target assignment: the group has the epoch of two
    // members and the target assignment of one, in whose epoch the second member waits without a target.
    let [payments, refunds] = described.groups.as_slice() else {
        anyhow::bail!("two groups: {described:?}");
    };
    assert_eq!(payments.error_code, ErrorCode::to_wire(None));
    assert_eq!(payments.group_state.as_str(), "Assigning");
    assert_eq!(payments.group_epoch, WITH_TWO_MEMBERS);
    assert_eq!(payments.assignment_epoch, WITH_ONE_MEMBER);
    assert_eq!(payments.assignor_name.as_str(), "uniform");
    assert_eq!(payments.authorized_operations, EVERY_GROUP_OPERATION);
    let [first, second] = payments.members.as_slice() else {
        anyhow::bail!("two members: {payments:?}");
    };
    assert_eq!(first.member_id.as_str(), FIRST_MEMBER);
    assert_eq!(first.member_epoch, WITH_ONE_MEMBER);
    assert_eq!(first.client_id.as_str(), PAYMENTS_CONSUMER);
    assert_eq!(first.assignment.topic_partitions[0].partitions, [0, 1, 2, 3]);
    assert_eq!(first.assignment.topic_partitions[0].topic_name.as_str(), "orders");
    assert_eq!(first.target_assignment.topic_partitions[0].partitions, [0, 1, 2, 3]);
    assert_eq!(first.member_type, 1);
    assert_eq!(
        first.subscribed_topic_regex.as_deref(),
        Some(""),
        "a member without a regular expression has the empty one"
    );
    assert_eq!(second.member_id.as_str(), SECOND_MEMBER);
    assert_eq!(second.member_epoch, WITH_ONE_MEMBER);
    assert_eq!(second.assignment.topic_partitions, []);
    assert_eq!(second.target_assignment.topic_partitions, []);

    assert_eq!(refunds.error_code, ErrorCode::GROUP_ID_NOT_FOUND.value());
    assert_eq!(refunds.error_message.as_deref(), Some("Group refunds not found."));
    assert_eq!(
        refunds.authorized_operations, NO_OPERATIONS_TOLD,
        "an answer tells no operations beside an error"
    );

    // The first heartbeat after `group.consumer.assignment.interval.ms` computes the target assignment of two members:
    // each has its half as its target, and the first one still has every partition.
    let shared = arrived_at(Instant::ZERO + ASSIGNMENT_INTERVAL)?;
    coordinator.consumer_group_heartbeat(&mut world, &shared, &beat(SECOND_MEMBER, WITH_ONE_MEMBER, &[])?);
    let described = coordinator.describe_consumer_groups(
        &mut world,
        &Arrived {
            version: DESCRIBE_VERSION,
            ..shared
        },
        &request,
    );
    let [payments, _] = described.groups.as_slice() else {
        anyhow::bail!("two groups: {described:?}");
    };
    assert_eq!(payments.group_state.as_str(), "Reconciling");
    assert_eq!(payments.group_epoch, WITH_TWO_MEMBERS);
    assert_eq!(payments.assignment_epoch, WITH_TWO_MEMBERS);
    let [first, second] = payments.members.as_slice() else {
        anyhow::bail!("two members: {payments:?}");
    };
    assert_eq!(first.member_epoch, WITH_ONE_MEMBER);
    assert_eq!(first.assignment.topic_partitions[0].partitions, [0, 1, 2, 3]);
    assert_eq!(first.target_assignment.topic_partitions[0].partitions, [0, 1]);
    assert_eq!(second.member_epoch, WITH_TWO_MEMBERS);
    assert_eq!(second.assignment.topic_partitions, []);
    assert_eq!(second.target_assignment.topic_partitions[0].partitions, [2, 3]);
    Ok(())
}

#[test]
fn a_heartbeat_after_the_coordinator_moved_is_not_coordinator() -> anyhow::Result<()> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(orders);
    let mut world = World::new(start)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    // Kafka's hash of "payments" picks the third node.
    let on_third = Arrived {
        node: BrokerId::from(3),
        ..arrived_at(Instant::ZERO)?
    };
    let joined = coordinator.consumer_group_heartbeat(&mut world, &on_third, &join(FIRST_MEMBER));
    assert_eq!(joined.response.error_code, ErrorCode::to_wire(None));

    let moved_at = seconds(10);
    world.apply(
        Incident::CoordinatorMoves {
            coordinator: Coordinator::Group(payments.clone()),
            to: Some(BrokerId::from(2)),
        },
        moved_at,
    )?;
    coordinator.incident_applied(&mut world, moved_at);

    let old = coordinator.consumer_group_heartbeat(
        &mut world,
        &Arrived {
            at: moved_at,
            ..on_third.clone()
        },
        &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?,
    );
    assert_eq!(old.response.error_code, ErrorCode::NOT_COORDINATOR.value());

    // The new coordinator knows the member, in its epoch, and its session runs from the move.
    assert_eq!(coordinator.waits_until(), Some(moved_at + SESSION_TIMEOUT));
    let new = coordinator.consumer_group_heartbeat(
        &mut world,
        &Arrived {
            node: BrokerId::from(2),
            at: moved_at,
            ..on_third
        },
        &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?,
    );
    assert_eq!(new.response.error_code, ErrorCode::to_wire(None), "{:?}", new.response);
    assert_eq!(new.response.member_epoch, 2);
    Ok(())
}

#[test]
fn a_rebalance_gives_the_group_its_next_epoch_which_members_take_with_their_heartbeat() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));

    world.apply(
        Incident::Rebalance {
            group: GroupId::new("payments")?,
        },
        Instant::ZERO,
    )?;
    coordinator.incident_applied(&mut world, Instant::ZERO);
    assert_eq!(consumer_group(&world)?.state(), ConsumerGroupState::Assigning);

    // The group computes the target assignment of its next epoch with the first heartbeat after
    // `group.consumer.assignment.interval.ms`, and the member stays in its epoch until then.
    let waits = coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?);
    assert_eq!(waits.response.member_epoch, 2);
    assert_eq!(consumer_group(&world)?.state(), ConsumerGroupState::Assigning);
    let assigned_again = arrived_at(Instant::ZERO + ASSIGNMENT_INTERVAL)?;
    let next =
        coordinator.consumer_group_heartbeat(&mut world, &assigned_again, &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?);
    assert_eq!(next.response.member_epoch, 3);
    assert_eq!(assigned(&next.response), None, "the member keeps its partitions");
    let group = consumer_group(&world)?;
    assert_eq!(group.state(), ConsumerGroupState::Stable);
    assert_eq!(
        group.members.values().map(|member| member.epoch).collect::<Vec<_>>(),
        [MemberEpoch(3)]
    );
    Ok(())
}

#[test]
fn delete_groups_deletes_a_group_without_members() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    let delete = DeleteGroupsRequest::default().with_groups_names(vec![payments_group()]);
    let deleting = Arrived {
        version: DELETE_VERSION,
        ..start.clone()
    };
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));

    let refused = coordinator.delete_groups(&mut world, &deleting, &delete);
    assert_eq!(
        refused.response.results[0].error_code,
        ErrorCode::NON_EMPTY_GROUP.value()
    );

    coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, -1, &[])?);
    let deleted = coordinator.delete_groups(&mut world, &deleting, &delete);
    assert_eq!(deleted.response.results[0].error_code, ErrorCode::to_wire(None));
    assert!(deleted.settled.groups_changed);
    assert!(
        world
            .group(&GroupId::new("payments")?)
            .is_none_or(|group| !group.exists())
    );

    let again = coordinator.delete_groups(&mut world, &deleting, &delete);
    assert_eq!(
        again.response.results[0].error_code,
        ErrorCode::GROUP_ID_NOT_FOUND.value()
    );
    Ok(())
}

#[test]
fn without_migration_a_group_takes_a_member_of_the_other_protocol_only_while_it_is_empty() -> anyhow::Result<()> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    let no_migration = ClusterConfigs {
        group_consumer_migration_policy: MigrationPolicy::Disabled,
        ..ClusterConfigs::default()
    };
    let mut world = World::new(WorldStart::new(CLUSTER).with_configs(no_migration).with_topic(orders))?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    let classic_join = JoinGroupRequest::default()
        .with_group_id(payments_group())
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(30_000)
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default().with_name(StrBytes::from_static_str("range")),
        ]);
    // Version 3 hands out the member ID at once: the classic member is in the group.
    let classic_at = Arrived {
        version: 3,
        ..start.clone()
    };
    coordinator.join(&mut world, &classic_at, &classic_join);

    let refused = coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    assert_eq!(refused.response.error_code, ErrorCode::GROUP_ID_NOT_FOUND.value());
    assert_eq!(
        refused.response.error_message.as_deref(),
        Some("Group payments is not a consumer group.")
    );

    // A group of the consumer protocol without members takes a classic member, and becomes classic.
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &start, &beat(FIRST_MEMBER, -1, &[])?);
    coordinator.join(&mut world, &classic_at, &classic_join);
    let group = world
        .group(&GroupId::new("payments")?)
        .ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(group.classic().map(|classic| classic.members.len()), Some(1));
    Ok(())
}

#[test]
fn a_member_commits_offsets_in_its_own_epoch() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    let commit = |epoch: i32| {
        OffsetCommitRequest::default()
            .with_group_id(payments_group())
            .with_member_id(text(FIRST_MEMBER))
            .with_generation_id_or_member_epoch(epoch)
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(WireTopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(42),
                    ]),
            ])
    };
    let committing = Arrived {
        version: COMMIT_VERSION,
        ..start
    };

    let stale = coordinator.commit_offsets(&mut world, &committing, &commit(0));
    assert_eq!(
        stale.topics[0].partitions[0].error_code,
        ErrorCode::STALE_MEMBER_EPOCH.value()
    );
    let committed = coordinator.commit_offsets(&mut world, &committing, &commit(2));
    assert_eq!(committed.topics[0].partitions[0].error_code, ErrorCode::to_wire(None));
    Ok(())
}

#[test]
fn a_member_commits_in_an_epoch_that_it_left_behind_on_the_partitions_that_it_had_by_then() -> anyhow::Result<()> {
    let mut world = orders_world()?;
    let mut coordinator = GroupCoordinator::new();
    let start = arrived_at(Instant::ZERO)?;
    // When the group computes its next target assignment, after `group.consumer.assignment.interval.ms`.
    let shared = arrived_at(Instant::ZERO + ASSIGNMENT_INTERVAL)?;
    let committing = Arrived {
        version: COMMIT_VERSION,
        ..shared.clone()
    };
    let commit = |epoch: i32, partitions: &[i32], offset: i64| {
        let partitions = partitions
            .iter()
            .map(|partition| {
                OffsetCommitRequestPartition::default()
                    .with_partition_index(*partition)
                    .with_committed_offset(offset)
            })
            .collect();
        OffsetCommitRequest::default()
            .with_group_id(payments_group())
            .with_member_id(text(FIRST_MEMBER))
            .with_generation_id_or_member_epoch(epoch)
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(WireTopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(partitions),
            ])
    };
    let errors = |response: &OffsetCommitResponse| -> Vec<i16> {
        response.topics[0]
            .partitions
            .iter()
            .map(|partition| partition.error_code)
            .collect()
    };
    let committed = ErrorCode::to_wire(None);
    let stale = ErrorCode::STALE_MEMBER_EPOCH.value();

    // The first member has every partition from the epoch that it joined in. A second member joins, and the first
    // gives up half of its partitions to take the next epoch.
    coordinator.consumer_group_heartbeat(&mut world, &start, &join(FIRST_MEMBER));
    coordinator.consumer_group_heartbeat(&mut world, &shared, &join(SECOND_MEMBER));
    coordinator.consumer_group_heartbeat(
        &mut world,
        &shared,
        &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0, 1, 2, 3])?,
    );
    let moved_on =
        coordinator.consumer_group_heartbeat(&mut world, &shared, &beat(FIRST_MEMBER, WITH_ONE_MEMBER, &[0, 1])?);
    assert_eq!(moved_on.response.member_epoch, WITH_TWO_MEMBERS);

    // A commit that was on its way in the older epoch is taken on the partitions that the member had by then, and
    // kept.
    let kept = coordinator.commit_offsets(&mut world, &committing, &commit(WITH_ONE_MEMBER, &[0, 1], TAKEN_OFFSET));
    assert_eq!(errors(&kept), [committed, committed]);
    // One partition that it gave up refuses the whole commit.
    let gave_up = coordinator.commit_offsets(
        &mut world,
        &committing,
        &commit(WITH_ONE_MEMBER, &[0, 2], REFUSED_OFFSET),
    );
    assert_eq!(errors(&gave_up), [stale, stale]);
    // So does an epoch before the one in which it was given the partition, and one that it has not reached.
    let too_old = coordinator.commit_offsets(&mut world, &committing, &commit(NEW_GROUP, &[0], REFUSED_OFFSET));
    assert_eq!(errors(&too_old), [stale]);
    let ahead = coordinator.commit_offsets(
        &mut world,
        &committing,
        &commit(WITH_TWO_MEMBERS + 1, &[0], REFUSED_OFFSET),
    );
    assert_eq!(errors(&ahead), [stale]);

    // A commit that is refused commits nothing.
    let orders = TopicName::new("orders")?;
    let offsets: Vec<(u32, i64)> = world
        .group(&GroupId::new("payments")?)
        .map(Group::committed)
        .into_iter()
        .flatten()
        .filter(|(partition, _)| *partition.topic() == orders)
        .map(|(partition, offset)| (partition.partition().value(), Offset::to_wire(Some(offset.offset))))
        .collect();
    assert_eq!(offsets, [(0, TAKEN_OFFSET), (1, TAKEN_OFFSET)]);
    Ok(())
}
