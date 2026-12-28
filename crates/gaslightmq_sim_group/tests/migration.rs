//! Groups that migrate between the protocols, as `group.consumer.migration.policy` allows, driven by hand on a
//! virtual clock.
//!
//! A classic consumer embeds its subscription and its assignment in the consumer protocol of Kafka. The tests write
//! them with the messages of that protocol, as a consumer does.

use bytes::{Bytes, BytesMut};
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::{Arrived, GroupCoordinator, Reply};
use gaslightmq_wire::messages::consumer_protocol_assignment::TopicPartition as AssignedTopic;
use gaslightmq_wire::messages::consumer_protocol_subscription::TopicPartition as OwnedTopic;
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::sync_group_request::SyncGroupRequestAssignment;
use gaslightmq_wire::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerProtocolAssignment, ConsumerProtocolSubscription, GroupId as WireGroupId,
    HeartbeatRequest, JoinGroupRequest, SyncGroupRequest, TopicName as WireTopicName,
};
use gaslightmq_wire::protocol::{Decodable, Encodable, StrBytes};
use gaslightmq_world::{
    ClusterConfigs, ConsumerGroupState, GroupEpoch, MemberEpoch, MemberState, MigrationPolicy, TopicStart, World,
    WorldStart,
};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const JOIN_VERSION: i16 = 9;
const SYNC_VERSION: i16 = 5;
const HEARTBEAT_VERSION: i16 = 4;
const CONSUMER_HEARTBEAT_VERSION: i16 = 1;
/// The version of the consumer protocol that a consumer of Kafka 4 embeds: it says which partitions it owns.
const EMBEDDED_VERSION: i16 = 1;
const ORDERS_ID: [u8; 16] = [1; 16];
const INVOICES_ID: [u8; 16] = [2; 16];
const ORDERS_PARTITIONS: u32 = 4;
const SESSION_TIMEOUT: Duration = Duration::from_secs(10);
const REBALANCE_TIMEOUT: Duration = Duration::from_secs(30);
/// `group.initial.rebalance.delay.ms` of a World that sets none.
const INITIAL_DELAY: Duration = Duration::from_secs(3);
const CLASSIC_CONSUMER: &str = "consumer-payments-1";
/// The member ID that a consumer of the consumer protocol makes up.
const CONSUMER_MEMBER: &str = "Zm9vYmFyYmF6cXV4MTIzNA";
/// The `group.instance.id` of a static member of the classic protocol.
const STATIC_INSTANCE: &str = "payments-instance-1";

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

fn payments_group() -> WireGroupId {
    WireGroupId(StrBytes::from_static_str("payments"))
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

fn orders_world(policy: MigrationPolicy) -> anyhow::Result<World> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    let configs = ClusterConfigs {
        group_consumer_migration_policy: policy,
        ..ClusterConfigs::default()
    };
    Ok(World::new(
        WorldStart::new(CLUSTER).with_configs(configs).with_topic(orders),
    )?)
}

fn arrived(version: i16, at: Instant) -> anyhow::Result<Arrived> {
    Ok(Arrived {
        node: BrokerId::from(1),
        version,
        client: Some(ClientId::new(CLASSIC_CONSUMER)?),
        host: None,
        at,
    })
}

/// What a classic consumer embeds in its `JoinGroup`: its version, and its subscription to `orders` with the
/// partitions of `orders` that it owns.
fn subscription(owned: &[i32]) -> anyhow::Result<Bytes> {
    let mut bytes = BytesMut::from(&EMBEDDED_VERSION.to_be_bytes()[..]);
    ConsumerProtocolSubscription::default()
        .with_topics(vec![StrBytes::from_static_str("orders")])
        .with_owned_partitions(if owned.is_empty() {
            Vec::new()
        } else {
            vec![
                OwnedTopic::default()
                    .with_topic(WireTopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(owned.to_vec()),
            ]
        })
        .encode(&mut bytes, EMBEDDED_VERSION)?;
    Ok(bytes.freeze())
}

/// What a leader of the classic protocol embeds in its `SyncGroup`: the partitions of `orders` that a member gets.
fn assignment(partitions: &[i32]) -> anyhow::Result<Bytes> {
    let mut bytes = BytesMut::from(&EMBEDDED_VERSION.to_be_bytes()[..]);
    ConsumerProtocolAssignment::default()
        .with_assigned_partitions(vec![
            AssignedTopic::default()
                .with_topic(WireTopicName(StrBytes::from_static_str("orders")))
                .with_partitions(partitions.to_vec()),
        ])
        .encode(&mut bytes, EMBEDDED_VERSION)?;
    Ok(bytes.freeze())
}

/// The partitions of `orders` in an assignment that a `SyncGroup` answers with.
fn partitions_of(mut bytes: Bytes) -> anyhow::Result<Vec<i32>> {
    let version = i16::from_be_bytes([bytes[0], bytes[1]]);
    let mut body = bytes.split_off(2);
    let read = ConsumerProtocolAssignment::decode(&mut body, version)?;
    Ok(read
        .assigned_partitions
        .iter()
        .flat_map(|topic| topic.partitions.clone())
        .collect())
}

fn join_request(member: &str, owned: &[i32]) -> anyhow::Result<JoinGroupRequest> {
    Ok(JoinGroupRequest::default()
        .with_group_id(payments_group())
        .with_session_timeout_ms(millis(SESSION_TIMEOUT))
        .with_rebalance_timeout_ms(millis(REBALANCE_TIMEOUT))
        .with_member_id(text(member))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("cooperative-sticky"))
                .with_metadata(subscription(owned)?),
        ]))
}

fn sync_request(member: &str, generation: i32, assignments: Vec<SyncGroupRequestAssignment>) -> SyncGroupRequest {
    SyncGroupRequest::default()
        .with_group_id(payments_group())
        .with_generation_id(generation)
        .with_member_id(text(member))
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("cooperative-sticky")))
        .with_assignments(assignments)
}

fn heartbeat_request(member: &str, generation: i32) -> HeartbeatRequest {
    HeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_generation_id(generation)
        .with_member_id(text(member))
}

fn consumer_join() -> ConsumerGroupHeartbeatRequest {
    ConsumerGroupHeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_member_id(text(CONSUMER_MEMBER))
        .with_member_epoch(0)
        .with_rebalance_timeout_ms(millis(REBALANCE_TIMEOUT))
        .with_subscribed_topic_names(Some(vec![WireTopicName(StrBytes::from_static_str("orders"))]))
        .with_topic_partitions(Some(Vec::new()))
}

/// A classic group whose one member has every partition of `orders`, in generation 1. It returns the member ID and
/// the instant at which the group is stable.
fn classic_group_of_one(world: &mut World, coordinator: &mut GroupCoordinator) -> anyhow::Result<(String, Instant)> {
    let start = arrived(JOIN_VERSION, Instant::ZERO)?;
    let Reply::Now(required) = coordinator.join(world, &start, &join_request("", &[])?).reply else {
        anyhow::bail!("a member ID is required");
    };
    let member = required.member_id.to_string();
    coordinator.join(world, &start, &join_request(&member, &[])?);
    let stable = Instant::ZERO + INITIAL_DELAY;
    coordinator.advance_to(world, stable);
    let everything = SyncGroupRequestAssignment::default()
        .with_member_id(text(&member))
        .with_assignment(assignment(&[0, 1, 2, 3])?);
    coordinator.sync(
        world,
        &arrived(SYNC_VERSION, stable)?,
        &sync_request(&member, 1, vec![everything]),
    );
    Ok((member, stable))
}

#[test]
fn a_consumer_member_upgrades_a_classic_group_and_the_classic_member_gives_up_partitions() -> anyhow::Result<()> {
    let mut world = orders_world(MigrationPolicy::Bidirectional)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let (classic, stable) = classic_group_of_one(&mut world, &mut coordinator)?;

    // A member of the consumer protocol joins: the group becomes a consumer group in the epoch of its generation,
    // and takes the next epoch for the new member.
    let joined = coordinator.consumer_group_heartbeat(
        &mut world,
        &arrived(CONSUMER_HEARTBEAT_VERSION, stable)?,
        &consumer_join(),
    );
    assert_eq!(
        joined.response.error_code,
        ErrorCode::to_wire(None),
        "{:?}",
        joined.response
    );
    assert_eq!(joined.response.member_epoch, 2);
    assert!(joined.settled.groups_changed);
    let group = world
        .group(&payments)
        .and_then(|group| group.consumer())
        .ok_or_else(|| anyhow::anyhow!("payments is a consumer group now"))?;
    assert_eq!(group.epoch, GroupEpoch(2));
    assert_eq!(group.state(), ConsumerGroupState::Reconciling);
    let classic_member = &group.members[&MemberId::new(classic.as_str())?];
    assert!(classic_member.uses_classic_protocol());
    assert_eq!(
        classic_member.assigned.len(),
        4,
        "the classic member keeps its partitions for now"
    );

    // The classic member hears that it has to join again, and joins with the partitions that it owns.
    let beat = coordinator.heartbeat(
        &mut world,
        &arrived(HEARTBEAT_VERSION, stable)?,
        &heartbeat_request(&classic, 1),
    );
    assert_eq!(beat.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());
    let Reply::Now(rejoined) = coordinator
        .join(
            &mut world,
            &arrived(JOIN_VERSION, stable)?,
            &join_request(&classic, &[0, 1, 2, 3])?,
        )
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(rejoined.error_code, ErrorCode::to_wire(None), "{rejoined:?}");
    assert_eq!(
        rejoined.generation_id, 1,
        "it stays in its epoch until it gave partitions up"
    );

    // Its assignment is what it keeps.
    let Reply::Now(synced) = coordinator
        .sync(
            &mut world,
            &arrived(SYNC_VERSION, stable)?,
            &sync_request(&classic, 1, Vec::new()),
        )
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(synced.error_code, ErrorCode::to_wire(None), "{synced:?}");
    assert_eq!(partitions_of(synced.assignment)?, [0, 1]);

    // It gave the others up: it joins once more, and takes the epoch of the group.
    let Reply::Now(rejoined) = coordinator
        .join(
            &mut world,
            &arrived(JOIN_VERSION, stable)?,
            &join_request(&classic, &[0, 1])?,
        )
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(rejoined.generation_id, 2);

    // Now the member of the consumer protocol gets them.
    let beat = ConsumerGroupHeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_member_id(text(CONSUMER_MEMBER))
        .with_member_epoch(2)
        .with_rebalance_timeout_ms(-1)
        .with_topic_partitions(Some(Vec::new()));
    let taken = coordinator.consumer_group_heartbeat(&mut world, &arrived(CONSUMER_HEARTBEAT_VERSION, stable)?, &beat);
    let assigned: Vec<i32> = taken
        .response
        .assignment
        .iter()
        .flat_map(|assignment| {
            assignment
                .topic_partitions
                .iter()
                .flat_map(|topic| topic.partitions.clone())
        })
        .collect();
    assert_eq!(assigned, [2, 3]);
    Ok(())
}

#[test]
fn the_last_consumer_member_that_leaves_downgrades_the_group_which_rebalances() -> anyhow::Result<()> {
    let mut world = orders_world(MigrationPolicy::Bidirectional)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let (classic, stable) = classic_group_of_one(&mut world, &mut coordinator)?;
    let consumer_at = arrived(CONSUMER_HEARTBEAT_VERSION, stable)?;
    coordinator.consumer_group_heartbeat(&mut world, &consumer_at, &consumer_join());

    let leave = ConsumerGroupHeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_member_id(text(CONSUMER_MEMBER))
        .with_member_epoch(-1);
    let left = coordinator.consumer_group_heartbeat(&mut world, &consumer_at, &leave);
    assert_eq!(left.response.error_code, ErrorCode::to_wire(None));

    // The group is classic again, in the generation of its epoch, and its member joins again.
    let group = world
        .group(&payments)
        .and_then(|group| group.classic())
        .ok_or_else(|| anyhow::anyhow!("payments is a classic group again"))?;
    assert_eq!(group.generation.0, 2);
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [classic.as_str()]
    );
    let beat = coordinator.heartbeat(
        &mut world,
        &arrived(HEARTBEAT_VERSION, stable)?,
        &heartbeat_request(&classic, 2),
    );
    assert_eq!(beat.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());

    // The member joins, and leads the next generation alone.
    let handled = coordinator.join(
        &mut world,
        &arrived(JOIN_VERSION, stable)?,
        &join_request(&classic, &[])?,
    );
    let Reply::Now(joined) = handled.reply else {
        anyhow::bail!("the only member completes the join: {handled:?}");
    };
    assert_eq!(joined.generation_id, 3);
    assert_eq!(joined.leader.as_str(), classic.as_str());
    Ok(())
}

#[test]
fn without_upgrades_a_classic_group_with_members_refuses_a_consumer_member() -> anyhow::Result<()> {
    for policy in [MigrationPolicy::Disabled, MigrationPolicy::Downgrade] {
        let mut world = orders_world(policy)?;
        let mut coordinator = GroupCoordinator::new();
        let (_, stable) = classic_group_of_one(&mut world, &mut coordinator)?;

        let refused = coordinator.consumer_group_heartbeat(
            &mut world,
            &arrived(CONSUMER_HEARTBEAT_VERSION, stable)?,
            &consumer_join(),
        );
        assert_eq!(
            refused.response.error_code,
            ErrorCode::GROUP_ID_NOT_FOUND.value(),
            "{policy:?}"
        );
    }
    Ok(())
}

#[test]
fn a_classic_group_that_waits_for_its_assignments_is_not_upgraded() -> anyhow::Result<()> {
    let mut world = orders_world(MigrationPolicy::Bidirectional)?;
    let mut coordinator = GroupCoordinator::new();
    let (classic, stable) = classic_group_of_one(&mut world, &mut coordinator)?;
    // A rebalance makes the member join again. It is the only member, so it starts the next generation at once,
    // and the group waits for its assignment.
    world.apply(
        Incident::Rebalance {
            group: GroupId::new("payments")?,
        },
        stable,
    )?;
    coordinator.incident_applied(&mut world, stable);
    coordinator.join(
        &mut world,
        &arrived(JOIN_VERSION, stable)?,
        &join_request(&classic, &[])?,
    );

    // No member has an assignment that Kafka can read, so the group stays classic.
    let refused = coordinator.consumer_group_heartbeat(
        &mut world,
        &arrived(CONSUMER_HEARTBEAT_VERSION, stable)?,
        &consumer_join(),
    );
    assert_eq!(refused.response.error_code, ErrorCode::GROUP_ID_NOT_FOUND.value());
    assert!(
        world
            .group(&GroupId::new("payments")?)
            .is_some_and(|group| group.classic().is_some())
    );
    Ok(())
}

#[test]
fn a_classic_member_that_never_asks_for_its_assignment_is_fenced_after_its_rebalance_timeout() -> anyhow::Result<()> {
    let mut world = orders_world(MigrationPolicy::Disabled)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    coordinator.consumer_group_heartbeat(
        &mut world,
        &arrived(CONSUMER_HEARTBEAT_VERSION, Instant::ZERO)?,
        &consumer_join(),
    );

    // A classic member joins the consumer group, whatever the policy, and is answered at once.
    let classic = "consumer-payments-1-classic";
    let Reply::Now(joined) = coordinator
        .join(
            &mut world,
            &arrived(JOIN_VERSION, Instant::ZERO)?,
            &join_request(classic, &[])?,
        )
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(joined.error_code, ErrorCode::to_wire(None), "{joined:?}");
    assert_eq!(joined.generation_id, 3);

    // It sends heartbeats, and never a SyncGroup.
    let mut at = Instant::ZERO;
    while at + Duration::from_secs(5) < Instant::ZERO + REBALANCE_TIMEOUT {
        at += Duration::from_secs(5);
        coordinator.advance_to(&mut world, at);
        let beat = coordinator.heartbeat(
            &mut world,
            &arrived(HEARTBEAT_VERSION, at)?,
            &heartbeat_request(classic, 3),
        );
        assert_eq!(beat.error_code, ErrorCode::to_wire(None), "at {at:?}");
    }
    let settled = coordinator.advance_to(&mut world, Instant::ZERO + REBALANCE_TIMEOUT);
    assert!(settled.groups_changed);
    let group = world
        .group(&payments)
        .and_then(|group| group.consumer())
        .ok_or_else(|| anyhow::anyhow!("payments stays a consumer group"))?;
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [CONSUMER_MEMBER]
    );
    Ok(())
}

#[test]
fn a_static_classic_member_that_replaces_another_is_a_copy_of_it_and_the_group_keeps_its_epoch() -> anyhow::Result<()> {
    let orders_id = TopicId::new(ORDERS_ID)?;
    let orders =
        TopicStart::new(TopicName::new("orders")?, orders_id).with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?);
    let invoices = TopicStart::new(TopicName::new("invoices")?, TopicId::new(INVOICES_ID)?);
    let mut world = World::new(WorldStart::new(CLUSTER).with_topic(orders).with_topic(invoices))?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let consumer_group = |world: &World| {
        world
            .group(&payments)
            .and_then(|group| group.consumer())
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("payments is a consumer group"))
    };
    // A member of the consumer protocol makes the group a group of the consumer protocol. It subscribes to
    // `invoices` alone, so no member has a partition of `orders`.
    let joined = coordinator.consumer_group_heartbeat(
        &mut world,
        &arrived(CONSUMER_HEARTBEAT_VERSION, Instant::ZERO)?,
        &consumer_join().with_subscribed_topic_names(Some(vec![WireTopicName(StrBytes::from_static_str("invoices"))])),
    );
    assert_eq!(
        joined.response.error_code,
        ErrorCode::to_wire(None),
        "{:?}",
        joined.response
    );

    let of_one_member = consumer_group(&world)?.epoch;

    // A static member of the classic protocol joins: it gets its member ID at once, and the group a new epoch. It
    // subscribes to `orders`, and has every partition of it at once, in the epoch that its answer names as the
    // generation.
    let join_static = join_request("", &[])?.with_group_instance_id(Some(text(STATIC_INSTANCE)));
    let Reply::Now(first) = coordinator
        .join(&mut world, &arrived(JOIN_VERSION, Instant::ZERO)?, &join_static)
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(first.error_code, ErrorCode::to_wire(None), "{first:?}");
    let first_member = MemberId::new(first.member_id.as_str())?;
    let before = consumer_group(&world)?;
    assert!(before.epoch > of_one_member);
    let replaced = &before.members[&first_member];
    let every_partition_of_orders = [0_u32, 1, 2, 3].map(|partition| (orders_id, partition));
    let partitions = |assignment: &gaslightmq_world::Assignment| -> Vec<(TopicId, u32)> {
        assignment
            .iter()
            .map(|(topic, partition)| (topic, partition.value()))
            .collect()
    };
    assert_eq!(replaced.epoch, MemberEpoch(before.assignment_epoch.0));
    assert_eq!(i64::from(first.generation_id), i64::from(replaced.epoch.0));
    assert_eq!(partitions(&replaced.assigned), every_partition_of_orders);

    // Its process starts again, and joins as the same instance without a member ID. Kafka copies the member under a
    // new member ID. The copy subscribes to what the member subscribed to, so the group keeps its epoch and the
    // target assignment that it had.
    let Reply::Now(second) = coordinator
        .join(&mut world, &arrived(JOIN_VERSION, Instant::ZERO)?, &join_static)
        .reply
    else {
        anyhow::bail!("a classic member of a consumer group never waits");
    };
    assert_eq!(second.error_code, ErrorCode::to_wire(None), "{second:?}");
    let second_member = MemberId::new(second.member_id.as_str())?;
    assert_ne!(second_member, first_member);
    let group = consumer_group(&world)?;
    assert_eq!(group.epoch, before.epoch);
    assert_eq!(group.assignment_epoch, before.assignment_epoch);
    assert!(!group.members.contains_key(&first_member));
    let copy = &group.members[&second_member];
    assert_eq!(copy.instance, replaced.instance);
    assert_eq!(copy.subscribed_topics, replaced.subscribed_topics);
    assert_eq!(copy.target, replaced.target);
    // The copy starts from the epoch 0, and takes the epoch of the target assignment at once: the epoch that the
    // member had, and the generation that both answers name.
    assert_eq!(copy.epoch, MemberEpoch(group.assignment_epoch.0));
    assert_eq!(copy.epoch, replaced.epoch);
    assert_eq!(copy.previous_epoch, MemberEpoch(0));
    assert_eq!(second.generation_id, first.generation_id);
    // It has the partitions that the member had, each from the epoch in which the member was given it, and none
    // to give up.
    assert_eq!(copy.state, MemberState::Stable);
    assert_eq!(partitions(&copy.assigned), every_partition_of_orders);
    assert!(copy.pending_revocation.is_empty(), "{:?}", copy.pending_revocation);
    assert_eq!(copy.assignment_epochs.len(), every_partition_of_orders.len());
    assert_eq!(copy.assignment_epochs, replaced.assignment_epochs);
    assert!(copy.assignment_epochs.values().all(|given| *given == copy.epoch));
    Ok(())
}
