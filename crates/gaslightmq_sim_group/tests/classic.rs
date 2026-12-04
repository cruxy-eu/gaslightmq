//! The classic group protocol, driven by hand on a virtual clock.
//!
//! A member that joins with version 9 learns its member ID first, as a consumer of Kafka does.
//! Where a test needs members and not that first step, they join with version 3, which hands out the ID at once.

use anyhow::bail;
use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::{Answer, Arrived, GroupCoordinator, Reply, Wait, WaitsFor};
use gaslightmq_wire::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::join_group_response::JoinGroupResponseMember;
use gaslightmq_wire::messages::leave_group_request::MemberIdentity;
use gaslightmq_wire::messages::leave_group_response::MemberResponse;
use gaslightmq_wire::messages::list_groups_response::ListedGroup;
use gaslightmq_wire::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use gaslightmq_wire::messages::offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics};
use gaslightmq_wire::messages::sync_group_request::SyncGroupRequestAssignment;
use gaslightmq_wire::messages::{
    DescribeGroupsRequest, GroupId as WireGroupId, HeartbeatRequest, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, ListGroupsRequest, OffsetCommitRequest, OffsetFetchRequest, SyncGroupRequest, SyncGroupResponse,
    TopicName as WireTopicName,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Api, Response};
use gaslightmq_world::{ClassicGroupState, CommittedOffset, Generation, Group, TopicStart, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const JOIN_VERSION: i16 = 9;
/// The last version of `JoinGroup` that hands out a member ID without `MEMBER_ID_REQUIRED`.
const JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED: i16 = 3;
const SYNC_VERSION: i16 = 5;
const HEARTBEAT_VERSION: i16 = 4;
const LEAVE_VERSION: i16 = 5;
const COMMIT_VERSION: i16 = 9;
const FETCH_VERSION: i16 = 9;
const DESCRIBE_VERSION: i16 = 6;
const LIST_VERSION: i16 = 5;
const SESSION_TIMEOUT: Duration = Duration::from_secs(10);
const REBALANCE_TIMEOUT: Duration = Duration::from_secs(30);
/// `group.initial.rebalance.delay.ms` of a World that sets none.
const INITIAL_DELAY: Duration = Duration::from_secs(3);
/// The `client.id` of the consumers of the group `payments`.
const PAYMENTS_CONSUMER: &str = "consumer-payments-1";
const SECOND_PAYMENTS_CONSUMER: &str = "consumer-payments-2";
/// The host that the consumer of the group `payments` connects from.
const PAYMENTS_HOST: &str = "10.0.4.27";
/// What a consumer commits with its offsets.
const COMMITTED_LEADER_EPOCH: i32 = 4;
const COMMITTED_METADATA: &str = "after order 41";
const SUBSCRIPTION: &[u8] = b"subscribes to orders";
const ASSIGNMENT_ONE: &[u8] = b"orders/0";
const ASSIGNMENT_TWO: &[u8] = b"orders/1";

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_owned())
}

fn payments_group() -> WireGroupId {
    WireGroupId(StrBytes::from_static_str("payments"))
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

/// A `JoinGroup` of a consumer that subscribes with the assignor `range`.
fn join_request(member: &str) -> JoinGroupRequest {
    JoinGroupRequest::default()
        .with_group_id(payments_group())
        .with_session_timeout_ms(millis(SESSION_TIMEOUT))
        .with_rebalance_timeout_ms(millis(REBALANCE_TIMEOUT))
        .with_member_id(text(member))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(SUBSCRIPTION)),
        ])
}

/// A `SyncGroup` in `generation`, with the assignments that a leader brings.
fn sync_request(generation: i32, member: &str, assignments: &[(&str, &'static [u8])]) -> SyncGroupRequest {
    SyncGroupRequest::default()
        .with_group_id(payments_group())
        .with_generation_id(generation)
        .with_member_id(text(member))
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .with_assignments(
            assignments
                .iter()
                .map(|(member, assignment)| {
                    SyncGroupRequestAssignment::default()
                        .with_member_id(text(member))
                        .with_assignment(Bytes::from_static(assignment))
                })
                .collect(),
        )
}

fn heartbeat_request(generation: i32, member: &str) -> HeartbeatRequest {
    HeartbeatRequest::default()
        .with_group_id(payments_group())
        .with_generation_id(generation)
        .with_member_id(text(member))
}

fn synced(assignment: &'static [u8]) -> SyncGroupResponse {
    SyncGroupResponse::default()
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .with_assignment(Bytes::from_static(assignment))
}

#[test]
fn one_member_joins_and_syncs() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let arrived = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at: Instant::ZERO,
    };

    // A member without an ID learns its ID first.
    let handled = coordinator.join(&mut world, &arrived, &join_request(""));
    let Reply::Now(required) = handled.reply else {
        bail!("the first join waits: {handled:?}");
    };
    assert_eq!(required.error_code, ErrorCode::MEMBER_ID_REQUIRED.value());
    assert!(
        required.member_id.starts_with(&format!("{PAYMENTS_CONSUMER}-")),
        "{required:?}"
    );
    let member = required.member_id;

    // With its ID, it waits for more members, for `group.initial.rebalance.delay.ms`.
    let handled = coordinator.join(&mut world, &arrived, &join_request(&member));
    let over = Instant::ZERO + INITIAL_DELAY;
    assert_eq!(
        handled.reply,
        Reply::Waits(Wait {
            waits_for: WaitsFor::Members {
                group: payments.clone()
            },
            member: MemberId::new(member.as_str())?,
            until: over,
        })
    );
    assert_eq!(coordinator.waits_until(), Some(over));

    // Nobody else comes: it leads generation 1 alone.
    let settled = coordinator.advance_to(&mut world, over);
    let joined = JoinGroupResponse::default()
        .with_generation_id(1)
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .with_leader(member.clone())
        .with_member_id(member.clone())
        .with_members(vec![
            JoinGroupResponseMember::default()
                .with_member_id(member.clone())
                .with_metadata(Bytes::from_static(SUBSCRIPTION)),
        ]);
    assert_eq!(
        settled.answers,
        [Answer::Join {
            group: payments.clone(),
            member: MemberId::new(member.as_str())?,
            response: joined
        }]
    );
    assert!(settled.groups_changed);

    // As the leader, it brings the assignment, and gets its own at once.
    let arrived = Arrived {
        version: SYNC_VERSION,
        at: over,
        ..arrived
    };
    let sync = sync_request(1, &member, &[(&member, ASSIGNMENT_ONE)]);
    let handled = coordinator.sync(&mut world, &arrived, &sync);
    assert_eq!(handled.reply, Reply::Now(synced(ASSIGNMENT_ONE)));

    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert_eq!(group.generation, Generation(1));
    assert_eq!(group.state, ClassicGroupState::Stable);
    // Its session ends a session timeout after the sync.
    assert_eq!(coordinator.waits_until(), Some(over + SESSION_TIMEOUT));
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the test follows one rebalance from the member that comes to the assignment of both"
)]
fn a_second_member_rebalances_the_group() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let first = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at: Instant::ZERO,
    };

    // The first member leads generation 1 alone.
    let Reply::Now(required) = coordinator.join(&mut world, &first, &join_request("")).reply else {
        bail!("a member ID is required");
    };
    let one = required.member_id.to_string();
    coordinator.join(&mut world, &first, &join_request(&one));
    let stable = Instant::ZERO + INITIAL_DELAY;
    coordinator.advance_to(&mut world, stable);
    let at_stable = Arrived {
        version: SYNC_VERSION,
        at: stable,
        ..first.clone()
    };
    coordinator.sync(
        &mut world,
        &at_stable,
        &sync_request(1, &one, &[(&one, ASSIGNMENT_ONE)]),
    );

    // A second member comes, and waits for the first to join again.
    let second_comes = stable + Duration::from_secs(2);
    let second = Arrived {
        client: Some(ClientId::new(SECOND_PAYMENTS_CONSUMER)?),
        host: None,
        at: second_comes,
        ..first.clone()
    };
    let Reply::Now(required) = coordinator.join(&mut world, &second, &join_request("")).reply else {
        bail!("a member ID is required");
    };
    let two = required.member_id.to_string();
    let handled = coordinator.join(&mut world, &second, &join_request(&two));
    assert_eq!(
        handled.reply,
        Reply::Waits(Wait {
            waits_for: WaitsFor::Members {
                group: payments.clone()
            },
            member: MemberId::new(&two)?,
            until: second_comes + REBALANCE_TIMEOUT,
        })
    );

    // The heartbeat of the first member tells it to join again.
    let beat = Arrived {
        version: HEARTBEAT_VERSION,
        at: second_comes + Duration::from_secs(1),
        ..first.clone()
    };
    let response = coordinator.heartbeat(&mut world, &beat, &heartbeat_request(1, &one));
    assert_eq!(response.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());

    // It joins again, and both learn generation 2 at once: the leader with every member, the other without.
    let rejoin = Arrived {
        at: beat.at,
        ..first.clone()
    };
    let handled = coordinator.join(&mut world, &rejoin, &join_request(&one));
    let generation_two = JoinGroupResponse::default()
        .with_generation_id(2)
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .with_leader(text(&one));
    let member = |id: &str| {
        JoinGroupResponseMember::default()
            .with_member_id(text(id))
            .with_metadata(Bytes::from_static(SUBSCRIPTION))
    };
    let mut both = vec![member(&one), member(&two)];
    both.sort_by(|a, b| a.member_id.cmp(&b.member_id));
    assert_eq!(
        handled.reply,
        Reply::Now(generation_two.clone().with_member_id(text(&one)).with_members(both))
    );
    assert_eq!(
        handled.settled.answers,
        [Answer::Join {
            group: payments.clone(),
            member: MemberId::new(two.as_str())?,
            response: generation_two.with_member_id(text(&two))
        }]
    );

    // The second member waits for its assignment, until the leader brings it.
    let sync_at = Arrived {
        version: SYNC_VERSION,
        ..rejoin.clone()
    };
    let handled = coordinator.sync(&mut world, &sync_at, &sync_request(2, &two, &[]));
    assert_eq!(
        handled.reply,
        Reply::Waits(Wait {
            waits_for: WaitsFor::Assignment {
                group: payments.clone(),
                generation: Generation(2)
            },
            member: MemberId::new(&two)?,
            until: rejoin.at + REBALANCE_TIMEOUT,
        })
    );
    let assignments = [(one.as_str(), ASSIGNMENT_ONE), (two.as_str(), ASSIGNMENT_TWO)];
    let handled = coordinator.sync(&mut world, &sync_at, &sync_request(2, &one, &assignments));
    assert_eq!(handled.reply, Reply::Now(synced(ASSIGNMENT_ONE)));
    assert_eq!(
        handled.settled.answers,
        [Answer::Sync {
            group: payments.clone(),
            member: MemberId::new(two.as_str())?,
            response: synced(ASSIGNMENT_TWO)
        }]
    );

    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert_eq!(group.generation, Generation(2));
    assert_eq!(group.state, ClassicGroupState::Stable);
    assert_eq!(group.members.len(), 2);
    Ok(())
}

#[test]
fn a_member_whose_session_ends_leaves_and_the_group_rebalances() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at: Instant::ZERO,
    };

    // Two members join within the initial delay, which waits once more for the second.
    // A member of version 3 gets its ID within its join, and waits as that member.
    let first = coordinator.join(&mut world, &join_at, &join_request(""));
    let Reply::Waits(first_waits) = first.reply else {
        bail!("the first member waits for more: {first:?}");
    };
    let second_joins = Arrived {
        at: Instant::ZERO + Duration::from_secs(1),
        ..join_at.clone()
    };
    coordinator.join(&mut world, &second_joins, &join_request(""));
    let first_delay = coordinator.advance_to(&mut world, Instant::ZERO + INITIAL_DELAY);
    assert_eq!(first_delay.answers, []);
    let joined_at = Instant::ZERO + INITIAL_DELAY + INITIAL_DELAY;
    let settled = coordinator.advance_to(&mut world, joined_at);
    let [
        Answer::Join { response: leader, .. },
        Answer::Join { response: other, .. },
    ] = settled.answers.as_slice()
    else {
        bail!("both members join: {settled:?}");
    };
    assert_eq!(
        first_waits.member.as_str(),
        leader.member_id.as_str(),
        "the first member waited, and leads"
    );
    let (leader, other) = (leader.member_id.to_string(), other.member_id.to_string());
    let sync_at = Arrived {
        version: SYNC_VERSION,
        at: joined_at,
        ..join_at.clone()
    };
    let assignments = [(leader.as_str(), ASSIGNMENT_ONE), (other.as_str(), ASSIGNMENT_TWO)];
    coordinator.sync(&mut world, &sync_at, &sync_request(1, &other, &[]));
    coordinator.sync(&mut world, &sync_at, &sync_request(1, &leader, &assignments));

    // The leader sends heartbeats, and the other member falls silent.
    let beat = Arrived {
        version: HEARTBEAT_VERSION,
        at: joined_at + Duration::from_secs(8),
        ..join_at.clone()
    };
    let response = coordinator.heartbeat(&mut world, &beat, &heartbeat_request(1, &leader));
    assert_eq!(response.error_code, 0);
    assert_eq!(coordinator.waits_until(), Some(joined_at + SESSION_TIMEOUT));

    // Its session ends without any real wait, and the group rebalances without it.
    let settled = coordinator.advance_to(&mut world, joined_at + SESSION_TIMEOUT);
    assert!(settled.groups_changed);
    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [leader.as_str()]
    );
    assert_eq!(group.state, ClassicGroupState::PreparingRebalance);

    let beat = Arrived {
        at: joined_at + Duration::from_secs(11),
        ..beat
    };
    let response = coordinator.heartbeat(&mut world, &beat, &heartbeat_request(1, &leader));
    assert_eq!(response.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());
    let response = coordinator.heartbeat(&mut world, &beat, &heartbeat_request(1, &other));
    assert_eq!(response.error_code, ErrorCode::UNKNOWN_MEMBER_ID.value());

    // The leader joins again, alone, and generation 2 starts at once.
    let rejoin = Arrived { at: beat.at, ..join_at };
    let handled = coordinator.join(&mut world, &rejoin, &join_request(&leader));
    let Reply::Now(response) = handled.reply else {
        bail!("the last member waits");
    };
    assert_eq!(response.generation_id, 2);
    assert_eq!(response.members.len(), 1);
    Ok(())
}

#[test]
fn members_leave() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at: Instant::ZERO,
    };
    coordinator.join(&mut world, &join_at, &join_request(""));
    let static_member = join_request("").with_group_instance_id(Some(StrBytes::from_static_str("etl-0")));
    let static_at = Arrived {
        version: JOIN_VERSION,
        ..join_at.clone()
    };
    coordinator.join(&mut world, &static_at, &static_member);
    // The second member came within the initial delay, so the rebalance waits that long once more.
    let joined_at = Instant::ZERO + INITIAL_DELAY + INITIAL_DELAY;
    let settled = coordinator.advance_to(&mut world, joined_at);
    let [Answer::Join { response: one, .. }, Answer::Join { response: two, .. }] = settled.answers.as_slice() else {
        bail!("both members join: {settled:?}");
    };
    let (dynamic, fixed) = if one.member_id.starts_with("etl-0-") {
        (two.member_id.to_string(), one.member_id.to_string())
    } else {
        (one.member_id.to_string(), two.member_id.to_string())
    };

    // The static member leaves by its instance alone, and an unknown member is unknown.
    let leave_at = Arrived {
        version: LEAVE_VERSION,
        at: joined_at,
        ..join_at.clone()
    };
    let leave = LeaveGroupRequest::default()
        .with_group_id(payments_group())
        .with_members(vec![
            MemberIdentity::default().with_group_instance_id(Some(StrBytes::from_static_str("etl-0"))),
            MemberIdentity::default().with_member_id(StrBytes::from_static_str("nobody")),
        ]);
    let left = coordinator.leave(&mut world, &leave_at, &leave);
    assert_eq!(
        left.response.members,
        [
            MemberResponse::default().with_group_instance_id(Some(StrBytes::from_static_str("etl-0"))),
            MemberResponse::default()
                .with_member_id(StrBytes::from_static_str("nobody"))
                .with_group_instance_id(None)
                .with_error_code(ErrorCode::UNKNOWN_MEMBER_ID.value()),
        ]
    );
    assert!(left.settled.groups_changed);
    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert!(!group.members.contains_key(fixed.as_str()));
    assert_eq!(group.state, ClassicGroupState::PreparingRebalance);

    // The other member waits to join generation 2. When it leaves, its wait ends as unknown, and the group is empty.
    let rejoin = Arrived {
        at: leave_at.at,
        ..join_at
    };
    let handled = coordinator.join(&mut world, &rejoin, &join_request(&dynamic));
    let Reply::Now(response) = handled.reply else {
        bail!("the only member waits");
    };
    assert_eq!(response.generation_id, 2);
    let leave = LeaveGroupRequest::default()
        .with_group_id(payments_group())
        .with_members(vec![MemberIdentity::default().with_member_id(text(&dynamic))]);
    let left = coordinator.leave(&mut world, &leave_at, &leave);
    assert_eq!(left.response.members[0].error_code, 0);
    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert!(group.members.is_empty());
    assert_eq!(group.generation, Generation(3));
    assert_eq!(coordinator.waits_until(), None);
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the test commits and refuses commits, then fetches what it committed in both layouts of the request"
)]
fn a_group_commits_and_fetches_offsets() -> anyhow::Result<()> {
    let orders = TopicName::new("orders")?;
    let start = WorldStart::new(CLUSTER).with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?));
    let mut world = World::new(start)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: None,
        host: None,
        at: Instant::ZERO,
    };
    coordinator.join(&mut world, &join_at, &join_request(""));
    let settled = coordinator.advance_to(&mut world, Instant::ZERO + INITIAL_DELAY);
    let [Answer::Join { response, .. }] = settled.answers.as_slice() else {
        bail!("the member joins: {settled:?}");
    };
    let member = response.member_id.to_string();
    let sync_at = Arrived {
        version: SYNC_VERSION,
        at: Instant::ZERO + INITIAL_DELAY,
        ..join_at.clone()
    };
    coordinator.sync(
        &mut world,
        &sync_at,
        &sync_request(1, &member, &[(&member, ASSIGNMENT_ONE)]),
    );

    let commit_at = Arrived {
        version: COMMIT_VERSION,
        ..sync_at.clone()
    };
    let commit = |generation: i32, member: &str, partition: i32, offset: i64| {
        OffsetCommitRequest::default()
            .with_group_id(payments_group())
            .with_generation_id_or_member_epoch(generation)
            .with_member_id(text(member))
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(WireTopicName(StrBytes::from_static_str("orders")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(partition)
                            .with_committed_offset(offset)
                            .with_committed_leader_epoch(COMMITTED_LEADER_EPOCH)
                            .with_committed_metadata(Some(StrBytes::from_static_str(COMMITTED_METADATA))),
                    ]),
            ])
    };
    let error =
        |response: &gaslightmq_wire::messages::OffsetCommitResponse| response.topics[0].partitions[0].error_code;

    // The member commits in its generation.
    let response = coordinator.commit_offsets(&mut world, &commit_at, &commit(1, &member, 0, 42));
    assert_eq!(error(&response), 0);
    // A stale generation, a client outside a group with members, and a partition that the World lacks are refused.
    let response = coordinator.commit_offsets(&mut world, &commit_at, &commit(0, &member, 0, 7));
    assert_eq!(error(&response), ErrorCode::ILLEGAL_GENERATION.value());
    let response = coordinator.commit_offsets(&mut world, &commit_at, &commit(-1, "", 0, 7));
    assert_eq!(error(&response), ErrorCode::UNKNOWN_MEMBER_ID.value());
    let response = coordinator.commit_offsets(&mut world, &commit_at, &commit(1, &member, 5, 7));
    assert_eq!(error(&response), ErrorCode::UNKNOWN_TOPIC_OR_PARTITION.value());

    let committed = world
        .group(&payments)
        .map(Group::committed)
        .cloned()
        .unwrap_or_default();
    let forty_two = CommittedOffset {
        offset: Offset::from(42),
        leader_epoch: Some(LeaderEpoch::from(4)),
        metadata: COMMITTED_METADATA.to_owned(),
    };
    assert_eq!(
        committed,
        [(orders.partition(PartitionNumber::from(0)), forty_two)].into()
    );

    // A fetch of version 8 or later asks about groups; one of a group that the node does not coordinate is refused.
    let fetch_at = Arrived {
        version: FETCH_VERSION,
        ..sync_at.clone()
    };
    let fetch = OffsetFetchRequest::default().with_groups(vec![
        OffsetFetchRequestGroup::default()
            .with_group_id(payments_group())
            .with_topics(Some(vec![
                OffsetFetchRequestTopics::default()
                    .with_name(WireTopicName(StrBytes::from_static_str("orders")))
                    .with_partition_indexes(vec![0, 1]),
            ])),
    ]);
    let response = coordinator.fetch_offsets(&mut world, &fetch_at, &fetch);
    let partitions = &response.groups[0].topics[0].partitions;
    assert_eq!(response.groups[0].error_code, 0);
    assert_eq!(
        partitions
            .iter()
            .map(|partition| {
                (
                    partition.partition_index,
                    partition.committed_offset,
                    partition.committed_leader_epoch,
                    partition.metadata.as_deref(),
                )
            })
            .collect::<Vec<_>>(),
        [
            (0, 42, COMMITTED_LEADER_EPOCH, Some(COMMITTED_METADATA)),
            (1, -1, -1, Some(""))
        ]
    );

    // A fetch of version 7 asks about one group, here about every partition with an offset.
    let fetch_at = Arrived { version: 7, ..fetch_at };
    let fetch = OffsetFetchRequest::default()
        .with_group_id(payments_group())
        .with_topics(None);
    let response = coordinator.fetch_offsets(&mut world, &fetch_at, &fetch);
    assert_eq!(response.error_code, 0);
    assert_eq!(response.topics[0].name.as_str(), "orders");
    assert_eq!(response.topics[0].partitions[0].committed_offset, 42);
    Ok(())
}

#[test]
fn groups_are_described_and_listed() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: Some(PAYMENTS_HOST.parse()?),
        at: Instant::ZERO,
    };
    coordinator.join(&mut world, &join_at, &join_request(""));
    let settled = coordinator.advance_to(&mut world, Instant::ZERO + INITIAL_DELAY);
    let [Answer::Join { response, .. }] = settled.answers.as_slice() else {
        bail!("the member joins: {settled:?}");
    };
    let member = response.member_id.to_string();

    // While the group waits for the assignment, it tells no metadata and no assignment.
    let describe_at = Arrived {
        version: DESCRIBE_VERSION,
        at: Instant::ZERO + INITIAL_DELAY,
        ..join_at.clone()
    };
    let describe = DescribeGroupsRequest::default().with_groups(vec![payments_group(), WireGroupId(text("nobody"))]);
    let response = coordinator.describe_groups(&mut world, &describe_at, &describe);
    let described_member = DescribedGroupMember::default()
        .with_member_id(text(&member))
        .with_client_id(StrBytes::from_static_str(PAYMENTS_CONSUMER))
        // Kafka writes the host as Java writes an address.
        .with_client_host(StrBytes::from_static_str("/10.0.4.27"));
    assert_eq!(
        response.groups[0],
        DescribedGroup::default()
            .with_group_id(payments_group())
            .with_group_state(StrBytes::from_static_str("CompletingRebalance"))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_members(vec![described_member.clone()])
    );
    // A group that nobody joined is not there.
    assert_eq!(
        response.groups[1],
        DescribedGroup::default()
            .with_group_id(WireGroupId(text("nobody")))
            .with_error_code(ErrorCode::GROUP_ID_NOT_FOUND.value())
            .with_error_message(Some(StrBytes::from_static_str("Group nobody not found.")))
            .with_group_state(StrBytes::from_static_str("Dead"))
    );

    let sync_at = Arrived {
        version: SYNC_VERSION,
        ..describe_at.clone()
    };
    coordinator.sync(
        &mut world,
        &sync_at,
        &sync_request(1, &member, &[(&member, ASSIGNMENT_ONE)]),
    );
    let response = coordinator.describe_groups(&mut world, &describe_at, &describe);
    assert_eq!(
        response.groups[0],
        DescribedGroup::default()
            .with_group_id(payments_group())
            .with_group_state(StrBytes::from_static_str("Stable"))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocol_data(StrBytes::from_static_str("range"))
            .with_members(vec![
                described_member
                    .with_member_metadata(Bytes::from_static(SUBSCRIPTION))
                    .with_member_assignment(Bytes::from_static(ASSIGNMENT_ONE)),
            ])
    );

    // The node lists the groups that it coordinates, of the states that the request asks for.
    let list_at = Arrived {
        version: LIST_VERSION,
        ..describe_at
    };
    let response = coordinator.list_groups(&world, &list_at, &ListGroupsRequest::default());
    assert_eq!(
        response.groups,
        [ListedGroup::default()
            .with_group_id(payments_group())
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_group_state(StrBytes::from_static_str("Stable"))
            .with_group_type(StrBytes::from_static_str("classic"))]
    );
    let empty_only = ListGroupsRequest::default().with_states_filter(vec![StrBytes::from_static_str("empty")]);
    let response = coordinator.list_groups(&world, &list_at, &empty_only);
    assert_eq!(response.groups, []);
    Ok(())
}

#[test]
fn find_coordinator_follows_the_world() -> anyhow::Result<()> {
    let start = WorldStart::new(CLUSTER).with_nodes([BrokerId::from(1), BrokerId::from(2), BrokerId::from(3)]);
    let mut world = World::new(start)?;
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;

    // Kafka's hash of "payments" picks the third node.
    assert_eq!(
        coordinator.find_coordinator(&mut world, &payments),
        Some(BrokerId::from(3))
    );

    // Another node refuses the group.
    let elsewhere = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: None,
        host: None,
        at: Instant::ZERO,
    };
    let handled = coordinator.join(&mut world, &elsewhere, &join_request(""));
    let Reply::Now(response) = handled.reply else {
        bail!("a join on another node waits");
    };
    assert_eq!(response.error_code, ErrorCode::NOT_COORDINATOR.value());

    // A join waits on the coordinator. The coordinator moves, and the wait ends with NOT_COORDINATOR.
    let at_coordinator = Arrived {
        node: BrokerId::from(3),
        ..elsewhere.clone()
    };
    let handled = coordinator.join(&mut world, &at_coordinator, &join_request(""));
    assert!(matches!(handled.reply, Reply::Waits(_)), "{handled:?}");
    let moved_at = Instant::ZERO + Duration::from_secs(1);
    let moves = Incident::CoordinatorMoves {
        coordinator: Coordinator::Group(payments.clone()),
        to: Some(BrokerId::from(2)),
    };
    world.apply(moves, moved_at)?;
    let settled = coordinator.incident_applied(&mut world, moved_at);
    let [Answer::Join { group, response, .. }] = settled.answers.as_slice() else {
        bail!("the waiting join is answered: {settled:?}");
    };
    assert_eq!(group, &payments);
    assert_eq!(response.error_code, ErrorCode::NOT_COORDINATOR.value());
    assert_eq!(
        coordinator.find_coordinator(&mut world, &payments),
        Some(BrokerId::from(2))
    );
    let handled = coordinator.join(
        &mut world,
        &Arrived {
            at: moved_at,
            ..at_coordinator
        },
        &join_request(""),
    );
    assert!(
        matches!(&handled.reply, Reply::Now(response) if response.error_code == ErrorCode::NOT_COORDINATOR.value()),
        "{handled:?}"
    );

    // While the node that coordinates the group is down, no node coordinates it.
    let down = Incident::BrokerGoesDown {
        broker: BrokerId::from(2),
        failover: false,
    };
    world.apply(down, moved_at)?;
    coordinator.incident_applied(&mut world, moved_at);
    assert_eq!(coordinator.find_coordinator(&mut world, &payments), None);
    Ok(())
}

#[test]
fn a_rebalance_incident_makes_every_member_join_again() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: None,
        host: None,
        at: Instant::ZERO,
    };
    coordinator.join(&mut world, &join_at, &join_request(""));
    let stable = Instant::ZERO + INITIAL_DELAY;
    let settled = coordinator.advance_to(&mut world, stable);
    let [Answer::Join { response, .. }] = settled.answers.as_slice() else {
        bail!("the member joins: {settled:?}");
    };
    let member = response.member_id.to_string();
    let sync_at = Arrived {
        version: SYNC_VERSION,
        at: stable,
        ..join_at.clone()
    };
    coordinator.sync(
        &mut world,
        &sync_at,
        &sync_request(1, &member, &[(&member, ASSIGNMENT_ONE)]),
    );

    world.apply(
        Incident::Rebalance {
            group: payments.clone(),
        },
        stable,
    )?;
    coordinator.incident_applied(&mut world, stable);
    let state = world.group(&payments).and_then(Group::classic).map(|group| group.state);
    assert_eq!(state, Some(ClassicGroupState::PreparingRebalance));
    let beat = Arrived {
        version: HEARTBEAT_VERSION,
        ..sync_at
    };
    let response = coordinator.heartbeat(&mut world, &beat, &heartbeat_request(1, &member));
    assert_eq!(response.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());
    let handled = coordinator.join(&mut world, &Arrived { at: stable, ..join_at }, &join_request(&member));
    assert!(
        matches!(&handled.reply, Reply::Now(response) if response.generation_id == 2),
        "{handled:?}"
    );
    Ok(())
}

#[test]
fn a_static_member_that_joins_again_keeps_its_place() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION,
        client: None,
        host: None,
        at: Instant::ZERO,
    };
    let join = join_request("").with_group_instance_id(Some(StrBytes::from_static_str("etl-0")));

    // A static member gets its member ID at once, without MEMBER_ID_REQUIRED, and waits as that member.
    let handled = coordinator.join(&mut world, &join_at, &join);
    let Reply::Waits(wait) = handled.reply else {
        bail!("the first member waits for more: {handled:?}");
    };
    let stable = Instant::ZERO + INITIAL_DELAY;
    let settled = coordinator.advance_to(&mut world, stable);
    let [Answer::Join { member, response, .. }] = settled.answers.as_slice() else {
        bail!("the member joins: {settled:?}");
    };
    assert_eq!(&wait.member, member, "the answer names the member that waited");
    let old = response.member_id.to_string();
    assert!(old.starts_with("etl-0-"), "{old}");
    let sync_at = Arrived {
        version: SYNC_VERSION,
        at: stable,
        ..join_at.clone()
    };
    coordinator.sync(&mut world, &sync_at, &sync_request(1, &old, &[(&old, ASSIGNMENT_ONE)]));

    // It restarts and joins without its member ID: it gets a new one in the same generation, and skips the assignment.
    let handled = coordinator.join(&mut world, &Arrived { at: stable, ..join_at }, &join);
    let Reply::Now(response) = handled.reply else {
        bail!("a static member of a stable group waits");
    };
    assert_ne!(response.member_id.as_str(), old);
    assert_eq!(response.generation_id, 1);
    assert!(response.skip_assignment);

    // The old member ID is fenced.
    let beat = Arrived {
        version: HEARTBEAT_VERSION,
        ..sync_at
    };
    let request = heartbeat_request(1, &old).with_group_instance_id(Some(StrBytes::from_static_str("etl-0")));
    let response = coordinator.heartbeat(&mut world, &beat, &request);
    assert_eq!(response.error_code, ErrorCode::FENCED_INSTANCE_ID.value());
    Ok(())
}

#[test]
fn every_answer_encodes_at_the_version_of_its_request() -> anyhow::Result<()> {
    for version in 0..=JOIN_VERSION {
        let mut world = World::empty(CLUSTER);
        let mut coordinator = GroupCoordinator::new();
        let join_at = Arrived {
            node: BrokerId::from(1),
            version,
            client: None,
            host: None,
            at: Instant::ZERO,
        };
        let join = join_request("").with_group_instance_id((version >= 5).then(|| StrBytes::from_static_str("etl-0")));
        let join = if version == 0 {
            join.with_rebalance_timeout_ms(-1)
        } else {
            join
        };
        let handled = coordinator.join(&mut world, &join_at, &join);
        let join = if let Reply::Now(required) = handled.reply {
            // From version 4, a member that is not static learns its member ID first.
            Response::new(Api::of::<JoinGroupRequest>(version), 1, &required)?;
            let join = join.with_member_id(required.member_id);
            coordinator.join(&mut world, &join_at, &join);
            join
        } else {
            join
        };
        let settled = coordinator.advance_to(&mut world, Instant::ZERO + INITIAL_DELAY);
        let [Answer::Join { response, .. }] = settled.answers.as_slice() else {
            bail!("the member joins at version {version}: {settled:?}");
        };
        Response::new(Api::of::<JoinGroupRequest>(version), 1, response)?;
        let refused = coordinator.join(
            &mut world,
            &Arrived {
                node: BrokerId::from(2),
                ..join_at
            },
            &join,
        );
        let Reply::Now(refused) = refused.reply else {
            bail!("a join on another node waits");
        };
        Response::new(Api::of::<JoinGroupRequest>(version), 2, &refused)?;
    }
    Ok(())
}

#[test]
fn the_same_requests_give_the_same_answers() -> anyhow::Result<()> {
    let run = || -> anyhow::Result<Vec<String>> {
        let mut world = World::empty(CLUSTER);
        let mut coordinator = GroupCoordinator::new();
        let mut seen = Vec::new();
        for second in [0, 1] {
            let at = Arrived {
                node: BrokerId::from(1),
                version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
                client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
                host: None,
                at: Instant::ZERO + Duration::from_secs(second),
            };
            seen.push(format!("{:?}", coordinator.join(&mut world, &at, &join_request(""))));
        }
        seen.push(format!(
            "{:?}",
            coordinator.advance_to(&mut world, Instant::ZERO + Duration::from_mins(1))
        ));
        seen.push(format!("{world:?}"));
        Ok(seen)
    };
    assert_eq!(run()?, run()?);
    Ok(())
}

#[test]
fn a_forgotten_call_gets_no_answer_and_its_member_stays() -> anyhow::Result<()> {
    let mut world = World::empty(CLUSTER);
    let mut coordinator = GroupCoordinator::new();
    let payments = GroupId::new("payments")?;
    let join_at = Arrived {
        node: BrokerId::from(1),
        version: JOIN_VERSION_WITHOUT_MEMBER_ID_REQUIRED,
        client: Some(ClientId::new(PAYMENTS_CONSUMER)?),
        host: None,
        at: Instant::ZERO,
    };
    coordinator.join(&mut world, &join_at, &join_request(""));
    let Some(member) = world
        .group(&payments)
        .and_then(Group::classic)
        .and_then(|group| group.members.keys().next().cloned())
    else {
        bail!("the member is in the group");
    };

    // The connection of the member closes while its join waits.
    coordinator.forget(&payments, &member);
    let settled = coordinator.advance_to(&mut world, Instant::ZERO + INITIAL_DELAY);
    assert_eq!(settled.answers, []);
    let Some(group) = world.group(&payments).and_then(Group::classic) else {
        bail!("payments is no group of the classic protocol");
    };
    assert_eq!(group.generation, Generation(1));
    assert!(group.members.contains_key(&member));
    Ok(())
}
