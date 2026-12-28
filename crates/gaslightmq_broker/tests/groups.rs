//! What the broker routes to the coordinators of its groups: members that join, sync, beat, commit and time out,
//! the calls that wait for them, and a coordinator that moves.

use std::num::NonZeroU32;
use std::time::Duration;

use bytes::Bytes;
use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::find_coordinator_request::FindCoordinatorRequest;
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use gaslightmq_wire::messages::offset_fetch_request::OffsetFetchRequestTopic;
use gaslightmq_wire::messages::sync_group_request::SyncGroupRequestAssignment;
use gaslightmq_wire::messages::{
    self, FindCoordinatorResponse, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, SyncGroupRequest,
    SyncGroupResponse,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{TopicStart, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const FIRST_CONSUMER: ConnectionNumber = ConnectionNumber::new(1);
const SECOND_CONSUMER: ConnectionNumber = ConnectionNumber::new(2);
const GROUP: &str = "order-ingest";
/// The empty group ID, under which a client from before groups keeps its offsets.
const NO_GROUP: &str = "";
/// The `session.timeout.ms` and the `max.poll.interval.ms` of the consumers.
const SESSION_TIMEOUT: Duration = Duration::from_secs(10);
const REBALANCE_TIMEOUT: Duration = Duration::from_secs(30);
/// `group.initial.rebalance.delay.ms` of a World that sets none. The first rebalance waits it out twice: once for the
/// first member, and once more because a second member came.
const INITIAL_DELAY: Duration = Duration::from_secs(3);
const FIRST_GENERATION_AT: Duration = Duration::from_secs(6);
const FIND_COORDINATOR_V4: i16 = 4;
const JOIN_V9: i16 = 9;
const SYNC_V5: i16 = 5;
const HEARTBEAT_V4: i16 = 4;
const OFFSET_COMMIT_V8: i16 = 8;
const OFFSET_FETCH_V7: i16 = 7;
/// The correlation IDs of the requests of a consumer, in the order in which it sends them.
const FIND: i32 = 1;
const JOIN_FOR_A_MEMBER_ID: i32 = 2;
const JOIN_WITH_THE_MEMBER_ID: i32 = 3;
const SYNC: i32 = 4;
const COMMIT: i32 = 5;
const READ_COMMITTED: i32 = 6;
const HEARTBEAT: i32 = 5;
const LATER_HEARTBEAT: i32 = 6;

/// The response that `call` got in `outputs`.
fn response_of(outputs: &Outputs, call: CallId) -> anyhow::Result<Response> {
    for output in outputs {
        if let Output::Answer { call: answered, answer } = output
            && *answered == call
        {
            let BackendAnswer::Truth(truth) = answer else {
                anyhow::bail!("call {call} got no response: {answer:?}");
            };
            return Ok(truth.response().clone());
        }
    }
    anyhow::bail!("call {call} got no answer: {outputs:?}")
}

/// The calls that `outputs` answer, in their order.
fn answered(outputs: &Outputs) -> Vec<CallId> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Answer { call, .. } => Some(*call),
            _ => None,
        })
        .collect()
}

/// A timeout as the Kafka protocol writes it.
fn millis(timeout: Duration) -> i32 {
    i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX)
}

/// A `JoinGroup` of the group, for the range assignor, as `member` (empty for a new member).
fn join(member: &str) -> JoinGroupRequest {
    JoinGroupRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str(GROUP)))
        .with_session_timeout_ms(millis(SESSION_TIMEOUT))
        .with_rebalance_timeout_ms(millis(REBALANCE_TIMEOUT))
        .with_member_id(StrBytes::from_string(member.to_owned()))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"orders")),
        ])
}

/// A `SyncGroup` of `member` in `generation`, with the assignments of a leader.
fn sync(member: &str, generation: i32, assignments: Vec<SyncGroupRequestAssignment>) -> SyncGroupRequest {
    SyncGroupRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str(GROUP)))
        .with_generation_id(generation)
        .with_member_id(StrBytes::from_string(member.to_owned()))
        .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
        .with_protocol_name(Some(StrBytes::from_static_str("range")))
        .with_assignments(assignments)
}

/// A `Heartbeat` of `member` in `generation`.
fn heartbeat(member: &str, generation: i32) -> HeartbeatRequest {
    HeartbeatRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str(GROUP)))
        .with_generation_id(generation)
        .with_member_id(StrBytes::from_string(member.to_owned()))
}

/// A broker of three nodes with the topic orders, and the endpoint of the node that coordinates the group, as
/// `FindCoordinator` names it.
fn three_nodes_and_the_coordinator() -> anyhow::Result<(Broker, Endpoint)> {
    let orders = TopicName::new("orders")?;
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(
            TopicStart::new(orders, TopicId::new([1; 16])?)
                .with_replication(NonZeroU32::new(3).unwrap_or(NonZeroU32::MIN)),
        );
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    broker.handle(Input::ConnectionOpened {
        connection: FIRST_CONSUMER,
        host: "10.0.4.27".parse()?,
    });
    broker.handle(Input::ConnectionOpened {
        connection: SECOND_CONSUMER,
        host: "10.0.4.28".parse()?,
    });
    let find = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        find,
        FIRST_CONSUMER,
        Endpoint::Broker(BrokerId::from(1)),
        Request::new(
            FIND_COORDINATOR_V4,
            FIND,
            Some("consumer-1"),
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(GROUP)]),
        )?,
    )));
    let found: FindCoordinatorResponse = response_of(&outputs, find)?.body()?;
    let coordinator = BrokerId::from_wire(found.coordinators[0].node_id.0)?
        .ok_or_else(|| anyhow::anyhow!("the group has a coordinator: {found:?}"))?;
    Ok((broker, Endpoint::Broker(coordinator)))
}

/// Each of two consumers joins with the member ID that the coordinator gave it, and waits for the other.
/// It returns the member IDs and the calls that wait.
fn two_consumers_wait_to_join(
    broker: &mut Broker,
    coordinator: Endpoint,
) -> anyhow::Result<([String; 2], [CallId; 2])> {
    let mut call = CallId::FIRST.next();
    let mut members = Vec::new();
    let mut waiting = Vec::new();
    for (connection, client) in [(FIRST_CONSUMER, "consumer-1"), (SECOND_CONSUMER, "consumer-2")] {
        let outputs = broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            coordinator,
            Request::new(JOIN_V9, JOIN_FOR_A_MEMBER_ID, Some(client), &join(""))?,
        )));
        let required: JoinGroupResponse = response_of(&outputs, call)?.body()?;
        anyhow::ensure!(
            required.error_code == ErrorCode::MEMBER_ID_REQUIRED.value(),
            "{required:?}"
        );
        let member = required.member_id.to_string();
        call = call.next();
        let outputs = broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            coordinator,
            Request::new(JOIN_V9, JOIN_WITH_THE_MEMBER_ID, Some(client), &join(&member))?,
        )));
        anyhow::ensure!(answered(&outputs).is_empty(), "the join waits: {outputs:?}");
        members.push(member);
        waiting.push(call);
        call = call.next();
    }
    let [first, second] = <[String; 2]>::try_from(members).map_err(|_| anyhow::anyhow!("two members"))?;
    Ok(([first, second], [waiting[0], waiting[1]]))
}

#[test]
fn two_consumers_join_rebalance_and_commit() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let ([leader, follower], [leader_joins, follower_joins]) = two_consumers_wait_to_join(&mut broker, coordinator)?;

    // The first rebalance waits for `group.initial.rebalance.delay.ms` for more members, on the virtual clock, and
    // once more because a second member came: time that passes at once.
    assert_eq!(FIRST_GENERATION_AT, INITIAL_DELAY + INITIAL_DELAY);
    let a_moment = Duration::from_millis(1);
    assert_eq!(answered(&broker.step(FIRST_GENERATION_AT.saturating_sub(a_moment))), []);
    let outputs = broker.step(a_moment);
    assert_eq!(answered(&outputs), [leader_joins, follower_joins]);
    assert!(
        matches!(outputs.as_slice().last(), Some(Output::WorldChanged)),
        "{outputs:?}"
    );
    let joined: JoinGroupResponse = response_of(&outputs, leader_joins)?.body()?;
    assert_eq!((joined.generation_id, joined.leader.as_str()), (1, leader.as_str()));
    assert_eq!(joined.members.len(), 2, "the leader learns every member");
    let group = broker
        .world()
        .group(&GroupId::new(GROUP)?)
        .and_then(gaslightmq_world::Group::classic)
        .ok_or_else(|| anyhow::anyhow!("a classic group"))?;
    let hosts: Vec<_> = group.members.values().map(|member| member.host).collect();
    assert_eq!(
        hosts,
        [Some("10.0.4.27".parse()?), Some("10.0.4.28".parse()?)],
        "each member is known by the host of its connection"
    );

    // The follower asks for its assignment first, and waits for the leader's.
    let follower_syncs = CallId::new(100)?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        follower_syncs,
        SECOND_CONSUMER,
        coordinator,
        Request::new(SYNC_V5, SYNC, Some("consumer-2"), &sync(&follower, 1, Vec::new()))?,
    )));
    assert!(answered(&outputs).is_empty(), "the follower waits: {outputs:?}");
    let leader_syncs = follower_syncs.next();
    let assignments = vec![
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(leader.clone()))
            .with_assignment(Bytes::from_static(b"orders-0")),
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(follower.clone()))
            .with_assignment(Bytes::from_static(b"nothing")),
    ];
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        leader_syncs,
        FIRST_CONSUMER,
        coordinator,
        Request::new(SYNC_V5, SYNC, Some("consumer-1"), &sync(&leader, 1, assignments))?,
    )));
    assert_eq!(answered(&outputs), [leader_syncs, follower_syncs]);
    let leader_got: SyncGroupResponse = response_of(&outputs, leader_syncs)?.body()?;
    let follower_got: SyncGroupResponse = response_of(&outputs, follower_syncs)?.body()?;
    assert_eq!(leader_got.assignment, Bytes::from_static(b"orders-0"));
    assert_eq!(follower_got.assignment, Bytes::from_static(b"nothing"));

    // The leader commits its position in generation 1, and reads it back.
    let commit = leader_syncs.next();
    let offsets = OffsetCommitRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str(GROUP)))
        .with_generation_id_or_member_epoch(1)
        .with_member_id(StrBytes::from_string(leader.clone()))
        .with_topics(vec![
            OffsetCommitRequestTopic::default()
                .with_name(messages::TopicName(StrBytes::from_static_str("orders")))
                .with_partitions(vec![
                    OffsetCommitRequestPartition::default()
                        .with_partition_index(0)
                        .with_committed_offset(42),
                ]),
        ]);
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        commit,
        FIRST_CONSUMER,
        coordinator,
        Request::new(OFFSET_COMMIT_V8, COMMIT, Some("consumer-1"), &offsets)?,
    )));
    let committed: OffsetCommitResponse = response_of(&outputs, commit)?.body()?;
    assert_eq!(committed.topics[0].partitions[0].error_code, 0);

    let read = commit.next();
    let asked = OffsetFetchRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str(GROUP)))
        .with_topics(Some(vec![
            OffsetFetchRequestTopic::default()
                .with_name(messages::TopicName(StrBytes::from_static_str("orders")))
                .with_partition_indexes(vec![0]),
        ]));
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        read,
        FIRST_CONSUMER,
        coordinator,
        Request::new(OFFSET_FETCH_V7, READ_COMMITTED, Some("consumer-1"), &asked)?,
    )));
    let fetched: OffsetFetchResponse = response_of(&outputs, read)?.body()?;
    assert_eq!(fetched.topics[0].partitions[0].committed_offset, 42);
    Ok(())
}

#[test]
fn find_coordinator_names_the_coordinator_of_the_empty_group_id() -> anyhow::Result<()> {
    let (mut broker, _) = three_nodes_and_the_coordinator()?;
    let find = CallId::FIRST.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        find,
        FIRST_CONSUMER,
        Endpoint::Broker(BrokerId::from(2)),
        Request::new(
            FIND_COORDINATOR_V4,
            FIND,
            Some("consumer-1"),
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(NO_GROUP)]),
        )?,
    )));
    let found: FindCoordinatorResponse = response_of(&outputs, find)?.body()?;

    // Kafka's hash of the empty group ID is 0: the first node coordinates it, as it would a group.
    let coordinator = &found.coordinators[0];
    assert_eq!(coordinator.error_code, ErrorCode::to_wire(None), "{found:?}");
    assert_eq!(BrokerId::from_wire(coordinator.node_id.0)?, Some(BrokerId::from(1)));
    Ok(())
}

#[test]
fn a_member_that_stops_beating_leaves_with_a_step_of_the_clock() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let ([leader, follower], _) = two_consumers_wait_to_join(&mut broker, coordinator)?;
    broker.step(FIRST_GENERATION_AT);
    let syncs = CallId::new(100)?;
    for (call, member, connection) in [
        (syncs, &follower, SECOND_CONSUMER),
        (syncs.next(), &leader, FIRST_CONSUMER),
    ] {
        broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            coordinator,
            Request::new(SYNC_V5, SYNC, Some("consumer"), &sync(member, 1, Vec::new()))?,
        )));
    }

    // The leader beats within its session; the follower never does. Its session ends at once when the clock steps
    // past it, and the group rebalances without it.
    let within_the_session = SESSION_TIMEOUT.saturating_sub(Duration::from_secs(4));
    broker.step(within_the_session);
    let beat = syncs.next().next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        beat,
        FIRST_CONSUMER,
        coordinator,
        Request::new(HEARTBEAT_V4, HEARTBEAT, Some("consumer-1"), &heartbeat(&leader, 1))?,
    )));
    let alive: HeartbeatResponse = response_of(&outputs, beat)?.body()?;
    assert_eq!(alive.error_code, 0);

    let past_the_follower_s_session = SESSION_TIMEOUT.saturating_sub(within_the_session) + Duration::from_secs(1);
    let outputs = broker.step(past_the_follower_s_session);
    assert!(
        outputs.iter().any(|output| matches!(output, Output::WorldChanged)),
        "the follower left: {outputs:?}"
    );
    let group = broker
        .world()
        .group(&GroupId::new(GROUP)?)
        .and_then(gaslightmq_world::Group::classic)
        .ok_or_else(|| anyhow::anyhow!("a classic group"))?;
    assert_eq!(
        group.members.keys().map(MemberId::as_str).collect::<Vec<_>>(),
        [leader.as_str()]
    );

    let beat = beat.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        beat,
        FIRST_CONSUMER,
        coordinator,
        Request::new(
            HEARTBEAT_V4,
            LATER_HEARTBEAT,
            Some("consumer-1"),
            &heartbeat(&leader, 1),
        )?,
    )));
    let rejoin: HeartbeatResponse = response_of(&outputs, beat)?.body()?;
    assert_eq!(rejoin.error_code, ErrorCode::REBALANCE_IN_PROGRESS.value());
    Ok(())
}

#[test]
fn a_join_that_waits_on_a_coordinator_that_moves_hears_not_coordinator() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let (_, [first_joins, second_joins]) = two_consumers_wait_to_join(&mut broker, coordinator)?;
    let Endpoint::Broker(node) = coordinator else {
        anyhow::bail!("the coordinator is a node");
    };

    let (_, outputs) = broker.apply(Incident::BrokerGoesDown {
        broker: node,
        failover: true,
    })?;
    assert_eq!(answered(&outputs), [first_joins, second_joins]);
    for call in [first_joins, second_joins] {
        let moved: JoinGroupResponse = response_of(&outputs, call)?.body()?;
        assert_eq!(moved.error_code, ErrorCode::NOT_COORDINATOR.value());
    }
    let group = broker
        .world()
        .group(&GroupId::new(GROUP)?)
        .ok_or_else(|| anyhow::anyhow!("the group"))?;
    assert_ne!(group.coordinator(), node, "the coordinator moved");
    Ok(())
}

#[test]
fn a_join_whose_call_was_dropped_is_forgotten() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let (_, [first_joins, second_joins]) = two_consumers_wait_to_join(&mut broker, coordinator)?;

    assert!(broker.handle(Input::CallDropped { call: second_joins }).is_empty());
    let outputs = broker.step(FIRST_GENERATION_AT);
    assert_eq!(
        answered(&outputs),
        [first_joins],
        "the dropped call gets no answer: {outputs:?}"
    );

    // A closed connection forgets its calls the same way, and the member stays until its session ends.
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let (_, [first_joins, _]) = two_consumers_wait_to_join(&mut broker, coordinator)?;
    assert!(
        broker
            .handle(Input::ConnectionClosed {
                connection: SECOND_CONSUMER
            })
            .is_empty()
    );
    let outputs = broker.step(FIRST_GENERATION_AT);
    assert_eq!(answered(&outputs), [first_joins]);
    let group = broker
        .world()
        .group(&GroupId::new(GROUP)?)
        .and_then(gaslightmq_world::Group::classic)
        .ok_or_else(|| anyhow::anyhow!("a classic group"))?;
    assert_eq!(group.members.len(), 2, "both members joined generation 1");
    Ok(())
}
