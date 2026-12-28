//! What the broker routes to the coordinators of groups of the consumer protocol: members that join, take their
//! partitions, give them up, time out and leave, and a group that is described and deleted.

use std::num::NonZeroU32;
use std::time::Duration;

use bytes::BytesMut;
use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::consumer_group_heartbeat_request::TopicPartitions;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::find_coordinator_request::FindCoordinatorRequest;
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::{
    self, ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, ConsumerProtocolSubscription, DeleteGroupsRequest, DeleteGroupsResponse,
    DescribeConfigsRequest, DescribeConfigsResponse, FindCoordinatorResponse, JoinGroupRequest, JoinGroupResponse,
};
use gaslightmq_wire::protocol::{Encodable, StrBytes};
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{ClusterConfigs, MigrationPolicy, TopicStart, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const FIRST_CONSUMER: ConnectionNumber = ConnectionNumber::new(1);
const SECOND_CONSUMER: ConnectionNumber = ConnectionNumber::new(2);
const GROUP: &str = "order-ingest";
const ORDERS_ID: [u8; 16] = [1; 16];
const ORDERS_PARTITIONS: u32 = 4;
/// The member IDs that the consumers make up, as Kafka's `Uuid.toString` writes them.
const FIRST_MEMBER: &str = "Zm9vYmFyYmF6cXV4MTIzNA";
const SECOND_MEMBER: &str = "cXV4YmF6YmFyZm9vNDMyMQ";
/// `max.poll.interval.ms` of the consumers.
const REBALANCE_TIMEOUT: Duration = Duration::from_secs(300);
/// `group.consumer.session.timeout.ms` of a World that sets none.
const SESSION_TIMEOUT: Duration = Duration::from_secs(45);
/// `group.consumer.assignment.interval.ms` of a World that sets none: how long after it computed a target assignment
/// a group computes the next one.
const ASSIGNMENT_INTERVAL: Duration = Duration::from_secs(1);
const FIND_COORDINATOR_V6: i16 = 6;
const HEARTBEAT_V1: i16 = 1;
const DESCRIBE_V1: i16 = 1;
const DELETE_V2: i16 = 2;
const JOIN_V9: i16 = 9;
const DESCRIBE_CONFIGS_V4: i16 = 4;
/// The version of the consumer protocol that a classic consumer embeds in its `JoinGroup`.
const EMBEDDED_V1: i16 = 1;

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

fn changed(outputs: &Outputs) -> bool {
    outputs.iter().any(|output| matches!(output, Output::WorldChanged))
}

fn group_id() -> messages::GroupId {
    messages::GroupId(StrBytes::from_static_str(GROUP))
}

/// The first heartbeat of a member that subscribes to `orders`.
fn join(member: &str) -> ConsumerGroupHeartbeatRequest {
    ConsumerGroupHeartbeatRequest::default()
        .with_group_id(group_id())
        .with_member_id(StrBytes::from_string(member.to_owned()))
        .with_member_epoch(0)
        .with_rebalance_timeout_ms(i32::try_from(REBALANCE_TIMEOUT.as_millis()).unwrap_or(i32::MAX))
        .with_subscribed_topic_names(Some(vec![messages::TopicName(StrBytes::from_static_str("orders"))]))
        .with_topic_partitions(Some(Vec::new()))
}

/// A heartbeat of `member` in `epoch`, that says it has `owned` of `orders`.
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
        .with_group_id(group_id())
        .with_member_id(StrBytes::from_string(member.to_owned()))
        .with_member_epoch(epoch)
        .with_rebalance_timeout_ms(-1)
        .with_topic_partitions(Some(topics)))
}

/// The partitions that an answer assigns, or `None` when it assigns nothing new.
fn assigned(response: &ConsumerGroupHeartbeatResponse) -> Option<Vec<i32>> {
    response.assignment.as_ref().map(|assignment| {
        assignment
            .topic_partitions
            .iter()
            .flat_map(|topic| topic.partitions.clone())
            .collect()
    })
}

/// A broker of three nodes with the topic `orders`, and the endpoint of the node that coordinates the group, as
/// `FindCoordinator` names it.
fn three_nodes_and_the_coordinator() -> anyhow::Result<(Broker, Endpoint)> {
    let orders = TopicStart::new(TopicName::new("orders")?, TopicId::new(ORDERS_ID)?)
        .with_partitions(PartitionCount::new(ORDERS_PARTITIONS)?)
        .with_replication(NonZeroU32::new(3).unwrap_or(NonZeroU32::MIN));
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(orders);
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
            FIND_COORDINATOR_V6,
            1,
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

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one group from its first member to its deletion, in the order of the requests"
)]
fn two_members_share_the_partitions_one_times_out_and_the_group_is_deleted() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let mut call = CallId::new(10)?;
    let mut ask = |broker: &mut Broker, connection, request: Request| {
        call = call.next();
        let outputs = broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            coordinator,
            request,
        )));
        (call, outputs)
    };

    // The first member joins and gets every partition.
    let (first_join, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(HEARTBEAT_V1, 2, Some("consumer-1"), &join(FIRST_MEMBER))?,
    );
    let joined: ConsumerGroupHeartbeatResponse = response_of(&outputs, first_join)?.body()?;
    assert_eq!(joined.error_code, ErrorCode::to_wire(None), "{joined:?}");
    assert_eq!(joined.member_epoch, 2);
    assert_eq!(assigned(&joined), Some(vec![0, 1, 2, 3]));
    assert!(changed(&outputs), "the group changed: {outputs:?}");

    // The second member joins when the group computes its next target assignment, and waits until the first gave up
    // half of them.
    broker.step(ASSIGNMENT_INTERVAL);
    let (second_join, outputs) = ask(
        &mut broker,
        SECOND_CONSUMER,
        Request::new(HEARTBEAT_V1, 2, Some("consumer-2"), &join(SECOND_MEMBER))?,
    );
    let second: ConsumerGroupHeartbeatResponse = response_of(&outputs, second_join)?.body()?;
    assert_eq!((second.member_epoch, assigned(&second)), (3, Some(vec![])));
    let (revoke, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(
            HEARTBEAT_V1,
            3,
            Some("consumer-1"),
            &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?,
        )?,
    );
    let first: ConsumerGroupHeartbeatResponse = response_of(&outputs, revoke)?.body()?;
    assert_eq!((first.member_epoch, assigned(&first)), (2, Some(vec![0, 1])));
    let (revoked, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(HEARTBEAT_V1, 4, Some("consumer-1"), &beat(FIRST_MEMBER, 2, &[0, 1])?)?,
    );
    let first: ConsumerGroupHeartbeatResponse = response_of(&outputs, revoked)?.body()?;
    assert_eq!(first.member_epoch, 3);
    let (taken, outputs) = ask(
        &mut broker,
        SECOND_CONSUMER,
        Request::new(HEARTBEAT_V1, 3, Some("consumer-2"), &beat(SECOND_MEMBER, 3, &[])?)?,
    );
    let second: ConsumerGroupHeartbeatResponse = response_of(&outputs, taken)?.body()?;
    assert_eq!((second.member_epoch, assigned(&second)), (3, Some(vec![2, 3])));

    // The second member stops; the first goes on. A step of the clock past the session of the second fences it.
    broker.step(SESSION_TIMEOUT.saturating_sub(Duration::from_secs(5)));
    let (alive, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(HEARTBEAT_V1, 5, Some("consumer-1"), &beat(FIRST_MEMBER, 3, &[0, 1])?)?,
    );
    let first: ConsumerGroupHeartbeatResponse = response_of(&outputs, alive)?.body()?;
    assert_eq!(first.error_code, ErrorCode::to_wire(None));
    let outputs = broker.step(Duration::from_secs(5));
    assert!(changed(&outputs), "the second member left: {outputs:?}");

    // Describe shows the first member alone, in the epoch that the group took without the second.
    let (describe, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(
            DESCRIBE_V1,
            6,
            Some("consumer-1"),
            &ConsumerGroupDescribeRequest::default().with_group_ids(vec![group_id()]),
        )?,
    );
    let described: ConsumerGroupDescribeResponse = response_of(&outputs, describe)?.body()?;
    let group = &described.groups[0];
    assert_eq!(group.group_epoch, 4);
    assert_eq!(group.group_state.as_str(), "Assigning");
    assert_eq!(
        group
            .members
            .iter()
            .map(|member| member.member_id.as_str())
            .collect::<Vec<_>>(),
        [FIRST_MEMBER]
    );
    assert_eq!(group.members[0].client_host.as_str(), "/10.0.4.27");

    // The first member leaves, and the group without members is deleted.
    let (leave, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(HEARTBEAT_V1, 7, Some("consumer-1"), &beat(FIRST_MEMBER, -1, &[])?)?,
    );
    let left: ConsumerGroupHeartbeatResponse = response_of(&outputs, leave)?.body()?;
    assert_eq!((left.error_code, left.member_epoch), (ErrorCode::to_wire(None), -1));
    let (delete, outputs) = ask(
        &mut broker,
        FIRST_CONSUMER,
        Request::new(
            DELETE_V2,
            8,
            Some("admin"),
            &DeleteGroupsRequest::default().with_groups_names(vec![group_id()]),
        )?,
    );
    let deleted: DeleteGroupsResponse = response_of(&outputs, delete)?.body()?;
    assert_eq!(deleted.results[0].error_code, ErrorCode::to_wire(None));
    assert!(changed(&outputs));
    Ok(())
}

#[test]
fn a_heartbeat_to_a_coordinator_that_moved_hears_not_coordinator() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let join_call = CallId::new(10)?;
    broker.handle(Input::Request(BackendRequest::new(
        join_call,
        FIRST_CONSUMER,
        coordinator,
        Request::new(HEARTBEAT_V1, 2, Some("consumer-1"), &join(FIRST_MEMBER))?,
    )));
    broker.apply(Incident::CoordinatorMoves {
        coordinator: Coordinator::Group(GroupId::new(GROUP)?),
        to: None,
    })?;

    let beat_call = join_call.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        beat_call,
        FIRST_CONSUMER,
        coordinator,
        Request::new(
            HEARTBEAT_V1,
            3,
            Some("consumer-1"),
            &beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?,
        )?,
    )));
    let moved: ConsumerGroupHeartbeatResponse = response_of(&outputs, beat_call)?.body()?;
    assert_eq!(moved.error_code, ErrorCode::NOT_COORDINATOR.value());
    Ok(())
}

/// One run of a group of the consumer protocol: two members join, one gives up partitions, the clock fences the
/// other, and the first leaves. Every output, with the bytes of every response.
fn run() -> anyhow::Result<Vec<String>> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let mut call = CallId::new(10)?;
    let mut seen = Vec::new();
    // The second member joins when the group computes its next target assignment, and the others follow at once.
    let requests = [
        (Duration::ZERO, FIRST_CONSUMER, join(FIRST_MEMBER)),
        (ASSIGNMENT_INTERVAL, SECOND_CONSUMER, join(SECOND_MEMBER)),
        (Duration::ZERO, FIRST_CONSUMER, beat(FIRST_MEMBER, 2, &[0, 1, 2, 3])?),
        (Duration::ZERO, FIRST_CONSUMER, beat(FIRST_MEMBER, 2, &[0, 1])?),
        (Duration::ZERO, SECOND_CONSUMER, beat(SECOND_MEMBER, 3, &[])?),
    ];
    let mut record = |outputs: &Outputs| {
        for output in outputs {
            seen.push(match output {
                Output::Answer {
                    call,
                    answer: BackendAnswer::Truth(truth),
                } => format!("{call}: {:?}", truth.response().frame().payload()),
                other => format!("{other:?}"),
            });
        }
    };
    for (correlation, (later, connection, request)) in (2..).zip(requests) {
        if !later.is_zero() {
            record(&broker.step(later));
        }
        call = call.next();
        record(&broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            coordinator,
            Request::new(HEARTBEAT_V1, correlation, Some("consumer"), &request)?,
        ))));
    }
    record(&broker.step(SESSION_TIMEOUT));
    call = call.next();
    record(&broker.handle(Input::Request(BackendRequest::new(
        call,
        FIRST_CONSUMER,
        coordinator,
        Request::new(HEARTBEAT_V1, 20, Some("consumer"), &join(FIRST_MEMBER))?,
    ))));
    Ok(seen)
}

#[test]
fn the_same_heartbeats_give_the_same_bytes() -> anyhow::Result<()> {
    let first = run()?;
    let second = run()?;

    assert!(first.len() > 6, "{first:#?}");
    assert_eq!(first, second);
    Ok(())
}

#[test]
fn a_classic_member_joins_a_consumer_group_and_is_answered_at_once() -> anyhow::Result<()> {
    let (mut broker, coordinator) = three_nodes_and_the_coordinator()?;
    let join_call = CallId::new(10)?;
    broker.handle(Input::Request(BackendRequest::new(
        join_call,
        FIRST_CONSUMER,
        coordinator,
        Request::new(HEARTBEAT_V1, 2, Some("consumer-1"), &join(FIRST_MEMBER))?,
    )));

    // A classic consumer subscribes to orders, in the consumer protocol that it embeds.
    let mut subscription = BytesMut::from(&EMBEDDED_V1.to_be_bytes()[..]);
    ConsumerProtocolSubscription::default()
        .with_topics(vec![StrBytes::from_static_str("orders")])
        .encode(&mut subscription, EMBEDDED_V1)?;
    let classic_join = |member: &str| {
        JoinGroupRequest::default()
            .with_group_id(group_id())
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(30_000)
            .with_member_id(StrBytes::from_string(member.to_owned()))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(subscription.clone().freeze()),
            ])
    };
    let required_call = join_call.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        required_call,
        SECOND_CONSUMER,
        coordinator,
        Request::new(JOIN_V9, 2, Some("consumer-2"), &classic_join(""))?,
    )));
    let required: JoinGroupResponse = response_of(&outputs, required_call)?.body()?;
    assert_eq!(required.error_code, ErrorCode::MEMBER_ID_REQUIRED.value());

    // It joins when the group computes its next target assignment, and takes the epoch of that one.
    broker.step(ASSIGNMENT_INTERVAL);
    let joined_call = required_call.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        joined_call,
        SECOND_CONSUMER,
        coordinator,
        Request::new(JOIN_V9, 3, Some("consumer-2"), &classic_join(&required.member_id))?,
    )));
    let joined: JoinGroupResponse = response_of(&outputs, joined_call)?.body()?;
    assert_eq!(joined.error_code, ErrorCode::to_wire(None), "{joined:?}");
    assert_eq!(
        joined.generation_id, 3,
        "the epoch that the group took for the classic member"
    );
    assert!(changed(&outputs));
    Ok(())
}

#[test]
fn describe_configs_shows_the_migration_policy_of_the_cluster() -> anyhow::Result<()> {
    let configs = ClusterConfigs {
        group_consumer_migration_policy: MigrationPolicy::Downgrade,
        ..ClusterConfigs::default()
    };
    let start = WorldStart::new(CLUSTER).with_configs(configs);
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    let policy = StrBytes::from_static_str("group.consumer.migration.policy");
    let describe = DescribeConfigsRequest::default().with_resources(vec![
        DescribeConfigsResource::default()
            .with_resource_type(4)
            .with_resource_name(StrBytes::from_static_str("1"))
            .with_configuration_keys(Some(vec![policy])),
    ]);
    let call = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        call,
        FIRST_CONSUMER,
        Endpoint::Broker(BrokerId::from(1)),
        Request::new(DESCRIBE_CONFIGS_V4, 1, Some("admin"), &describe)?,
    )));
    let described: DescribeConfigsResponse = response_of(&outputs, call)?.body()?;
    let config = &described.results[0].configs[0];
    assert_eq!(config.name.as_str(), "group.consumer.migration.policy");
    assert_eq!(config.value.as_deref(), Some("downgrade"));
    Ok(())
}
