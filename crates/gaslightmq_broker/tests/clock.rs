//! The virtual clock of the broker, and the same run twice.

use std::time::Duration;

use bytes::Bytes;
use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Instant, Speed, UtcInstant};
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::create_topics_request::CreatableTopic;
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::find_coordinator_request::FindCoordinatorRequest;
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{
    self, CreateTopicsRequest, DescribeClusterRequest, DescribeClusterResponse, FetchRequest, FindCoordinatorResponse,
    JoinGroupRequest, MetadataRequest, ProduceRequest,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch, Request};
use gaslightmq_world::{World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const CREATE_TOPICS_V7: i16 = 7;
const FIND_COORDINATOR_V6: i16 = 6;
const FIND_COORDINATOR_V4: i16 = 4;
const METADATA_V12: i16 = 12;
const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
/// The last version of `JoinGroup` that hands out a member ID within the join.
const JOIN_V3: i16 = 3;
/// How long a Fetch of the consumer waits for its minimum of bytes: its `fetch.max.wait.ms`.
const FETCH_MAX_WAIT: Duration = Duration::from_millis(500);

#[test]
fn the_clock_starts_with_the_world_and_moves_only_when_told() -> anyhow::Result<()> {
    let start: UtcInstant = "2026-03-01T12:00:00.000Z".parse()?;
    let world = World::new(WorldStart::new(CLUSTER).starting_at(start))?;
    let mut broker = Broker::start(world, BrokerConfiguration::default());

    assert_eq!(broker.clock().now(), Instant::ZERO);
    assert_eq!(broker.now_utc(), start);
    assert_eq!(broker.waits_until(), None, "no call waits");

    // A step moves the clock at once, whether it runs or stands still.
    broker.set_speed(Speed::PAUSED);
    assert!(broker.step(Duration::from_secs(45)).is_empty());
    assert_eq!(broker.clock().now(), Instant::ZERO + Duration::from_secs(45));
    assert_eq!(broker.now_utc(), "2026-03-01T12:00:45.000Z".parse()?);

    // The clock never goes back.
    assert!(broker.advance_to(Instant::ZERO + Duration::from_secs(10)).is_empty());
    assert_eq!(broker.clock().now(), Instant::ZERO + Duration::from_secs(45));
    assert!(broker.advance_to(Instant::ZERO + Duration::from_secs(60)).is_empty());
    assert_eq!(broker.clock().now(), Instant::ZERO + Duration::from_secs(60));

    broker.set_speed(Speed::times(60));
    assert_eq!(broker.clock().speed(), Speed::times(60));
    Ok(())
}

/// One run: a three-node cluster, a client that creates a topic and finds the coordinator of its group, a consumer
/// whose Fetch waits and a producer that answers it, two members that join the group, a node that goes down while a
/// Fetch and a join wait, the clock that ends the rest, and a client that asks again.
/// Every output, with the bytes of every response.
#[expect(
    clippy::too_many_lines,
    reason = "one run of the cluster, the log, the groups, incidents and the clock, in the order of its inputs"
)]
fn run() -> anyhow::Result<Vec<String>> {
    let start = WorldStart::new(CLUSTER).with_nodes([1, 2, 3].map(BrokerId::from));
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    broker.listens(Endpoint::Bootstrap, BrokerAddress::new("proxy.local", 9092)?)?;
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    let connection = ConnectionNumber::new(1);
    broker.handle(Input::ConnectionOpened {
        connection,
        host: "10.0.4.27".parse()?,
    });
    let mut correlation = 0;
    let mut next_correlation = || {
        correlation += 1;
        correlation
    };
    let mut call = CallId::FIRST;
    let mut seen = Vec::new();
    let mut ask = |broker: &mut Broker, endpoint: Endpoint, request: Request| {
        let outputs = broker.handle(Input::Request(BackendRequest::new(call, connection, endpoint, request)));
        call = call.next();
        outputs
    };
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
    let orders = || messages::TopicName(StrBytes::from_static_str("orders"));

    let create = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(orders())
            .with_num_partitions(6)
            .with_replication_factor(2),
    ]);
    record(&ask(
        &mut broker,
        Endpoint::Bootstrap,
        Request::new(CREATE_TOPICS_V7, next_correlation(), Some("admin"), &create)?,
    ));
    let coordinator = FindCoordinatorRequest::default()
        .with_key_type(0)
        .with_coordinator_keys(vec![StrBytes::from_static_str("order-ingest")]);
    record(&ask(
        &mut broker,
        Endpoint::Bootstrap,
        Request::new(FIND_COORDINATOR_V6, next_correlation(), Some("app"), &coordinator)?,
    ));
    record(&broker.step(Duration::from_secs(5)));

    // A consumer waits at the end of each partition on node 1; a producer appends to one of them.
    let led_by_one: Vec<i32> = broker
        .world()
        .topic(&TopicName::new("orders")?)
        .map_or_else(Vec::new, |topic| {
            topic
                .partitions()
                .iter()
                .enumerate()
                .filter(|(_, partition)| partition.leader() == Some(BrokerId::from(1)))
                .filter_map(|(index, _)| i32::try_from(index).ok())
                .collect()
        });
    let node_one = Endpoint::Broker(BrokerId::from(1));
    let fetch = |partitions: &[i32]| {
        FetchRequest::default()
            .with_max_wait_ms(i32::try_from(FETCH_MAX_WAIT.as_millis()).unwrap_or(i32::MAX))
            .with_min_bytes(1)
            .with_max_bytes(1 << 20)
            .with_topics(vec![
                FetchTopic::default().with_topic(orders()).with_partitions(
                    partitions
                        .iter()
                        .map(|partition| {
                            FetchPartition::default()
                                .with_partition(*partition)
                                .with_partition_max_bytes(1 << 20)
                        })
                        .collect(),
                ),
            ])
    };
    record(&ask(
        &mut broker,
        node_one,
        Request::new(FETCH_V12, next_correlation(), Some("consumer"), &fetch(&led_by_one))?,
    ));
    record(&broker.step(Duration::from_millis(100)));
    let records = RecordBatch::new(vec![Record::new("order 1")]).encode()?;
    let produce = ProduceRequest::default().with_acks(-1).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(orders())
            .with_partition_data(vec![
                PartitionProduceData::default()
                    .with_index(led_by_one[0])
                    .with_records(Some(records)),
            ]),
    ]);
    record(&ask(
        &mut broker,
        node_one,
        Request::new(PRODUCE_V11, next_correlation(), Some("producer"), &produce)?,
    ));
    record(&ask(
        &mut broker,
        node_one,
        Request::new(FETCH_V12, next_correlation(), Some("consumer"), &fetch(&led_by_one))?,
    ));
    anyhow::ensure!(
        led_by_one.len() > 1,
        "node 1 leads more than one partition: {led_by_one:?}"
    );
    record(&ask(
        &mut broker,
        node_one,
        Request::new(
            FETCH_V12,
            next_correlation(),
            Some("consumer"),
            &fetch(&led_by_one[1..]),
        )?,
    ));

    // A member joins the group on its coordinator, and waits for others.
    let found = ask(
        &mut broker,
        Endpoint::Bootstrap,
        Request::new(FIND_COORDINATOR_V4, next_correlation(), Some("app"), &coordinator)?,
    );
    record(&found);
    let found: FindCoordinatorResponse = match found.as_slice() {
        [
            Output::Answer {
                answer: BackendAnswer::Truth(truth),
                ..
            },
            ..,
        ] => truth.response().body()?,
        other => anyhow::bail!("the coordinator: {other:?}"),
    };
    let group_node = BrokerId::from_wire(found.coordinators[0].node_id.0)?
        .map(Endpoint::Broker)
        .ok_or_else(|| anyhow::anyhow!("the group has a coordinator: {found:?}"))?;
    let join = JoinGroupRequest::default()
        .with_group_id(messages::GroupId(StrBytes::from_static_str("order-ingest")))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(30_000)
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"orders")),
        ]);
    record(&ask(
        &mut broker,
        group_node,
        Request::new(JOIN_V3, next_correlation(), Some("app"), &join)?,
    ));
    record(&ask(
        &mut broker,
        group_node,
        Request::new(JOIN_V3, next_correlation(), Some("app"), &join)?,
    ));

    // Node 1 goes down while a Fetch waits on it, and the coordinator of the group moves while two joins wait.
    let (_, outputs) = broker.apply(Incident::BrokerGoesDown {
        broker: BrokerId::from(1),
        failover: true,
    })?;
    record(&outputs);
    let (_, outputs) = broker.apply(Incident::CoordinatorMoves {
        coordinator: Coordinator::Group("order-ingest".parse()?),
        to: None,
    })?;
    record(&outputs);
    record(&broker.step(Duration::from_secs(60)));
    let every_topic = MetadataRequest::default().with_topics(None);
    record(&ask(
        &mut broker,
        Endpoint::Bootstrap,
        Request::new(METADATA_V12, next_correlation(), Some("app"), &every_topic)?,
    ));
    record(&ask(
        &mut broker,
        Endpoint::Bootstrap,
        Request::new(FIND_COORDINATOR_V6, next_correlation(), Some("app"), &coordinator)?,
    ));
    Ok(seen)
}

#[test]
fn the_same_inputs_give_the_same_outputs_byte_for_byte() -> anyhow::Result<()> {
    let first = run()?;
    let second = run()?;

    assert!(first.len() > 12, "{first:#?}");
    assert_eq!(first, second);
    Ok(())
}

#[test]
fn a_group_gets_its_coordinator_from_the_world_and_keeps_it() -> anyhow::Result<()> {
    let start = WorldStart::new(CLUSTER).with_nodes([1, 2, 3].map(BrokerId::from));
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    let group: GroupId = "order-ingest".parse()?;
    let find = FindCoordinatorRequest::default()
        .with_key_type(0)
        .with_coordinator_keys(vec![StrBytes::from_static_str("order-ingest")]);
    let ask = |broker: &mut Broker, call: CallId| -> anyhow::Result<(FindCoordinatorResponse, Outputs)> {
        let request = Request::new(6, 1, Some("app"), &find)?;
        let outputs = broker.handle(Input::Request(BackendRequest::new(
            call,
            ConnectionNumber::new(1),
            Endpoint::Bootstrap,
            request,
        )));
        let Some(Output::Answer {
            answer: BackendAnswer::Truth(truth),
            ..
        }) = outputs.iter().next()
        else {
            anyhow::bail!("an answer: {outputs:?}");
        };
        Ok((truth.response().body()?, outputs.clone()))
    };

    let (found, outputs) = ask(&mut broker, CallId::FIRST)?;
    let coordinator = broker
        .world()
        .group(&group)
        .map(gaslightmq_world::Group::coordinator)
        .ok_or_else(|| anyhow::anyhow!("the group has a coordinator"))?;
    assert!(
        matches!(outputs.as_slice(), [Output::Answer { .. }, Output::WorldChanged]),
        "the group is new: {outputs:?}"
    );
    assert_eq!(found.coordinators[0].node_id.0, i32::from(coordinator));
    assert_eq!(found.coordinators[0].port, 9092 + i32::from(coordinator));

    // Its node goes down without failover: the group has no coordinator that answers.
    broker.apply(Incident::BrokerGoesDown {
        broker: coordinator,
        failover: false,
    })?;
    let (unavailable, outputs) = ask(&mut broker, CallId::FIRST.next())?;
    assert_eq!(outputs.len(), 1, "the group is not new");
    assert_eq!(
        unavailable.coordinators[0].error_code,
        gaslightmq_wire::ResponseError::CoordinatorNotAvailable.code()
    );

    // A transaction has no coordinator in a cluster without transactions.
    let transaction = FindCoordinatorRequest::default()
        .with_key_type(1)
        .with_coordinator_keys(vec![StrBytes::from_static_str("payments-tx")]);
    let request = Request::new(6, 3, Some("app"), &transaction)?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        CallId::new(3)?,
        ConnectionNumber::new(1),
        Endpoint::Bootstrap,
        request,
    )));
    let Some(Output::Answer {
        answer: BackendAnswer::Truth(truth),
        ..
    }) = outputs.iter().next()
    else {
        anyhow::bail!("an answer: {outputs:?}");
    };
    let refused: FindCoordinatorResponse = truth.response().body()?;
    assert_eq!(
        refused.coordinators[0].error_code,
        gaslightmq_wire::ResponseError::UnsupportedVersion.code()
    );
    Ok(())
}

#[test]
fn describe_cluster_names_the_nodes_that_clients_reach() -> anyhow::Result<()> {
    let start = WorldStart::new(CLUSTER).with_nodes([1, 2].map(BrokerId::from));
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    broker.listens(
        Endpoint::Broker(BrokerId::from(2)),
        BrokerAddress::new("proxy.local", 9094)?,
    )?;

    let request = Request::new(
        2,
        1,
        Some("admin"),
        &DescribeClusterRequest::default().with_endpoint_type(1),
    )?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        CallId::FIRST,
        ConnectionNumber::new(1),
        Endpoint::Broker(BrokerId::from(2)),
        request,
    )));
    let Some(Output::Answer {
        answer: BackendAnswer::Truth(truth),
        ..
    }) = outputs.iter().next()
    else {
        anyhow::bail!("an answer: {outputs:?}");
    };
    let cluster: DescribeClusterResponse = truth.response().body()?;

    assert_eq!(cluster.error_code, 0);
    assert_eq!(cluster.cluster_id.as_str(), "BwcHBwcHBwcHBwcHBwcHBw");
    assert_eq!(cluster.controller_id.0, 1);
    let brokers: Vec<(i32, i32)> = cluster
        .brokers
        .iter()
        .map(|broker| (broker.broker_id.0, broker.port))
        .collect();
    assert_eq!(brokers, [(2, 9094)], "broker 1 has no listener yet");
    Ok(())
}
