//! The virtual clock of the broker, and the same run twice.

use std::time::Duration;

use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Instant, Speed, UtcInstant};
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::Request;
use gaslightmq_wire::messages::create_topics_request::CreatableTopic;
use gaslightmq_wire::messages::find_coordinator_request::FindCoordinatorRequest;
use gaslightmq_wire::messages::{
    self, CreateTopicsRequest, DescribeClusterRequest, DescribeClusterResponse, FindCoordinatorResponse,
    MetadataRequest,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_world::{World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);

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

/// One run: a three-node cluster, a client that creates a topic and finds the coordinator of its group, a node that
/// goes down, and a client that asks again. Every output, with the bytes of every response.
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
    let mut call = CallId::FIRST;
    let mut seen = Vec::new();
    let mut ask = |broker: &mut Broker, request: Request| {
        let outputs = broker.handle(Input::Request(BackendRequest::new(
            call,
            connection,
            Endpoint::Bootstrap,
            request,
        )));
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

    let create = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(messages::TopicName(StrBytes::from_static_str("orders")))
            .with_num_partitions(6)
            .with_replication_factor(2),
    ]);
    record(&ask(&mut broker, Request::new(7, 1, Some("admin"), &create)?));
    let coordinator = FindCoordinatorRequest::default()
        .with_key_type(0)
        .with_coordinator_keys(vec![StrBytes::from_static_str("order-ingest")]);
    record(&ask(&mut broker, Request::new(6, 2, Some("app"), &coordinator)?));
    record(&broker.step(Duration::from_secs(5)));
    let (_, outputs) = broker.apply(Incident::BrokerGoesDown {
        broker: BrokerId::from(1),
        failover: true,
    })?;
    record(&outputs);
    let every_topic = MetadataRequest::default().with_topics(None);
    record(&ask(&mut broker, Request::new(12, 3, Some("app"), &every_topic)?));
    record(&ask(&mut broker, Request::new(6, 4, Some("app"), &coordinator)?));
    Ok(seen)
}

#[test]
fn the_same_inputs_give_the_same_outputs_byte_for_byte() -> anyhow::Result<()> {
    let first = run()?;
    let second = run()?;

    assert_eq!(first.len(), 8, "{first:#?}");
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
