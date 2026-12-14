//! What the broker answers about the cluster: `ApiVersions`, Metadata, `DescribeCluster`, `FindCoordinator`, and what
//! an incident changes in those answers.

use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{ApiKey, ApiVersionsRequest, ApiVersionsResponse, MetadataRequest, MetadataResponse};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{TopicStart, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const CONNECTION: ConnectionNumber = ConnectionNumber::new(1);

/// The response that the broker answered a request with, at once, under its call.
fn truth_of(outputs: &Outputs, call: CallId) -> anyhow::Result<Response> {
    for output in outputs {
        if let Output::Answer { call: answered, answer } = output {
            anyhow::ensure!(
                *answered == call,
                "the answer of call {answered}, and not of call {call}"
            );
            let BackendAnswer::Truth(truth) = answer else {
                anyhow::bail!("call {call} got no response: {answer:?}");
            };
            return Ok(truth.response().clone());
        }
    }
    anyhow::bail!("call {call} got no answer: {outputs:?}")
}

#[test]
fn the_empty_world_advertises_what_it_speaks_and_names_its_one_node() -> anyhow::Result<()> {
    let mut broker = Broker::start(World::empty(CLUSTER), BrokerConfiguration::default());
    let b1 = BrokerId::from(1);
    broker.listens(Endpoint::Broker(b1), BrokerAddress::new("localhost", 19092)?)?;
    broker.listens(Endpoint::Bootstrap, BrokerAddress::new("localhost", 19091)?)?;

    // A client asks the bootstrap endpoint which APIs the cluster speaks.
    let api_versions = CallId::FIRST;
    let request = Request::new(
        3,
        1,
        Some("orders"),
        &ApiVersionsRequest::default()
            .with_client_software_name("gaslightmq-test".into())
            .with_client_software_version("1.0".into()),
    )?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        api_versions,
        CONNECTION,
        Endpoint::Bootstrap,
        request,
    )));
    let versions: ApiVersionsResponse = truth_of(&outputs, api_versions)?.body()?;

    assert_eq!(versions.error_code, 0);
    let advertised: Vec<(i16, i16, i16)> = versions
        .api_keys
        .iter()
        .map(|api| (api.api_key, api.min_version, api.max_version))
        .collect();
    assert_eq!(
        advertised,
        [
            // Kafka advertises Produce from version 0, and speaks it from version 3: see KAFKA-18659.
            (ApiKey::Produce as i16, 0, 13),
            (ApiKey::Fetch as i16, 4, 18),
            (ApiKey::ListOffsets as i16, 1, 11),
            (ApiKey::Metadata as i16, 0, 13),
            (ApiKey::OffsetCommit as i16, 2, 10),
            (ApiKey::OffsetFetch as i16, 1, 10),
            (ApiKey::FindCoordinator as i16, 0, 6),
            (ApiKey::JoinGroup as i16, 0, 9),
            (ApiKey::Heartbeat as i16, 0, 4),
            (ApiKey::LeaveGroup as i16, 0, 5),
            (ApiKey::SyncGroup as i16, 0, 5),
            (ApiKey::DescribeGroups as i16, 0, 6),
            (ApiKey::ListGroups as i16, 0, 5),
            (ApiKey::ApiVersions as i16, 0, 5),
            (ApiKey::CreateTopics as i16, 2, 7),
            (ApiKey::DeleteTopics as i16, 1, 6),
            (ApiKey::DeleteRecords as i16, 0, 2),
            (ApiKey::InitProducerId as i16, 0, 5),
            (ApiKey::OffsetForLeaderEpoch as i16, 2, 4),
            (ApiKey::DescribeConfigs as i16, 1, 4),
            (ApiKey::CreatePartitions as i16, 0, 3),
            (ApiKey::DeleteGroups as i16, 0, 3),
            (ApiKey::DescribeCluster as i16, 0, 2),
            (ApiKey::ConsumerGroupHeartbeat as i16, 0, 1),
            (ApiKey::ConsumerGroupDescribe as i16, 0, 1),
            (ApiKey::DescribeTopicPartitions as i16, 0, 0),
        ],
        "the APIs of the cluster, the log and the groups of both protocols, in the order of their keys"
    );

    // Then it asks for the metadata of every topic.
    let metadata = api_versions.next();
    let request = Request::new(12, 2, Some("orders"), &MetadataRequest::default().with_topics(None))?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        metadata,
        CONNECTION,
        Endpoint::Bootstrap,
        request,
    )));
    let cluster: MetadataResponse = truth_of(&outputs, metadata)?.body()?;

    assert_eq!(outputs.len(), 1, "a read changes nothing: {outputs:?}");
    let brokers: Vec<(i32, &str, i32)> = cluster
        .brokers
        .iter()
        .map(|broker| (broker.node_id.0, broker.host.as_str(), broker.port))
        .collect();
    assert_eq!(brokers, [(1, "localhost", 19092)]);
    assert_eq!(cluster.cluster_id.as_deref(), Some("BwcHBwcHBwcHBwcHBwcHBw"));
    assert_eq!(cluster.controller_id.0, 1);
    assert_eq!(cluster.topics, []);
    Ok(())
}

/// Three nodes, each listening on its own port, and `orders` with three partitions of three replicas:
/// broker 1 leads `orders/0`, 2 leads `orders/1` and 3 leads `orders/2`.
fn three_nodes() -> anyhow::Result<Broker> {
    let three = std::num::NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let orders = TopicStart::new("orders".parse()?, TopicId::new([1; 16])?)
        .with_partitions(PartitionCount::new(3)?)
        .with_replication(three);
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(orders);
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    broker.listens(Endpoint::Bootstrap, BrokerAddress::new("proxy.local", 9092)?)?;
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    Ok(broker)
}

/// The metadata of every topic, as `endpoint` answers it.
fn metadata(broker: &mut Broker, call: CallId, endpoint: Endpoint) -> anyhow::Result<MetadataResponse> {
    let every_topic = MetadataRequest::default().with_topics(None);
    let request = Request::new(12, 7, Some("orders"), &every_topic)?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(call, CONNECTION, endpoint, request)));
    Ok(truth_of(&outputs, call)?.body()?)
}

/// A partition of a Metadata response: its error, its leader, its leader epoch, its in-sync replicas and its replicas
/// on nodes that are down.
type Shown = (i16, i32, i32, Vec<i32>, Vec<i32>);

/// Each partition of every topic of a Metadata response.
fn partitions(cluster: &MetadataResponse) -> Vec<Shown> {
    let ids = |brokers: &[gaslightmq_wire::messages::BrokerId]| brokers.iter().map(|broker| broker.0).collect();
    cluster
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| {
            (
                partition.error_code,
                partition.leader_id.0,
                partition.leader_epoch,
                ids(&partition.isr_nodes),
                ids(&partition.offline_replicas),
            )
        })
        .collect()
}

fn ports(cluster: &MetadataResponse) -> Vec<(i32, i32)> {
    cluster
        .brokers
        .iter()
        .map(|broker| (broker.node_id.0, broker.port))
        .collect()
}

#[test]
fn a_three_node_world_names_every_node_at_its_listener_and_every_leader() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;

    let cluster = metadata(&mut broker, CallId::FIRST, Endpoint::Broker(BrokerId::from(2)))?;

    assert_eq!(ports(&cluster), [(1, 9093), (2, 9094), (3, 9095)]);
    assert_eq!(cluster.controller_id.0, 1);
    let orders = &cluster.topics[0];
    assert_eq!(orders.name.as_ref().map(|name| name.0.as_str()), Some("orders"));
    assert_eq!(orders.topic_id.into_bytes(), [1; 16]);
    assert_eq!(
        partitions(&cluster),
        [
            (0, 1, 0, vec![1, 2, 3], vec![]),
            (0, 2, 0, vec![2, 3, 1], vec![]),
            (0, 3, 0, vec![3, 1, 2], vec![]),
        ]
    );
    Ok(())
}

#[test]
fn a_node_that_goes_down_closes_its_endpoint_and_its_leaders_move() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;
    let b1 = BrokerId::from(1);
    let known = broker.endpoints().clone();

    let down = Incident::BrokerGoesDown {
        broker: b1,
        failover: true,
    };
    let (expanded, outputs) = broker.apply(down)?;

    let orders0 = TopicPartition::new("orders".parse()?, PartitionNumber::from(0));
    assert_eq!(
        expanded.consequences(),
        [Consequence::Incident(Incident::LeaderMoves {
            partition: orders0,
            to: None
        })]
    );
    let [Output::EndpointsChanged(endpoints), Output::WorldChanged] = outputs.as_slice() else {
        anyhow::bail!("the endpoints and the World changed: {outputs:?}");
    };
    assert_eq!(
        endpoints.closed_since(&known).collect::<Vec<_>>(),
        [Endpoint::Broker(b1)]
    );
    assert_eq!(endpoints.opened_since(&known).count(), 0);
    assert_eq!(
        broker.address(Endpoint::Broker(b1)),
        None,
        "its listener is gone with the endpoint"
    );

    let cluster = metadata(&mut broker, CallId::FIRST, Endpoint::Bootstrap)?;

    assert_eq!(
        ports(&cluster),
        [(2, 9094), (3, 9095)],
        "a node that is down is left out"
    );
    assert_eq!(cluster.controller_id.0, 2);
    assert_eq!(
        partitions(&cluster),
        [
            (0, 2, 1, vec![2, 3], vec![1]),
            (0, 2, 0, vec![2, 3], vec![1]),
            (0, 3, 0, vec![3, 2], vec![1]),
        ]
    );

    // A request that reaches the endpoint of the node that is down gets no answer, and none will come.
    let request = Request::new(12, 8, Some("orders"), &MetadataRequest::default())?;
    let late = CallId::FIRST.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        late,
        CONNECTION,
        Endpoint::Broker(b1),
        request,
    )));
    let [
        Output::Answer {
            answer: BackendAnswer::Failed(failure),
            ..
        },
    ] = outputs.as_slice()
    else {
        anyhow::bail!("a failure: {outputs:?}");
    };
    assert_eq!(
        failure,
        &BackendFailure::NoSuchEndpoint {
            endpoint: Endpoint::Broker(b1)
        }
    );
    Ok(())
}

#[test]
fn a_node_that_goes_down_without_failover_leaves_its_partitions_without_a_leader() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;
    let b3 = BrokerId::from(3);

    broker.apply(Incident::BrokerGoesDown {
        broker: b3,
        failover: false,
    })?;
    let cluster = metadata(&mut broker, CallId::FIRST, Endpoint::Bootstrap)?;

    let leader_not_available = ResponseError::LeaderNotAvailable.code();
    assert_eq!(
        partitions(&cluster),
        [
            (0, 1, 0, vec![1, 2], vec![3]),
            (0, 2, 0, vec![2, 1], vec![3]),
            (leader_not_available, -1, 1, vec![1, 2], vec![3]),
        ]
    );

    // It comes back: its endpoint opens anew, it is in sync again, and its partition stays without a leader.
    let known = broker.endpoints().clone();
    let (_, outputs) = broker.apply(Incident::BrokerComesBack { broker: b3 })?;
    let [Output::EndpointsChanged(endpoints), Output::WorldChanged] = outputs.as_slice() else {
        anyhow::bail!("the endpoints and the World changed: {outputs:?}");
    };
    assert_eq!(
        endpoints.opened_since(&known).collect::<Vec<_>>(),
        [Endpoint::Broker(b3)]
    );
    assert_eq!(
        broker.address(Endpoint::Broker(b3)),
        None,
        "it has no listener until the engine opens one"
    );

    let cluster = metadata(&mut broker, CallId::FIRST.next(), Endpoint::Bootstrap)?;
    assert_eq!(
        ports(&cluster),
        [(1, 9093), (2, 9094)],
        "nothing about a node without a listener"
    );
    assert_eq!(
        partitions(&cluster)[2],
        (leader_not_available, -1, 1, vec![3, 1, 2], vec![])
    );

    broker.listens(Endpoint::Broker(b3), BrokerAddress::new("proxy.local", 9095)?)?;
    let cluster = metadata(&mut broker, CallId::FIRST.next().next(), Endpoint::Bootstrap)?;
    assert_eq!(ports(&cluster), [(1, 9093), (2, 9094), (3, 9095)]);
    Ok(())
}

#[test]
fn an_unresponsive_node_takes_requests_and_never_answers() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;
    let b2 = BrokerId::from(2);

    let (_, outputs) = broker.apply(Incident::BrokerGoesUnresponsive { broker: b2 })?;
    assert!(
        matches!(outputs.as_slice(), [Output::WorldChanged]),
        "its endpoint stays open: {outputs:?}"
    );

    let request = Request::new(12, 1, Some("orders"), &MetadataRequest::default())?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        CallId::FIRST,
        CONNECTION,
        Endpoint::Broker(b2),
        request,
    )));
    assert!(outputs.is_empty(), "no answer at all: {outputs:?}");

    // The other nodes still name it: a client learns that it is unresponsive by talking to it.
    let cluster = metadata(&mut broker, CallId::FIRST.next(), Endpoint::Bootstrap)?;
    assert_eq!(ports(&cluster), [(1, 9093), (2, 9094), (3, 9095)]);
    Ok(())
}

#[test]
fn an_incident_that_cannot_happen_changes_nothing() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;
    let known = broker.endpoints().clone();

    let rejection = broker
        .apply(Incident::BrokerGoesDown {
            broker: BrokerId::from(9),
            failover: false,
        })
        .err()
        .ok_or_else(|| anyhow::anyhow!("the cluster has no broker 9"))?;

    assert_eq!(
        rejection,
        IncidentRejection::Impossible {
            incident: IncidentKind::BrokerGoesDown,
            reason: "the cluster has no broker 9".to_owned(),
        }
    );
    assert_eq!(broker.endpoints(), &known);
    Ok(())
}

#[test]
fn a_listener_that_clients_cannot_tell_from_another_is_rejected() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;
    let taken = BrokerAddress::new("proxy.local", 9093)?;

    let rejection = broker
        .listens(Endpoint::Broker(BrokerId::from(2)), taken.clone())
        .err()
        .ok_or_else(|| anyhow::anyhow!("broker 1 listens there"))?;

    assert_eq!(
        rejection.to_string(),
        "clients cannot be sent to endpoint `broker 2` at proxy.local:9093: endpoint `broker 1` listens there already"
    );
    assert_eq!(
        broker
            .address(Endpoint::Broker(BrokerId::from(2)))
            .map(BrokerAddress::port),
        Some(9094)
    );

    let unknown = broker.listens(Endpoint::Broker(BrokerId::from(9)), taken);
    assert!(unknown.is_err(), "the cluster has no broker 9");
    Ok(())
}

#[test]
fn a_request_the_broker_does_not_speak_ends_the_connection() -> anyhow::Result<()> {
    let mut broker = three_nodes()?;

    // ApiVersions v9 does not exist yet: the broker answers with the versions of ApiVersions that it knows, at
    // version 0.
    let future = Request::new(3, 1, Some("orders"), &ApiVersionsRequest::default())?;
    let mut frame = future.frame().payload().to_vec();
    frame[2..4].copy_from_slice(&9i16.to_be_bytes());
    let future = Request::decode(gaslightmq_wire::Frame::new(frame))?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        CallId::FIRST,
        CONNECTION,
        Endpoint::Bootstrap,
        future,
    )));
    let response = truth_of(&outputs, CallId::FIRST)?;
    assert_eq!(response.api().version, 0);
    let versions: ApiVersionsResponse = response.body()?;
    assert_eq!(versions.error_code, ResponseError::UnsupportedVersion.code());
    let named: Vec<i16> = versions.api_keys.iter().map(|api| api.api_key).collect();
    assert_eq!(
        named,
        [ApiKey::ApiVersions as i16],
        "the one API that the client asks again"
    );

    // Transactions are not advertised: the broker ends the connection of a client that ends one.
    let heartbeat = Request::new(
        4,
        2,
        Some("orders"),
        &gaslightmq_wire::messages::EndTxnRequest::default(),
    )?;
    let call = CallId::FIRST.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        call,
        CONNECTION,
        Endpoint::Bootstrap,
        heartbeat,
    )));
    let [
        Output::Answer {
            answer: BackendAnswer::Failed(failure),
            ..
        },
    ] = outputs.as_slice()
    else {
        anyhow::bail!("a failure: {outputs:?}");
    };
    assert_eq!(
        failure.to_string(),
        "the connection to the cluster ended before the answer arrived: \
         the broker closed the connection: the broker does not speak EndTxn v4"
    );
    Ok(())
}
