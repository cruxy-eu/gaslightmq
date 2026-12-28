//! The topics that clients create and delete: `CreateTopics`, `DeleteTopics`, `CreatePartitions`, a Metadata request
//! that creates a topic, and how `DescribeConfigs` and `DescribeTopicPartitions` show them.

use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_field::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::create_partitions_request::CreatePartitionsTopic;
use gaslightmq_wire::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use gaslightmq_wire::messages::delete_topics_request::DeleteTopicState;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_topic_partitions_request::TopicRequest;
use gaslightmq_wire::messages::metadata_request::MetadataRequestTopic;
use gaslightmq_wire::messages::{
    self, CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, MetadataRequest, MetadataResponse,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Request, ResponseError};
use gaslightmq_world::{ClusterConfigs, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const CONNECTION: ConnectionNumber = ConnectionNumber::new(1);
/// The most partitions that one request creates or adds in Kafka: the `MAX_PARTITIONS_PER_BATCH` of its controller.
const MOST_PARTITIONS_OF_A_REQUEST: i32 = 10_000;

/// The leader and the replicas of each partition of a topic.
type Leaders = Vec<(i32, Vec<i32>)>;

/// Three nodes, without a topic, each listening on its own port.
fn three_nodes(configs: ClusterConfigs) -> anyhow::Result<Broker> {
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_configs(configs);
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    Ok(broker)
}

/// Hands `request` to broker 1 under `call`, and returns its response with whether the World changed.
fn ask<R: gaslightmq_wire::protocol::Request, A: gaslightmq_wire::protocol::Decodable>(
    broker: &mut Broker,
    call: CallId,
    version: i16,
    request: &R,
) -> anyhow::Result<(A, bool)> {
    let request = Request::new(version, 1, Some("admin"), request)?;
    let endpoint = Endpoint::Broker(BrokerId::from(1));
    let outputs = broker.handle(Input::Request(BackendRequest::new(call, CONNECTION, endpoint, request)));
    let (response, changed) = match outputs.as_slice() {
        [
            Output::Answer {
                answer: BackendAnswer::Truth(truth),
                ..
            },
        ] => (truth.response(), false),
        [
            Output::Answer {
                answer: BackendAnswer::Truth(truth),
                ..
            },
            Output::WorldChanged,
        ] => (truth.response(), true),
        _ => anyhow::bail!("call {call} got no response: {outputs:?}"),
    };
    Ok((response.body()?, changed))
}

fn name(text: &str) -> messages::TopicName {
    messages::TopicName(StrBytes::from_string(text.to_owned()))
}

fn creatable(topic: &str, partitions: i32, replication: i16) -> CreatableTopic {
    CreatableTopic::default()
        .with_name(name(topic))
        .with_num_partitions(partitions)
        .with_replication_factor(replication)
}

#[test]
fn a_client_creates_topics_and_learns_of_them_from_metadata() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let orders: TopicName = "orders".parse()?;

    let create = CreateTopicsRequest::default().with_topics(vec![
        creatable("orders", 3, 2),
        creatable("payments", -1, -1),
        creatable("too-many-replicas", 1, 4),
        creatable("orders", 1, 1),
    ]);
    let (created, changed): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &create)?;

    assert!(changed, "two topics are new");
    let results: Vec<(&str, i16, i32, i16)> = created
        .topics
        .iter()
        .map(|topic| {
            (
                topic.name.0.as_str(),
                topic.error_code,
                topic.num_partitions,
                topic.replication_factor,
            )
        })
        .collect();
    assert_eq!(
        results,
        [
            ("payments", 0, 1, 1),
            (
                "too-many-replicas",
                ResponseError::InvalidReplicationFactor.code(),
                -1,
                -1
            ),
            ("orders", ResponseError::InvalidRequest.code(), -1, -1),
        ],
        "a request that names a topic twice creates neither, and Kafka answers for it once, after the others"
    );
    assert_eq!(
        created.topics[1].error_message.as_deref(),
        Some(
            "Unable to replicate the partition 4 time(s): The target replication factor of 4 cannot be reached \
             because only 3 broker(s) are registered or some brokers have all their log directories cordoned."
        )
    );
    assert_eq!(
        created.topics[2].error_message.as_deref(),
        Some("Duplicate topic name.")
    );

    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 3, 2)]);
    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 7, &create)?;
    assert_eq!(created.topics[0].error_code, 0);
    let id = broker.world().topic(&orders).map(gaslightmq_world::Topic::id);
    assert_eq!(TopicId::from_wire(created.topics[0].topic_id.into_bytes()), id);

    let every_topic = MetadataRequest::default().with_topics(None);
    let (cluster, changed): (MetadataResponse, bool) = ask(&mut broker, CallId::FIRST.next().next(), 12, &every_topic)?;
    assert!(!changed);
    let topics: Vec<(&str, Leaders)> = cluster
        .topics
        .iter()
        .map(|topic| {
            let name = topic.name.as_ref().map_or("", |name| name.0.as_str());
            let partitions = topic
                .partitions
                .iter()
                .map(|partition| {
                    (
                        partition.leader_id.0,
                        partition.replica_nodes.iter().map(|id| id.0).collect(),
                    )
                })
                .collect();
            (name, partitions)
        })
        .collect();
    assert_eq!(
        topics,
        [
            ("orders", vec![(1, vec![1, 2]), (2, vec![2, 3]), (3, vec![3, 1])]),
            ("payments", vec![(1, vec![1])]),
        ],
        "replicas go round the nodes"
    );

    // The topic exists now.
    let again = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1)]);
    let (refused, changed): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::new(4)?, 7, &again)?;
    assert!(!changed);
    assert_eq!(refused.topics[0].error_code, ResponseError::TopicAlreadyExists.code());
    assert_eq!(
        refused.topics[0].error_message.as_deref(),
        Some("Topic 'orders' already exists.")
    );
    Ok(())
}

/// The error and the message of each topic of a `CreateTopics` answer.
fn refusals(created: &CreateTopicsResponse) -> Vec<(i16, Option<&str>)> {
    created
        .topics
        .iter()
        .map(|topic| (topic.error_code, topic.error_message.as_deref()))
        .collect()
}

#[test]
fn a_topic_that_kafka_refuses_is_refused_in_the_words_of_kafka() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let placed = |topic: &str, replicas: &[&[i32]]| {
        let assignments = (0..)
            .zip(replicas)
            .map(|(partition, brokers)| {
                messages::create_topics_request::CreatableReplicaAssignment::default()
                    .with_partition_index(partition)
                    .with_broker_ids(brokers.iter().copied().map(messages::BrokerId).collect())
            })
            .collect();
        creatable(topic, -1, -1).with_assignments(assignments)
    };
    let create = CreateTopicsRequest::default().with_topics(vec![
        creatable("not a topic!", 1, 1),
        creatable("no-partitions", 0, 1),
        creatable("no-replicas", 1, 0),
        // Kafka checks the replication factor before the number of partitions.
        creatable("neither", 0, 0),
        placed("on-an-unknown-broker", &[&[1, 9]]),
        placed("on-a-broker-twice", &[&[2, 1, 2]]),
        // Kafka reads the brokers in the order of their IDs, and names the first that does not fit.
        placed("on-an-unknown-broker-twice", &[&[9, 9]]),
        placed("on-no-broker", &[&[]]),
        placed("uneven", &[&[1, 2], &[3]]),
        placed("with-a-count", &[&[1]]).with_num_partitions(1),
        placed("with-a-factor", &[&[1]]).with_replication_factor(1),
    ]);

    let (created, changed): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &create)?;

    assert!(!changed);
    let invalid_assignment = ResponseError::InvalidReplicaAssignment.code();
    assert_eq!(
        refusals(&created),
        [
            (
                ResponseError::InvalidTopicException.code(),
                Some(
                    "Topic name is invalid: 'not a topic!' contains one or more characters other than ASCII \
                     alphanumerics, '.', '_' and '-'"
                )
            ),
            (
                ResponseError::InvalidPartitions.code(),
                Some("Number of partitions was set to an invalid non-positive value.")
            ),
            (
                ResponseError::InvalidReplicationFactor.code(),
                Some("Replication factor must be larger than 0, or -1 to use the default value.")
            ),
            (
                ResponseError::InvalidReplicationFactor.code(),
                Some("Replication factor must be larger than 0, or -1 to use the default value.")
            ),
            (
                invalid_assignment,
                Some("The manual partition assignment includes broker 9, but no such broker is registered.")
            ),
            (
                invalid_assignment,
                Some("The manual partition assignment includes the broker 2 more than once.")
            ),
            (
                invalid_assignment,
                Some("The manual partition assignment includes broker 9, but no such broker is registered.")
            ),
            (
                invalid_assignment,
                Some("The manual partition assignment includes an empty replica list.")
            ),
            (
                invalid_assignment,
                Some(
                    "The manual partition assignment includes a partition with 1 replica(s), but this is not \
                     consistent with previous partitions, which have 2 replica(s)."
                )
            ),
            (
                ResponseError::InvalidRequest.code(),
                Some("A manual partition assignment was specified, but numPartitions was not set to -1.")
            ),
            (
                ResponseError::InvalidRequest.code(),
                Some("A manual partition assignment was specified, but replication factor was not set to -1.")
            ),
        ]
    );
    assert!(broker.world().topics().is_empty());
    Ok(())
}

#[test]
fn a_topic_that_is_only_checked_gets_an_id_that_no_topic_gets() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let check = CreateTopicsRequest::default()
        .with_topics(vec![creatable("orders", 2, 1)])
        .with_validate_only(true);

    let (first, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &check)?;
    let (second, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 7, &check)?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 2, 1)]);
    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::new(3)?, 7, &create)?;

    let ids = [&first, &second, &created].map(|answer| TopicId::from_wire(answer.topics[0].topic_id.into_bytes()));
    assert!(
        ids.iter().all(Option::is_some),
        "Kafka makes up an ID for a check: {ids:?}"
    );
    assert_ne!(ids[0], ids[1], "each check gets another ID");
    assert!(!ids[..2].contains(&ids[2]), "and the topic gets none of them");
    assert_eq!(refusals(&first), [(0, None)]);
    Ok(())
}

#[test]
fn a_topic_with_replicas_placed_by_hand_and_a_property_of_its_own() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let assignment = |partition: i32, brokers: [i32; 2]| {
        messages::create_topics_request::CreatableReplicaAssignment::default()
            .with_partition_index(partition)
            .with_broker_ids(brokers.map(messages::BrokerId).to_vec())
    };
    let placed = creatable("audit", -1, -1)
        .with_assignments(vec![assignment(1, [2, 1]), assignment(0, [3, 2])])
        .with_configs(vec![
            CreatableTopicConfig::default()
                .with_name(StrBytes::from_static_str("max.message.bytes"))
                .with_value(Some(StrBytes::from_static_str("2048"))),
        ]);
    let unknown_property = creatable("typo", 1, 1).with_configs(vec![
        CreatableTopicConfig::default()
            .with_name(StrBytes::from_static_str("cleanup.polcy"))
            .with_value(Some(StrBytes::from_static_str("compact"))),
    ]);
    let create = CreateTopicsRequest::default().with_topics(vec![placed, unknown_property]);

    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &create)?;

    assert_eq!(created.topics[0].error_code, 0);
    assert_eq!(
        (created.topics[0].num_partitions, created.topics[0].replication_factor),
        (2, 2)
    );
    assert_eq!(created.topics[1].error_code, ResponseError::InvalidConfig.code());
    assert_eq!(
        created.topics[1].error_message.as_deref(),
        Some("Unknown topic config name: cleanup.polcy")
    );
    let audit = broker
        .world()
        .topic(&"audit".parse()?)
        .ok_or_else(|| anyhow::anyhow!("audit"))?;
    let replicas: Vec<&[BrokerId]> = audit
        .partitions()
        .iter()
        .map(gaslightmq_world::Partition::replicas)
        .collect();
    assert_eq!(replicas, [[3, 2].map(BrokerId::from), [2, 1].map(BrokerId::from)]);

    let describe = DescribeConfigsRequest::default()
        .with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("audit"))
                .with_configuration_keys(None),
            DescribeConfigsResource::default()
                .with_resource_type(4)
                .with_resource_name(StrBytes::from_static_str("1"))
                .with_configuration_keys(Some(vec![StrBytes::from_static_str("num.partitions")])),
            DescribeConfigsResource::default()
                .with_resource_type(4)
                .with_resource_name(StrBytes::from_static_str("2"))
                .with_configuration_keys(None),
        ])
        .with_include_synonyms(true);
    let (described, _): (DescribeConfigsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 4, &describe)?;

    let entries = |result: &messages::describe_configs_response::DescribeConfigsResult| -> Vec<(String, String, i8)> {
        result
            .configs
            .iter()
            .map(|config| {
                let value = config.value.as_deref().unwrap_or_default().to_owned();
                (config.name.to_string(), value, config.config_source)
            })
            .collect()
    };
    assert_eq!(
        entries(&described.results[0]),
        [
            ("max.message.bytes".to_owned(), "2048".to_owned(), 1),
            ("message.timestamp.type".to_owned(), "CreateTime".to_owned(), 5),
            ("min.insync.replicas".to_owned(), "1".to_owned(), 5),
        ]
    );
    let synonyms: Vec<(String, i8)> = described.results[0].configs[0]
        .synonyms
        .iter()
        .map(|synonym| (synonym.name.to_string(), synonym.source))
        .collect();
    assert_eq!(
        synonyms,
        [("max.message.bytes".to_owned(), 1), ("message.max.bytes".to_owned(), 5)]
    );
    assert_eq!(
        entries(&described.results[1]),
        [("num.partitions".to_owned(), "1".to_owned(), 5)]
    );
    assert_eq!(
        described.results[2].error_code,
        ResponseError::InvalidRequest.code(),
        "broker 1 describes its own properties, and not those of broker 2"
    );
    Ok(())
}

#[test]
fn metadata_creates_a_topic_it_names_while_the_cluster_lets_it() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let clicks = MetadataRequest::default()
        .with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(name("clicks"))),
        ]))
        .with_allow_auto_topic_creation(true);

    let (first, changed): (MetadataResponse, bool) = ask(&mut broker, CallId::FIRST, 12, &clicks)?;
    assert!(changed);
    assert_eq!(
        first.topics[0].error_code,
        ResponseError::UnknownTopicOrPartition.code(),
        "as in Kafka, the client learns of the topic when it asks again"
    );

    let (second, changed): (MetadataResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 12, &clicks)?;
    assert!(!changed);
    assert_eq!(second.topics[0].error_code, 0);
    assert_eq!(second.topics[0].partitions.len(), 1, "num.partitions");

    let mut refusing = three_nodes(ClusterConfigs {
        auto_create_topics_enable: false,
        ..ClusterConfigs::default()
    })?;
    let (refused, changed): (MetadataResponse, bool) = ask(&mut refusing, CallId::FIRST, 12, &clicks)?;
    assert!(!changed);
    assert_eq!(
        refused.topics[0].error_code,
        ResponseError::UnknownTopicOrPartition.code()
    );
    Ok(())
}

/// The name, the error and the message of each topic of a `DeleteTopics` answer, in the order of the names: Kafka
/// shuffles its answers, so their order says nothing.
fn deleted_topics(deleted: &DeleteTopicsResponse) -> Vec<(Option<String>, i16, Option<String>)> {
    let mut results: Vec<_> = deleted
        .responses
        .iter()
        .map(|result| {
            (
                result.name.as_ref().map(|name| name.0.to_string()),
                result.error_code,
                result.error_message.as_ref().map(ToString::to_string),
            )
        })
        .collect();
    results.sort();
    results
}

#[test]
fn a_client_adds_partitions_and_deletes_topics() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 2, 3), creatable("audit", 1, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, 7, &create)?;
    let orders: TopicName = "orders".parse()?;
    let audit_id = broker
        .world()
        .topic(&"audit".parse()?)
        .map(gaslightmq_world::Topic::id)
        .ok_or_else(|| anyhow::anyhow!("audit"))?;

    let grow = CreatePartitionsRequest::default().with_topics(vec![
        CreatePartitionsTopic::default()
            .with_name(name("orders"))
            .with_count(5)
            .with_assignments(None),
        CreatePartitionsTopic::default()
            .with_name(name("audit"))
            .with_count(1)
            .with_assignments(None),
        CreatePartitionsTopic::default()
            .with_name(name("missing"))
            .with_count(2)
            .with_assignments(None),
    ]);
    let (grown, changed): (CreatePartitionsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 3, &grow)?;
    assert!(changed);
    let errors: Vec<i16> = grown.results.iter().map(|result| result.error_code).collect();
    assert_eq!(
        errors,
        [
            0,
            ResponseError::InvalidPartitions.code(),
            ResponseError::UnknownTopicOrPartition.code()
        ]
    );
    assert_eq!(
        broker.world().topic(&orders).map(|topic| topic.partitions().len()),
        Some(5)
    );

    assert_eq!(
        grown.results[1].error_message.as_deref(),
        Some("Topic already has 1 partition(s).")
    );
    assert_eq!(
        grown.results[2].error_message, None,
        "Kafka says nothing of a topic that it does not have"
    );

    let delete = DeleteTopicsRequest::default().with_topics(vec![
        DeleteTopicState::default().with_name(Some(name("orders"))),
        DeleteTopicState::default().with_topic_id(audit_id.as_bytes().to_vec().try_into()?),
        DeleteTopicState::default().with_name(Some(name("missing"))),
    ]);
    let (deleted, changed): (DeleteTopicsResponse, bool) = ask(&mut broker, CallId::new(3)?, 6, &delete)?;
    assert!(changed);
    assert_eq!(
        deleted_topics(&deleted),
        [
            (Some("audit".to_owned()), 0, None),
            (
                Some("missing".to_owned()),
                ResponseError::UnknownTopicOrPartition.code(),
                Some("This server does not host this topic-partition.".to_owned())
            ),
            (Some("orders".to_owned()), 0, None),
        ]
    );
    assert!(broker.world().topics().is_empty());

    // The ID names no topic any more.
    let gone = DeleteTopicsRequest::default().with_topics(vec![
        DeleteTopicState::default().with_topic_id(audit_id.as_bytes().to_vec().try_into()?),
    ]);
    let (unknown, changed): (DeleteTopicsResponse, bool) = ask(&mut broker, CallId::new(4)?, 6, &gone)?;
    assert!(!changed);
    assert_eq!(
        deleted_topics(&unknown),
        [(
            None,
            ResponseError::UnknownTopicId.code(),
            Some("This server does not host this topic ID.".to_owned())
        )]
    );

    // A topic created again under the same name is another topic, with another ID.
    let first_id = deleted
        .responses
        .iter()
        .find(|result| result.name.as_ref().is_some_and(|name| name.0.as_str() == "orders"))
        .map(|result| result.topic_id);
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1)]);
    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::new(5)?, 7, &create)?;
    assert_ne!(Some(created.topics[0].topic_id), first_id);
    assert_eq!(broker.world().earlier_topics(&orders), 2);
    Ok(())
}

#[test]
fn a_topic_that_a_request_names_twice_is_neither_grown_nor_deleted() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 2, 1), creatable("audit", 1, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, 7, &create)?;
    let to = |topic: &str, count: i32| {
        CreatePartitionsTopic::default()
            .with_name(name(topic))
            .with_count(count)
            .with_assignments(None)
    };

    let grow = CreatePartitionsRequest::default().with_topics(vec![to("audit", 2), to("orders", 3), to("orders", 4)]);
    let (grown, _): (CreatePartitionsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 3, &grow)?;
    let results: Vec<(&str, i16, Option<&str>)> = grown
        .results
        .iter()
        .map(|result| {
            (
                result.name.0.as_str(),
                result.error_code,
                result.error_message.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        results,
        [
            (
                "orders",
                ResponseError::InvalidRequest.code(),
                Some("Duplicate topic name.")
            ),
            ("audit", 0, None),
        ],
        "Kafka answers for the topic that is named twice first, and once"
    );

    let delete = DeleteTopicsRequest::default().with_topics(vec![
        DeleteTopicState::default().with_name(Some(name("orders"))),
        DeleteTopicState::default().with_name(Some(name("orders"))),
    ]);
    let (deleted, changed): (DeleteTopicsResponse, bool) = ask(&mut broker, CallId::new(3)?, 6, &delete)?;
    assert!(!changed);
    assert_eq!(deleted.responses.len(), 1);
    assert_eq!(deleted.responses[0].error_code, ResponseError::InvalidRequest.code());
    assert_eq!(
        deleted.responses[0].error_message.as_deref(),
        Some("Duplicate topic name.")
    );
    assert_eq!(broker.world().topics().len(), 2);
    Ok(())
}

#[test]
fn partitions_that_kafka_does_not_add_are_refused_in_the_words_of_kafka() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 3, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, 7, &create)?;
    let on = |brokers: &[i32]| {
        messages::create_partitions_request::CreatePartitionsAssignment::default()
            .with_broker_ids(brokers.iter().copied().map(messages::BrokerId).collect())
    };
    let asked = [
        (2, None),
        (0, None),
        (5, Some(vec![on(&[1])])),
        (4, Some(vec![on(&[9])])),
        (4, Some(vec![on(&[1, 2])])),
    ];
    let mut said = Vec::new();
    for ((count, assignments), call) in asked.into_iter().zip(2..) {
        let grow = CreatePartitionsRequest::default().with_topics(vec![
            CreatePartitionsTopic::default()
                .with_name(name("orders"))
                .with_count(count)
                .with_assignments(assignments),
        ]);
        let (grown, changed): (CreatePartitionsResponse, bool) = ask(&mut broker, CallId::new(call)?, 3, &grow)?;
        assert!(!changed);
        said.push((
            grown.results[0].error_code,
            grown.results[0].error_message.as_ref().map(ToString::to_string),
        ));
    }

    let invalid_assignment = ResponseError::InvalidReplicaAssignment.code();
    let expected = [
        (
            ResponseError::InvalidPartitions.code(),
            "The topic orders currently has 3 partition(s); 2 would not be an increase.",
        ),
        (
            ResponseError::InvalidPartitions.code(),
            "The topic orders currently has 3 partition(s); 0 would not be an increase.",
        ),
        (
            invalid_assignment,
            "Attempted to add 2 additional partition(s), but only 1 assignment(s) were specified.",
        ),
        (
            invalid_assignment,
            "The manual partition assignment includes broker 9, but no such broker is registered.",
        ),
        (
            invalid_assignment,
            "The manual partition assignment includes a partition with 2 replica(s), but this is not consistent with \
             previous partitions, which have 1 replica(s).",
        ),
    ];
    assert_eq!(said, expected.map(|(code, message)| (code, Some(message.to_owned()))));
    Ok(())
}

#[test]
fn a_request_for_more_partitions_than_kafka_creates_at_once_is_refused_for_each_of_its_topics() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let policy_violation = ResponseError::PolicyViolation.code();

    // Two topics ask for one partition more than one request creates, between them: Kafka refuses both, also the
    // one that asks for few.
    let create = CreateTopicsRequest::default().with_topics(vec![
        creatable("orders", MOST_PARTITIONS_OF_A_REQUEST, 1),
        creatable("refunds", 1, 1),
    ]);
    let (created, changed): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &create)?;
    assert!(!changed);
    assert_eq!(
        refusals(&created),
        [(
            policy_violation,
            Some("Excessively large number of partitions per request.")
        ); 2]
    );

    // As many partitions as one request creates are created.
    let create = CreateTopicsRequest::default().with_topics(vec![
        creatable("orders", MOST_PARTITIONS_OF_A_REQUEST - 1, 1),
        creatable("refunds", 1, 1),
    ]);
    let (created, changed): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::new(2)?, 7, &create)?;
    assert!(changed);
    assert_eq!(refusals(&created), [(0, None); 2]);

    // A request adds no more partitions than one request creates either: one more than that is refused for both
    // topics, also for the one that grows by one.
    let grow = CreatePartitionsRequest::default().with_topics(vec![
        CreatePartitionsTopic::default()
            .with_name(name("orders"))
            .with_count(MOST_PARTITIONS_OF_A_REQUEST),
        CreatePartitionsTopic::default()
            .with_name(name("refunds"))
            .with_count(1 + MOST_PARTITIONS_OF_A_REQUEST),
    ]);
    let (grown, changed): (CreatePartitionsResponse, bool) = ask(&mut broker, CallId::new(3)?, 3, &grow)?;
    assert!(!changed);
    let said: Vec<(i16, Option<&str>)> = grown
        .results
        .iter()
        .map(|topic| (topic.error_code, topic.error_message.as_deref()))
        .collect();
    assert_eq!(
        said,
        [(
            policy_violation,
            Some("Excessively large number of additional partitions per request.")
        ); 2]
    );
    Ok(())
}

#[test]
fn describe_topic_partitions_pages_with_a_cursor() -> anyhow::Result<()> {
    let start = WorldStart::new(CLUSTER).with_nodes([1, 2].map(BrokerId::from));
    let configuration = BrokerConfiguration {
        max_request_partition_size_limit: std::num::NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three"))?,
    };
    let mut broker = Broker::start(World::new(start)?, configuration);
    for (node, port) in [(1, 9093), (2, 9094)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("a", 2, 1), creatable("b", 2, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, 7, &create)?;

    let every = DescribeTopicPartitionsRequest::default().with_response_partition_limit(2000);
    let (first, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 0, &every)?;

    let shown = |response: &DescribeTopicPartitionsResponse| -> Vec<(String, Vec<i32>)> {
        response
            .topics
            .iter()
            .map(|topic| {
                let name = topic.name.as_ref().map_or_else(String::new, |name| name.0.to_string());
                (
                    name,
                    topic
                        .partitions
                        .iter()
                        .map(|partition| partition.partition_index)
                        .collect(),
                )
            })
            .collect()
    };
    assert_eq!(shown(&first), [("a".to_owned(), vec![0, 1]), ("b".to_owned(), vec![0])]);
    let cursor = first.next_cursor.clone().ok_or_else(|| anyhow::anyhow!("a cursor"))?;
    assert_eq!((cursor.topic_name.0.as_str(), cursor.partition_index), ("b", 1));

    let rest = every.with_cursor(Some(
        messages::describe_topic_partitions_request::Cursor::default()
            .with_topic_name(cursor.topic_name)
            .with_partition_index(cursor.partition_index),
    ));
    let (second, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::new(3)?, 0, &rest)?;
    assert_eq!(shown(&second), [("b".to_owned(), vec![1])]);
    assert!(second.next_cursor.is_none());

    let missing = DescribeTopicPartitionsRequest::default()
        .with_topics(vec![TopicRequest::default().with_name(name("missing"))])
        .with_response_partition_limit(10);
    let (unknown, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::new(4)?, 0, &missing)?;
    assert_eq!(
        unknown.topics[0].error_code,
        ResponseError::UnknownTopicOrPartition.code()
    );
    Ok(())
}

/// What a client may do with a topic of a cluster without an authorizer, as Kafka writes it in a field of bits:
/// read, write, create, delete, alter, describe, describe the configs and alter the configs.
const EVERY_TOPIC_OPERATION: i32 = 1 << 3 | 1 << 4 | 1 << 5 | 1 << 6 | 1 << 7 | 1 << 8 | 1 << 10 | 1 << 11;

/// What Kafka writes for operations that it does not tell.
const NO_OPERATIONS: i32 = i32::MIN;

#[test]
fn describe_topic_partitions_refuses_what_kafka_refuses() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("a", 2, 1), creatable("c", 1, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, 7, &create)?;
    let of = |topics: &[&str], limit: i32| {
        DescribeTopicPartitionsRequest::default()
            .with_topics(
                topics
                    .iter()
                    .map(|topic| TopicRequest::default().with_name(name(topic)))
                    .collect(),
            )
            .with_response_partition_limit(limit)
    };
    let from = |topic: &str, partition: i32| {
        Some(
            messages::describe_topic_partitions_request::Cursor::default()
                .with_topic_name(name(topic))
                .with_partition_index(partition),
        )
    };
    let shown = |response: &DescribeTopicPartitionsResponse| -> Vec<(String, i16, usize, i32)> {
        response
            .topics
            .iter()
            .map(|topic| {
                (
                    topic.name.as_ref().map_or_else(String::new, |name| name.0.to_string()),
                    topic.error_code,
                    topic.partitions.len(),
                    topic.topic_authorized_operations,
                )
            })
            .collect()
    };

    // Kafka tells the operations of a topic that it does not have, and knows a name that is none.
    let unknown = of(&["b", "not a topic!"], 10);
    let (told, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 0, &unknown)?;
    assert_eq!(
        shown(&told),
        [
            (
                "b".to_owned(),
                ResponseError::UnknownTopicOrPartition.code(),
                0,
                EVERY_TOPIC_OPERATION
            ),
            (
                "not a topic!".to_owned(),
                ResponseError::InvalidTopicException.code(),
                0,
                EVERY_TOPIC_OPERATION
            ),
        ]
    );

    // A full page ends before the next topic, whether the cluster has that topic or not.
    let full = of(&["a", "b", "c"], 2);
    let (told, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::new(3)?, 0, &full)?;
    assert_eq!(shown(&told), [("a".to_owned(), 0, 2, EVERY_TOPIC_OPERATION)]);
    let cursor = told.next_cursor.ok_or_else(|| anyhow::anyhow!("a cursor"))?;
    assert_eq!((cursor.topic_name.0.as_str(), cursor.partition_index), ("b", 0));

    // A cursor points at a topic of the request, and at a partition that a topic can have.
    for (cursor, call) in [from("c", 0), from("a", -1)].into_iter().zip(4..) {
        let past = of(&["a", "a"], 2).with_cursor(cursor);
        let (told, _): (DescribeTopicPartitionsResponse, bool) = ask(&mut broker, CallId::new(call)?, 0, &past)?;
        let refused = ("a".to_owned(), ResponseError::InvalidRequest.code(), 0, NO_OPERATIONS);
        assert_eq!(
            shown(&told),
            [refused.clone(), refused],
            "once for each topic that the request names"
        );
        assert!(told.next_cursor.is_none());
    }
    Ok(())
}

#[test]
fn a_property_that_the_broker_does_not_act_on_is_kept_and_shown() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let config = |name: &'static str, value: &'static str| {
        CreatableTopicConfig::default()
            .with_name(StrBytes::from_static_str(name))
            .with_value(Some(StrBytes::from_static_str(value)))
    };
    let changelog = creatable("changelog", 1, 1)
        .with_configs(vec![config("cleanup.policy", "compact"), config("retention.ms", "-1")]);
    let bad_value = creatable("bad", 1, 1).with_configs(vec![config("cleanup.policy", "shred")]);
    let create = CreateTopicsRequest::default().with_topics(vec![changelog, bad_value]);

    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, 7, &create)?;

    assert_eq!(created.topics[0].error_code, 0, "{:?}", created.topics[0].error_message);
    assert_eq!(created.topics[1].error_code, ResponseError::InvalidConfig.code());
    assert_eq!(
        created.topics[1].error_message.as_deref(),
        Some("Invalid value shred for configuration cleanup.policy: Valid values are: compact, delete")
    );

    let describe = DescribeConfigsRequest::default().with_resources(vec![
        DescribeConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(StrBytes::from_static_str("changelog"))
            .with_configuration_keys(None),
    ]);
    let (described, _): (DescribeConfigsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 4, &describe)?;
    let entries: Vec<(String, String, i8, i8)> = described.results[0]
        .configs
        .iter()
        .map(|config| {
            let value = config.value.as_deref().unwrap_or_default().to_owned();
            (config.name.to_string(), value, config.config_source, config.config_type)
        })
        .collect();
    assert_eq!(
        entries,
        [
            ("cleanup.policy".to_owned(), "compact".to_owned(), 1, 7),
            ("max.message.bytes".to_owned(), "1048588".to_owned(), 5, 3),
            ("message.timestamp.type".to_owned(), "CreateTime".to_owned(), 5, 2),
            ("min.insync.replicas".to_owned(), "1".to_owned(), 5, 3),
            ("retention.ms".to_owned(), "-1".to_owned(), 1, 5),
        ]
    );
    Ok(())
}
