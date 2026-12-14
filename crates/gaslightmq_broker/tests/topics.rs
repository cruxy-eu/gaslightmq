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
            ("orders", ResponseError::InvalidRequest.code(), -1, -1),
            ("payments", 0, 1, 1),
            (
                "too-many-replicas",
                ResponseError::InvalidReplicationFactor.code(),
                -1,
                -1
            ),
            ("orders", ResponseError::InvalidRequest.code(), -1, -1),
        ],
        "a request that names a topic twice creates neither"
    );
    assert_eq!(
        created.topics[2].error_message.as_deref(),
        Some(
            "topic too-many-replicas cannot have its replicas: the replication factor of 4 cannot be reached, \
             because the cluster has 3 broker nodes"
        )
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

    let delete = DeleteTopicsRequest::default().with_topics(vec![
        DeleteTopicState::default().with_name(Some(name("orders"))),
        DeleteTopicState::default().with_topic_id(audit_id.as_bytes().to_vec().try_into()?),
        DeleteTopicState::default().with_name(Some(name("orders"))),
    ]);
    let (deleted, changed): (DeleteTopicsResponse, bool) = ask(&mut broker, CallId::new(3)?, 6, &delete)?;
    assert!(changed);
    let results: Vec<(Option<&str>, i16)> = deleted
        .responses
        .iter()
        .map(|result| (result.name.as_ref().map(|name| name.0.as_str()), result.error_code))
        .collect();
    assert_eq!(
        results,
        [
            (Some("orders"), 0),
            (Some("audit"), 0),
            (Some("orders"), ResponseError::UnknownTopicOrPartition.code())
        ]
    );
    assert!(broker.world().topics().is_empty());

    // A topic created again under the same name is another topic, with another ID.
    let first_id = deleted.responses[0].topic_id;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1)]);
    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::new(4)?, 7, &create)?;
    assert_ne!(created.topics[0].topic_id, first_id);
    assert_eq!(broker.world().earlier_topics(&orders), 2);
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
