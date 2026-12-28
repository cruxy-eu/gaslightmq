//! The topics that clients create and delete: `CreateTopics`, `DeleteTopics`, `CreatePartitions`, a Metadata request
//! that creates a topic, and how `DescribeConfigs` and `DescribeTopicPartitions` show them.

use std::time::Duration;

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

/// The resource types of `DescribeConfigs`: a topic, a broker, a group, and one that Kafka does not have.
const TOPIC: i8 = 2;
const BROKER: i8 = 4;
const GROUP: i8 = 32;
const NO_SUCH_RESOURCE_TYPE: i8 = 99;

/// Where the value of a property comes from, as Kafka writes it: the topic, the cluster while it runs, the brokers
/// themselves, and the default.
const DYNAMIC_TOPIC_CONFIG: i8 = 1;
const DYNAMIC_DEFAULT_BROKER_CONFIG: i8 = 3;
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;

/// The types of the values of properties, as Kafka writes them.
const BOOLEAN: i8 = 1;
const STRING: i8 = 2;
const INT: i8 = 3;
const LONG: i8 = 5;
const LIST: i8 = 7;

/// How many properties Kafka 4.4 shows for a topic that sets none of those that it keeps to itself.
const TOPIC_PROPERTIES: usize = 37;

/// `num.io.threads` of a broker of Kafka 4.4 that does not set it.
const IO_THREADS_OF_KAFKA: &str = "8";

/// Fewer properties than a broker of Kafka 4.4 has, and far more than the broker acts on.
const HUNDREDS: usize = 300;

/// A name that no property of a group has.
const NO_SUCH_GROUP_PROPERTY: &str = "no.such.property";

/// The properties that Kafka 4.4 shows for a group, in the order of their names.
const GROUP_PROPERTIES: [&str; 21] = [
    "consumer.assignment.interval.ms",
    "consumer.heartbeat.interval.ms",
    "consumer.session.timeout.ms",
    "errors.deadletterqueue.copy.record.enable",
    "errors.deadletterqueue.topic.name",
    "share.assignment.interval.ms",
    "share.auto.offset.reset",
    "share.delivery.count.limit",
    "share.heartbeat.interval.ms",
    "share.isolation.level",
    "share.partition.max.record.locks",
    "share.record.lock.duration.ms",
    "share.renew.acknowledge.enable",
    "share.session.timeout.ms",
    "streams.assignment.interval.ms",
    "streams.assignor.name",
    "streams.heartbeat.interval.ms",
    "streams.initial.rebalance.delay.ms",
    "streams.num.standby.replicas",
    "streams.rack.aware.assignment.tags",
    "streams.session.timeout.ms",
];

/// The versions of the requests that the tests send: the latest of each.
const CREATE_TOPICS_V7: i16 = 7;
const DESCRIBE_CONFIGS_V4: i16 = 4;

/// What Kafka says with `INVALID_REQUEST` when it says nothing more precise.
const INVALID_REQUEST: &str = "This most likely occurs because of a request being malformed by the client library or \
                               the message was sent to an incompatible broker. See the broker logs for more details.";

/// A string that is one byte longer than a broker of Kafka reads.
const TOO_LONG: usize = 32_768;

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

/// A property that a new topic sets, or names without a value.
fn property(name: &str, value: Option<&str>) -> CreatableTopicConfig {
    CreatableTopicConfig::default()
        .with_name(StrBytes::from_string(name.to_owned()))
        .with_value(value.map(|value| StrBytes::from_string(value.to_owned())))
}

/// A request for the properties of one resource: those of `keys`, or every one.
fn resource(resource_type: i8, name: &str, keys: Option<&[&str]>) -> DescribeConfigsResource {
    DescribeConfigsResource::default()
        .with_resource_type(resource_type)
        .with_resource_name(StrBytes::from_string(name.to_owned()))
        .with_configuration_keys(keys.map(|keys| {
            keys.iter()
                .map(|key| StrBytes::from_string((*key).to_owned()))
                .collect()
        }))
}

/// The error and the message of each topic of an answer to `CreateTopics`.
fn refusals(created: &CreateTopicsResponse) -> Vec<(i16, Option<&str>)> {
    created
        .topics
        .iter()
        .map(|topic| (topic.error_code, topic.error_message.as_deref()))
        .collect()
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
        .with_configs(vec![property("max.message.bytes", Some("2048"))]);
    let unknown_property = creatable("typo", 1, 1).with_configs(vec![property("cleanup.polcy", Some("compact"))]);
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
            resource(TOPIC, "audit", None),
            resource(BROKER, "1", Some(&["num.partitions"])),
            resource(BROKER, "2", None),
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
    let acted_on: Vec<(String, String, i8)> = entries(&described.results[0])
        .into_iter()
        .filter(|(name, _, _)| {
            ["max.message.bytes", "message.timestamp.type", "min.insync.replicas"].contains(&name.as_str())
        })
        .collect();
    assert_eq!(
        acted_on,
        [
            ("max.message.bytes".to_owned(), "2048".to_owned(), DYNAMIC_TOPIC_CONFIG),
            (
                "message.timestamp.type".to_owned(),
                "CreateTime".to_owned(),
                DEFAULT_CONFIG
            ),
            (
                "min.insync.replicas".to_owned(),
                "1".to_owned(),
                DYNAMIC_DEFAULT_BROKER_CONFIG
            ),
        ]
    );
    let max_message_bytes = described.results[0]
        .configs
        .iter()
        .find(|config| config.name.as_str() == "max.message.bytes")
        .ok_or_else(|| anyhow::anyhow!("max.message.bytes"))?;
    let synonyms: Vec<(String, i8)> = max_message_bytes
        .synonyms
        .iter()
        .map(|synonym| (synonym.name.to_string(), synonym.source))
        .collect();
    assert_eq!(
        synonyms,
        [
            ("max.message.bytes".to_owned(), DYNAMIC_TOPIC_CONFIG),
            ("message.max.bytes".to_owned(), DEFAULT_CONFIG)
        ]
    );
    assert_eq!(
        entries(&described.results[1]),
        [("num.partitions".to_owned(), "1".to_owned(), DEFAULT_CONFIG)]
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
        Some("Invalid value shred for configuration cleanup.policy: String must be one of: compact, delete")
    );

    let describe = DescribeConfigsRequest::default().with_resources(vec![
        DescribeConfigsResource::default()
            .with_resource_type(2)
            .with_resource_name(StrBytes::from_static_str("changelog"))
            .with_configuration_keys(None),
    ]);
    let (described, _): (DescribeConfigsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), 4, &describe)?;
    assert_eq!(described.results[0].configs.len(), TOPIC_PROPERTIES);
    let shown = [
        "cleanup.policy",
        "max.message.bytes",
        "message.timestamp.type",
        "min.insync.replicas",
        "retention.ms",
    ];
    let entries: Vec<(String, String, i8, i8)> = described.results[0]
        .configs
        .iter()
        .filter(|config| shown.contains(&config.name.as_str()))
        .map(|config| {
            let value = config.value.as_deref().unwrap_or_default().to_owned();
            (config.name.to_string(), value, config.config_source, config.config_type)
        })
        .collect();
    assert_eq!(
        entries,
        [
            (
                "cleanup.policy".to_owned(),
                "compact".to_owned(),
                DYNAMIC_TOPIC_CONFIG,
                LIST
            ),
            (
                "max.message.bytes".to_owned(),
                "1048588".to_owned(),
                DEFAULT_CONFIG,
                INT
            ),
            (
                "message.timestamp.type".to_owned(),
                "CreateTime".to_owned(),
                DEFAULT_CONFIG,
                STRING
            ),
            (
                "min.insync.replicas".to_owned(),
                "1".to_owned(),
                DYNAMIC_DEFAULT_BROKER_CONFIG,
                INT
            ),
            ("retention.ms".to_owned(), "-1".to_owned(), DYNAMIC_TOPIC_CONFIG, LONG),
        ]
    );
    Ok(())
}

#[test]
fn a_new_topic_is_refused_for_its_properties_in_the_order_and_the_words_of_kafka() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let existing = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, CREATE_TOPICS_V7, &existing)?;
    let with = |topic: &str, partitions: i32, configs: Vec<CreatableTopicConfig>| {
        creatable(topic, partitions, 1).with_configs(configs)
    };
    let create = CreateTopicsRequest::default().with_topics(vec![
        // The topic is there already, whatever its properties say.
        with("orders", 1, vec![property("no.such.property", Some("1"))]),
        // Properties without a value come before everything else that the properties say, and all of them at once.
        with(
            "no-values",
            1,
            vec![
                property("retention.ms", None),
                property("no.such.property", Some("1")),
                property("cleanup.policy", None),
            ],
        ),
        // Every name comes before any value.
        with(
            "unknown-name",
            1,
            vec![
                property("retention.ms", Some("soon")),
                property("no.such.property", Some("1")),
            ],
        ),
        // The properties come before the partitions and the replicas.
        with("no-partitions", 0, vec![property("retention.ms", Some("soon"))]),
        with(
            "lags",
            1,
            vec![
                property("min.compaction.lag.ms", Some("9")),
                property("max.compaction.lag.ms", Some("3")),
            ],
        ),
        with("tiered", 1, vec![property("remote.storage.enable", Some("TRUE"))]),
        with(
            "empty-policy",
            1,
            vec![property("cleanup.policy", Some("delete,,compact"))],
        ),
        with("ratio", 1, vec![property("min.cleanable.dirty.ratio", Some("2"))]),
    ]);

    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST.next(), CREATE_TOPICS_V7, &create)?;

    let invalid_config = ResponseError::InvalidConfig.code();
    assert_eq!(
        refusals(&created),
        [
            (
                ResponseError::TopicAlreadyExists.code(),
                Some("Topic 'orders' already exists.")
            ),
            (
                invalid_config,
                Some("Null value not supported for topic configs: retention.ms,cleanup.policy")
            ),
            (invalid_config, Some("Unknown topic config name: no.such.property")),
            (
                invalid_config,
                Some("Invalid value soon for configuration retention.ms: Not a number of type LONG")
            ),
            (
                invalid_config,
                Some("conflict topic config setting min.compaction.lag.ms (9) > max.compaction.lag.ms (3)")
            ),
            (
                invalid_config,
                Some(
                    "Tiered Storage functionality is disabled in the broker. Topic cannot be configured with remote \
                     log storage."
                )
            ),
            (
                invalid_config,
                Some("Configuration 'cleanup.policy' values must not be empty.")
            ),
            (
                invalid_config,
                Some("Invalid value 2.0 for configuration min.cleanable.dirty.ratio: Value must be no more than 1")
            ),
        ]
    );
    Ok(())
}

#[test]
fn a_new_topic_with_a_string_that_kafka_does_not_read_closes_the_connection() -> anyhow::Result<()> {
    let too_long = "1".repeat(TOO_LONG);
    // Zeroes before a number: Kafka reads them, so the value is one that a topic takes.
    let longest = format!("{}1", "0".repeat(TOO_LONG - 2));
    let orders = |configs: Vec<CreatableTopicConfig>| {
        CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1).with_configs(configs)])
    };
    // The longest string that Kafka reads gets an answer.
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let read = orders(vec![property("retention.ms", Some(&longest))]);
    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, CREATE_TOPICS_V7, &read)?;
    assert_eq!(refusals(&created), [(0, None)]);

    // One byte more, in a value, in the name of a property or in the name of a topic, gets none.
    let mut call = CallId::FIRST;
    for unread in [
        orders(vec![property("retention.ms", Some(&too_long))]),
        orders(vec![property(&too_long, Some("1"))]),
        CreateTopicsRequest::default().with_topics(vec![creatable(&too_long, 1, 1)]),
    ] {
        call = call.next();
        let request = Request::new(CREATE_TOPICS_V7, 1, Some("admin"), &unread)?;
        let endpoint = Endpoint::Broker(BrokerId::from(1));
        let outputs = broker.handle(Input::Request(BackendRequest::new(call, CONNECTION, endpoint, request)));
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
            "the connection to the cluster ended before the answer arrived: the broker closed the connection: \
             a string of the request has 32768 bytes, and a broker reads 32767 at most"
        );
    }
    let topics: Vec<&str> = broker.world().topics().keys().map(TopicName::as_str).collect();
    assert_eq!(topics, ["orders"]);
    Ok(())
}

#[test]
fn a_created_topic_lists_every_property_as_the_controller_of_kafka_does() -> anyhow::Result<()> {
    let mut configs = ClusterConfigs::default();
    configs.topic_defaults.set("log.retention.ms", "-1")?;
    let mut broker = three_nodes(configs)?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1).with_configs(vec![
        property("preallocate", Some("TRUE")),
        property("cleanup.policy", Some("")),
        property("internal.segment.bytes", Some("1024")),
    ])]);

    let (created, _): (CreateTopicsResponse, bool) = ask(&mut broker, CallId::FIRST, CREATE_TOPICS_V7, &create)?;

    assert_eq!(created.topics[0].error_code, 0, "{:?}", created.topics[0].error_message);
    let listed = created.topics[0].configs.as_deref().unwrap_or_default();
    let names: Vec<&str> = listed.iter().map(|config| config.name.as_str()).collect();
    assert!(names.is_sorted(), "{names:?}");
    // The property that Kafka keeps to itself is there, because the topic sets it.
    assert_eq!(names.len(), TOPIC_PROPERTIES + 1);
    let shown = |name: &str| {
        listed
            .iter()
            .find(|config| config.name.as_str() == name)
            .map(|config| (config.value.as_deref().unwrap_or_default(), config.config_source))
    };
    // A value that the topic sets is there as the client wrote it, and the others as their origin has them.
    assert_eq!(shown("preallocate"), Some(("TRUE", DYNAMIC_TOPIC_CONFIG)));
    assert_eq!(shown("cleanup.policy"), Some(("", DYNAMIC_TOPIC_CONFIG)));
    assert_eq!(shown("internal.segment.bytes"), Some(("1024", DYNAMIC_TOPIC_CONFIG)));
    assert_eq!(shown("retention.ms"), Some(("-1", STATIC_BROKER_CONFIG)));
    assert_eq!(shown("min.insync.replicas"), Some(("1", DYNAMIC_DEFAULT_BROKER_CONFIG)));
    assert_eq!(shown("segment.bytes"), Some(("1073741824", DEFAULT_CONFIG)));

    // `DescribeConfigs` shows what Kafka read: `TRUE` is `true`.
    let describe = DescribeConfigsRequest::default()
        .with_resources(vec![resource(TOPIC, "orders", Some(&["preallocate", "retention.ms"]))])
        .with_include_synonyms(true)
        .with_include_documentation(true);
    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST.next(), DESCRIBE_CONFIGS_V4, &describe)?;
    let preallocate = &described.results[0].configs[0];
    assert_eq!(preallocate.value.as_deref(), Some("true"));
    assert_eq!(
        preallocate.documentation.as_deref(),
        Some("True if we should preallocate the file on disk when creating a new log segment.")
    );
    let retention = &described.results[0].configs[1];
    let synonyms: Vec<(&str, &str, i8)> = retention
        .synonyms
        .iter()
        .map(|synonym| {
            (
                synonym.name.as_str(),
                synonym.value.as_deref().unwrap_or_default(),
                synonym.source,
            )
        })
        .collect();
    assert_eq!(
        synonyms,
        [
            ("log.retention.ms", "-1", STATIC_BROKER_CONFIG),
            ("log.retention.hours", "168", DEFAULT_CONFIG)
        ]
    );
    Ok(())
}

#[test]
fn describe_configs_refuses_what_kafka_refuses_in_the_words_of_kafka() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let create = CreateTopicsRequest::default().with_topics(vec![creatable("orders", 1, 1)]);
    ask::<_, CreateTopicsResponse>(&mut broker, CallId::FIRST, CREATE_TOPICS_V7, &create)?;
    let outcomes = |described: &DescribeConfigsResponse| -> Vec<(i16, String, usize)> {
        described
            .results
            .iter()
            .map(|result| {
                (
                    result.error_code,
                    result.error_message.as_deref().unwrap_or_default().to_owned(),
                    result.configs.len(),
                )
            })
            .collect()
    };
    let invalid_request = ResponseError::InvalidRequest.code();

    let describe = DescribeConfigsRequest::default().with_resources(vec![
        // No name of a property asks for every property.
        resource(TOPIC, "orders", Some(&[])),
        resource(TOPIC, "missing", None),
        resource(TOPIC, "not a topic!", None),
        resource(BROKER, "one", None),
        resource(BROKER, "9", None),
        // What the cluster sets for every broker while it runs.
        resource(BROKER, "", None),
        resource(GROUP, "", None),
        // Kafka reads the ID of a broker as Java reads a number: with a sign, in the digits of any script, and
        // without white space.
        resource(BROKER, "+1", Some(&["num.partitions"])),
        resource(BROKER, "١", Some(&["num.partitions"])),
        resource(BROKER, " 1", None),
    ]);
    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST.next(), DESCRIBE_CONFIGS_V4, &describe)?;
    assert_eq!(
        outcomes(&described),
        [
            (0, String::new(), TOPIC_PROPERTIES),
            (ResponseError::UnknownTopicOrPartition.code(), String::new(), 0),
            (
                ResponseError::InvalidTopicException.code(),
                "Topic name is invalid: 'not a topic!' contains one or more characters other than ASCII \
                 alphanumerics, '.', '_' and '-'"
                    .to_owned(),
                0
            ),
            (
                invalid_request,
                "Broker id must be an integer, but it is: one".to_owned(),
                0
            ),
            (
                invalid_request,
                "Unexpected broker id, expected 1 or empty string, but received 9".to_owned(),
                0
            ),
            (0, String::new(), 1),
            (invalid_request, "Group name must not be empty".to_owned(), 0),
            (0, String::new(), 1),
            (0, String::new(), 1),
            (
                invalid_request,
                "Broker id must be an integer, but it is:  1".to_owned(),
                0
            ),
        ]
    );

    // One resource of a type that Kafka does not have fails every resource of the request.
    let describe = DescribeConfigsRequest::default().with_resources(vec![
        resource(TOPIC, "orders", None),
        resource(NO_SUCH_RESOURCE_TYPE, "orders", None),
    ]);
    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST.next().next(), DESCRIBE_CONFIGS_V4, &describe)?;
    assert_eq!(
        outcomes(&described),
        [
            (invalid_request, INVALID_REQUEST.to_owned(), 0),
            (invalid_request, INVALID_REQUEST.to_owned(), 0)
        ]
    );
    Ok(())
}

#[test]
fn describe_configs_lists_the_properties_of_a_broker_of_kafka_with_what_the_node_sets() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let told = |described: &DescribeConfigsResponse| -> Vec<(String, Option<String>, i8, bool)> {
        described.results[0]
            .configs
            .iter()
            .map(|config| {
                let value = config.value.as_deref().map(str::to_owned);
                (
                    config.name.to_string(),
                    value,
                    config.config_source,
                    config.is_sensitive,
                )
            })
            .collect()
    };

    // A property that the broker does nothing with has the default of Kafka, or no value where Kafka gives it none.
    // The node sets who it is, the listener of its controllers and where clients reach it, and Kafka keeps a
    // password to itself.
    let describe = DescribeConfigsRequest::default().with_resources(vec![resource(
        BROKER,
        "1",
        Some(&[
            "advertised.listeners",
            "broker.id",
            "controller.listener.names",
            "log.dirs",
            "node.id",
            "num.io.threads",
            "process.roles",
            "ssl.keystore.password",
        ]),
    )]);
    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST, DESCRIBE_CONFIGS_V4, &describe)?;
    assert_eq!(
        told(&described),
        [
            (
                "advertised.listeners".to_owned(),
                Some("PLAINTEXT://proxy.local:9093".to_owned()),
                STATIC_BROKER_CONFIG,
                false
            ),
            (
                "broker.id".to_owned(),
                Some("1".to_owned()),
                STATIC_BROKER_CONFIG,
                false
            ),
            (
                "controller.listener.names".to_owned(),
                Some("CONTROLLER".to_owned()),
                STATIC_BROKER_CONFIG,
                false
            ),
            ("log.dirs".to_owned(), None, DEFAULT_CONFIG, false),
            ("node.id".to_owned(), Some("1".to_owned()), STATIC_BROKER_CONFIG, false),
            (
                "num.io.threads".to_owned(),
                Some(IO_THREADS_OF_KAFKA.to_owned()),
                DEFAULT_CONFIG,
                false
            ),
            (
                "process.roles".to_owned(),
                Some("broker".to_owned()),
                STATIC_BROKER_CONFIG,
                false
            ),
            ("ssl.keystore.password".to_owned(), None, DEFAULT_CONFIG, true),
        ]
    );

    // A request that names no property gets every property of a broker of Kafka, the hundreds that the broker does
    // nothing with among them.
    let describe = DescribeConfigsRequest::default().with_resources(vec![resource(BROKER, "1", None)]);
    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST.next(), DESCRIBE_CONFIGS_V4, &describe)?;
    let names: Vec<String> = told(&described).into_iter().map(|(name, _, _, _)| name).collect();
    assert!(names.len() > HUNDREDS, "{} properties", names.len());
    assert!(names.is_sorted(), "{names:?}");
    Ok(())
}

/// The properties of an answer to `DescribeConfigs` for one resource: the name, the value, where the value comes
/// from and its type, and the properties that each falls back to with their values and where those come from.
type Described<'a> = Vec<(&'a str, &'a str, i8, i8, Vec<(&'a str, &'a str, i8)>)>;

#[test]
fn a_group_has_the_properties_of_kafka_with_what_the_brokers_give_them() -> anyhow::Result<()> {
    // The brokers set the session timeout of the consumer protocol, and leave everything else at its default.
    let configs = ClusterConfigs {
        group_consumer_session_timeout: Duration::from_secs(30),
        ..ClusterConfigs::default()
    };
    let mut broker = three_nodes(configs)?;
    // Kafka has the properties of a group that nobody made.
    let describe = DescribeConfigsRequest::default()
        .with_resources(vec![resource(GROUP, "analytics", None)])
        .with_include_synonyms(true);

    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST, DESCRIBE_CONFIGS_V4, &describe)?;

    let group = &described.results[0];
    assert_eq!(group.error_code, 0, "{:?}", group.error_message);
    let names: Vec<&str> = group.configs.iter().map(|config| config.name.as_str()).collect();
    assert_eq!(names, GROUP_PROPERTIES);
    // A client can change every one of them while the cluster runs, and none is a secret.
    assert!(
        group
            .configs
            .iter()
            .all(|config| !config.read_only && !config.is_sensitive)
    );
    let of_the_cluster: Described = group
        .configs
        .iter()
        .filter(|config| {
            ["consumer.heartbeat.interval.ms", "consumer.session.timeout.ms"].contains(&config.name.as_str())
        })
        .map(|config| {
            (
                config.name.as_str(),
                config.value.as_deref().unwrap_or_default(),
                config.config_source,
                config.config_type,
                config
                    .synonyms
                    .iter()
                    .map(|synonym| {
                        (
                            synonym.name.as_str(),
                            synonym.value.as_deref().unwrap_or_default(),
                            synonym.source,
                        )
                    })
                    .collect(),
            )
        })
        .collect();
    // What the brokers set, under the name that a broker gives the property, and then the default of the broker.
    assert_eq!(
        of_the_cluster,
        [
            (
                "consumer.heartbeat.interval.ms",
                "5000",
                DEFAULT_CONFIG,
                INT,
                vec![("group.consumer.heartbeat.interval.ms", "5000", DEFAULT_CONFIG)]
            ),
            (
                "consumer.session.timeout.ms",
                "30000",
                STATIC_BROKER_CONFIG,
                INT,
                vec![
                    ("group.consumer.session.timeout.ms", "30000", STATIC_BROKER_CONFIG),
                    ("group.consumer.session.timeout.ms", "45000", DEFAULT_CONFIG),
                ]
            ),
        ]
    );
    Ok(())
}

#[test]
fn a_group_tells_the_properties_that_a_request_names_with_the_defaults_of_kafka() -> anyhow::Result<()> {
    let mut broker = three_nodes(ClusterConfigs::default())?;
    let describe = DescribeConfigsRequest::default()
        .with_resources(vec![resource(
            GROUP,
            "analytics",
            Some(&[
                "streams.assignor.name",
                "share.renew.acknowledge.enable",
                NO_SUCH_GROUP_PROPERTY,
                "streams.rack.aware.assignment.tags",
            ]),
        )])
        .with_include_synonyms(true)
        .with_include_documentation(true);

    let (described, _): (DescribeConfigsResponse, bool) =
        ask(&mut broker, CallId::FIRST, DESCRIBE_CONFIGS_V4, &describe)?;

    let told: Described = described.results[0]
        .configs
        .iter()
        .map(|config| {
            (
                config.name.as_str(),
                config.value.as_deref().unwrap_or_default(),
                config.config_source,
                config.config_type,
                config
                    .synonyms
                    .iter()
                    .map(|synonym| {
                        (
                            synonym.name.as_str(),
                            synonym.value.as_deref().unwrap_or_default(),
                            synonym.source,
                        )
                    })
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        told,
        [
            // A property that no property of a broker stands behind falls back to its own default.
            (
                "share.renew.acknowledge.enable",
                "true",
                DEFAULT_CONFIG,
                BOOLEAN,
                vec![("share.renew.acknowledge.enable", "true", DEFAULT_CONFIG)]
            ),
            // A group names one assignor, and has the first of those that the brokers list.
            (
                "streams.assignor.name",
                "sticky",
                DEFAULT_CONFIG,
                STRING,
                vec![("group.streams.assignors", "sticky", DEFAULT_CONFIG)]
            ),
            (
                "streams.rack.aware.assignment.tags",
                "",
                DEFAULT_CONFIG,
                LIST,
                vec![("group.streams.rack.aware.assignment.tags", "", DEFAULT_CONFIG)]
            ),
        ]
    );
    let documented: Vec<Option<&str>> = described.results[0]
        .configs
        .iter()
        .map(|config| config.documentation.as_deref())
        .collect();
    assert_eq!(
        documented[0],
        Some("Whether the renew acknowledge type is enabled for the share group.")
    );
    Ok(())
}
