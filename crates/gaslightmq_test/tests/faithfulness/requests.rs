//! The requests of a test, each written as a client of one version writes it.
//!
//! A request of the codec holds every field of every version, and does not encode at a version with a field set that
//! the version lacks. Each type here is one API, and each of its functions writes one request for the version that
//! the test asks at: it sets what that version has, and leaves the rest alone.

use gaslightmq_wire::messages::create_partitions_request::{CreatePartitionsAssignment, CreatePartitionsTopic};
use gaslightmq_wire::messages::create_topics_request::{
    CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig,
};
use gaslightmq_wire::messages::delete_topics_request::DeleteTopicState;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_topic_partitions_request::{Cursor, TopicRequest};
use gaslightmq_wire::messages::metadata_request::MetadataRequestTopic;
use gaslightmq_wire::messages::metadata_response::MetadataResponseTopic;
use gaslightmq_wire::messages::{
    ApiVersionsRequest, BrokerId, CreatePartitionsRequest, CreateTopicsRequest, DeleteTopicsRequest,
    DescribeClusterRequest, DescribeConfigsRequest, DescribeTopicPartitionsRequest, FindCoordinatorRequest,
    MetadataRequest, MetadataResponse, TopicName,
};
use gaslightmq_wire::protocol::StrBytes;

/// How long a cluster may take over what a request asks it to change, in milliseconds: the `timeout_ms` of a request.
const OPERATION_TIMEOUT_MS: i32 = 30_000;

/// `text` as the messages of the codec hold a string.
fn text(text: &str) -> StrBytes {
    StrBytes::from_string(text.to_owned())
}

/// `name` as the messages of the codec hold the name of a topic.
fn topic_name(name: &str) -> TopicName {
    TopicName(text(name))
}

/// A topic as one cluster knows it: its name, and the ID that the cluster gave it.
///
/// Each cluster makes up the IDs of its topics, so a request that names a topic by its ID is written for one cluster.
#[derive(Debug, Clone)]
pub struct KnownTopic(MetadataResponseTopic);

impl KnownTopic {
    /// The topic `name`, as `metadata` of the cluster describes it.
    ///
    /// # Errors
    ///
    /// When `metadata` does not describe the topic.
    pub fn described_in(metadata: &MetadataResponse, name: &str) -> anyhow::Result<Self> {
        let described = metadata
            .topics
            .iter()
            .find(|topic| topic.name.as_ref().is_some_and(|known| known.as_str() == name));
        match described {
            Some(topic) if topic.error_code == 0 => Ok(Self(topic.clone())),
            Some(topic) => anyhow::bail!("the cluster answers error {} for topic {name}", topic.error_code),
            None => anyhow::bail!("the cluster does not describe topic {name}"),
        }
    }
}

/// What a client asks first: which APIs the broker speaks, and at which versions.
pub struct ApiVersions;

impl ApiVersions {
    /// The first version in which a client names its software.
    pub const NAMES_THE_CLIENT: i16 = 3;

    /// Asked by the client library `software` at its version `software_version`.
    pub fn asked_by(version: i16, software: &str, software_version: &str) -> ApiVersionsRequest {
        if version < Self::NAMES_THE_CLIENT {
            return ApiVersionsRequest::default();
        }
        ApiVersionsRequest::default()
            .with_client_software_name(text(software))
            .with_client_software_version(text(software_version))
    }
}

/// What a client asks about the brokers of a cluster and its topics.
pub struct Metadata;

impl Metadata {
    /// The first version in which a client asks for every topic with no list, and for none with an empty one.
    /// Before it, an empty list asks for every topic.
    pub const ASKS_FOR_NO_TOPIC: i16 = 1;
    /// The first version in which a client says whether the cluster may create a topic that it does not have.
    /// Before it, the cluster decides alone.
    pub const SAYS_WHETHER_TO_CREATE: i16 = 4;
    /// The first version in which a client asks what it may do.
    pub const ASKS_FOR_OPERATIONS: i16 = 8;
    /// The last version in which Metadata tells what a client may do with the cluster: `DescribeCluster` tells it
    /// since.
    pub const LAST_WITH_CLUSTER_OPERATIONS: i16 = 10;
    /// The first version in which a broker takes the ID of a topic in place of its name.
    pub const NAMES_A_TOPIC_BY_ID: i16 = 12;

    /// Of `topics`, and the cluster creates none of them.
    pub fn of_topics(version: i16, topics: &[&str]) -> MetadataRequest {
        let named = topics
            .iter()
            .map(|name| MetadataRequestTopic::default().with_name(Some(topic_name(name))))
            .collect();
        Self::without_creating(version, MetadataRequest::default().with_topics(Some(named)))
    }

    /// Of `topic`, which the cluster may create when it does not have it.
    pub fn of_topic_to_create(topic: &str) -> MetadataRequest {
        MetadataRequest::default().with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(topic_name(topic))),
        ]))
    }

    /// Of every topic of the cluster.
    pub fn of_every_topic(version: i16) -> MetadataRequest {
        let every = (version < Self::ASKS_FOR_NO_TOPIC).then(Vec::new);
        Self::without_creating(version, MetadataRequest::default().with_topics(every))
    }

    /// Of `topic`, named by its ID alone: from [`NAMES_A_TOPIC_BY_ID`](Self::NAMES_A_TOPIC_BY_ID) on.
    pub fn of_topic_by_id(version: i16, topic: &KnownTopic) -> MetadataRequest {
        let by_id = MetadataRequestTopic::default()
            .with_topic_id(topic.0.topic_id)
            .with_name(None);
        Self::without_creating(version, MetadataRequest::default().with_topics(Some(vec![by_id])))
    }

    /// Of `topics`, with what the client may do with each of them, and with the cluster while Metadata tells that:
    /// from [`ASKS_FOR_OPERATIONS`](Self::ASKS_FOR_OPERATIONS) on.
    pub fn of_topics_with_operations(version: i16, topics: &[&str]) -> MetadataRequest {
        Self::of_topics(version, topics)
            .with_include_topic_authorized_operations(true)
            .with_include_cluster_authorized_operations(version <= Self::LAST_WITH_CLUSTER_OPERATIONS)
    }

    fn without_creating(version: i16, request: MetadataRequest) -> MetadataRequest {
        request.with_allow_auto_topic_creation(version < Self::SAYS_WHETHER_TO_CREATE)
    }
}

/// What an admin client asks about the cluster.
pub struct DescribeCluster;

impl DescribeCluster {
    /// The first version in which a client says which nodes it asks about: the brokers, or the controllers.
    pub const NAMES_THE_KIND_OF_NODE: i16 = 1;
    /// The first version in which a client asks for the brokers that the cluster fenced, too.
    pub const ASKS_FOR_FENCED_BROKERS: i16 = 2;
    /// The kind of node that a broker cannot describe: the controllers of the cluster.
    const CONTROLLERS: i8 = 2;

    /// Of the brokers.
    pub fn of_brokers() -> DescribeClusterRequest {
        DescribeClusterRequest::default()
    }

    /// Of the brokers, with what the client may do with the cluster.
    pub fn of_brokers_with_operations() -> DescribeClusterRequest {
        DescribeClusterRequest::default().with_include_cluster_authorized_operations(true)
    }

    /// Of the brokers, the fenced ones too: from [`ASKS_FOR_FENCED_BROKERS`](Self::ASKS_FOR_FENCED_BROKERS) on.
    pub fn of_brokers_and_fenced_ones() -> DescribeClusterRequest {
        DescribeClusterRequest::default().with_include_fenced_brokers(true)
    }

    /// Of the controllers, which no broker tells: from [`NAMES_THE_KIND_OF_NODE`](Self::NAMES_THE_KIND_OF_NODE) on.
    pub fn of_controllers() -> DescribeClusterRequest {
        DescribeClusterRequest::default().with_endpoint_type(Self::CONTROLLERS)
    }
}

/// What an admin client asks about the partitions of topics, a page at a time.
pub struct DescribeTopicPartitions;

impl DescribeTopicPartitions {
    /// Of `topics`, in the order of their names, as a broker of Kafka expects them.
    pub fn of_topics(topics: &[&str]) -> DescribeTopicPartitionsRequest {
        DescribeTopicPartitionsRequest::default().with_topics(
            topics
                .iter()
                .map(|name| TopicRequest::default().with_name(topic_name(name)))
                .collect(),
        )
    }

    /// Of `topics`, at most `limit` partitions of them.
    pub fn of_a_page(topics: &[&str], limit: i32) -> DescribeTopicPartitionsRequest {
        Self::of_topics(topics).with_response_partition_limit(limit)
    }

    /// Of `topics`, at most `limit` partitions of them, from `partition` of `topic` on: the next page.
    pub fn of_the_page_from(
        topics: &[&str],
        limit: i32,
        topic: &str,
        partition: i32,
    ) -> DescribeTopicPartitionsRequest {
        Self::of_a_page(topics, limit).with_cursor(Some(
            Cursor::default()
                .with_topic_name(topic_name(topic))
                .with_partition_index(partition),
        ))
    }
}

/// What a client asks to find the coordinator of a group.
pub struct FindCoordinator;

impl FindCoordinator {
    /// The first version in which a client says what kind of coordinator it looks for.
    pub const NAMES_THE_KIND: i16 = 1;
    /// The first version in which a client asks for the coordinators of several keys at once.
    pub const OF_SEVERAL_KEYS: i16 = 4;
    /// A kind of coordinator that Kafka does not have.
    pub const NO_SUCH_KIND: i8 = 99;

    /// Of the groups `groups`. A client older than [`OF_SEVERAL_KEYS`](Self::OF_SEVERAL_KEYS) asks for the first.
    pub fn of_groups(version: i16, groups: &[&str]) -> FindCoordinatorRequest {
        if version < Self::OF_SEVERAL_KEYS {
            return FindCoordinatorRequest::default().with_key(text(groups.first().copied().unwrap_or_default()));
        }
        FindCoordinatorRequest::default().with_coordinator_keys(groups.iter().map(|group| text(group)).collect())
    }

    /// Of `key`, for a coordinator of the kind `kind`: from [`NAMES_THE_KIND`](Self::NAMES_THE_KIND) on.
    pub fn of_kind(version: i16, key: &str, kind: i8) -> FindCoordinatorRequest {
        Self::of_groups(version, &[key]).with_key_type(kind)
    }
}

/// How an admin client creates topics.
pub struct CreateTopics;

impl CreateTopics {
    /// A topic `name` with `partitions` partitions of `replication` replicas each. -1 for either takes the default
    /// of the cluster.
    pub fn topic(name: &str, partitions: i32, replication: i16) -> CreatableTopic {
        CreatableTopic::default()
            .with_name(topic_name(name))
            .with_num_partitions(partitions)
            .with_replication_factor(replication)
    }

    /// A topic `name` with the defaults of the cluster, and with the property `config` set to `value`.
    pub fn topic_with_config(name: &str, config: &str, value: &str) -> CreatableTopic {
        Self::topic(name, -1, -1).with_configs(vec![
            CreatableTopicConfig::default()
                .with_name(text(config))
                .with_value(Some(text(value))),
        ])
    }

    /// A topic `name` whose partitions have their replicas on the brokers that `replicas` names for each, the
    /// leader first.
    pub fn topic_on(name: &str, replicas: &[&[i32]]) -> CreatableTopic {
        let assignments = (0..)
            .zip(replicas)
            .map(|(partition, brokers)| {
                CreatableReplicaAssignment::default()
                    .with_partition_index(partition)
                    .with_broker_ids(brokers.iter().copied().map(BrokerId).collect())
            })
            .collect();
        Self::topic(name, -1, -1).with_assignments(assignments)
    }

    /// Create `topics`.
    pub fn of(topics: Vec<CreatableTopic>) -> CreateTopicsRequest {
        CreateTopicsRequest::default()
            .with_topics(topics)
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
    }

    /// Check whether the cluster would create `topics`, and create none.
    pub fn checking(topics: Vec<CreatableTopic>) -> CreateTopicsRequest {
        Self::of(topics).with_validate_only(true)
    }
}

/// How an admin client deletes topics.
pub struct DeleteTopics;

impl DeleteTopics {
    /// The first version in which a client names a topic by its ID.
    pub const NAMES_A_TOPIC_BY_ID: i16 = 6;

    /// Delete the topics `names`.
    pub fn named(version: i16, names: &[&str]) -> DeleteTopicsRequest {
        let request = DeleteTopicsRequest::default().with_timeout_ms(OPERATION_TIMEOUT_MS);
        if version < Self::NAMES_A_TOPIC_BY_ID {
            return request.with_topic_names(names.iter().map(|name| topic_name(name)).collect());
        }
        request.with_topics(
            names
                .iter()
                .map(|name| DeleteTopicState::default().with_name(Some(topic_name(name))))
                .collect(),
        )
    }

    /// Delete `topic`, named by its ID alone: from [`NAMES_A_TOPIC_BY_ID`](Self::NAMES_A_TOPIC_BY_ID) on.
    pub fn by_id(topic: &KnownTopic) -> DeleteTopicsRequest {
        DeleteTopicsRequest::default()
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topics(vec![
                DeleteTopicState::default()
                    .with_name(None)
                    .with_topic_id(topic.0.topic_id),
            ])
    }
}

/// How an admin client gives a topic more partitions.
pub struct CreatePartitions;

impl CreatePartitions {
    /// Grow `topic` to `count` partitions.
    pub fn to(topic: &str, count: i32) -> CreatePartitionsRequest {
        CreatePartitionsRequest::default()
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topics(vec![
                CreatePartitionsTopic::default()
                    .with_name(topic_name(topic))
                    .with_count(count)
                    .with_assignments(None),
            ])
    }

    /// Check whether the cluster would grow `topic` to `count` partitions, and add none.
    pub fn checking(topic: &str, count: i32) -> CreatePartitionsRequest {
        Self::to(topic, count).with_validate_only(true)
    }

    /// Grow `topic` to `count` partitions, the new ones with their replicas on the brokers that `replicas` names for
    /// each.
    pub fn to_on(topic: &str, count: i32, replicas: &[&[i32]]) -> CreatePartitionsRequest {
        let assignments = replicas
            .iter()
            .map(|brokers| {
                CreatePartitionsAssignment::default().with_broker_ids(brokers.iter().copied().map(BrokerId).collect())
            })
            .collect();
        CreatePartitionsRequest::default()
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topics(vec![
                CreatePartitionsTopic::default()
                    .with_name(topic_name(topic))
                    .with_count(count)
                    .with_assignments(Some(assignments)),
            ])
    }
}

/// What an admin client asks about the properties of a topic or of a broker.
pub struct DescribeConfigs;

impl DescribeConfigs {
    /// The first version in which a client asks for the documentation of each property.
    pub const ASKS_FOR_DOCUMENTATION: i16 = 3;
    /// Kafka's type of the resource "topic", and of the resource "broker".
    const TOPIC: i8 = 2;
    const BROKER: i8 = 4;
    /// A type of resource that Kafka does not have.
    const NO_SUCH_RESOURCE: i8 = 99;

    /// Of the properties `keys` of the topic `topic`.
    pub fn of_topic(topic: &str, keys: &[&str]) -> DescribeConfigsRequest {
        Self::of(Self::TOPIC, topic, Some(keys))
    }

    /// Of every property of the topic `topic`.
    pub fn of_every_property_of_topic(topic: &str) -> DescribeConfigsRequest {
        Self::of(Self::TOPIC, topic, None)
    }

    /// Of the properties `keys` of the broker `broker`.
    pub fn of_broker(broker: i32, keys: &[&str]) -> DescribeConfigsRequest {
        Self::of(Self::BROKER, &broker.to_string(), Some(keys))
    }

    /// Of the properties `keys` of the topic `topic`, each with the properties that it falls back to, and with its
    /// documentation from [`ASKS_FOR_DOCUMENTATION`](Self::ASKS_FOR_DOCUMENTATION) on.
    pub fn of_topic_in_detail(version: i16, topic: &str, keys: &[&str]) -> DescribeConfigsRequest {
        Self::of_topic(topic, keys)
            .with_include_synonyms(true)
            .with_include_documentation(version >= Self::ASKS_FOR_DOCUMENTATION)
    }

    /// Of every property of a resource of a type that Kafka does not have.
    pub fn of_no_such_resource(name: &str) -> DescribeConfigsRequest {
        Self::of(Self::NO_SUCH_RESOURCE, name, None)
    }

    fn of(resource_type: i8, name: &str, keys: Option<&[&str]>) -> DescribeConfigsRequest {
        DescribeConfigsRequest::default().with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(resource_type)
                .with_resource_name(text(name))
                .with_configuration_keys(keys.map(|keys| keys.iter().map(|key| text(key)).collect())),
        ])
    }
}
