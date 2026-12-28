//! The requests of a test, each written as a client of one version writes it.
//!
//! A request of the codec holds every field of every version, and does not encode at a version with a field set that
//! the version lacks. Each type here is one API, and each of its functions writes one request for the version that
//! the test asks at: it sets what that version has, and leaves the rest alone.

use bytes::{BufMut, Bytes, BytesMut};
use gaslightmq_wire::messages::consumer_protocol_assignment::TopicPartition as AssignedTopic;
use gaslightmq_wire::messages::create_partitions_request::{CreatePartitionsAssignment, CreatePartitionsTopic};
use gaslightmq_wire::messages::create_topics_request::{
    CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig,
};
use gaslightmq_wire::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use gaslightmq_wire::messages::delete_topics_request::DeleteTopicState;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_topic_partitions_request::{Cursor, TopicRequest};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
use gaslightmq_wire::messages::leave_group_request::MemberIdentity;
use gaslightmq_wire::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use gaslightmq_wire::messages::metadata_request::MetadataRequestTopic;
use gaslightmq_wire::messages::metadata_response::MetadataResponseTopic;
use gaslightmq_wire::messages::offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic};
use gaslightmq_wire::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use gaslightmq_wire::messages::offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::sync_group_request::SyncGroupRequestAssignment;
use gaslightmq_wire::messages::{
    ApiVersionsRequest, BrokerId, ConsumerGroupDescribeRequest, ConsumerGroupHeartbeatRequest,
    ConsumerProtocolAssignment, ConsumerProtocolSubscription, CreatePartitionsRequest, CreateTopicsRequest,
    DeleteGroupsRequest, DeleteRecordsRequest, DeleteTopicsRequest, DescribeClusterRequest, DescribeConfigsRequest,
    DescribeGroupsRequest, DescribeTopicPartitionsRequest, FetchRequest, FindCoordinatorRequest, GroupId,
    HeartbeatRequest, InitProducerIdRequest, JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest,
    ListOffsetsRequest, MetadataRequest, MetadataResponse, OffsetCommitRequest, OffsetFetchRequest,
    OffsetForLeaderEpochRequest, ProduceRequest, ProducerId, SyncGroupRequest, TopicName,
};
use gaslightmq_wire::protocol::{Encodable, StrBytes};
use gaslightmq_wire::{EncodeError, ProducerSequence, RecordBatch};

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

/// `name` as the messages of the codec hold the ID of a group.
fn group_id(name: &str) -> GroupId {
    GroupId(text(name))
}

/// A topic as one cluster knows it: its name, and the ID that the cluster gave it.
///
/// Each cluster makes up the IDs of its topics, so a request that names a topic by its ID is written for one cluster.
#[derive(Debug, Clone)]
pub struct KnownTopic(MetadataResponseTopic);

impl KnownTopic {
    /// The name of the topic.
    pub fn name(&self) -> &str {
        self.0.name.as_ref().map_or("", |name| name.as_str())
    }

    /// The ID that the cluster gave the topic, as text.
    pub fn id(&self) -> String {
        self.0.topic_id.to_string()
    }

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

impl ApiVersions {
    /// The first version in which a client names the cluster and the node that it expects to talk to.
    pub const EXPECTS_A_NODE: i16 = 5;
    /// The node ID of a client that expects no node.
    pub const NO_NODE: i32 = -1;

    /// Asked by a client that expects the cluster with the ID `cluster` and its node `node`: from
    /// [`EXPECTS_A_NODE`](Self::EXPECTS_A_NODE) on. No cluster, or [`NO_NODE`](Self::NO_NODE), for a client that
    /// leaves one of the two out.
    pub fn expecting(version: i16, cluster: Option<&str>, node: i32) -> ApiVersionsRequest {
        Self::asked_by(version, "gaslightmq-test", "1.0.0")
            .with_cluster_id(cluster.map(text))
            .with_node_id(node)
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
    /// The first version in which a string writes its length as a number of any size. Before it, a request holds
    /// no string of more than 32767 bytes.
    pub const WRITES_A_STRING_OF_ANY_LENGTH: i16 = 5;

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
        Self::topic_with_configs(name, -1, &[(config, Some(value))])
    }

    /// A topic `name` with `partitions` partitions, the default replication of the cluster, and each property of
    /// `configs` set to its value. A property without a value is one that the request names and sets to nothing.
    pub fn topic_with_configs(name: &str, partitions: i32, configs: &[(&str, Option<&str>)]) -> CreatableTopic {
        let configs = configs
            .iter()
            .map(|(config, value)| {
                CreatableTopicConfig::default()
                    .with_name(text(config))
                    .with_value(value.map(text))
            })
            .collect();
        Self::topic(name, partitions, -1).with_configs(configs)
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
    /// Kafka's types of the resources "the loggers of a broker", "a subscription to the metrics of clients" and
    /// "group".
    const BROKER_LOGGER: i8 = 8;
    const CLIENT_METRICS: i8 = 16;
    const GROUP: i8 = 32;
    /// A type of resource that Kafka does not have.
    const NO_SUCH_RESOURCE: i8 = 99;
    /// The name of the resource that stands for every broker of the cluster.
    const EVERY_BROKER: &str = "";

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

    /// Of the properties `keys` of the broker whose ID `name` writes, in whatever way a text writes a number.
    pub fn of_broker_written(name: &str, keys: &[&str]) -> DescribeConfigsRequest {
        Self::of(Self::BROKER, name, Some(keys))
    }

    /// Of every property of the broker that `name` names: text that may be no ID of a broker at all.
    pub fn of_broker_named(name: &str) -> DescribeConfigsRequest {
        Self::of(Self::BROKER, name, None)
    }

    /// Of every property of the broker `broker`, each with the properties that it falls back to, and with its
    /// documentation from [`ASKS_FOR_DOCUMENTATION`](Self::ASKS_FOR_DOCUMENTATION) on.
    pub fn of_every_property_of_broker_in_detail(version: i16, broker: i32) -> DescribeConfigsRequest {
        Self::of_broker_named(&broker.to_string())
            .with_include_synonyms(true)
            .with_include_documentation(version >= Self::ASKS_FOR_DOCUMENTATION)
    }

    /// Of every property that the cluster sets for all of its brokers while it runs.
    pub fn of_what_the_cluster_sets_for_every_broker() -> DescribeConfigsRequest {
        Self::of(Self::BROKER, Self::EVERY_BROKER, None)
    }

    /// Of every logger of the broker that `name` names.
    pub fn of_loggers_of_broker_named(name: &str) -> DescribeConfigsRequest {
        Self::of(Self::BROKER_LOGGER, name, None)
    }

    /// Of every property of the subscription `subscription` to the metrics of clients.
    pub fn of_client_metrics(subscription: &str) -> DescribeConfigsRequest {
        Self::of(Self::CLIENT_METRICS, subscription, None)
    }

    /// Of every property of the group `group`.
    pub fn of_group(group: &str) -> DescribeConfigsRequest {
        Self::of(Self::GROUP, group, None)
    }

    /// Of every property of the group `group`, each with the properties that it falls back to, and with its
    /// documentation from [`ASKS_FOR_DOCUMENTATION`](Self::ASKS_FOR_DOCUMENTATION) on.
    pub fn of_group_in_detail(version: i16, group: &str) -> DescribeConfigsRequest {
        Self::of_group(group)
            .with_include_synonyms(true)
            .with_include_documentation(version >= Self::ASKS_FOR_DOCUMENTATION)
    }

    /// Of every property of a resource of a type that Kafka does not have.
    pub fn of_no_such_resource(name: &str) -> DescribeConfigsRequest {
        Self::of(Self::NO_SUCH_RESOURCE, name, None)
    }

    /// Of every property of the topic `topic`, and of a resource of a type that Kafka does not have, in one request.
    pub fn of_topic_and_no_such_resource(topic: &str) -> DescribeConfigsRequest {
        let mut request = Self::of_every_property_of_topic(topic);
        request.resources.extend(Self::of_no_such_resource(topic).resources);
        request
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

/// How a producer writes records.
pub struct Produce;

impl Produce {
    /// The `acks` of a producer that waits for every in-sync replica, and of one that waits for the leader alone.
    pub const ALL_IN_SYNC_REPLICAS: i16 = -1;
    pub const THE_LEADER_ALONE: i16 = 1;
    /// A value of `acks` that Kafka does not have.
    pub const NO_SUCH_ACKS: i16 = 5;

    /// Write the batches `records` to each of `partitions` of `topic`, and wait for `acks`.
    pub fn to(topic: &KnownTopic, partitions: &[i32], records: &Bytes, acks: i16) -> ProduceRequest {
        let partition_data = partitions
            .iter()
            .map(|partition| {
                PartitionProduceData::default()
                    .with_index(*partition)
                    .with_records(Some(records.clone()))
            })
            .collect();
        ProduceRequest::default()
            .with_acks(acks)
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(topic_name(topic.name()))
                    .with_topic_id(topic.0.topic_id)
                    .with_partition_data(partition_data),
            ])
    }

    /// `batch` with a record changed after its checksum was written, so the checksum no longer fits.
    pub fn with_a_wrong_checksum(batch: &Bytes) -> Bytes {
        let mut changed = BytesMut::from(batch.as_ref());
        if let Some(last) = changed.last_mut() {
            *last = !*last;
        }
        changed.freeze()
    }

    /// `batch` as the producer `producer` of one cluster sends it, its first record at the sequence number
    /// `base_sequence`.
    ///
    /// # Errors
    ///
    /// When the batch does not encode.
    pub fn as_producer(batch: &RecordBatch, producer: Producer, base_sequence: i32) -> Result<Bytes, EncodeError> {
        batch.encode_idempotent(ProducerSequence {
            producer_id: producer.id,
            producer_epoch: producer.epoch,
            base_sequence,
        })
    }
}

/// An idempotent producer as one cluster knows it: the ID and the epoch that the cluster gave it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Producer {
    /// The ID that the cluster made up for the producer.
    pub id: i64,
    /// The epoch of the producer.
    pub epoch: i16,
}

impl Producer {
    /// The same producer at the epoch before this one.
    #[must_use]
    pub fn an_epoch_earlier(self) -> Self {
        Self {
            epoch: self.epoch - 1,
            ..self
        }
    }

    /// The same producer at the epoch after this one.
    #[must_use]
    pub fn an_epoch_later(self) -> Self {
        Self {
            epoch: self.epoch + 1,
            ..self
        }
    }
}

/// How an idempotent producer gets its ID.
pub struct InitProducerId;

impl InitProducerId {
    /// The first version in which a producer that has an ID names it, to get its next epoch.
    pub const NAMES_THE_PRODUCER: i16 = 3;
    /// The transaction timeout of a producer without transactions: the Java producer sends the largest number.
    const NO_TRANSACTION_TIMEOUT_MS: i32 = i32::MAX;

    /// For a new idempotent producer, without transactions.
    pub fn of_a_new_producer() -> InitProducerIdRequest {
        InitProducerIdRequest::default()
            .with_transactional_id(None)
            .with_transaction_timeout_ms(Self::NO_TRANSACTION_TIMEOUT_MS)
    }

    /// For `producer`, which has an ID already: from [`NAMES_THE_PRODUCER`](Self::NAMES_THE_PRODUCER) on.
    pub fn of(producer: Producer) -> InitProducerIdRequest {
        Self::of_a_new_producer()
            .with_producer_id(ProducerId(producer.id))
            .with_producer_epoch(producer.epoch)
    }
}

/// How a consumer reads records.
pub struct Fetch;

impl Fetch {
    /// The first version in which a consumer says which leader epoch it knows of a partition.
    pub const NAMES_THE_LEADER_EPOCH: i16 = 9;
    /// How long a Fetch waits for records that are not there yet, in milliseconds: the `fetch.max.wait.ms` of a
    /// consumer in a hurry.
    const MAX_WAIT_MS: i32 = 100;
    /// The `fetch.min.bytes` and the `max.partition.fetch.bytes` of a consumer, by their defaults.
    const MIN_BYTES: i32 = 1;
    const PARTITION_MAX_BYTES: i32 = 1_048_576;
    /// The isolation level of a consumer that reads committed records alone.
    const READ_COMMITTED: i8 = 1;

    /// Read each of `partitions` of `topic` from `offset` on.
    pub fn from(topic: &KnownTopic, partitions: &[i32], offset: i64) -> FetchRequest {
        Self::of(topic, partitions, |partition| partition.with_fetch_offset(offset))
    }

    /// Read `partition` of `topic` from `offset` on, and take no more than `max_bytes` of it.
    pub fn at_most(topic: &KnownTopic, partition: i32, offset: i64, max_bytes: i32) -> FetchRequest {
        Self::of(topic, &[partition], |partition| {
            partition.with_fetch_offset(offset).with_partition_max_bytes(max_bytes)
        })
        .with_max_bytes(max_bytes)
    }

    /// Read `partition` of `topic` from `offset` on, the committed records alone.
    pub fn of_committed_records(topic: &KnownTopic, partition: i32, offset: i64) -> FetchRequest {
        Self::from(topic, &[partition], offset).with_isolation_level(Self::READ_COMMITTED)
    }

    /// Read `partition` of `topic` from `offset` on, as a consumer that knows the leader epoch `leader_epoch` of it:
    /// from [`NAMES_THE_LEADER_EPOCH`](Self::NAMES_THE_LEADER_EPOCH) on.
    pub fn knowing_the_leader_epoch(
        topic: &KnownTopic,
        partition: i32,
        offset: i64,
        leader_epoch: i32,
    ) -> FetchRequest {
        Self::of(topic, &[partition], |partition| {
            partition
                .with_fetch_offset(offset)
                .with_current_leader_epoch(leader_epoch)
        })
    }

    fn of(topic: &KnownTopic, partitions: &[i32], asked: impl Fn(FetchPartition) -> FetchPartition) -> FetchRequest {
        let partitions = partitions
            .iter()
            .map(|partition| {
                asked(
                    FetchPartition::default()
                        .with_partition(*partition)
                        .with_partition_max_bytes(Self::PARTITION_MAX_BYTES),
                )
            })
            .collect();
        FetchRequest::default()
            .with_max_wait_ms(Self::MAX_WAIT_MS)
            .with_min_bytes(Self::MIN_BYTES)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(topic_name(topic.name()))
                    .with_topic_id(topic.0.topic_id)
                    .with_partitions(partitions),
            ])
    }
}

/// What a consumer asks about the offsets of a log.
pub struct ListOffsets;

impl ListOffsets {
    /// The timestamps that ask for an offset of the log itself: its first, and the one after its last.
    pub const EARLIEST: i64 = -2;
    pub const LATEST: i64 = -1;
    /// The timestamp that asks for the record with the highest timestamp, and the first version that knows it.
    pub const MAX_TIMESTAMP: i64 = -3;
    pub const ASKS_FOR_THE_MAX_TIMESTAMP: i16 = 7;
    /// The timestamp that asks for the first offset that the broker itself holds, and the first version that knows
    /// it.
    pub const EARLIEST_LOCAL: i64 = -4;
    pub const ASKS_FOR_THE_EARLIEST_LOCAL: i16 = 8;
    /// The timestamp that asks for the first offset that waits for its upload to tiered storage, and the first
    /// version that knows it.
    pub const EARLIEST_PENDING_UPLOAD: i64 = -6;
    pub const ASKS_FOR_THE_EARLIEST_PENDING_UPLOAD: i16 = 11;
    /// The timestamp that asks for the last offset in tiered storage, and the first version that knows it.
    pub const LATEST_TIERED: i64 = -5;
    pub const ASKS_FOR_THE_LATEST_TIERED: i16 = 9;
    /// A negative timestamp that asks for nothing that a broker knows.
    pub const NO_SUCH_SPECIAL_TIMESTAMP: i64 = -99;
    /// The first version in which a consumer says which leader epoch it knows of a partition.
    pub const NAMES_THE_LEADER_EPOCH: i16 = 4;
    /// The first version in which a consumer says how committed the records have to be.
    pub const NAMES_THE_ISOLATION_LEVEL: i16 = 2;
    /// The isolation level of a consumer that reads committed records alone.
    const READ_COMMITTED: i8 = 1;
    /// The replica ID of a request that no replica sends.
    const NO_REPLICA: i32 = -1;

    /// The offset of `partition` of `topic` at `timestamp`: the first record that is as late, or one of the
    /// timestamps that ask for an offset of the log itself.
    pub fn at(topic: &str, partition: i32, timestamp: i64) -> ListOffsetsRequest {
        Self::of(
            topic,
            ListOffsetsPartition::default()
                .with_partition_index(partition)
                .with_timestamp(timestamp),
        )
    }

    /// As [`at`](Self::at), for a consumer that reads committed records alone: from
    /// [`NAMES_THE_ISOLATION_LEVEL`](Self::NAMES_THE_ISOLATION_LEVEL) on.
    pub fn of_committed_records(topic: &str, partition: i32, timestamp: i64) -> ListOffsetsRequest {
        Self::at(topic, partition, timestamp).with_isolation_level(Self::READ_COMMITTED)
    }

    /// As [`at`](Self::at), for a consumer that knows the leader epoch `leader_epoch` of the partition: from
    /// [`NAMES_THE_LEADER_EPOCH`](Self::NAMES_THE_LEADER_EPOCH) on.
    pub fn knowing_the_leader_epoch(
        topic: &str,
        partition: i32,
        timestamp: i64,
        leader_epoch: i32,
    ) -> ListOffsetsRequest {
        Self::of(
            topic,
            ListOffsetsPartition::default()
                .with_partition_index(partition)
                .with_timestamp(timestamp)
                .with_current_leader_epoch(leader_epoch),
        )
    }

    fn of(topic: &str, partition: ListOffsetsPartition) -> ListOffsetsRequest {
        ListOffsetsRequest::default()
            .with_replica_id(BrokerId(Self::NO_REPLICA))
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(vec![partition]),
            ])
    }
}

/// What a consumer asks to learn where the log of a leader epoch ended.
pub struct OffsetForLeaderEpoch;

impl OffsetForLeaderEpoch {
    /// Where the leader epoch `leader_epoch` of `partition` of `topic` ended.
    pub fn of(topic: &str, partition: i32, leader_epoch: i32) -> OffsetForLeaderEpochRequest {
        Self::asked(
            topic,
            OffsetForLeaderPartition::default()
                .with_partition(partition)
                .with_leader_epoch(leader_epoch),
        )
    }

    /// As [`of`](Self::of), for a consumer that knows the leader epoch `known` of the partition.
    pub fn knowing_the_leader_epoch(
        topic: &str,
        partition: i32,
        leader_epoch: i32,
        known: i32,
    ) -> OffsetForLeaderEpochRequest {
        Self::asked(
            topic,
            OffsetForLeaderPartition::default()
                .with_partition(partition)
                .with_leader_epoch(leader_epoch)
                .with_current_leader_epoch(known),
        )
    }

    fn asked(topic: &str, partition: OffsetForLeaderPartition) -> OffsetForLeaderEpochRequest {
        OffsetForLeaderEpochRequest::default().with_topics(vec![
            OffsetForLeaderTopic::default()
                .with_topic(topic_name(topic))
                .with_partitions(vec![partition]),
        ])
    }
}

/// How an admin client deletes the records at the start of a log.
pub struct DeleteRecords;

impl DeleteRecords {
    /// The offset that deletes everything up to the high watermark.
    pub const UP_TO_THE_HIGH_WATERMARK: i64 = -1;

    /// Delete the records of `partition` of `topic` before `offset`.
    pub fn before(topic: &str, partition: i32, offset: i64) -> DeleteRecordsRequest {
        DeleteRecordsRequest::default()
            .with_timeout_ms(OPERATION_TIMEOUT_MS)
            .with_topics(vec![
                DeleteRecordsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(vec![
                        DeleteRecordsPartition::default()
                            .with_partition_index(partition)
                            .with_offset(offset),
                    ]),
            ])
    }
}

/// A member of a group of the classic protocol, as one cluster knows it: the group, the ID that the coordinator gave
/// the member, and the generation of the group that the member is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassicMember {
    /// The group.
    pub group: String,
    /// The ID that the coordinator made up for the member. Empty for a member that has none yet.
    pub id: String,
    /// The generation of the group, as the member knows it.
    pub generation: i32,
}

impl ClassicMember {
    /// A consumer that is about to join `group`, and has no ID yet.
    pub fn new_to(group: &str) -> Self {
        Self {
            group: group.to_owned(),
            id: String::new(),
            generation: Self::NO_GENERATION,
        }
    }

    /// The generation of a member that joined no generation, and of a consumer that commits without a group.
    pub const NO_GENERATION: i32 = -1;

    /// The same member with the ID `id`, in the generation `generation`.
    #[must_use]
    pub fn known_as(&self, id: &str, generation: i32) -> Self {
        Self {
            group: self.group.clone(),
            id: id.to_owned(),
            generation,
        }
    }

    /// The same member in a generation that its group has left behind, or not reached.
    #[must_use]
    pub fn in_another_generation(&self) -> Self {
        Self {
            generation: self.generation + 1,
            ..self.clone()
        }
    }

    /// A member that the group does not have, in the same generation.
    #[must_use]
    pub fn unknown_to_the_group(&self) -> Self {
        Self {
            id: "no-such-member".to_owned(),
            ..self.clone()
        }
    }
}

/// How a consumer of the classic protocol joins its group.
pub struct JoinGroup;

impl JoinGroup {
    /// The first version in which a coordinator hands a new member its ID first, and takes it in when it joins
    /// again with that ID.
    pub const GETS_ITS_ID_FIRST: i16 = 4;
    /// The `session.timeout.ms` and the `max.poll.interval.ms` of a consumer, by their defaults.
    pub const SESSION_TIMEOUT_MS: i32 = 45_000;
    const REBALANCE_TIMEOUT_MS: i32 = 300_000;
    /// A session timeout below the `group.min.session.timeout.ms` of every broker.
    pub const TOO_SHORT_A_SESSION_MS: i32 = 1;
    /// The protocol type of a consumer, and the assignor that the consumers of the tests propose.
    pub const CONSUMER: &'static str = "consumer";
    pub const RANGE_ASSIGNOR: &'static str = "range";
    /// The version of the consumer protocol that a member embeds its subscription and its assignment at.
    const EMBEDDED_VERSION: i16 = 3;

    /// `member` joins its group as a consumer of `topics`, with the range assignor.
    pub fn of(member: &ClassicMember, topics: &[&str]) -> JoinGroupRequest {
        Self::with(
            member,
            Self::CONSUMER,
            Self::RANGE_ASSIGNOR,
            topics,
            Self::SESSION_TIMEOUT_MS,
        )
    }

    /// `member` joins its group as a member of the protocol type `protocol_type` that proposes `protocol`, subscribed
    /// to `topics`, with the session timeout `session_timeout_ms`.
    pub fn with(
        member: &ClassicMember,
        protocol_type: &str,
        protocol: &str,
        topics: &[&str],
        session_timeout_ms: i32,
    ) -> JoinGroupRequest {
        JoinGroupRequest::default()
            .with_group_id(group_id(&member.group))
            .with_member_id(text(&member.id))
            .with_session_timeout_ms(session_timeout_ms)
            .with_rebalance_timeout_ms(Self::REBALANCE_TIMEOUT_MS)
            .with_protocol_type(text(protocol_type))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(text(protocol))
                    .with_metadata(Self::subscription(topics)),
            ])
    }

    /// The subscription to `topics` that a consumer embeds in its `JoinGroup`.
    fn subscription(topics: &[&str]) -> Bytes {
        let subscription =
            ConsumerProtocolSubscription::default().with_topics(topics.iter().map(|topic| text(topic)).collect());
        embedded(Self::EMBEDDED_VERSION, &subscription)
    }
}

/// `message` of the consumer protocol as a member embeds it: its version, and the message at that version.
fn embedded(version: i16, message: &impl Encodable) -> Bytes {
    let mut bytes = BytesMut::new();
    bytes.put_i16(version);
    // Every message of the tests encodes at the version that the tests embed at.
    let _ = message.encode(&mut bytes, version);
    bytes.freeze()
}

/// How the members of a classic group get their assignments.
pub struct SyncGroup;

impl SyncGroup {
    /// The first version in which a member names the protocol type and the assignor of its group.
    pub const NAMES_THE_PROTOCOL: i16 = 5;

    /// `member` asks for its assignment, and hands over none: it is not the leader of its group.
    pub fn of(version: i16, member: &ClassicMember) -> SyncGroupRequest {
        let request = SyncGroupRequest::default()
            .with_group_id(group_id(&member.group))
            .with_member_id(text(&member.id))
            .with_generation_id(member.generation);
        if version < Self::NAMES_THE_PROTOCOL {
            return request;
        }
        request
            .with_protocol_type(Some(text(JoinGroup::CONSUMER)))
            .with_protocol_name(Some(text(JoinGroup::RANGE_ASSIGNOR)))
    }

    /// `leader` hands over the assignment of each member: `partitions` of `topic` for each of `assigned`, in their
    /// order.
    pub fn of_the_leader(
        version: i16,
        leader: &ClassicMember,
        topic: &str,
        assigned: &[(&ClassicMember, &[i32])],
    ) -> SyncGroupRequest {
        let assignments = assigned
            .iter()
            .map(|(member, partitions)| {
                SyncGroupRequestAssignment::default()
                    .with_member_id(text(&member.id))
                    .with_assignment(Self::assignment(topic, partitions))
            })
            .collect();
        Self::of(version, leader).with_assignments(assignments)
    }

    /// The assignment of `partitions` of `topic` that the leader of a group of consumers embeds in its `SyncGroup`.
    fn assignment(topic: &str, partitions: &[i32]) -> Bytes {
        let assignment = ConsumerProtocolAssignment::default().with_assigned_partitions(vec![
            AssignedTopic::default()
                .with_topic(topic_name(topic))
                .with_partitions(partitions.to_vec()),
        ]);
        embedded(JoinGroup::EMBEDDED_VERSION, &assignment)
    }
}

/// How a member of a classic group tells its coordinator that it is alive.
pub struct Heartbeat;

impl Heartbeat {
    /// `member` is alive.
    pub fn of(member: &ClassicMember) -> HeartbeatRequest {
        HeartbeatRequest::default()
            .with_group_id(group_id(&member.group))
            .with_member_id(text(&member.id))
            .with_generation_id(member.generation)
    }
}

/// How a member of a classic group leaves it.
pub struct LeaveGroup;

impl LeaveGroup {
    /// The first version in which one request names every member that leaves.
    pub const NAMES_SEVERAL_MEMBERS: i16 = 3;

    /// `member` leaves its group.
    pub fn of(version: i16, member: &ClassicMember) -> LeaveGroupRequest {
        let request = LeaveGroupRequest::default().with_group_id(group_id(&member.group));
        if version < Self::NAMES_SEVERAL_MEMBERS {
            return request.with_member_id(text(&member.id));
        }
        request.with_members(vec![MemberIdentity::default().with_member_id(text(&member.id))])
    }
}

/// What an admin client asks about groups of the classic protocol.
pub struct DescribeGroups;

impl DescribeGroups {
    /// The first version in which a client asks what it may do with each group.
    pub const ASKS_FOR_OPERATIONS: i16 = 3;

    /// Of `groups`.
    pub fn of(groups: &[&str]) -> DescribeGroupsRequest {
        DescribeGroupsRequest::default().with_groups(groups.iter().map(|group| group_id(group)).collect())
    }

    /// Of `groups`, with what the client may do with each: from [`ASKS_FOR_OPERATIONS`](Self::ASKS_FOR_OPERATIONS)
    /// on.
    pub fn of_groups_with_operations(groups: &[&str]) -> DescribeGroupsRequest {
        Self::of(groups).with_include_authorized_operations(true)
    }
}

/// What an admin client asks to list the groups of a cluster.
pub struct ListGroups;

impl ListGroups {
    /// The first version in which a client lists the groups of some states alone, and of some types alone.
    pub const NAMES_STATES: i16 = 4;
    pub const NAMES_TYPES: i16 = 5;

    /// Every group.
    pub fn of_every_group() -> ListGroupsRequest {
        ListGroupsRequest::default()
    }

    /// The groups in one of `states`: from [`NAMES_STATES`](Self::NAMES_STATES) on.
    pub fn in_states(states: &[&str]) -> ListGroupsRequest {
        ListGroupsRequest::default().with_states_filter(states.iter().map(|state| text(state)).collect())
    }

    /// The groups of one of `types`: from [`NAMES_TYPES`](Self::NAMES_TYPES) on.
    pub fn of_types(types: &[&str]) -> ListGroupsRequest {
        ListGroupsRequest::default().with_types_filter(types.iter().map(|kind| text(kind)).collect())
    }
}

/// How an admin client deletes groups.
pub struct DeleteGroups;

impl DeleteGroups {
    /// Delete `groups`.
    pub fn of(groups: &[&str]) -> DeleteGroupsRequest {
        DeleteGroupsRequest::default().with_groups_names(groups.iter().map(|group| group_id(group)).collect())
    }
}

/// How a consumer commits the offsets that it read up to.
pub struct OffsetCommit;

impl OffsetCommit {
    /// The first version in which a consumer says which leader epoch its offset was read at.
    const NAMES_THE_LEADER_EPOCH: i16 = 6;
    /// The first version in which a consumer names a topic by its ID, and no longer by its name.
    pub const NAMES_A_TOPIC_BY_ID: i16 = 10;
    /// More bytes of metadata than a broker keeps with an offset, by the default of its `offset.metadata.max.bytes`.
    pub const TOO_MUCH_METADATA: usize = 4097;

    /// `member` commits `offset` for `partition` of `topic`, with `metadata` beside it.
    ///
    /// A consumer that commits without a group is a member with no ID and [no
    /// generation](ClassicMember::NO_GENERATION).
    ///
    /// The request holds the name of the topic and the ID that the cluster gave it: a client writes the name up to
    /// version 9, and the ID from [`NAMES_A_TOPIC_BY_ID`](Self::NAMES_A_TOPIC_BY_ID) on.
    pub fn of(
        version: i16,
        member: &ClassicMember,
        topic: &KnownTopic,
        partition: i32,
        offset: i64,
        metadata: &str,
    ) -> OffsetCommitRequest {
        Self::of_several(version, member, &[(topic, &[partition])], offset, metadata)
    }

    /// As [`of`](Self::of), for every partition of `topics`: the topics in that order, each with its partitions in
    /// their order. A topic that comes twice is in the request twice.
    pub fn of_several(
        version: i16,
        member: &ClassicMember,
        topics: &[(&KnownTopic, &[i32])],
        offset: i64,
        metadata: &str,
    ) -> OffsetCommitRequest {
        let leader_epoch = if version < Self::NAMES_THE_LEADER_EPOCH { -1 } else { 0 };
        let topics = topics
            .iter()
            .map(|(topic, partitions)| {
                let partitions = partitions
                    .iter()
                    .map(|partition| {
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(*partition)
                            .with_committed_offset(offset)
                            .with_committed_leader_epoch(leader_epoch)
                            .with_committed_metadata(Some(text(metadata)))
                    })
                    .collect();
                OffsetCommitRequestTopic::default()
                    .with_name(topic_name(topic.name()))
                    .with_topic_id(topic.0.topic_id)
                    .with_partitions(partitions)
            })
            .collect();
        OffsetCommitRequest::default()
            .with_group_id(group_id(&member.group))
            .with_member_id(text(&member.id))
            .with_generation_id_or_member_epoch(member.generation)
            .with_topics(topics)
    }
}

/// What a consumer asks to learn the offsets that its group committed.
pub struct OffsetFetch;

impl OffsetFetch {
    /// The first version in which a consumer asks for the offsets of every topic of its group.
    pub const ASKS_FOR_EVERY_TOPIC: i16 = 2;
    /// The first version in which a consumer waits for the offsets that an open transaction may still change.
    pub const WAITS_FOR_STABLE_OFFSETS: i16 = 7;
    /// The first version in which one request asks for several groups.
    pub const OF_SEVERAL_GROUPS: i16 = 8;

    /// The offsets that each of `groups` committed for `partitions` of `topic`. A client older than
    /// [`OF_SEVERAL_GROUPS`](Self::OF_SEVERAL_GROUPS) asks for the first group.
    ///
    /// The request holds the name of the topic and the ID that the cluster gave it: a client writes the name up to
    /// version 9, and the ID from [`OffsetCommit::NAMES_A_TOPIC_BY_ID`] on.
    pub fn of(version: i16, groups: &[&str], topic: &KnownTopic, partitions: &[i32]) -> OffsetFetchRequest {
        if version < Self::OF_SEVERAL_GROUPS {
            return OffsetFetchRequest::default()
                .with_group_id(group_id(groups.first().copied().unwrap_or_default()))
                .with_topics(Some(vec![
                    OffsetFetchRequestTopic::default()
                        .with_name(topic_name(topic.name()))
                        .with_partition_indexes(partitions.to_vec()),
                ]));
        }
        let groups = groups
            .iter()
            .map(|group| {
                OffsetFetchRequestGroup::default()
                    .with_group_id(group_id(group))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(topic_name(topic.name()))
                            .with_topic_id(topic.0.topic_id)
                            .with_partition_indexes(partitions.to_vec()),
                    ]))
            })
            .collect();
        OffsetFetchRequest::default().with_groups(groups)
    }

    /// Every offset that `group` committed: from [`ASKS_FOR_EVERY_TOPIC`](Self::ASKS_FOR_EVERY_TOPIC) on.
    pub fn of_every_topic(version: i16, group: &str) -> OffsetFetchRequest {
        if version < Self::OF_SEVERAL_GROUPS {
            return OffsetFetchRequest::default()
                .with_group_id(group_id(group))
                .with_topics(None);
        }
        OffsetFetchRequest::default().with_groups(vec![
            OffsetFetchRequestGroup::default()
                .with_group_id(group_id(group))
                .with_topics(None),
        ])
    }

    /// As [`of_every_topic`](Self::of_every_topic), waiting for the offsets that an open transaction may still
    /// change: from [`WAITS_FOR_STABLE_OFFSETS`](Self::WAITS_FOR_STABLE_OFFSETS) on.
    pub fn of_stable_offsets(version: i16, group: &str) -> OffsetFetchRequest {
        Self::of_every_topic(version, group).with_require_stable(true)
    }
}

/// A member of a group of the consumer protocol, as one cluster knows it: the group, the ID of the member, and the
/// epoch that the coordinator gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerMember {
    /// The group.
    pub group: String,
    /// The ID of the member. Empty for a member that leaves it to the coordinator to make one up.
    pub id: String,
    /// The epoch of the member.
    pub epoch: i32,
}

impl ConsumerMember {
    /// The epoch of a member that joins, and the one of a member that leaves.
    pub const JOINS: i32 = 0;
    pub const LEAVES: i32 = -1;

    /// A consumer that is about to join `group` under the ID `id`.
    pub fn joining(group: &str, id: &str) -> Self {
        Self {
            group: group.to_owned(),
            id: id.to_owned(),
            epoch: Self::JOINS,
        }
    }

    /// The same member with the ID `id`, at the epoch `epoch`.
    #[must_use]
    pub fn known_as(&self, id: &str, epoch: i32) -> Self {
        Self {
            group: self.group.clone(),
            id: id.to_owned(),
            epoch,
        }
    }

    /// The same member at an epoch that the coordinator has not given it.
    #[must_use]
    pub fn at_an_epoch_from_the_future(&self) -> Self {
        Self {
            epoch: self.epoch + 5,
            ..self.clone()
        }
    }

    /// A member that the group does not have, at the same epoch.
    #[must_use]
    pub fn unknown_to_the_group(&self) -> Self {
        Self {
            id: "no-such-member".to_owned(),
            ..self.clone()
        }
    }

    /// The same member as it leaves its group.
    #[must_use]
    pub fn leaving(&self) -> Self {
        Self {
            epoch: Self::LEAVES,
            ..self.clone()
        }
    }

    /// The member as an `OffsetCommit` names it: the epoch of a member of the consumer protocol stands where the
    /// generation of a member of the classic protocol does.
    pub fn committing(&self) -> ClassicMember {
        ClassicMember {
            group: self.group.clone(),
            id: self.id.clone(),
            generation: self.epoch,
        }
    }
}

/// How a consumer of the consumer protocol joins its group, stays in it and leaves it.
pub struct ConsumerGroupHeartbeat;

impl ConsumerGroupHeartbeat {
    /// The first version in which a consumer makes up its own ID, and may subscribe with a regular expression.
    pub const BRINGS_ITS_OWN_ID: i16 = 1;
    /// The `max.poll.interval.ms` of a consumer, by its default.
    const REBALANCE_TIMEOUT_MS: i32 = 300_000;

    /// `member` joins its group, subscribed to `topics`, and leaves the assignor to the coordinator.
    pub fn joining(member: &ConsumerMember, topics: &[&str]) -> ConsumerGroupHeartbeatRequest {
        Self::of(member)
            .with_rebalance_timeout_ms(Self::REBALANCE_TIMEOUT_MS)
            .with_subscribed_topic_names(Some(topics.iter().map(|topic| topic_name(topic)).collect()))
            .with_topic_partitions(Some(Vec::new()))
    }

    /// As [`joining`](Self::joining), asking for the assignor `assignor`.
    pub fn joining_with_assignor(
        member: &ConsumerMember,
        topics: &[&str],
        assignor: &str,
    ) -> ConsumerGroupHeartbeatRequest {
        Self::joining(member, topics).with_server_assignor(Some(text(assignor)))
    }

    /// `member` joins its group, subscribed to the topics that match `regex`: from
    /// [`BRINGS_ITS_OWN_ID`](Self::BRINGS_ITS_OWN_ID) on.
    pub fn joining_with_regex(member: &ConsumerMember, regex: &str) -> ConsumerGroupHeartbeatRequest {
        Self::of(member)
            .with_rebalance_timeout_ms(Self::REBALANCE_TIMEOUT_MS)
            .with_subscribed_topic_regex(Some(text(regex)))
            .with_topic_partitions(Some(Vec::new()))
    }

    /// `member` says that it is alive, or that it leaves, and nothing else: nothing of it changed.
    pub fn of(member: &ConsumerMember) -> ConsumerGroupHeartbeatRequest {
        ConsumerGroupHeartbeatRequest::default()
            .with_group_id(group_id(&member.group))
            .with_member_id(text(&member.id))
            .with_member_epoch(member.epoch)
    }
}

/// What an admin client asks about groups of the consumer protocol.
pub struct ConsumerGroupDescribe;

impl ConsumerGroupDescribe {
    /// Of `groups`.
    pub fn of(groups: &[&str]) -> ConsumerGroupDescribeRequest {
        ConsumerGroupDescribeRequest::default().with_group_ids(groups.iter().map(|group| group_id(group)).collect())
    }

    /// Of `groups`, with what the client may do with each.
    pub fn of_groups_with_operations(groups: &[&str]) -> ConsumerGroupDescribeRequest {
        Self::of(groups).with_include_authorized_operations(true)
    }
}
