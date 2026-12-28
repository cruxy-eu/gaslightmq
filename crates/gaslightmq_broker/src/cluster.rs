//! What the broker answers about the cluster: Metadata, `DescribeCluster`, `DescribeTopicPartitions` and
//! `FindCoordinator`.

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_topic_partitions_response::{
    Cursor, DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use gaslightmq_wire::messages::find_coordinator_response::Coordinator;
use gaslightmq_wire::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use gaslightmq_wire::messages::{
    self, DescribeClusterRequest, DescribeClusterResponse, DescribeTopicPartitionsRequest,
    DescribeTopicPartitionsResponse, FindCoordinatorRequest, FindCoordinatorResponse, MetadataRequest,
    MetadataResponse,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{Partition, Placement, TopicConfigs};

use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::topics::not_a_topic_name;

/// The operations on a topic that a client may do, as Kafka writes them in a field of bits, for a cluster without an
/// authorizer: read, write, create, delete, alter, describe, describe the configs and alter the configs.
pub(crate) const TOPIC_OPERATIONS: i32 = 1 << 3 | 1 << 4 | 1 << 5 | 1 << 6 | 1 << 7 | 1 << 8 | 1 << 10 | 1 << 11;

/// The operations on the cluster that a client may do, for a cluster without an authorizer:
/// create, alter, describe, act as the cluster, describe the configs, alter the configs and write idempotently.
const CLUSTER_OPERATIONS: i32 = 1 << 5 | 1 << 7 | 1 << 8 | 1 << 9 | 1 << 10 | 1 << 11 | 1 << 12;

/// What Kafka writes for operations that nobody asked for.
const NOT_ASKED: i32 = i32::MIN;

/// `DescribeCluster` asks for the brokers, or for the controllers, which no broker describes.
const BROKERS: i8 = 1;
const CONTROLLERS: i8 = 2;

/// What Kafka says with `INVALID_REQUEST` when it says nothing more precise: the message of that error.
const INVALID_REQUEST: &str = "This most likely occurs because of a request being malformed by the client library or \
                               the message was sent to an incompatible broker. See the broker logs for more details.";

/// `FindCoordinator` asks for the coordinator of a group, of a transaction or of a share group.
const GROUP: i8 = 0;
const TRANSACTION: i8 = 1;

pub(crate) fn wire_topic_id(id: Option<TopicId>) -> [u8; 16] {
    TopicId::to_wire(id)
}

pub(crate) fn wire_name(name: &TopicName) -> messages::TopicName {
    messages::TopicName(StrBytes::from_string(name.as_str().to_owned()))
}

fn wire_broker(broker: Option<BrokerId>) -> messages::BrokerId {
    messages::BrokerId(BrokerId::to_wire(broker))
}

fn wire_brokers(brokers: &[BrokerId]) -> Vec<messages::BrokerId> {
    brokers.iter().map(|broker| wire_broker(Some(*broker))).collect()
}

fn wire_number(number: impl TryInto<i32>) -> i32 {
    number.try_into().unwrap_or(i32::MAX)
}

/// The text of a response.
pub(crate) fn text(text: impl Into<String>) -> StrBytes {
    StrBytes::from_string(text.into())
}

impl Broker {
    /// The nodes that an answer names: those that are not down and have a listener, in the order of their IDs.
    fn named_nodes(&self) -> Vec<(BrokerId, &crate::BrokerAddress)> {
        self.world()
            .nodes()
            .iter()
            .filter_map(|node| Some((node.id(), self.node_address(node.id())?)))
            .collect()
    }

    /// The leader that an answer names: the leader of the World, when clients can reach it.
    fn named_leader(&self, partition: &Partition) -> Option<BrokerId> {
        partition.leader().filter(|leader| self.node_address(*leader).is_some())
    }

    /// The replicas of a partition on nodes that are down.
    fn offline_replicas(&self, partition: &Partition) -> Vec<BrokerId> {
        let down = |replica: &&BrokerId| {
            self.world()
                .node(**replica)
                .is_some_and(gaslightmq_world::Node::is_down)
        };
        partition.replicas().iter().filter(down).copied().collect()
    }

    pub(crate) fn metadata(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let version = request.api().version;
        let asked: MetadataRequest = request.body().map_err(Unanswered::closed)?;
        // Before v4 a request cannot say, and every Metadata request may create a topic.
        let may_create = version < 4 || asked.allow_auto_topic_creation;
        let topics: Vec<MetadataResponseTopic> = match asked.topics {
            // Before v1 an empty list asks for every topic.
            Some(topics) if !(version == 0 && topics.is_empty()) => topics
                .into_iter()
                .map(|topic| match topic.name {
                    Some(name) => self.metadata_of_name(name.0.as_str(), may_create),
                    None => self.metadata_of_id(topic.topic_id.into_bytes()),
                })
                .collect(),
            _ => {
                let names: Vec<TopicName> = self.world().topics().keys().cloned().collect();
                names.iter().map(|name| self.metadata_of(name)).collect()
            }
        };
        let topic_operations = if asked.include_topic_authorized_operations {
            TOPIC_OPERATIONS
        } else {
            NOT_ASKED
        };
        let topics = topics
            .into_iter()
            .map(|topic: MetadataResponseTopic| topic.with_topic_authorized_operations(topic_operations))
            .collect();
        let brokers = self
            .named_nodes()
            .into_iter()
            .map(|(broker, address)| {
                MetadataResponseBroker::default()
                    .with_node_id(wire_broker(Some(broker)))
                    .with_host(text(address.host()))
                    .with_port(i32::from(address.port()))
            })
            .collect();
        let body = MetadataResponse::default()
            .with_brokers(brokers)
            .with_cluster_id(Some(text(self.world().cluster_id().to_string())))
            .with_controller_id(wire_broker(self.world().controller()))
            .with_topics(topics)
            .with_cluster_authorized_operations(if asked.include_cluster_authorized_operations {
                CLUSTER_OPERATIONS
            } else {
                NOT_ASKED
            });
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// The metadata of a topic that a request names, which the broker creates when the request and the cluster let
    /// it, as Kafka does with `auto.create.topics.enable`.
    fn metadata_of_name(&mut self, name: &str, may_create: bool) -> MetadataResponseTopic {
        let wire = Some(messages::TopicName(text(name)));
        let Ok(topic) = TopicName::new(name) else {
            return MetadataResponseTopic::default()
                .with_name(wire)
                .with_error_code(ResponseError::InvalidTopicException.code());
        };
        if self.world().topic(&topic).is_some() {
            return self.metadata_of(&topic);
        }
        let missing = MetadataResponseTopic::default().with_name(wire);
        if !(may_create && self.world().configs().auto_create_topics_enable) {
            return missing.with_error_code(ResponseError::UnknownTopicOrPartition.code());
        }
        match self.create(
            &topic,
            TopicConfigs::default(),
            &Placement::RoundRobin {
                partitions: None,
                replication: None,
            },
        ) {
            // As in Kafka, the client learns of the topic once it asks again: a broker of Kafka answers before its
            // controller has created the topic, so the first answer does not know it yet.
            Ok(()) => missing.with_error_code(ResponseError::UnknownTopicOrPartition.code()),
            Err(error) => missing.with_error_code(error.code()),
        }
    }

    /// The metadata of a topic that a request names by its ID.
    fn metadata_of_id(&self, id: [u8; 16]) -> MetadataResponseTopic {
        let found = TopicId::from_wire(id).and_then(|id| {
            let topics = self.world().topics();
            topics
                .iter()
                .find(|(_, topic)| topic.id() == id)
                .map(|(name, _)| name.clone())
        });
        match found {
            Some(name) => self.metadata_of(&name),
            None => MetadataResponseTopic::default()
                .with_topic_id(id.to_vec().try_into().unwrap_or_default())
                .with_error_code(ResponseError::UnknownTopicId.code()),
        }
    }

    /// The metadata of a topic of the World.
    fn metadata_of(&self, name: &TopicName) -> MetadataResponseTopic {
        let wire = Some(wire_name(name));
        let Some(topic) = self.world().topic(name) else {
            return MetadataResponseTopic::default()
                .with_name(wire)
                .with_error_code(ResponseError::UnknownTopicOrPartition.code());
        };
        let partitions = topic
            .partitions()
            .iter()
            .zip(0..)
            .map(|(partition, index)| {
                let leader = self.named_leader(partition);
                let error = if leader.is_some() {
                    0
                } else {
                    ResponseError::LeaderNotAvailable.code()
                };
                MetadataResponsePartition::default()
                    .with_error_code(error)
                    .with_partition_index(index)
                    .with_leader_id(wire_broker(leader))
                    .with_leader_epoch(i32::from(partition.leader_epoch()))
                    .with_replica_nodes(wire_brokers(partition.replicas()))
                    .with_isr_nodes(wire_brokers(partition.in_sync_replicas()))
                    .with_offline_replicas(wire_brokers(&self.offline_replicas(partition)))
            })
            .collect();
        MetadataResponseTopic::default()
            .with_name(wire)
            .with_topic_id(wire_topic_id(Some(topic.id())).to_vec().try_into().unwrap_or_default())
            .with_partitions(partitions)
    }

    pub(crate) fn describe_cluster(&self, request: &Request) -> Result<Response, Unanswered> {
        let asked: DescribeClusterRequest = request.body().map_err(Unanswered::closed)?;
        if asked.endpoint_type != BROKERS {
            // Kafka's answer names no cluster here, and keeps the endpoint type of a broker.
            let wanted = if asked.endpoint_type == CONTROLLERS {
                "CONTROLLER"
            } else {
                "UNKNOWN"
            };
            let body = DescribeClusterResponse::default()
                .with_error_code(ResponseError::MismatchedEndpointType.code())
                .with_error_message(Some(text(format!(
                    "The request was sent to an endpoint of type BROKER, but we wanted an endpoint of type {wanted}"
                ))));
            return request.response(&body).map_err(Unanswered::not_built);
        }
        let body = DescribeClusterResponse::default()
            .with_endpoint_type(asked.endpoint_type)
            .with_cluster_id(text(self.world().cluster_id().to_string()));
        let brokers = self
            .named_nodes()
            .into_iter()
            .map(|(broker, address)| {
                messages::describe_cluster_response::DescribeClusterBroker::default()
                    .with_broker_id(wire_broker(Some(broker)))
                    .with_host(text(address.host()))
                    .with_port(i32::from(address.port()))
            })
            .collect();
        let body = body
            .with_controller_id(wire_broker(self.world().controller()))
            .with_brokers(brokers)
            .with_cluster_authorized_operations(if asked.include_cluster_authorized_operations {
                CLUSTER_OPERATIONS
            } else {
                NOT_ASKED
            });
        request.response(&body).map_err(Unanswered::not_built)
    }

    pub(crate) fn describe_topic_partitions(&self, request: &Request) -> Result<Response, Unanswered> {
        let asked: DescribeTopicPartitionsRequest = request.body().map_err(Unanswered::closed)?;
        let limit = usize::try_from(asked.response_partition_limit)
            .unwrap_or(0)
            .clamp(1, self.partition_limit());
        let (first, first_partition) = match &asked.cursor {
            Some(cursor) => (cursor.topic_name.0.as_str(), cursor.partition_index),
            None => ("", 0),
        };
        // A request that names no topic asks for every topic of the cluster.
        let every_topic = asked.topics.is_empty();
        let mut names: Vec<String> = if every_topic {
            self.world()
                .topics()
                .keys()
                .map(|name| name.as_str().to_owned())
                .collect()
        } else {
            asked
                .topics
                .iter()
                .map(|topic| topic.name.0.as_str().to_owned())
                .collect()
        };
        names.retain(|name| name.as_str() >= first);
        names.sort();
        names.dedup();
        // A cursor points at a topic of the request, and at a partition that a topic can have. Kafka refuses any
        // other with `INVALID_REQUEST`, once for each topic that the request names.
        let cursor_fits =
            asked.cursor.is_none() || ((every_topic || names.iter().any(|name| name == first)) && first_partition >= 0);
        if !cursor_fits {
            let topics = asked
                .topics
                .iter()
                .map(|topic| {
                    DescribeTopicPartitionsResponseTopic::default()
                        .with_name(Some(topic.name.clone()))
                        .with_error_code(ResponseError::InvalidRequest.code())
                })
                .collect();
            let body = DescribeTopicPartitionsResponse::default().with_topics(topics);
            return request.response(&body).map_err(Unanswered::not_built);
        }

        let mut room = limit;
        let mut topics = Vec::new();
        let mut next_cursor = None;
        for name in names {
            let wire = messages::TopicName(text(name.as_str()));
            if room == 0 {
                // The page is full: the next one starts with this topic, whether the cluster has it or not.
                next_cursor = Some(Cursor::default().with_topic_name(wire));
                break;
            }
            let topic = TopicName::new(name.as_str())
                .ok()
                .and_then(|topic| self.world().topic(&topic));
            let Some(topic) = topic else {
                let error = if not_a_topic_name(&name).is_some() {
                    ResponseError::InvalidTopicException
                } else {
                    ResponseError::UnknownTopicOrPartition
                };
                // Kafka tells what a client may do with a topic also when it does not have the topic.
                topics.push(
                    DescribeTopicPartitionsResponseTopic::default()
                        .with_name(Some(wire))
                        .with_error_code(error.code())
                        .with_topic_authorized_operations(TOPIC_OPERATIONS),
                );
                continue;
            };
            let start = if name == first {
                usize::try_from(first_partition).unwrap_or(0)
            } else {
                0
            };
            let end = topic.partitions().len().min(start.saturating_add(room));
            let partitions = self.described_partitions(topic, start, end);
            room -= partitions.len();
            topics.push(
                DescribeTopicPartitionsResponseTopic::default()
                    .with_name(Some(wire.clone()))
                    .with_topic_id(wire_topic_id(Some(topic.id())).to_vec().try_into().unwrap_or_default())
                    .with_partitions(partitions)
                    .with_topic_authorized_operations(TOPIC_OPERATIONS),
            );
            if end < topic.partitions().len() {
                next_cursor = Some(
                    Cursor::default()
                        .with_topic_name(wire)
                        .with_partition_index(wire_number(end)),
                );
                break;
            }
        }
        let body = DescribeTopicPartitionsResponse::default()
            .with_topics(topics)
            .with_next_cursor(next_cursor);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// The partitions of `topic` from `start` up to `end`, as `DescribeTopicPartitions` describes them.
    /// Kafka writes no error for a partition there, also for one without a leader.
    fn described_partitions(
        &self,
        topic: &gaslightmq_world::Topic,
        start: usize,
        end: usize,
    ) -> Vec<DescribeTopicPartitionsResponsePartition> {
        topic
            .partitions()
            .iter()
            .enumerate()
            .take(end)
            .skip(start)
            .map(|(index, partition)| {
                DescribeTopicPartitionsResponsePartition::default()
                    .with_partition_index(wire_number(index))
                    .with_leader_id(wire_broker(self.named_leader(partition)))
                    .with_leader_epoch(i32::from(partition.leader_epoch()))
                    .with_replica_nodes(wire_brokers(partition.replicas()))
                    .with_isr_nodes(wire_brokers(partition.in_sync_replicas()))
                    .with_eligible_leader_replicas(Some(Vec::new()))
                    .with_last_known_elr(Some(Vec::new()))
                    .with_offline_replicas(wire_brokers(&self.offline_replicas(partition)))
            })
            .collect()
    }

    /// The most partitions that one `DescribeTopicPartitions` answer holds: `max.request.partition.size.limit`.
    fn partition_limit(&self) -> usize {
        usize::try_from(self.configuration().max_request_partition_size_limit.get()).unwrap_or(usize::MAX)
    }

    pub(crate) fn find_coordinator(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let version = request.api().version;
        let asked: FindCoordinatorRequest = request.body().map_err(Unanswered::closed)?;
        if version < 4 {
            let found = self.coordinator_of(asked.key.as_str(), asked.key_type);
            // Up to version 3 an answer without an error says so in words: the message of Kafka's `Errors.NONE`.
            let message = if found.error_code == 0 && version >= 1 {
                Some(text("NONE"))
            } else {
                found.error_message
            };
            let body = FindCoordinatorResponse::default()
                .with_error_code(found.error_code)
                .with_error_message(message)
                .with_node_id(found.node_id)
                .with_host(found.host)
                .with_port(found.port);
            return request.response(&body).map_err(Unanswered::not_built);
        }
        let coordinators = asked
            .coordinator_keys
            .iter()
            .map(|key| self.coordinator_of(key.as_str(), asked.key_type))
            .collect();
        let body = FindCoordinatorResponse::default().with_coordinators(coordinators);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// The coordinator of a key, as the World holds it.
    ///
    /// The first request that names a group gives it a coordinator, by the rule with which Kafka picks one, and so
    /// does the first that names the empty group ID.
    /// A coordinator that is down, or that clients cannot reach yet, is not available.
    fn coordinator_of(&mut self, key: &str, key_type: i8) -> Coordinator {
        let answer = Coordinator::default()
            .with_key(text(key))
            .with_node_id(wire_broker(None))
            .with_port(-1);
        let refused = |error: ResponseError, message: &str| {
            answer
                .clone()
                .with_error_code(error.code())
                .with_error_message(Some(text(message)))
        };
        match key_type {
            GROUP => {}
            TRANSACTION => {
                return refused(ResponseError::UnsupportedVersion, "the cluster has no transactions");
            }
            _ => {
                return refused(ResponseError::InvalidRequest, INVALID_REQUEST);
            }
        }
        let coordinator = if key.is_empty() {
            // The empty group ID, under which clients keep offsets, has a coordinator as every group has.
            self.world_mut().unnamed_group_or_insert().coordinator()
        } else {
            let Ok(group) = GroupId::new(key) else {
                return refused(
                    ResponseError::InvalidRequest,
                    "a group ID is no longer than Kafka writes one",
                );
            };
            match self.world().group(&group) {
                Some(known) => known.coordinator(),
                None => self.world_mut().group_or_insert(&group).coordinator(),
            }
        };
        match self.node_address(coordinator) {
            Some(address) => answer
                .with_node_id(wire_broker(Some(coordinator)))
                .with_host(text(address.host()))
                .with_port(i32::from(address.port())),
            None => refused(
                ResponseError::CoordinatorNotAvailable,
                "the coordinator of the group is not available",
            ),
        }
    }
}
