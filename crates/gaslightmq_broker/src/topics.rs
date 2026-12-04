//! What the broker does with the topics that clients create and delete: `CreateTopics`, `DeleteTopics` and
//! `CreatePartitions`.

use std::collections::BTreeSet;
use std::num::NonZeroU32;

use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::create_partitions_response::CreatePartitionsTopicResult;
use gaslightmq_wire::messages::create_topics_request::CreatableTopic;
use gaslightmq_wire::messages::create_topics_response::{CreatableTopicConfigs, CreatableTopicResult};
use gaslightmq_wire::messages::delete_topics_response::DeletableTopicResult;
use gaslightmq_wire::messages::{
    self, CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse,
};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{PartitionCreationError, Placement, TopicConfigs, TopicCreationError};

use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::cluster::{text, wire_name, wire_topic_id};
use crate::configs::{topic_configs, topic_entries};

/// Kafka's answer to a request that it does not carry out, with what it says.
#[derive(Debug)]
pub(crate) struct Refusal {
    error: ResponseError,
    message: String,
}

impl Refusal {
    pub(crate) fn new(error: ResponseError, message: impl Into<String>) -> Self {
        Self {
            error,
            message: message.into(),
        }
    }

    pub(crate) fn code(&self) -> i16 {
        self.error.code()
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }
}

impl From<TopicCreationError> for Refusal {
    fn from(error: TopicCreationError) -> Self {
        let code = match &error {
            TopicCreationError::Exists { .. } => ResponseError::TopicAlreadyExists,
            TopicCreationError::Collides { .. } => ResponseError::InvalidTopicException,
            TopicCreationError::InvalidPartitions { .. } => ResponseError::InvalidPartitions,
            TopicCreationError::InvalidReplication { .. } => ResponseError::InvalidReplicationFactor,
            TopicCreationError::InvalidAssignment { .. } => ResponseError::InvalidReplicaAssignment,
        };
        Self::new(code, error.to_string())
    }
}

impl From<PartitionCreationError> for Refusal {
    fn from(error: PartitionCreationError) -> Self {
        let code = match &error {
            PartitionCreationError::NoSuchTopic { .. } => ResponseError::UnknownTopicOrPartition,
            PartitionCreationError::InvalidPartitions { .. } => ResponseError::InvalidPartitions,
            PartitionCreationError::InvalidAssignment { .. } => ResponseError::InvalidReplicaAssignment,
        };
        Self::new(code, error.to_string())
    }
}

/// A topic that a client asks for, read from its request.
struct Wanted {
    name: TopicName,
    configs: TopicConfigs,
    placement: Placement,
}

impl Broker {
    /// Create a topic, with the ID that follows from its name and the topics of that name before it.
    pub(crate) fn create(
        &mut self,
        topic: &TopicName,
        configs: TopicConfigs,
        placement: &Placement,
    ) -> Result<(), Refusal> {
        self.world().check_topic(topic, placement)?;
        let id = self.topic_id(topic).ok_or_else(|| {
            Refusal::new(
                ResponseError::UnknownServerError,
                format!("the ID of topic {topic} would be all zeros"),
            )
        })?;
        self.world_mut().create_topic(topic.clone(), id, configs, placement)?;
        Ok(())
    }

    pub(crate) fn create_topics(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: CreateTopicsRequest = request.body().map_err(Unanswered::closed)?;
        let mut seen = BTreeSet::new();
        let twice: BTreeSet<String> = asked
            .topics
            .iter()
            .map(|topic| topic.name.0.as_str().to_owned())
            .filter(|name| !seen.insert(name.clone()))
            .collect();
        let topics = asked
            .topics
            .iter()
            .map(|topic| {
                let name = topic.name.0.as_str();
                let result = CreatableTopicResult::default().with_name(topic.name.clone());
                let outcome = if twice.contains(name) {
                    Err(Refusal::new(
                        ResponseError::InvalidRequest,
                        format!("the request names topic {name} more than once"),
                    ))
                } else {
                    self.create_one(topic, asked.validate_only)
                };
                match outcome {
                    Ok(created) => created,
                    Err(refusal) => result
                        .with_error_code(refusal.code())
                        .with_error_message(Some(text(refusal.message()))),
                }
            })
            .collect();
        let body = CreateTopicsResponse::default().with_topics(topics);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// Create one topic of a `CreateTopics` request, or only check it.
    fn create_one(&mut self, topic: &CreatableTopic, validate_only: bool) -> Result<CreatableTopicResult, Refusal> {
        let wanted = wanted(topic)?;
        if validate_only {
            self.world().check_topic(&wanted.name, &wanted.placement)?;
        } else {
            self.create(&wanted.name, wanted.configs.clone(), &wanted.placement)?;
        }
        let (partitions, replication) = match &wanted.placement {
            Placement::Assigned(assigned) => (assigned.len(), assigned.first().map_or(0, Vec::len)),
            Placement::RoundRobin {
                partitions,
                replication,
            } => {
                let configs = self.world().configs();
                let partitions = partitions.unwrap_or(configs.num_partitions).value();
                let replication = replication.unwrap_or(configs.default_replication_factor).get();
                (
                    usize::try_from(partitions).unwrap_or(usize::MAX),
                    usize::try_from(replication).unwrap_or(usize::MAX),
                )
            }
        };
        let id = self.world().topic(&wanted.name).map(gaslightmq_world::Topic::id);
        let configs = topic_entries(&wanted.configs, self.world().configs())
            .into_iter()
            .map(|entry| {
                CreatableTopicConfigs::default()
                    .with_name(text(entry.name))
                    .with_value(Some(text(entry.value)))
                    .with_config_source(entry.source)
            })
            .collect();
        Ok(CreatableTopicResult::default()
            .with_name(wire_name(&wanted.name))
            .with_topic_id(wire_topic_id(id).to_vec().try_into().unwrap_or_default())
            .with_num_partitions(i32::try_from(partitions).unwrap_or(i32::MAX))
            .with_replication_factor(i16::try_from(replication).unwrap_or(i16::MAX))
            .with_configs(Some(configs)))
    }

    pub(crate) fn delete_topics(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: DeleteTopicsRequest = request.body().map_err(Unanswered::closed)?;
        // Before v6 a request names its topics, and from v6 on it names each by its name or by its ID.
        let named = asked.topic_names.iter().map(|name| (Some(name.clone()), [0; 16]));
        let states = asked
            .topics
            .iter()
            .map(|state| (state.name.clone(), state.topic_id.into_bytes()));
        let responses = named
            .chain(states)
            .map(|(name, id)| self.delete_one(name, id))
            .collect();
        let body = DeleteTopicsResponse::default().with_responses(responses);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// Delete one topic of a `DeleteTopics` request, named by its name or by its ID.
    fn delete_one(&mut self, name: Option<messages::TopicName>, id: [u8; 16]) -> DeletableTopicResult {
        let id = TopicId::from_wire(id);
        let refused = |name: Option<messages::TopicName>, error: ResponseError, message: String| {
            DeletableTopicResult::default()
                .with_name(name)
                .with_topic_id(wire_topic_id(id).to_vec().try_into().unwrap_or_default())
                .with_error_code(error.code())
                .with_error_message(Some(text(message)))
        };
        let topic = match (&name, id) {
            (Some(_), Some(_)) => {
                return refused(
                    name,
                    ResponseError::InvalidRequest,
                    "a topic is named by its name or by its ID, and not by both".to_owned(),
                );
            }
            (Some(wire), None) => {
                let found = TopicName::new(wire.0.as_str())
                    .ok()
                    .filter(|topic| self.world().topic(topic).is_some());
                let Some(topic) = found else {
                    let message = format!("the cluster has no topic {}", wire.0.as_str());
                    return refused(name, ResponseError::UnknownTopicOrPartition, message);
                };
                topic
            }
            (None, Some(id)) => {
                let topics = self.world().topics();
                let found = topics
                    .iter()
                    .find(|(_, topic)| topic.id() == id)
                    .map(|(name, _)| name.clone());
                let Some(topic) = found else {
                    return refused(
                        None,
                        ResponseError::UnknownTopicId,
                        format!("the cluster has no topic ID {id}"),
                    );
                };
                topic
            }
            (None, None) => {
                return refused(
                    None,
                    ResponseError::InvalidRequest,
                    "a topic is named by its name or by its ID".to_owned(),
                );
            }
        };
        let deleted = self.world_mut().delete_topic(&topic).map(|topic| topic.id());
        DeletableTopicResult::default()
            .with_name(Some(wire_name(&topic)))
            .with_topic_id(wire_topic_id(deleted).to_vec().try_into().unwrap_or_default())
    }

    pub(crate) fn create_partitions(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: CreatePartitionsRequest = request.body().map_err(Unanswered::closed)?;
        let mut seen = BTreeSet::new();
        let twice: BTreeSet<String> = asked
            .topics
            .iter()
            .map(|topic| topic.name.0.as_str().to_owned())
            .filter(|name| !seen.insert(name.clone()))
            .collect();
        let results = asked
            .topics
            .iter()
            .map(|topic| {
                let name = topic.name.0.as_str();
                let outcome = if twice.contains(name) {
                    Err(Refusal::new(
                        ResponseError::InvalidRequest,
                        format!("the request names topic {name} more than once"),
                    ))
                } else {
                    let assigned = topic.assignments.as_ref().map(|assignments| {
                        assignments
                            .iter()
                            .map(|assignment| assignment.broker_ids.iter().map(|id| id.0).collect())
                            .collect::<Vec<Vec<i32>>>()
                    });
                    self.add_partitions(name, topic.count, assigned.as_deref(), asked.validate_only)
                };
                let result = CreatePartitionsTopicResult::default().with_name(topic.name.clone());
                match outcome {
                    Ok(()) => result,
                    Err(refusal) => result
                        .with_error_code(refusal.code())
                        .with_error_message(Some(text(refusal.message()))),
                }
            })
            .collect();
        let body = CreatePartitionsResponse::default().with_results(results);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// Let one topic of a `CreatePartitions` request have `count` partitions, or only check that it can.
    fn add_partitions(
        &mut self,
        name: &str,
        count: i32,
        assigned: Option<&[Vec<i32>]>,
        validate_only: bool,
    ) -> Result<(), Refusal> {
        let topic = TopicName::new(name)
            .ok()
            .filter(|topic| self.world().topic(topic).is_some())
            .ok_or_else(|| {
                Refusal::new(
                    ResponseError::UnknownTopicOrPartition,
                    format!("the cluster has no topic {name}"),
                )
            })?;
        let count = u32::try_from(count)
            .ok()
            .and_then(|count| PartitionCount::new(count).ok())
            .ok_or_else(|| {
                Refusal::new(
                    ResponseError::InvalidPartitions,
                    format!("topic {topic} cannot have {count} partitions"),
                )
            })?;
        let assigned = assigned
            .map(|lists| lists.iter().map(|list| brokers(list)).collect::<Result<Vec<_>, _>>())
            .transpose()?;
        if validate_only {
            self.world().check_partitions(&topic, count, assigned.as_deref())?;
        } else {
            self.world_mut().add_partitions(&topic, count, assigned.as_deref())?;
        }
        Ok(())
    }
}

/// The topic that one entry of a `CreateTopics` request asks for.
fn wanted(topic: &CreatableTopic) -> Result<Wanted, Refusal> {
    let name = topic.name.0.as_str();
    let name =
        TopicName::new(name).map_err(|error| Refusal::new(ResponseError::InvalidTopicException, error.to_string()))?;
    let placement = if topic.assignments.is_empty() {
        let partitions = match topic.num_partitions {
            -1 => None,
            count => Some(
                u32::try_from(count)
                    .ok()
                    .and_then(|count| PartitionCount::new(count).ok())
                    .ok_or_else(|| {
                        Refusal::new(
                            ResponseError::InvalidPartitions,
                            format!("the number of partitions is {count}, and it is positive or -1 for the default"),
                        )
                    })?,
            ),
        };
        let replication = match topic.replication_factor {
            -1 => None,
            factor => Some(u32::try_from(factor).ok().and_then(NonZeroU32::new).ok_or_else(|| {
                Refusal::new(
                    ResponseError::InvalidReplicationFactor,
                    format!("the replication factor is {factor}, and it is positive or -1 for the default"),
                )
            })?),
        };
        Placement::RoundRobin {
            partitions,
            replication,
        }
    } else {
        if topic.num_partitions != -1 || topic.replication_factor != -1 {
            return Err(Refusal::new(
                ResponseError::InvalidRequest,
                "a topic with replicas placed by hand sets no number of partitions and no replication factor",
            ));
        }
        let mut assignments: Vec<_> = topic.assignments.iter().collect();
        assignments.sort_by_key(|assignment| assignment.partition_index);
        let mut assigned = Vec::new();
        for (assignment, expected) in assignments.into_iter().zip(0..) {
            if assignment.partition_index != expected {
                return Err(Refusal::new(
                    ResponseError::InvalidReplicaAssignment,
                    "the partitions with replicas placed by hand are numbered from 0 on, without a gap",
                ));
            }
            let ids: Vec<i32> = assignment.broker_ids.iter().map(|id| id.0).collect();
            assigned.push(brokers(&ids)?);
        }
        Placement::Assigned(assigned)
    };
    let configs = topic.configs.iter().map(|config| {
        (
            config.name.as_str(),
            config.value.as_ref().map(gaslightmq_wire::protocol::StrBytes::as_str),
        )
    });
    let configs = topic_configs(configs)?;
    Ok(Wanted {
        name,
        configs,
        placement,
    })
}

/// The brokers of a list of replicas that a client placed by hand.
fn brokers(ids: &[i32]) -> Result<Vec<BrokerId>, Refusal> {
    ids.iter()
        .map(|id| {
            BrokerId::try_from(*id)
                .map_err(|_| Refusal::new(ResponseError::InvalidReplicaAssignment, format!("{id} is no broker ID")))
        })
        .collect()
}

impl Broker {
    /// The ID of a new topic of that name. PENDING: the seed of the World.
    fn topic_id(&self, topic: &TopicName) -> Option<TopicId> {
        let earlier = self.world().earlier_topics(topic);
        let mut bytes = [0u8; 16];
        for (place, byte) in topic.as_str().bytes().chain(earlier.to_be_bytes()).enumerate() {
            bytes[place % 16] ^= byte;
        }
        TopicId::from_wire(bytes)
    }
}
