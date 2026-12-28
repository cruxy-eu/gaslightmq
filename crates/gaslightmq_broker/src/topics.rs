//! What the broker does with the topics that clients create and delete: `CreateTopics`, `DeleteTopics` and
//! `CreatePartitions`.

use std::collections::{BTreeMap, BTreeSet};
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
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{PartitionCreationError, Placement, TopicConfigs, TopicCreationError};

use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::cluster::{text, wire_name, wire_topic_id};
use crate::configs::{topic_configs, topic_entries};

/// What Kafka says with an error when it says nothing more precise: the message of that error.
const UNKNOWN_TOPIC_OR_PARTITION: &str = "This server does not host this topic-partition.";
const UNKNOWN_TOPIC_ID: &str = "This server does not host this topic ID.";

/// What Kafka says of a topic that one request names more than once, by its name or by its ID.
const DUPLICATE_TOPIC_NAME: &str = "Duplicate topic name.";
const DUPLICATE_TOPIC_ID: &str = "Duplicate topic id.";

/// What a `CreateTopics` and a `CreatePartitions` write for a number that the client leaves to the cluster.
const BY_DEFAULT: i32 = -1;

/// The most partitions that one `CreateTopics` creates, and that one `CreatePartitions` adds: the
/// `MAX_PARTITIONS_PER_BATCH` of the controller of Kafka, which no property of a broker changes.
const MAX_PARTITIONS_PER_REQUEST: u64 = 10_000;
/// What Kafka says of a `CreateTopics` and of a `CreatePartitions` that ask for more.
const TOO_MANY_PARTITIONS: &str = "Excessively large number of partitions per request.";
const TOO_MANY_ADDITIONAL_PARTITIONS: &str = "Excessively large number of additional partitions per request.";

/// Kafka's answer to a request that it does not carry out, with what it says.
#[derive(Debug)]
pub(crate) struct Refusal {
    error: ResponseError,
    message: Option<String>,
}

impl Refusal {
    pub(crate) fn new(error: ResponseError, message: impl Into<String>) -> Self {
        Self {
            error,
            message: Some(message.into()),
        }
    }

    /// A refusal for which Kafka writes the error, and no message.
    fn without_message(error: ResponseError) -> Self {
        Self { error, message: None }
    }

    pub(crate) fn code(&self) -> i16 {
        self.error.code()
    }

    /// What Kafka says, or `None` where it says nothing.
    pub(crate) fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// The message as a response holds it.
    pub(crate) fn wire_message(&self) -> Option<StrBytes> {
        self.message().map(text)
    }
}

/// What Kafka says when the World refuses a topic. The broker checks a request as Kafka does before it asks the
/// World, so the World refuses what the broker did not check: a topic that exists, and what Kafka has no text for.
impl From<TopicCreationError> for Refusal {
    fn from(error: TopicCreationError) -> Self {
        match &error {
            TopicCreationError::Exists { topic } => Self::new(
                ResponseError::TopicAlreadyExists,
                format!("Topic '{topic}' already exists."),
            ),
            TopicCreationError::Collides { topic, existing } => Self::new(
                ResponseError::InvalidTopicException,
                format!("Topic '{topic}' collides with existing topic: {existing}"),
            ),
            TopicCreationError::InvalidPartitions { .. } => {
                Self::new(ResponseError::InvalidPartitions, error.to_string())
            }
            TopicCreationError::InvalidReplication { .. } => {
                Self::new(ResponseError::InvalidReplicationFactor, error.to_string())
            }
            TopicCreationError::InvalidAssignment { .. } => {
                Self::new(ResponseError::InvalidReplicaAssignment, error.to_string())
            }
            TopicCreationError::NoTopicId { .. } => Self::new(ResponseError::UnknownServerError, error.to_string()),
        }
    }
}

impl From<PartitionCreationError> for Refusal {
    fn from(error: PartitionCreationError) -> Self {
        match &error {
            PartitionCreationError::NoSuchTopic { .. } => Self::without_message(ResponseError::UnknownTopicOrPartition),
            PartitionCreationError::InvalidPartitions { .. } => {
                Self::new(ResponseError::InvalidPartitions, error.to_string())
            }
            PartitionCreationError::InvalidAssignment { .. } => {
                Self::new(ResponseError::InvalidReplicaAssignment, error.to_string())
            }
        }
    }
}

/// A topic that a client asks for, read from its request.
struct Wanted {
    name: TopicName,
    configs: TopicConfigs,
    placement: Placement,
}

impl Broker {
    /// Create a topic, with the ID that the World derives for it.
    pub(crate) fn create(
        &mut self,
        topic: &TopicName,
        configs: TopicConfigs,
        placement: &Placement,
    ) -> Result<(), Refusal> {
        self.world().check_topic(topic, placement)?;
        self.world_mut().create_topic(topic.clone(), configs, placement)?;
        Ok(())
    }

    pub(crate) fn create_topics(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: CreateTopicsRequest = request.body().map_err(Unanswered::closed)?;
        // Kafka takes a topic that the request names more than once out of the request, and answers for it once,
        // after the others.
        let twice = named_twice(asked.topics.iter().map(|topic| topic.name.0.as_str()));
        let refused = |name: &messages::TopicName, refusal: &Refusal| {
            CreatableTopicResult::default()
                .with_name(name.clone())
                .with_error_code(refusal.code())
                .with_error_message(refusal.wire_message())
        };
        // Kafka holds the partitions that the whole request asks for against the most that one request creates,
        // before it reads a topic: its `validateTotalNumberOfPartitions`. It counts what each topic asks for,
        // whatever else is wrong with the topic, and refuses every topic of the request alike.
        let by_default = u64::from(self.world().configs().num_partitions.value());
        let wanted = asked
            .topics
            .iter()
            .filter(|topic| !twice.contains(&topic.name.0.as_str()))
            .map(|topic| {
                if !topic.assignments.is_empty() {
                    u64::try_from(topic.assignments.len()).unwrap_or(u64::MAX)
                } else if topic.num_partitions == BY_DEFAULT {
                    by_default
                } else {
                    u64::try_from(topic.num_partitions).unwrap_or(0)
                }
            })
            .fold(0, u64::saturating_add);
        if wanted > MAX_PARTITIONS_PER_REQUEST {
            let too_many = Refusal::new(ResponseError::PolicyViolation, TOO_MANY_PARTITIONS);
            let topics = asked
                .topics
                .iter()
                .map(|topic| refused(&topic.name, &too_many))
                .collect();
            let body = CreateTopicsResponse::default().with_topics(topics);
            return request.response(&body).map_err(Unanswered::not_built);
        }
        let mut topics: Vec<CreatableTopicResult> = Vec::new();
        for topic in &asked.topics {
            if twice.contains(&topic.name.0.as_str()) {
                continue;
            }
            topics.push(match self.create_one(topic, asked.validate_only) {
                Ok(created) => created,
                Err(refusal) => refused(&topic.name, &refusal),
            });
        }
        let duplicate = Refusal::new(ResponseError::InvalidRequest, DUPLICATE_TOPIC_NAME);
        topics.extend(
            twice
                .iter()
                .map(|name| refused(&messages::TopicName(text(*name)), &duplicate)),
        );
        let body = CreateTopicsResponse::default().with_topics(topics);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// Create one topic of a `CreateTopics` request, or only check it.
    fn create_one(&mut self, topic: &CreatableTopic, validate_only: bool) -> Result<CreatableTopicResult, Refusal> {
        let wanted = self.wanted(topic)?;
        // Kafka answers a check with an ID that it makes up, and that no topic gets.
        let id = if validate_only {
            self.world().check_topic(&wanted.name, &wanted.placement)?;
            self.world_mut().make_up_topic_id(&wanted.name)
        } else {
            self.create(&wanted.name, wanted.configs.clone(), &wanted.placement)?;
            self.world().topic(&wanted.name).map(gaslightmq_world::Topic::id)
        };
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
        let configs = topic_entries(&wanted.configs, self.world().configs())
            .into_iter()
            .map(|entry| {
                CreatableTopicConfigs::default()
                    .with_name(text(entry.name))
                    .with_value(Some(text(entry.value)))
                    .with_config_source(entry.source)
            })
            .collect();
        // A topic that was created has no error message at all, and not an empty one.
        Ok(CreatableTopicResult::default()
            .with_error_message(None)
            .with_name(wire_name(&wanted.name))
            .with_topic_id(wire_topic_id(id).to_vec().try_into().unwrap_or_default())
            .with_num_partitions(i32::try_from(partitions).unwrap_or(i32::MAX))
            .with_replication_factor(i16::try_from(replication).unwrap_or(i16::MAX))
            .with_configs(Some(configs)))
    }

    /// The topic that one entry of a `CreateTopics` request asks for, checked in the order in which the controller
    /// of Kafka checks it: the name, whether the topic exists, its properties, and then its partitions and replicas.
    fn wanted(&self, topic: &CreatableTopic) -> Result<Wanted, Refusal> {
        let name = topic.name.0.as_str();
        let name = TopicName::new(name).map_err(|error| {
            let said =
                not_a_topic_name(name).map_or_else(|| error.to_string(), |why| format!("Topic name is invalid: {why}"));
            Refusal::new(ResponseError::InvalidTopicException, said)
        })?;
        if self.world().topic(&name).is_some() {
            return Err(TopicCreationError::Exists { topic: name }.into());
        }
        if let Some(existing) = self.world().colliding_topic(&name) {
            let existing = existing.clone();
            return Err(TopicCreationError::Collides { topic: name, existing }.into());
        }
        let configs = topic.configs.iter().map(|config| {
            (
                config.name.as_str(),
                config.value.as_ref().map(gaslightmq_wire::protocol::StrBytes::as_str),
            )
        });
        let configs = topic_configs(configs)?;
        let placement = if topic.assignments.is_empty() {
            self.round_robin(topic)?
        } else {
            Placement::Assigned(self.assigned(topic)?)
        };
        Ok(Wanted {
            name,
            configs,
            placement,
        })
    }

    /// The partitions and the replicas of a topic that leaves their places to the cluster.
    fn round_robin(&self, topic: &CreatableTopic) -> Result<Placement, Refusal> {
        let replication = match i32::from(topic.replication_factor) {
            BY_DEFAULT => None,
            factor => Some(u32::try_from(factor).ok().and_then(NonZeroU32::new).ok_or_else(|| {
                Refusal::new(
                    ResponseError::InvalidReplicationFactor,
                    "Replication factor must be larger than 0, or -1 to use the default value.",
                )
            })?),
        };
        let partitions = match topic.num_partitions {
            BY_DEFAULT => None,
            count if count <= 0 => {
                return Err(Refusal::new(
                    ResponseError::InvalidPartitions,
                    "Number of partitions was set to an invalid non-positive value.",
                ));
            }
            // Kafka numbers every count that gets here: a request that asks for more partitions than
            // `MAX_PARTITIONS_PER_REQUEST` was refused before.
            count => Some(
                u32::try_from(count)
                    .ok()
                    .and_then(|count| PartitionCount::new(count).ok())
                    .ok_or_else(|| {
                        Refusal::new(
                            ResponseError::InvalidPartitions,
                            format!("the number of partitions is {count}, and Kafka numbers no more partitions"),
                        )
                    })?,
            ),
        };
        let wanted = replication.unwrap_or(self.world().configs().default_replication_factor);
        let nodes = self.world().nodes().len();
        if usize::try_from(wanted.get()).map_or(true, |wanted| wanted > nodes) {
            return Err(Refusal::new(
                ResponseError::InvalidReplicationFactor,
                format!(
                    "Unable to replicate the partition {wanted} time(s): The target replication factor of {wanted} \
                     cannot be reached because only {nodes} broker(s) are registered or some brokers have all their \
                     log directories cordoned."
                ),
            ));
        }
        Ok(Placement::RoundRobin {
            partitions,
            replication,
        })
    }

    /// The replicas of each partition of a topic whose client placed them by hand, in the order of the partitions.
    fn assigned(&self, topic: &CreatableTopic) -> Result<Vec<Vec<BrokerId>>, Refusal> {
        if i32::from(topic.replication_factor) != BY_DEFAULT {
            return Err(Refusal::new(
                ResponseError::InvalidRequest,
                "A manual partition assignment was specified, but replication factor was not set to -1.",
            ));
        }
        if topic.num_partitions != BY_DEFAULT {
            return Err(Refusal::new(
                ResponseError::InvalidRequest,
                "A manual partition assignment was specified, but numPartitions was not set to -1.",
            ));
        }
        let mut placed: BTreeMap<i32, Vec<BrokerId>> = BTreeMap::new();
        let mut replication = None;
        for assignment in &topic.assignments {
            let partition = assignment.partition_index;
            if placed.contains_key(&partition) {
                return Err(Refusal::new(
                    ResponseError::InvalidReplicaAssignment,
                    format!("Found multiple manual partition assignments for partition {partition}"),
                ));
            }
            let ids: Vec<i32> = assignment.broker_ids.iter().map(|id| id.0).collect();
            let replicas = self.replicas_placed_by_hand(&ids, replication, partition)?;
            replication = Some(replicas.len());
            placed.insert(partition, replicas);
        }
        // The partitions are numbered from 0 on, without a gap.
        if !placed.keys().copied().eq((0..).take(placed.len())) {
            return Err(Refusal::new(
                ResponseError::InvalidReplicaAssignment,
                "partitions should be a consecutive 0-based integer sequence",
            ));
        }
        Ok(placed.into_values().collect())
    }

    /// The replicas of the partition `partition` that a client placed on the brokers `ids`, checked as the controller
    /// of Kafka checks them: the list names a broker, every broker is one of the cluster, none comes twice, the list
    /// is as long as `replication`, the one of the partitions before it, and one of the brokers is up.
    fn replicas_placed_by_hand(
        &self,
        ids: &[i32],
        replication: Option<usize>,
        partition: i32,
    ) -> Result<Vec<BrokerId>, Refusal> {
        let refused = |message: String| Refusal::new(ResponseError::InvalidReplicaAssignment, message);
        if ids.is_empty() {
            return Err(refused(
                "The manual partition assignment includes an empty replica list.".to_owned(),
            ));
        }
        // Kafka reads the brokers in the order of their IDs, so the lowest ID that does not fit is the one it names.
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        let mut previous = None;
        for id in sorted {
            let known = BrokerId::try_from(id).is_ok_and(|broker| self.world().node(broker).is_some());
            if !known {
                return Err(refused(format!(
                    "The manual partition assignment includes broker {id}, but no such broker is registered."
                )));
            }
            if previous == Some(id) {
                return Err(refused(format!(
                    "The manual partition assignment includes the broker {id} more than once."
                )));
            }
            previous = Some(id);
        }
        if let Some(replication) = replication.filter(|replication| *replication != ids.len()) {
            return Err(refused(format!(
                "The manual partition assignment includes a partition with {} replica(s), but this is not consistent \
                 with previous partitions, which have {replication} replica(s).",
                ids.len()
            )));
        }
        let replicas: Vec<BrokerId> = ids.iter().filter_map(|id| BrokerId::try_from(*id).ok()).collect();
        let up = |replica: &BrokerId| self.world().node(*replica).is_some_and(|node| !node.is_down());
        if !replicas.iter().any(up) {
            return Err(refused(format!(
                "All brokers specified in the manual partition assignment for partition {partition} are fenced or in \
                 controlled shutdown."
            )));
        }
        Ok(replicas)
    }

    pub(crate) fn delete_topics(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: DeleteTopicsRequest = request.body().map_err(Unanswered::closed)?;
        let refused = |name: Option<messages::TopicName>, id: [u8; 16], refusal: &Refusal| {
            DeletableTopicResult::default()
                .with_name(name)
                .with_topic_id(id.to_vec().try_into().unwrap_or_default())
                .with_error_code(refusal.code())
                .with_error_message(refusal.wire_message())
        };
        // Before v6 a request names its topics, and from v6 on it names each by its name or by its ID.
        let mut responses = Vec::new();
        let mut names: Vec<&str> = asked.topic_names.iter().map(|name| name.0.as_str()).collect();
        let mut ids: Vec<TopicId> = Vec::new();
        for state in &asked.topics {
            let id = state.topic_id.into_bytes();
            match (&state.name, TopicId::from_wire(id)) {
                (None, None) => responses.push(refused(
                    None,
                    id,
                    &Refusal::new(
                        ResponseError::InvalidRequest,
                        "Neither topic name nor id were specified.",
                    ),
                )),
                (None, Some(id)) => ids.push(id),
                (Some(name), None) => names.push(name.0.as_str()),
                (Some(name), Some(_)) => responses.push(refused(
                    Some(name.clone()),
                    id,
                    &Refusal::new(
                        ResponseError::InvalidRequest,
                        "You may not specify both topic name and topic id.",
                    ),
                )),
            }
        }
        // Kafka deletes no topic that the request names more than once, and answers for it once.
        let names_twice = named_twice(names.iter().copied());
        names.retain(|name| !names_twice.contains(name));
        let ids_twice = named_twice(ids.iter().copied());
        ids.retain(|id| !ids_twice.contains(id));
        let duplicate_name = Refusal::new(ResponseError::InvalidRequest, DUPLICATE_TOPIC_NAME);
        responses.extend(names_twice.iter().map(|name| {
            let name = messages::TopicName(text(*name));
            refused(Some(name), [0; 16], &duplicate_name)
        }));
        let duplicate_id = Refusal::new(ResponseError::InvalidRequest, DUPLICATE_TOPIC_ID);
        responses.extend(
            ids_twice
                .iter()
                .map(|id| refused(None, wire_topic_id(Some(*id)), &duplicate_id)),
        );

        // The topics to delete, each by its ID, as Kafka finds them: the ones that the request names by ID first.
        let mut doomed: Vec<(TopicId, TopicName)> = Vec::new();
        for id in ids {
            let topics = self.world().topics();
            match topics.iter().find(|(_, topic)| topic.id() == id) {
                Some((name, _)) => doomed.push((id, name.clone())),
                None => responses.push(refused(
                    None,
                    wire_topic_id(Some(id)),
                    &Refusal::new(ResponseError::UnknownTopicId, UNKNOWN_TOPIC_ID),
                )),
            }
        }
        for name in names {
            let wire = Some(messages::TopicName(text(name)));
            let found = TopicName::new(name)
                .ok()
                .and_then(|topic| Some((self.world().topic(&topic)?.id(), topic)));
            let Some((id, topic)) = found else {
                let unknown = Refusal::new(ResponseError::UnknownTopicOrPartition, UNKNOWN_TOPIC_OR_PARTITION);
                responses.push(refused(wire, [0; 16], &unknown));
                continue;
            };
            if ids_twice.contains(&id) || doomed.iter().any(|(named, _)| *named == id) {
                doomed.retain(|(named, _)| *named != id);
                let both = Refusal::new(
                    ResponseError::InvalidRequest,
                    "The provided topic name maps to an ID that was already supplied.",
                );
                responses.push(refused(wire, wire_topic_id(Some(id)), &both));
                continue;
            }
            doomed.push((id, topic));
        }
        for (id, topic) in doomed {
            self.world_mut().delete_topic(&topic);
            responses.push(
                DeletableTopicResult::default()
                    .with_name(Some(wire_name(&topic)))
                    .with_topic_id(wire_topic_id(Some(id)).to_vec().try_into().unwrap_or_default()),
            );
        }
        // Kafka shuffles its answers, so that their places tell nothing: the broker leaves them as they came.
        let body = DeleteTopicsResponse::default().with_responses(responses);
        request.response(&body).map_err(Unanswered::not_built)
    }

    pub(crate) fn create_partitions(&mut self, request: &Request) -> Result<Response, Unanswered> {
        let asked: CreatePartitionsRequest = request.body().map_err(Unanswered::closed)?;
        // Kafka answers first for the topics that the request names more than once, once for each, and adds no
        // partition to them.
        let twice = named_twice(asked.topics.iter().map(|topic| topic.name.0.as_str()));
        let result = |name: &messages::TopicName, outcome: Result<(), Refusal>| {
            let result = CreatePartitionsTopicResult::default().with_name(name.clone());
            match outcome {
                Ok(()) => result,
                Err(refusal) => result
                    .with_error_code(refusal.code())
                    .with_error_message(refusal.wire_message()),
            }
        };
        // Kafka holds the partitions that the whole request adds against the most that one request adds, before it
        // reads a topic: its `validateTotalNumberOfPartitions`. It counts what each topic that the cluster has gets
        // more than it has, and refuses every topic of the request alike.
        let additional = asked
            .topics
            .iter()
            .filter(|topic| !twice.contains(&topic.name.0.as_str()))
            .filter_map(|topic| {
                let name = TopicName::new(topic.name.0.as_str()).ok()?;
                let current = self.world().topic(&name)?.partitions().len();
                usize::try_from(topic.count).ok()?.checked_sub(current)
            })
            .map(|more| u64::try_from(more).unwrap_or(u64::MAX))
            .fold(0, u64::saturating_add);
        if additional > MAX_PARTITIONS_PER_REQUEST {
            let results = asked
                .topics
                .iter()
                .map(|topic| {
                    let too_many = Refusal::new(ResponseError::PolicyViolation, TOO_MANY_ADDITIONAL_PARTITIONS);
                    result(&topic.name, Err(too_many))
                })
                .collect();
            let body = CreatePartitionsResponse::default().with_results(results);
            return request.response(&body).map_err(Unanswered::not_built);
        }
        let mut results: Vec<CreatePartitionsTopicResult> = twice
            .iter()
            .map(|name| {
                result(
                    &messages::TopicName(text(*name)),
                    Err(Refusal::new(ResponseError::InvalidRequest, DUPLICATE_TOPIC_NAME)),
                )
            })
            .collect();
        for topic in &asked.topics {
            let name = topic.name.0.as_str();
            if twice.contains(&name) {
                continue;
            }
            let assigned = topic.assignments.as_ref().map(|assignments| {
                assignments
                    .iter()
                    .map(|assignment| assignment.broker_ids.iter().map(|id| id.0).collect())
                    .collect::<Vec<Vec<i32>>>()
            });
            let outcome = self.add_partitions(name, topic.count, assigned.as_deref(), asked.validate_only);
            results.push(result(&topic.name, outcome));
        }
        let body = CreatePartitionsResponse::default().with_results(results);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// Let one topic of a `CreatePartitions` request have `count` partitions, or only check that it can, with the
    /// checks of the controller of Kafka in their order.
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
            .ok_or_else(|| Refusal::without_message(ResponseError::UnknownTopicOrPartition))?;
        let (current, replication) = self.world().topic(&topic).map_or((0, 0), |topic| {
            let partitions = topic.partitions();
            (
                partitions.len(),
                partitions.first().map_or(0, |partition| partition.replicas().len()),
            )
        });
        let asked = usize::try_from(count).unwrap_or(0);
        if asked == current {
            return Err(Refusal::new(
                ResponseError::InvalidPartitions,
                format!("Topic already has {current} partition(s)."),
            ));
        }
        if asked < current {
            return Err(Refusal::new(
                ResponseError::InvalidPartitions,
                format!("The topic {topic} currently has {current} partition(s); {count} would not be an increase."),
            ));
        }
        let additional = asked - current;
        if let Some(lists) = assigned.filter(|lists| lists.len() != additional) {
            return Err(Refusal::new(
                ResponseError::InvalidReplicaAssignment,
                format!(
                    "Attempted to add {additional} additional partition(s), but only {} assignment(s) were specified.",
                    lists.len()
                ),
            ));
        }
        let assigned = assigned
            .map(|lists| {
                lists
                    .iter()
                    .zip(current..)
                    .map(|(list, partition)| {
                        let partition = i32::try_from(partition).unwrap_or(i32::MAX);
                        self.replicas_placed_by_hand(list, Some(replication), partition)
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        // Kafka numbers every count that gets here: a request that adds more partitions than
        // `MAX_PARTITIONS_PER_REQUEST` was refused before.
        let count = u32::try_from(count)
            .ok()
            .and_then(|count| PartitionCount::new(count).ok())
            .ok_or_else(|| {
                Refusal::new(
                    ResponseError::InvalidPartitions,
                    format!("topic {topic} cannot have {count} partitions: Kafka numbers no more partitions"),
                )
            })?;
        if validate_only {
            self.world().check_partitions(&topic, count, assigned.as_deref())?;
        } else {
            self.world_mut().add_partitions(&topic, count, assigned.as_deref())?;
        }
        Ok(())
    }
}

/// What a request names more than once, each once, in the order in which the request names them a second time.
fn named_twice<T: Ord + Clone>(named: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut seen = BTreeSet::new();
    let mut twice = Vec::new();
    for name in named {
        if !seen.insert(name.clone()) && !twice.contains(&name) {
            twice.push(name);
        }
    }
    twice
}

/// Why `name` is no name of a topic, as Kafka says it, or `None` for a name that Kafka takes.
pub(crate) fn not_a_topic_name(name: &str) -> Option<String> {
    let legal = |character: char| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-');
    // Kafka counts the length of a name as Java does, in UTF-16 code units.
    let length = name.encode_utf16().count();
    if name.is_empty() {
        Some("the empty string is not allowed".to_owned())
    } else if name == "." || name == ".." {
        Some(format!("'{name}' is not allowed"))
    } else if length > TopicName::MAX_LEN {
        Some(format!(
            "the length of '{name}' is longer than the max allowed length {}",
            TopicName::MAX_LEN
        ))
    } else if !name.chars().all(legal) {
        Some(format!(
            "'{name}' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
        ))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_is_no_topic_name_is_refused_in_the_words_of_kafka() {
        let too_long = "a".repeat(TopicName::MAX_LEN + 1);
        let said: Vec<Option<String>> = ["", ".", "..", too_long.as_str(), "not a topic!", "orders.eu_1-a"]
            .into_iter()
            .map(not_a_topic_name)
            .collect();

        assert_eq!(
            said,
            [
                Some("the empty string is not allowed".to_owned()),
                Some("'.' is not allowed".to_owned()),
                Some("'..' is not allowed".to_owned()),
                Some(format!(
                    "the length of '{too_long}' is longer than the max allowed length 249"
                )),
                Some(
                    "'not a topic!' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
                        .to_owned()
                ),
                None,
            ]
        );
    }

    #[test]
    fn what_a_request_names_twice_comes_once_in_the_order_of_its_second_naming() {
        let twice = named_twice(["b", "a", "c", "a", "b", "a"]);

        assert_eq!(twice, ["a", "b"]);
    }
}
