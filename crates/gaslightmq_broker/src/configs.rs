//! The properties of the cluster and of its topics, as `DescribeConfigs` and `CreateTopics` show them.

use std::time::Duration;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use gaslightmq_wire::messages::{DescribeConfigsRequest, DescribeConfigsResponse};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{ClusterConfigs, TimestampType, TopicConfigs};

use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::cluster::text;
use crate::topics::Refusal;

/// The resource types of `DescribeConfigs`.
const TOPIC: i8 = 2;
const BROKER: i8 = 4;

/// Where the value of a property comes from, as Kafka writes it.
const DYNAMIC_TOPIC_CONFIG: i8 = 1;
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;

/// The types of the values of properties, as Kafka writes them.
const BOOLEAN: i8 = 1;
const STRING: i8 = 2;
const INT: i8 = 3;

/// One property with its value, where the value comes from, and the values it would take from elsewhere.
pub(crate) struct Entry {
    pub(crate) name: &'static str,
    pub(crate) value: String,
    pub(crate) source: i8,
    config_type: i8,
    documentation: &'static str,
    /// The property itself and the properties it falls back to, each with its value and its source, the one that
    /// counts first.
    synonyms: Vec<(&'static str, String, i8)>,
}

/// A property of the cluster, with the source that Kafka gives it: the configuration of the broker when it differs
/// from the default, and the default otherwise.
fn of_cluster<T: PartialEq + ToString>(
    name: &'static str,
    config_type: i8,
    documentation: &'static str,
    value: &T,
    default: &T,
) -> Entry {
    let source = if value == default {
        DEFAULT_CONFIG
    } else {
        STATIC_BROKER_CONFIG
    };
    Entry {
        name,
        value: value.to_string(),
        source,
        config_type,
        documentation,
        synonyms: vec![(name, value.to_string(), source)],
    }
}

/// A duration in milliseconds, as Kafka writes it.
fn millis(duration: Duration) -> u128 {
    duration.as_millis()
}

/// The properties of the cluster, in the order of their names.
fn cluster_entries(configs: &ClusterConfigs) -> Vec<Entry> {
    let default = ClusterConfigs::default();
    let mut entries = vec![
        of_cluster(
            "auto.create.topics.enable",
            BOOLEAN,
            "Enable auto creation of topic on the server.",
            &configs.auto_create_topics_enable,
            &default.auto_create_topics_enable,
        ),
        of_cluster(
            "num.partitions",
            INT,
            "The default number of log partitions per topic.",
            &configs.num_partitions.value(),
            &default.num_partitions.value(),
        ),
        of_cluster(
            "default.replication.factor",
            INT,
            "The replication factor for automatically created topics, and for topics created with -1 as the \
             replication factor.",
            &configs.default_replication_factor,
            &default.default_replication_factor,
        ),
        of_cluster(
            "message.max.bytes",
            INT,
            "The largest record batch size allowed by Kafka.",
            &configs.message_max_bytes,
            &default.message_max_bytes,
        ),
        of_cluster(
            "min.insync.replicas",
            INT,
            "The minimum number of replicas that must acknowledge a write for it to be successful, when a producer \
             sets acks to all.",
            &configs.min_insync_replicas,
            &default.min_insync_replicas,
        ),
        of_cluster(
            "group.initial.rebalance.delay.ms",
            INT,
            "The amount of time the group coordinator will wait for more consumers to join a new group before \
             performing the first rebalance.",
            &millis(configs.group_initial_rebalance_delay),
            &millis(default.group_initial_rebalance_delay),
        ),
        of_cluster(
            "group.min.session.timeout.ms",
            INT,
            "The minimum allowed session timeout for registered consumers.",
            &millis(configs.group_min_session_timeout),
            &millis(default.group_min_session_timeout),
        ),
        of_cluster(
            "group.max.session.timeout.ms",
            INT,
            "The maximum allowed session timeout for registered consumers.",
            &millis(configs.group_max_session_timeout),
            &millis(default.group_max_session_timeout),
        ),
        of_cluster(
            "group.consumer.session.timeout.ms",
            INT,
            "The timeout to detect client failures when using the consumer group protocol.",
            &millis(configs.group_consumer_session_timeout),
            &millis(default.group_consumer_session_timeout),
        ),
        of_cluster(
            "group.consumer.heartbeat.interval.ms",
            INT,
            "The heartbeat interval given to the members of a consumer group.",
            &millis(configs.group_consumer_heartbeat_interval),
            &millis(default.group_consumer_heartbeat_interval),
        ),
    ];
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// The name that Kafka writes for a timestamp type.
fn timestamp_type(timestamp: TimestampType) -> &'static str {
    match timestamp {
        TimestampType::CreateTime => "CreateTime",
        TimestampType::LogAppendTime => "LogAppendTime",
    }
}

/// The properties of a topic, in the order of their names: its own, or those of the cluster.
pub(crate) fn topic_entries(topic: &TopicConfigs, cluster: &ClusterConfigs) -> Vec<Entry> {
    let default = ClusterConfigs::default();
    let inherited = |topic_name: &'static str,
                     cluster_name: &'static str,
                     documentation: &'static str,
                     own: Option<String>,
                     of_cluster: String,
                     default: String| {
        let cluster_source = if of_cluster == default {
            DEFAULT_CONFIG
        } else {
            STATIC_BROKER_CONFIG
        };
        let mut synonyms = Vec::new();
        if let Some(own) = &own {
            synonyms.push((topic_name, own.clone(), DYNAMIC_TOPIC_CONFIG));
        }
        synonyms.push((cluster_name, of_cluster.clone(), cluster_source));
        let (value, source) = match own {
            Some(own) => (own, DYNAMIC_TOPIC_CONFIG),
            None => (of_cluster, cluster_source),
        };
        Entry {
            name: topic_name,
            value,
            source,
            config_type: INT,
            documentation,
            synonyms,
        }
    };
    let timestamp = timestamp_type(topic.message_timestamp_type);
    let timestamp_source = if topic.message_timestamp_type == TimestampType::default() {
        DEFAULT_CONFIG
    } else {
        DYNAMIC_TOPIC_CONFIG
    };
    vec![
        inherited(
            "max.message.bytes",
            "message.max.bytes",
            "The largest record batch size allowed by Kafka.",
            topic.max_message_bytes.map(|bytes| bytes.to_string()),
            cluster.message_max_bytes.to_string(),
            default.message_max_bytes.to_string(),
        ),
        Entry {
            name: "message.timestamp.type",
            value: timestamp.to_owned(),
            source: timestamp_source,
            config_type: STRING,
            documentation: "Define whether the timestamp in the message is message create time or log append time.",
            synonyms: vec![("message.timestamp.type", timestamp.to_owned(), timestamp_source)],
        },
        inherited(
            "min.insync.replicas",
            "min.insync.replicas",
            "The minimum number of replicas that must acknowledge a write for it to be successful, when a producer \
             sets acks to all.",
            topic.min_insync_replicas.map(|replicas| replicas.to_string()),
            cluster.min_insync_replicas.to_string(),
            default.min_insync_replicas.to_string(),
        ),
    ]
}

/// The properties of a topic that a client sets when it creates the topic.
///
/// A property that the broker does not act on is refused with `INVALID_CONFIG`, as a broker of Kafka refuses a
/// property that it does not know, so `DescribeConfigs` never shows a property that changed nothing.
pub(crate) fn topic_configs<'a>(
    configs: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
) -> Result<TopicConfigs, Refusal> {
    let mut topic = TopicConfigs::default();
    for (name, value) in configs {
        let Some(value) = value else {
            return Err(Refusal::new(
                ResponseError::InvalidRequest,
                format!("property {name} has no value"),
            ));
        };
        let invalid = || {
            Refusal::new(
                ResponseError::InvalidConfig,
                format!("{value:?} is no value of property {name}"),
            )
        };
        match name {
            "max.message.bytes" => topic.max_message_bytes = Some(value.parse().map_err(|_| invalid())?),
            "min.insync.replicas" => topic.min_insync_replicas = Some(value.parse().map_err(|_| invalid())?),
            "message.timestamp.type" => {
                topic.message_timestamp_type = match value {
                    "CreateTime" => TimestampType::CreateTime,
                    "LogAppendTime" => TimestampType::LogAppendTime,
                    _ => return Err(invalid()),
                };
            }
            _ => {
                return Err(Refusal::new(
                    ResponseError::InvalidConfig,
                    format!("the simulated cluster has no topic property {name}"),
                ));
            }
        }
    }
    Ok(topic)
}

impl Broker {
    pub(crate) fn describe_configs(&self, node: BrokerId, request: &Request) -> Result<Response, Unanswered> {
        let asked: DescribeConfigsRequest = request.body().map_err(Unanswered::closed)?;
        let results = asked
            .resources
            .iter()
            .map(|resource| {
                let name = resource.resource_name.as_str();
                let result = DescribeConfigsResult::default()
                    .with_resource_type(resource.resource_type)
                    .with_resource_name(resource.resource_name.clone());
                match self.entries(node, resource.resource_type, name) {
                    Ok(entries) => {
                        let keys = resource.configuration_keys.as_ref();
                        let wanted =
                            |entry: &Entry| keys.is_none_or(|keys| keys.iter().any(|key| key.as_str() == entry.name));
                        let configs = entries
                            .into_iter()
                            .filter(wanted)
                            .map(|entry| described(entry, asked.include_synonyms, asked.include_documentation))
                            .collect();
                        result.with_configs(configs)
                    }
                    Err(refusal) => result
                        .with_error_code(refusal.code())
                        .with_error_message(Some(text(refusal.message()))),
                }
            })
            .collect();
        let body = DescribeConfigsResponse::default().with_results(results);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// The properties of one resource, as the node that answers describes them.
    fn entries(&self, node: BrokerId, resource_type: i8, name: &str) -> Result<Vec<Entry>, Refusal> {
        let configs = self.world().configs();
        match resource_type {
            TOPIC => {
                let topic = TopicName::new(name)
                    .ok()
                    .and_then(|topic| self.world().topic(&topic))
                    .ok_or_else(|| {
                        Refusal::new(
                            ResponseError::UnknownTopicOrPartition,
                            format!("the cluster has no topic {name}"),
                        )
                    })?;
                Ok(topic_entries(topic.configs(), configs))
            }
            // The defaults of the whole cluster that someone changed while it ran: a simulated cluster has none.
            BROKER if name.is_empty() => Ok(Vec::new()),
            BROKER if name == node.to_string() => Ok(cluster_entries(configs)),
            BROKER => Err(Refusal::new(
                ResponseError::InvalidRequest,
                format!("unexpected broker ID, expected {node} or the empty string, and received {name}"),
            )),
            _ => Err(Refusal::new(
                ResponseError::InvalidRequest,
                format!("the cluster has no properties of the resource type {resource_type}"),
            )),
        }
    }
}

/// One property as `DescribeConfigs` writes it.
fn described(entry: Entry, synonyms: bool, documentation: bool) -> DescribeConfigsResourceResult {
    let synonyms = if synonyms {
        entry
            .synonyms
            .iter()
            .map(|(name, value, source)| {
                DescribeConfigsSynonym::default()
                    .with_name(text(*name))
                    .with_value(Some(text(value.as_str())))
                    .with_source(*source)
            })
            .collect()
    } else {
        Vec::new()
    };
    DescribeConfigsResourceResult::default()
        .with_name(text(entry.name))
        .with_value(Some(text(entry.value)))
        .with_read_only(false)
        .with_config_source(entry.source)
        .with_synonyms(synonyms)
        .with_config_type(entry.config_type)
        .with_documentation(documentation.then(|| text(entry.documentation)))
}
