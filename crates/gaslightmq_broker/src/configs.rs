//! The properties of the cluster and of its topics, as `DescribeConfigs` and `CreateTopics` show them.

use std::time::Duration;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use gaslightmq_wire::messages::{DescribeConfigsRequest, DescribeConfigsResponse};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{ClusterConfigs, ConfigType, ConsumerAssignor, TimestampType, TopicConfigs};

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
const LONG: i8 = 5;
const DOUBLE: i8 = 6;
const LIST: i8 = 7;

/// One property with its value, where the value comes from, and the values it would take from elsewhere.
pub(crate) struct Entry {
    pub(crate) name: &'static str,
    pub(crate) value: String,
    pub(crate) source: i8,
    config_type: i8,
    /// What the property means, for the properties that the broker acts on.
    documentation: Option<&'static str>,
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
        documentation: Some(documentation),
        synonyms: vec![(name, value.to_string(), source)],
    }
}

/// A duration in milliseconds, as Kafka writes it.
fn millis(duration: Duration) -> u128 {
    duration.as_millis()
}

/// A list of assignors, as Kafka writes it: their names, separated by commas.
fn assignors(assignors: &[ConsumerAssignor]) -> String {
    assignors
        .iter()
        .map(|assignor| assignor.name())
        .collect::<Vec<_>>()
        .join(",")
}

/// The properties of the cluster, in the order of their names.
#[expect(
    clippy::too_many_lines,
    reason = "the table of the properties of the cluster: an entry for each, with the words of Kafka"
)]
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
            "offset.metadata.max.bytes",
            INT,
            "The maximum size for a metadata entry associated with an offset commit.",
            &configs.offset_metadata_max_bytes,
            &default.offset_metadata_max_bytes,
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
        of_cluster(
            "group.consumer.assignment.interval.ms",
            INT,
            "The interval between assignment updates for a consumer group.",
            &millis(configs.group_consumer_assignment_interval),
            &millis(default.group_consumer_assignment_interval),
        ),
        of_cluster(
            "group.consumer.assignors",
            LIST,
            "The server side assignors as a list of either names for builtin assignors or full class names for \
             customer assignors. The first one in the list is considered as the default assignor to be used in the \
             case where the consumer does not specify an assignor. The supported builtin assignors are: uniform, \
             range.",
            &assignors(&configs.group_consumer_assignors),
            &assignors(&default.group_consumer_assignors),
        ),
        of_cluster(
            "group.consumer.migration.policy",
            STRING,
            "The config that enables converting the non-empty classic group using the consumer embedded protocol to \
             the non-empty consumer group using the consumer group protocol and vice versa; conversions of empty \
             groups in both directions are always enabled regardless of this policy. bidirectional: both upgrade from \
             classic group to consumer group and downgrade from consumer group to classic group are enabled, \
             upgrade: only upgrade from classic group to consumer group is enabled, downgrade: only downgrade from \
             consumer group to classic group is enabled, disabled: neither upgrade nor downgrade is enabled.",
            &configs.group_consumer_migration_policy.name(),
            &default.group_consumer_migration_policy.name(),
        ),
    ];
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// The properties of a topic, in the order of their names: those that the broker acts on, from the topic or from
/// the cluster, and the others that the topic sets.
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
            documentation: Some(documentation),
            synonyms,
        }
    };
    let timestamp = topic.message_timestamp_type.name();
    let timestamp_source = if topic.message_timestamp_type == TimestampType::default() {
        DEFAULT_CONFIG
    } else {
        DYNAMIC_TOPIC_CONFIG
    };
    let mut entries = vec![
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
            documentation: Some(
                "Define whether the timestamp in the message is message create time or log append time.",
            ),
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
    ];
    for (name, value) in &topic.others {
        if let Some((name, kind)) = TopicConfigs::kept_property(name) {
            entries.push(Entry {
                name,
                value: value.clone(),
                source: DYNAMIC_TOPIC_CONFIG,
                config_type: config_type(kind),
                documentation: None,
                synonyms: vec![(name, value.clone(), DYNAMIC_TOPIC_CONFIG)],
            });
        }
    }
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// The code of the type of a value, as `DescribeConfigs` writes it.
fn config_type(config_type: ConfigType) -> i8 {
    match config_type {
        ConfigType::Boolean => BOOLEAN,
        ConfigType::String => STRING,
        ConfigType::Int => INT,
        ConfigType::Long => LONG,
        ConfigType::Double => DOUBLE,
        ConfigType::List => LIST,
    }
}

/// The properties of a topic that a client sets when it creates the topic.
///
/// The broker takes every property of a topic of Kafka 4.4, with the values that Kafka takes for it, so a client
/// cannot tell it from a real cluster. It acts on `max.message.bytes`, `min.insync.replicas` and
/// `message.timestamp.type`, and keeps the rest to show them. It refuses what Kafka refuses: a name that Kafka does
/// not know, or a value that Kafka does not take, with `INVALID_CONFIG`.
pub(crate) fn topic_configs<'a>(
    configs: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
) -> Result<TopicConfigs, Refusal> {
    let mut topic = TopicConfigs::default();
    for (name, value) in configs {
        let Some(value) = value else {
            return Err(Refusal::new(
                ResponseError::InvalidRequest,
                format!("Null value not supported for topic configs: {name}"),
            ));
        };
        topic
            .set(name, value)
            .map_err(|error| Refusal::new(ResponseError::InvalidConfig, error.to_string()))?;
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
                        .with_error_message(refusal.wire_message()),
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
        .with_documentation(entry.documentation.filter(|_| documentation).map(text))
}
