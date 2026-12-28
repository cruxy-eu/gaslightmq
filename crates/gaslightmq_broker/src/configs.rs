//! The properties of the cluster and of its topics, as `DescribeConfigs` shows them.

use std::time::Duration;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use gaslightmq_wire::messages::{DescribeConfigsRequest, DescribeConfigsResponse};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{
    ClusterConfigs, ClusterProperty, ConfigSource, ConfigType, ConsumerAssignor, TopicProperty, int_of,
};

use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::cluster::{INVALID_REQUEST, text};
use crate::documentation;
use crate::group_documentation;
use crate::topics::{Refusal, not_a_topic_name};

/// The resource types of `DescribeConfigs`, as Kafka numbers them: a topic, a broker, the loggers of a broker, a
/// subscription to the metrics of clients, and a group.
const TOPIC: i8 = 2;
const BROKER: i8 = 4;
const BROKER_LOGGER: i8 = 8;
const CLIENT_METRICS: i8 = 16;
const GROUP: i8 = 32;

/// Where the value of a property comes from, as Kafka writes it.
const DYNAMIC_TOPIC_CONFIG: i8 = 1;
const DYNAMIC_DEFAULT_BROKER_CONFIG: i8 = 3;
const STATIC_BROKER_CONFIG: i8 = 4;
const DEFAULT_CONFIG: i8 = 5;

/// The types of the values of properties, as Kafka writes them.
const BOOLEAN: i8 = 1;
const STRING: i8 = 2;
const INT: i8 = 3;
const LONG: i8 = 5;
const DOUBLE: i8 = 6;
const LIST: i8 = 7;

/// The properties of the cluster whose names a topic or the cluster itself falls back to.
const MESSAGE_MAX_BYTES: &str = "message.max.bytes";
const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";

/// What Kafka has for every subscription to the metrics of clients, also for one that nobody made: how often a
/// client pushes its metrics, in milliseconds, and no metrics and no clients.
const CLIENT_METRICS_INTERVAL_MS: u32 = 300_000;

/// The defaults of Kafka 4.4 for the properties of a group, as Kafka writes them: those of the properties of a
/// broker that a group takes a property from, and those of the properties that a group alone has.
const GROUP_SESSION_TIMEOUT_MS: &str = "45000";
const GROUP_HEARTBEAT_INTERVAL_MS: &str = "5000";
const GROUP_ASSIGNMENT_INTERVAL_MS: &str = "1000";
const SHARE_RECORD_LOCK_DURATION_MS: &str = "30000";
const SHARE_DELIVERY_COUNT_LIMIT: &str = "5";
const SHARE_PARTITION_MAX_RECORD_LOCKS: &str = "2000";
const SHARE_AUTO_OFFSET_RESET: &str = "latest";
const SHARE_ISOLATION_LEVEL: &str = "read_uncommitted";
const STREAMS_NUM_STANDBY_REPLICAS: &str = "0";
const STREAMS_INITIAL_REBALANCE_DELAY_MS: &str = "3000";
const STREAMS_ASSIGNOR: &str = "sticky";

/// A boolean as Kafka writes it, and a list or a name that holds nothing.
const ENABLED: &str = "true";
const DISABLED: &str = "false";
const NOTHING: &str = "";

/// One property with its value, where the value comes from, and the values it would take from elsewhere.
struct Entry {
    name: &'static str,
    value: String,
    source: i8,
    /// Whether nobody can change the property while the cluster runs.
    read_only: bool,
    config_type: i8,
    /// What Kafka says about the property.
    documentation: &'static str,
    /// The property itself and the properties it falls back to, each with its value and its source, the one that
    /// counts first.
    synonyms: Vec<(&'static str, String, i8)>,
}

impl Entry {
    /// A property of the cluster that someone can change while the cluster runs.
    fn dynamic(mut self) -> Self {
        self.read_only = false;
        self
    }

    /// A property that the cluster sets for every broker while it runs, to the value that the brokers have.
    fn set_by_the_cluster(mut self) -> Self {
        self.synonyms
            .insert(0, (self.name, self.value.clone(), DYNAMIC_DEFAULT_BROKER_CONFIG));
        self.source = DYNAMIC_DEFAULT_BROKER_CONFIG;
        self
    }
}

/// A property of the cluster as a broker of Kafka describes it: with what the brokers set, when they set it, and
/// with its default. No client changes it while the cluster runs, unless [`Entry::dynamic`] says so.
fn of_cluster<T: PartialEq + ToString>(
    configs: &ClusterConfigs,
    name: &'static str,
    config_type: i8,
    documentation: &'static str,
    value: &T,
    default: &T,
) -> Entry {
    let mut synonyms = Vec::new();
    let set_to_default =
        ClusterProperty::named(name).is_some_and(|property| configs.set_to_default.contains(&property));
    if value != default || set_to_default {
        synonyms.push((name, value.to_string(), STATIC_BROKER_CONFIG));
    }
    synonyms.push((name, default.to_string(), DEFAULT_CONFIG));
    Entry {
        name,
        value: value.to_string(),
        source: synonyms.first().map_or(DEFAULT_CONFIG, |(_, _, source)| *source),
        read_only: true,
        config_type,
        documentation,
        synonyms,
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
            configs,
            "auto.create.topics.enable",
            BOOLEAN,
            documentation::AUTO_CREATE_TOPICS_ENABLE,
            &configs.auto_create_topics_enable,
            &default.auto_create_topics_enable,
        ),
        of_cluster(
            configs,
            "num.partitions",
            INT,
            documentation::NUM_PARTITIONS,
            &configs.num_partitions.value(),
            &default.num_partitions.value(),
        ),
        of_cluster(
            configs,
            "default.replication.factor",
            INT,
            documentation::DEFAULT_REPLICATION_FACTOR,
            &configs.default_replication_factor,
            &default.default_replication_factor,
        ),
        of_cluster(
            configs,
            MESSAGE_MAX_BYTES,
            INT,
            documentation::MESSAGE_MAX_BYTES,
            &configs.message_max_bytes,
            &default.message_max_bytes,
        )
        .dynamic(),
        min_insync_replicas(configs),
        of_cluster(
            configs,
            "offset.metadata.max.bytes",
            INT,
            documentation::OFFSET_METADATA_MAX_BYTES,
            &configs.offset_metadata_max_bytes,
            &default.offset_metadata_max_bytes,
        ),
        of_cluster(
            configs,
            "group.initial.rebalance.delay.ms",
            INT,
            documentation::GROUP_INITIAL_REBALANCE_DELAY_MS,
            &millis(configs.group_initial_rebalance_delay),
            &millis(default.group_initial_rebalance_delay),
        ),
        of_cluster(
            configs,
            "group.min.session.timeout.ms",
            INT,
            documentation::GROUP_MIN_SESSION_TIMEOUT_MS,
            &millis(configs.group_min_session_timeout),
            &millis(default.group_min_session_timeout),
        ),
        of_cluster(
            configs,
            "group.max.session.timeout.ms",
            INT,
            documentation::GROUP_MAX_SESSION_TIMEOUT_MS,
            &millis(configs.group_max_session_timeout),
            &millis(default.group_max_session_timeout),
        ),
        of_cluster(
            configs,
            "group.consumer.session.timeout.ms",
            INT,
            documentation::GROUP_CONSUMER_SESSION_TIMEOUT_MS,
            &millis(configs.group_consumer_session_timeout),
            &millis(default.group_consumer_session_timeout),
        ),
        of_cluster(
            configs,
            "group.consumer.heartbeat.interval.ms",
            INT,
            documentation::GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS,
            &millis(configs.group_consumer_heartbeat_interval),
            &millis(default.group_consumer_heartbeat_interval),
        ),
        of_cluster(
            configs,
            "group.consumer.assignors",
            LIST,
            documentation::GROUP_CONSUMER_ASSIGNORS,
            &assignors(&configs.group_consumer_assignors),
            &assignors(&default.group_consumer_assignors),
        ),
        of_cluster(
            configs,
            "group.consumer.migration.policy",
            STRING,
            documentation::GROUP_CONSUMER_MIGRATION_POLICY,
            &configs.group_consumer_migration_policy.name(),
            &default.group_consumer_migration_policy.name(),
        ),
    ];
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// `min.insync.replicas` of a broker: a cluster of Kafka 4.4 sets it for every broker when it starts for the first
/// time, to what its brokers have, so it is a property that the cluster sets while it runs.
fn min_insync_replicas(configs: &ClusterConfigs) -> Entry {
    of_cluster(
        configs,
        MIN_INSYNC_REPLICAS,
        INT,
        documentation::MIN_INSYNC_REPLICAS,
        &configs.min_insync_replicas,
        &ClusterConfigs::default().min_insync_replicas,
    )
    .dynamic()
    .set_by_the_cluster()
}

/// What the cluster sets for every broker while it runs: `min.insync.replicas`, and nothing that a broker sets
/// itself or leaves at its default.
fn cluster_wide_entries(configs: &ClusterConfigs) -> Vec<Entry> {
    let mut entry = min_insync_replicas(configs);
    entry.synonyms.truncate(1);
    vec![entry]
}

/// What Kafka has for a subscription to the metrics of clients that sets nothing, in the order of the names.
fn client_metrics_entries() -> Vec<Entry> {
    let of_no_subscription = |name: &'static str, value: String, config_type: i8, documentation: &'static str| Entry {
        name,
        value,
        source: DEFAULT_CONFIG,
        read_only: false,
        config_type,
        documentation,
        synonyms: Vec::new(),
    };
    vec![
        of_no_subscription(
            "interval.ms",
            CLIENT_METRICS_INTERVAL_MS.to_string(),
            INT,
            "Metrics push interval in milliseconds",
        ),
        of_no_subscription("match", String::new(), LIST, "Client match criteria"),
        of_no_subscription("metrics", String::new(), LIST, "Telemetry metric name prefix list"),
    ]
}

/// A property of a group that takes its value from a property of the brokers, which the brokers leave at its
/// default: Kafka names that property as the one that the property of the group falls back to.
fn of_a_broker_default(
    name: &'static str,
    of_brokers: &'static str,
    config_type: i8,
    default: &'static str,
    documentation: &'static str,
) -> Entry {
    Entry {
        name,
        value: default.to_owned(),
        source: DEFAULT_CONFIG,
        read_only: false,
        config_type,
        documentation,
        synonyms: vec![(of_brokers, default.to_owned(), DEFAULT_CONFIG)],
    }
}

/// A property of a group that no property of the brokers stands behind: it falls back to its own default.
fn of_its_own_default(
    name: &'static str,
    config_type: i8,
    default: &'static str,
    documentation: &'static str,
) -> Entry {
    of_a_broker_default(name, name, config_type, default, documentation)
}

/// A property of a group that takes its value from a property of the cluster: it has the value, the origin and
/// the fallbacks of that one, under its own name, and a client can change it while the cluster runs.
fn of_the_cluster_for_groups(name: &'static str, of_cluster: Entry) -> Entry {
    Entry {
        name,
        read_only: false,
        ..of_cluster
    }
}

/// What Kafka 4.4 has for every group, also for one that nobody made, in the order of the names: the 21 properties
/// of a group that Kafka shows, each with what the brokers give it.
///
/// The cluster has `group.consumer.session.timeout.ms` and `group.consumer.heartbeat.interval.ms`, so the two
/// properties of a group that come from them follow what the world sets. The brokers of a simulated cluster leave
/// every other one at the default of Kafka, and the broker acts on none of those.
#[expect(
    clippy::too_many_lines,
    reason = "the table of the properties of a group: an entry for each, with the words of Kafka"
)]
fn group_entries(configs: &ClusterConfigs) -> Vec<Entry> {
    let default = ClusterConfigs::default();
    let mut entries = vec![
        of_the_cluster_for_groups(
            "consumer.session.timeout.ms",
            of_cluster(
                configs,
                "group.consumer.session.timeout.ms",
                INT,
                documentation::GROUP_CONSUMER_SESSION_TIMEOUT_MS,
                &millis(configs.group_consumer_session_timeout),
                &millis(default.group_consumer_session_timeout),
            ),
        ),
        of_the_cluster_for_groups(
            "consumer.heartbeat.interval.ms",
            of_cluster(
                configs,
                "group.consumer.heartbeat.interval.ms",
                INT,
                documentation::GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS,
                &millis(configs.group_consumer_heartbeat_interval),
                &millis(default.group_consumer_heartbeat_interval),
            ),
        ),
        of_a_broker_default(
            "consumer.assignment.interval.ms",
            "group.consumer.assignment.interval.ms",
            INT,
            GROUP_ASSIGNMENT_INTERVAL_MS,
            group_documentation::CONSUMER_ASSIGNMENT_INTERVAL_MS,
        ),
        of_a_broker_default(
            "share.session.timeout.ms",
            "group.share.session.timeout.ms",
            INT,
            GROUP_SESSION_TIMEOUT_MS,
            group_documentation::SHARE_SESSION_TIMEOUT_MS,
        ),
        of_a_broker_default(
            "share.heartbeat.interval.ms",
            "group.share.heartbeat.interval.ms",
            INT,
            GROUP_HEARTBEAT_INTERVAL_MS,
            group_documentation::SHARE_HEARTBEAT_INTERVAL_MS,
        ),
        of_a_broker_default(
            "share.record.lock.duration.ms",
            "group.share.record.lock.duration.ms",
            INT,
            SHARE_RECORD_LOCK_DURATION_MS,
            group_documentation::SHARE_RECORD_LOCK_DURATION_MS,
        ),
        of_a_broker_default(
            "share.delivery.count.limit",
            "group.share.delivery.count.limit",
            INT,
            SHARE_DELIVERY_COUNT_LIMIT,
            group_documentation::SHARE_DELIVERY_COUNT_LIMIT,
        ),
        of_a_broker_default(
            "share.partition.max.record.locks",
            "group.share.partition.max.record.locks",
            INT,
            SHARE_PARTITION_MAX_RECORD_LOCKS,
            group_documentation::SHARE_PARTITION_MAX_RECORD_LOCKS,
        ),
        of_its_own_default(
            "share.auto.offset.reset",
            STRING,
            SHARE_AUTO_OFFSET_RESET,
            group_documentation::SHARE_AUTO_OFFSET_RESET,
        ),
        of_its_own_default(
            "share.isolation.level",
            STRING,
            SHARE_ISOLATION_LEVEL,
            group_documentation::SHARE_ISOLATION_LEVEL,
        ),
        of_its_own_default(
            "share.renew.acknowledge.enable",
            BOOLEAN,
            ENABLED,
            group_documentation::SHARE_RENEW_ACKNOWLEDGE_ENABLE,
        ),
        of_a_broker_default(
            "share.assignment.interval.ms",
            "group.share.assignment.interval.ms",
            INT,
            GROUP_ASSIGNMENT_INTERVAL_MS,
            group_documentation::SHARE_ASSIGNMENT_INTERVAL_MS,
        ),
        of_a_broker_default(
            "streams.session.timeout.ms",
            "group.streams.session.timeout.ms",
            INT,
            GROUP_SESSION_TIMEOUT_MS,
            group_documentation::STREAMS_SESSION_TIMEOUT_MS,
        ),
        of_a_broker_default(
            "streams.heartbeat.interval.ms",
            "group.streams.heartbeat.interval.ms",
            INT,
            GROUP_HEARTBEAT_INTERVAL_MS,
            group_documentation::STREAMS_HEARTBEAT_INTERVAL_MS,
        ),
        of_a_broker_default(
            "streams.num.standby.replicas",
            "group.streams.num.standby.replicas",
            INT,
            STREAMS_NUM_STANDBY_REPLICAS,
            group_documentation::STREAMS_NUM_STANDBY_REPLICAS,
        ),
        of_a_broker_default(
            "streams.initial.rebalance.delay.ms",
            "group.streams.initial.rebalance.delay.ms",
            INT,
            STREAMS_INITIAL_REBALANCE_DELAY_MS,
            group_documentation::STREAMS_INITIAL_REBALANCE_DELAY_MS,
        ),
        of_a_broker_default(
            "streams.assignment.interval.ms",
            "group.streams.assignment.interval.ms",
            INT,
            GROUP_ASSIGNMENT_INTERVAL_MS,
            group_documentation::STREAMS_ASSIGNMENT_INTERVAL_MS,
        ),
        of_a_broker_default(
            "streams.rack.aware.assignment.tags",
            "group.streams.rack.aware.assignment.tags",
            LIST,
            NOTHING,
            group_documentation::STREAMS_RACK_AWARE_ASSIGNMENT_TAGS,
        ),
        // A group names one assignor, and the brokers list theirs: the group has the first of the list.
        of_a_broker_default(
            "streams.assignor.name",
            "group.streams.assignors",
            STRING,
            STREAMS_ASSIGNOR,
            group_documentation::STREAMS_ASSIGNOR_NAME,
        ),
        of_its_own_default(
            "errors.deadletterqueue.topic.name",
            STRING,
            NOTHING,
            group_documentation::ERRORS_DEADLETTERQUEUE_TOPIC_NAME,
        ),
        of_its_own_default(
            "errors.deadletterqueue.copy.record.enable",
            BOOLEAN,
            DISABLED,
            group_documentation::ERRORS_DEADLETTERQUEUE_COPY_RECORD_ENABLE,
        ),
    ];
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// A property of a topic, as `DescribeConfigs` writes it.
fn of_topic(property: TopicProperty) -> Entry {
    Entry {
        name: property.name,
        value: property.value,
        source: source(property.source),
        read_only: false,
        config_type: config_type(property.config_type),
        documentation: property.documentation,
        synonyms: property
            .synonyms
            .into_iter()
            .map(|synonym| (synonym.name, synonym.value, source(synonym.source)))
            .collect(),
    }
}

/// The code of where a value comes from, as Kafka writes it.
pub(crate) fn source(source: ConfigSource) -> i8 {
    match source {
        ConfigSource::Topic => DYNAMIC_TOPIC_CONFIG,
        ConfigSource::Cluster => DYNAMIC_DEFAULT_BROKER_CONFIG,
        ConfigSource::Brokers => STATIC_BROKER_CONFIG,
        ConfigSource::Default => DEFAULT_CONFIG,
    }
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

/// What Kafka says with `INVALID_REQUEST` about a resource that it does not describe.
fn invalid_request(message: impl Into<String>) -> Refusal {
    Refusal::new(ResponseError::InvalidRequest, message)
}

/// The broker that `name` names, as Kafka reads the name of a resource of a broker: a whole number, in the digits
/// of any script.
fn broker_named(name: &str) -> Result<i32, Refusal> {
    int_of(name).ok_or_else(|| invalid_request(format!("Broker id must be an integer, but it is: {name}")))
}

impl Broker {
    pub(crate) fn describe_configs(&self, node: BrokerId, request: &Request) -> Result<Response, Unanswered> {
        let asked: DescribeConfigsRequest = request.body().map_err(Unanswered::closed)?;
        let described = |resource: &DescribeConfigsResource| {
            DescribeConfigsResult::default()
                .with_resource_type(resource.resource_type)
                .with_resource_name(resource.resource_name.clone())
        };
        // Kafka knows the type of every resource before it describes one. One that it does not know fails the whole
        // request, with the same error for every resource of it.
        let known = |resource: &DescribeConfigsResource| {
            [TOPIC, BROKER, BROKER_LOGGER, CLIENT_METRICS, GROUP].contains(&resource.resource_type)
        };
        let results = if asked.resources.iter().all(known) {
            asked
                .resources
                .iter()
                .map(|resource| match self.entries(node, resource) {
                    Ok(entries) => {
                        // A request that asks for no property by name asks for every property.
                        let keys = resource.configuration_keys.as_ref().filter(|keys| !keys.is_empty());
                        let wanted =
                            |entry: &Entry| keys.is_none_or(|keys| keys.iter().any(|key| key.as_str() == entry.name));
                        let configs = entries
                            .into_iter()
                            .filter(wanted)
                            .map(|entry| written(entry, asked.include_synonyms, asked.include_documentation))
                            .collect();
                        described(resource).with_configs(configs)
                    }
                    Err(refusal) => described(resource)
                        .with_error_code(refusal.code())
                        .with_error_message(refusal.wire_message()),
                })
                .collect()
        } else {
            asked
                .resources
                .iter()
                .map(|resource| {
                    described(resource)
                        .with_error_code(ResponseError::InvalidRequest.code())
                        .with_error_message(Some(text(INVALID_REQUEST)))
                })
                .collect()
        };
        let body = DescribeConfigsResponse::default().with_results(results);
        request.response(&body).map_err(Unanswered::not_built)
    }

    /// The properties of one resource, as the node that answers describes them.
    fn entries(&self, node: BrokerId, resource: &DescribeConfigsResource) -> Result<Vec<Entry>, Refusal> {
        let configs = self.world().configs();
        let name = resource.resource_name.as_str();
        let own = BrokerId::to_wire(Some(node));
        match resource.resource_type {
            TOPIC => {
                if let Some(why) = not_a_topic_name(name) {
                    return Err(Refusal::new(
                        ResponseError::InvalidTopicException,
                        format!("Topic name is invalid: {why}"),
                    ));
                }
                // Kafka says nothing more about a topic that the cluster does not have.
                let topic = TopicName::new(name)
                    .ok()
                    .and_then(|topic| self.world().topic(&topic))
                    .ok_or_else(|| Refusal::new(ResponseError::UnknownTopicOrPartition, ""))?;
                Ok(topic.configs().described(configs).into_iter().map(of_topic).collect())
            }
            BROKER if name.is_empty() => Ok(cluster_wide_entries(configs)),
            BROKER if broker_named(name)? == own => Ok(cluster_entries(configs)),
            BROKER => Err(invalid_request(format!(
                "Unexpected broker id, expected {own} or empty string, but received {name}"
            ))),
            BROKER_LOGGER if name.is_empty() => Err(invalid_request("Broker id must not be empty")),
            // A broker of Kafka lists the loggers of its process here. A simulated broker has none.
            BROKER_LOGGER if broker_named(name)? == own => Ok(Vec::new()),
            BROKER_LOGGER => Err(invalid_request(format!(
                "Unexpected broker id, expected {own} but received {name}"
            ))),
            CLIENT_METRICS if name.is_empty() => {
                Err(invalid_request("Client metrics subscription name must not be empty"))
            }
            CLIENT_METRICS => Ok(client_metrics_entries()),
            GROUP if name.is_empty() => Err(invalid_request("Group name must not be empty")),
            // Kafka has the properties of every group, also of one that nobody made. No group sets one of them.
            _ => Ok(group_entries(configs)),
        }
    }
}

/// One property as `DescribeConfigs` writes it.
fn written(entry: Entry, synonyms: bool, documentation: bool) -> DescribeConfigsResourceResult {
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
        .with_read_only(entry.read_only)
        .with_config_source(entry.source)
        .with_synonyms(synonyms)
        .with_config_type(entry.config_type)
        .with_documentation(documentation.then(|| text(entry.documentation)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry<'a>(entries: &'a [Entry], name: &str) -> &'a Entry {
        entries.iter().find(|entry| entry.name == name).expect("the property")
    }

    #[test]
    fn only_the_properties_that_kafka_changes_while_it_runs_are_not_read_only() {
        let entries = cluster_entries(&ClusterConfigs::default());
        let changeable: Vec<&str> = entries
            .iter()
            .filter(|entry| !entry.read_only)
            .map(|entry| entry.name)
            .collect();

        assert_eq!(changeable, [MESSAGE_MAX_BYTES, MIN_INSYNC_REPLICAS]);
    }

    #[test]
    fn a_property_that_the_brokers_set_comes_from_them_also_when_they_set_it_to_its_default() {
        let mut configs = ClusterConfigs {
            auto_create_topics_enable: false,
            ..ClusterConfigs::default()
        };
        configs.set_to_default.insert(ClusterProperty::NumPartitions);
        let entries = cluster_entries(&configs);

        let auto_create = entry(&entries, "auto.create.topics.enable");
        assert_eq!(auto_create.source, STATIC_BROKER_CONFIG);
        assert_eq!(
            auto_create.synonyms,
            [
                ("auto.create.topics.enable", "false".to_owned(), STATIC_BROKER_CONFIG),
                ("auto.create.topics.enable", "true".to_owned(), DEFAULT_CONFIG),
            ]
        );
        let partitions = entry(&entries, "num.partitions");
        assert_eq!(partitions.source, STATIC_BROKER_CONFIG);
        assert_eq!(
            partitions.synonyms,
            [
                ("num.partitions", "1".to_owned(), STATIC_BROKER_CONFIG),
                ("num.partitions", "1".to_owned(), DEFAULT_CONFIG),
            ]
        );
        let replication = entry(&entries, "default.replication.factor");
        assert_eq!(replication.source, DEFAULT_CONFIG);
        assert_eq!(
            replication.synonyms,
            [("default.replication.factor", "1".to_owned(), DEFAULT_CONFIG)]
        );
    }

    #[test]
    fn the_cluster_sets_the_in_sync_replicas_of_every_broker_while_it_runs() {
        let configs = ClusterConfigs::default();
        let entries = cluster_entries(&configs);

        let replicas = entry(&entries, MIN_INSYNC_REPLICAS);
        assert_eq!(replicas.source, DYNAMIC_DEFAULT_BROKER_CONFIG);
        assert_eq!(
            replicas.synonyms,
            [
                (MIN_INSYNC_REPLICAS, "1".to_owned(), DYNAMIC_DEFAULT_BROKER_CONFIG),
                (MIN_INSYNC_REPLICAS, "1".to_owned(), DEFAULT_CONFIG),
            ]
        );
        let cluster_wide = cluster_wide_entries(&configs);
        assert_eq!(cluster_wide.len(), 1);
        assert_eq!(
            cluster_wide[0].synonyms,
            [(MIN_INSYNC_REPLICAS, "1".to_owned(), DYNAMIC_DEFAULT_BROKER_CONFIG)]
        );
    }
}
