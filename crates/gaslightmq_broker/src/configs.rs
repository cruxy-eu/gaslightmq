//! The properties of the cluster and of its topics, as `DescribeConfigs` shows them.

use std::collections::BTreeMap;
use std::time::Duration;

use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult, DescribeConfigsSynonym,
};
use gaslightmq_wire::messages::{DescribeConfigsRequest, DescribeConfigsResponse};
use gaslightmq_wire::{Request, Response, ResponseError};
use gaslightmq_world::{
    BrokerResourceName, ClusterConfigs, ClusterProperty, ConfigSource, ConfigType, ConsumerAssignor, TopicProperty,
};

use crate::address::BrokerAddress;
use crate::answer::Unanswered;
use crate::broker::Broker;
use crate::cluster::{INVALID_REQUEST, text};
use crate::group_documentation;
use crate::kafka_properties::KAFKA_PROPERTIES;
use crate::kafka_property::{KafkaProperty, kafka_property};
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

/// The property that a cluster of Kafka sets for every broker while it runs.
const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";

/// The properties of the cluster that a group takes a property from.
const GROUP_CONSUMER_SESSION_TIMEOUT_MS: &str = "group.consumer.session.timeout.ms";
const GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS: &str = "group.consumer.heartbeat.interval.ms";

/// The properties with which a node says who it is, on which listener it reaches its controllers and where clients
/// reach it, and the name that `node.id` had before, which Kafka still fills in from it.
const NODE_ID: &str = "node.id";
const BROKER_ID: &str = "broker.id";
const PROCESS_ROLES: &str = "process.roles";
const CONTROLLER_LISTENER_NAMES: &str = "controller.listener.names";
const ADVERTISED_LISTENERS: &str = "advertised.listeners";

/// The role of a node that takes the requests of clients, the name that the configurations of Kafka give the
/// listener of the controllers, and the listener of a cluster without TLS and SASL.
const BROKER_ROLE: &str = "broker";
const CONTROLLER_LISTENER: &str = "CONTROLLER";
const PLAINTEXT_LISTENER: &str = "PLAINTEXT";

/// The properties of a broker that count for one value together, the one that counts first: Kafka's
/// `brokerConfigSynonyms`. A broker of Kafka describes each of them with the others that count behind it.
const ROLL: [&str; 2] = ["log.roll.ms", "log.roll.hours"];
const ROLL_JITTER: [&str; 2] = ["log.roll.jitter.ms", "log.roll.jitter.hours"];
const RETENTION: [&str; 3] = ["log.retention.ms", "log.retention.minutes", "log.retention.hours"];
/// Kafka describes the first of these with the second, and the second alone.
const FLUSH: [&str; 2] = ["log.flush.interval.ms", "log.flush.scheduler.interval.ms"];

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
    /// `None` for a property without a value, and for one whose value Kafka keeps to itself.
    value: Option<String>,
    source: i8,
    /// Whether nobody can change the property while the cluster runs.
    read_only: bool,
    /// Whether Kafka keeps the value to itself.
    sensitive: bool,
    config_type: i8,
    /// What Kafka says about the property.
    documentation: &'static str,
    /// The property itself and the properties it falls back to, each with its value and its source, the one that
    /// counts first.
    synonyms: Vec<(&'static str, String, i8)>,
}

/// What a node sets for a property, as the `server.properties` of a broker of Kafka sets one.
struct Set {
    /// The value as it is written there, which Kafka shows where it says what the brokers set.
    written: String,
    /// The value as Kafka read it, which Kafka shows as the value of the property.
    read: String,
}

impl Set {
    /// A value that reads as it is written.
    fn to(value: impl Into<String>) -> Self {
        let written = value.into();
        Self {
            read: written.clone(),
            written,
        }
    }
}

/// A duration in milliseconds, as Kafka writes it.
fn millis(duration: Duration) -> String {
    duration.as_millis().to_string()
}

/// A list of assignors, as Kafka writes it: their names, separated by commas.
fn assignors(assignors: &[ConsumerAssignor]) -> String {
    assignors
        .iter()
        .map(|assignor| assignor.name())
        .collect::<Vec<_>>()
        .join(",")
}

/// The value of a property that the cluster acts on, as Kafka writes it.
fn value_of(configs: &ClusterConfigs, property: ClusterProperty) -> String {
    match property {
        ClusterProperty::AutoCreateTopicsEnable => configs.auto_create_topics_enable.to_string(),
        ClusterProperty::NumPartitions => configs.num_partitions.value().to_string(),
        ClusterProperty::DefaultReplicationFactor => configs.default_replication_factor.to_string(),
        ClusterProperty::MessageMaxBytes => configs.message_max_bytes.to_string(),
        ClusterProperty::MinInsyncReplicas => configs.min_insync_replicas.to_string(),
        ClusterProperty::OffsetMetadataMaxBytes => configs.offset_metadata_max_bytes.to_string(),
        ClusterProperty::GroupInitialRebalanceDelayMs => millis(configs.group_initial_rebalance_delay),
        ClusterProperty::GroupMinSessionTimeoutMs => millis(configs.group_min_session_timeout),
        ClusterProperty::GroupMaxSessionTimeoutMs => millis(configs.group_max_session_timeout),
        ClusterProperty::GroupConsumerSessionTimeoutMs => millis(configs.group_consumer_session_timeout),
        ClusterProperty::GroupConsumerHeartbeatIntervalMs => millis(configs.group_consumer_heartbeat_interval),
        ClusterProperty::GroupConsumerAssignors => assignors(&configs.group_consumer_assignors),
        ClusterProperty::GroupConsumerMigrationPolicy => configs.group_consumer_migration_policy.name().to_owned(),
    }
}

/// What every broker of the cluster sets, by the names of the properties: a property that the cluster acts on when
/// it has another value than its default or was set to that, and what the brokers set for their topics.
fn set_by_the_brokers(configs: &ClusterConfigs) -> BTreeMap<&'static str, Set> {
    let default = ClusterConfigs::default();
    let mut set = BTreeMap::new();
    for property in ClusterProperty::ALL {
        let value = value_of(configs, property);
        if value != value_of(&default, property) || configs.set_to_default.contains(&property) {
            set.insert(property.name(), Set::to(value));
        }
    }
    let read = configs.topic_defaults.read();
    for ((name, written), (_, read)) in configs.topic_defaults.written().zip(read) {
        set.insert(
            name,
            Set {
                written: written.to_owned(),
                read,
            },
        );
    }
    set
}

/// What the node with the ID `node` sets: what every broker sets, who the node is, that it is a broker, the
/// listener of its controllers, and where clients reach it, when they do.
///
/// Kafka gives `node.id`, `process.roles` and `controller.listener.names` no default, and no broker starts without
/// them. It gives `advertised.listeners` none either, and a broker that leaves it out advertises its `listeners`.
fn set_by_the_node(
    configs: &ClusterConfigs,
    node: i32,
    address: Option<&BrokerAddress>,
) -> BTreeMap<&'static str, Set> {
    let mut set = set_by_the_brokers(configs);
    set.insert(NODE_ID, Set::to(node.to_string()));
    // Kafka gives `broker.id` what `node.id` sets.
    set.insert(BROKER_ID, Set::to(node.to_string()));
    set.insert(PROCESS_ROLES, Set::to(BROKER_ROLE));
    set.insert(CONTROLLER_LISTENER_NAMES, Set::to(CONTROLLER_LISTENER));
    if let Some(address) = address {
        set.insert(
            ADVERTISED_LISTENERS,
            Set::to(format!("{PLAINTEXT_LISTENER}://{address}")),
        );
    }
    set
}

/// The properties that Kafka looks through for what `name` falls back to, `name` among them.
fn counted_with(name: &'static str) -> Vec<&'static str> {
    if ROLL.contains(&name) {
        ROLL.to_vec()
    } else if ROLL_JITTER.contains(&name) {
        ROLL_JITTER.to_vec()
    } else if FLUSH.first() == Some(&name) {
        FLUSH.to_vec()
    } else if RETENTION.contains(&name) {
        RETENTION.to_vec()
    } else {
        vec![name]
    }
}

/// A property of a broker as a broker of Kafka describes it, when its `server.properties` holds `set`.
///
/// Kafka lists what the cluster sets for every broker while it runs, then what the broker sets, then the defaults,
/// each for the properties that count for the value together, and nothing before the property itself. The first of
/// that list says where the value comes from. The value is what Kafka read for the property itself: a property
/// without a default that nobody sets has none, also when another one counts in its place.
fn of_a_broker(property: &KafkaProperty, configs: &ClusterConfigs, set: &BTreeMap<&'static str, Set>) -> Entry {
    let names = counted_with(property.name);
    // A cluster of Kafka 4.4 sets `min.insync.replicas` for every broker when it starts for the first time, to what
    // its brokers have.
    let of_the_cluster = names.iter().filter(|name| **name == MIN_INSYNC_REPLICAS).map(|name| {
        (
            *name,
            configs.min_insync_replicas.to_string(),
            DYNAMIC_DEFAULT_BROKER_CONFIG,
        )
    });
    let of_the_broker = names
        .iter()
        .filter_map(|name| Some((*name, set.get(name)?.written.clone(), STATIC_BROKER_CONFIG)));
    let defaults = names
        .iter()
        .filter_map(|name| Some((*name, kafka_property(name)?.default?.to_owned(), DEFAULT_CONFIG)));
    let synonyms: Vec<(&'static str, String, i8)> = of_the_cluster
        .chain(of_the_broker)
        .chain(defaults)
        .skip_while(|(name, _, _)| *name != property.name)
        .collect();
    let value = if property.sensitive {
        None
    } else if property.name == MIN_INSYNC_REPLICAS {
        Some(configs.min_insync_replicas.to_string())
    } else {
        set.get(property.name)
            .map(|set| set.read.clone())
            .or_else(|| property.default.map(str::to_owned))
    };
    Entry {
        name: property.name,
        value,
        source: synonyms.first().map_or(DEFAULT_CONFIG, |(_, _, source)| *source),
        read_only: property.read_only,
        sensitive: property.sensitive,
        config_type: property.config_type,
        documentation: property.documentation,
        synonyms,
    }
}

/// Every property of a broker of Kafka 4.4, in the order of the names, as the node with the ID `node` describes
/// them: with the values of the World for the properties that the cluster acts on or keeps for its topics and for
/// who the node is, and with the default of Kafka for every other one.
fn broker_entries(configs: &ClusterConfigs, node: i32, address: Option<&BrokerAddress>) -> Vec<Entry> {
    let set = set_by_the_node(configs, node, address);
    KAFKA_PROPERTIES
        .iter()
        .map(|property| of_a_broker(property, configs, &set))
        .collect()
}

/// What the cluster sets for every broker while it runs: `min.insync.replicas`, and nothing that a broker sets
/// itself or leaves at its default.
fn cluster_wide_entries(configs: &ClusterConfigs) -> Vec<Entry> {
    let set = set_by_the_brokers(configs);
    kafka_property(MIN_INSYNC_REPLICAS)
        .map(|property| {
            let mut entry = of_a_broker(property, configs, &set);
            entry
                .synonyms
                .retain(|(_, _, source)| *source == DYNAMIC_DEFAULT_BROKER_CONFIG);
            entry
        })
        .into_iter()
        .collect()
}

/// What Kafka has for a subscription to the metrics of clients that sets nothing, in the order of the names.
fn client_metrics_entries() -> Vec<Entry> {
    let of_no_subscription = |name: &'static str, value: String, config_type: i8, documentation: &'static str| Entry {
        name,
        value: Some(value),
        source: DEFAULT_CONFIG,
        read_only: false,
        sensitive: false,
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
        value: Some(default.to_owned()),
        source: DEFAULT_CONFIG,
        read_only: false,
        sensitive: false,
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

/// A property of a group that takes its value from the property `of_cluster` of the cluster: it has the value, the
/// origin, the fallbacks and the documentation of that one, under its own name, and a client can change it while
/// the cluster runs.
fn of_the_cluster_for_groups(
    name: &'static str,
    of_cluster: &str,
    configs: &ClusterConfigs,
    set: &BTreeMap<&'static str, Set>,
) -> Option<Entry> {
    Some(Entry {
        name,
        read_only: false,
        ..of_a_broker(kafka_property(of_cluster)?, configs, set)
    })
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
    let set = set_by_the_brokers(configs);
    let mut entries: Vec<Entry> = [
        ("consumer.session.timeout.ms", GROUP_CONSUMER_SESSION_TIMEOUT_MS),
        ("consumer.heartbeat.interval.ms", GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS),
    ]
    .into_iter()
    .filter_map(|(name, of_cluster)| of_the_cluster_for_groups(name, of_cluster, configs, &set))
    .collect();
    entries.extend([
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
    ]);
    entries.sort_by_key(|entry| entry.name);
    entries
}

/// A property of a topic, as `DescribeConfigs` writes it.
fn of_topic(property: TopicProperty) -> Entry {
    Entry {
        name: property.name,
        value: Some(property.value),
        source: source(property.source),
        read_only: false,
        sensitive: false,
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

/// The broker that `name` names, as Kafka reads the name of a resource that is a broker.
fn broker_named(name: &str) -> Result<i32, Refusal> {
    BrokerResourceName::new(name)
        .map(BrokerResourceName::id)
        .map_err(|error| invalid_request(error.to_string()))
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
            BROKER if broker_named(name)? == own => Ok(broker_entries(configs, own, self.node_address(node))),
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
        .with_value(entry.value.map(text))
        .with_read_only(entry.read_only)
        .with_is_sensitive(entry.sensitive)
        .with_config_source(entry.source)
        .with_synonyms(synonyms)
        .with_config_type(entry.config_type)
        .with_documentation(documentation.then(|| text(entry.documentation)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ID of the node that describes its properties, and where clients reach it.
    const NODE: i32 = 3;
    const HOST: &str = "broker.test";
    const PORT: u16 = 9092;

    /// Defaults of Kafka 4.4, as Kafka writes them.
    const IO_THREADS: &str = "8";
    const NO_BROKER_ID: &str = "-1";
    const A_WEEK_OF_HOURS: &str = "168";
    const NEVER: &str = "9223372036854775807";

    fn entry<'a>(entries: &'a [Entry], name: &str) -> &'a Entry {
        entries.iter().find(|entry| entry.name == name).expect("the property")
    }

    #[test]
    fn a_broker_lists_every_property_of_a_broker_of_kafka_in_the_order_of_the_names() {
        let entries = broker_entries(&ClusterConfigs::default(), NODE, None);

        let listed: Vec<&str> = entries.iter().map(|entry| entry.name).collect();
        let of_kafka: Vec<&str> = KAFKA_PROPERTIES.iter().map(|property| property.name).collect();
        assert_eq!(listed, of_kafka);
    }

    #[test]
    fn a_property_that_nobody_sets_has_the_default_of_kafka_or_no_value() {
        let entries = broker_entries(&ClusterConfigs::default(), NODE, None);

        let threads = entry(&entries, "num.io.threads");
        assert_eq!(threads.value.as_deref(), Some(IO_THREADS));
        assert_eq!(threads.source, DEFAULT_CONFIG);
        assert_eq!(threads.config_type, INT);
        assert!(!threads.read_only);
        assert_eq!(
            threads.synonyms,
            [("num.io.threads", IO_THREADS.to_owned(), DEFAULT_CONFIG)]
        );
        // Kafka gives `log.dirs` no default: `log.dir` counts in its place, and is no property that it falls back to.
        let directories = entry(&entries, "log.dirs");
        assert_eq!(directories.value, None);
        assert_eq!(directories.source, DEFAULT_CONFIG);
        assert_eq!(directories.synonyms, []);
        // Kafka keeps a password to itself.
        let password = entry(&entries, "ssl.keystore.password");
        assert!(password.sensitive);
        assert_eq!(password.value, None);
        assert_eq!(password.synonyms, []);
    }

    #[test]
    fn only_two_of_the_properties_that_the_cluster_acts_on_change_while_kafka_runs() {
        let entries = broker_entries(&ClusterConfigs::default(), NODE, None);

        let changeable: Vec<&str> = ClusterProperty::ALL
            .into_iter()
            .map(ClusterProperty::name)
            .filter(|name| !entry(&entries, name).read_only)
            .collect();
        assert_eq!(changeable, ["message.max.bytes", MIN_INSYNC_REPLICAS]);
    }

    #[test]
    fn a_property_that_the_brokers_set_comes_from_them_also_when_they_set_it_to_its_default() {
        let mut configs = ClusterConfigs {
            auto_create_topics_enable: false,
            ..ClusterConfigs::default()
        };
        configs.set_to_default.insert(ClusterProperty::NumPartitions);
        let entries = broker_entries(&configs, NODE, None);

        let auto_create = entry(&entries, "auto.create.topics.enable");
        assert_eq!(auto_create.value.as_deref(), Some("false"));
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
        let entries = broker_entries(&configs, NODE, None);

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

    #[test]
    fn a_node_sets_who_it_is_and_where_clients_reach_it() -> anyhow::Result<()> {
        let address = BrokerAddress::new(HOST, PORT)?;
        let entries = broker_entries(&ClusterConfigs::default(), NODE, Some(&address));
        let node = NODE.to_string();

        // Kafka gives `node.id` no default, and `broker.id` what `node.id` sets.
        let node_id = entry(&entries, NODE_ID);
        assert_eq!(node_id.value.as_ref(), Some(&node));
        assert_eq!(node_id.synonyms, [(NODE_ID, node.clone(), STATIC_BROKER_CONFIG)]);
        let broker_id = entry(&entries, BROKER_ID);
        assert_eq!(broker_id.value.as_ref(), Some(&node));
        assert_eq!(
            broker_id.synonyms,
            [
                (BROKER_ID, node.clone(), STATIC_BROKER_CONFIG),
                (BROKER_ID, NO_BROKER_ID.to_owned(), DEFAULT_CONFIG),
            ]
        );
        let roles = entry(&entries, PROCESS_ROLES);
        assert_eq!(roles.value.as_deref(), Some(BROKER_ROLE));
        assert_eq!(roles.source, STATIC_BROKER_CONFIG);
        // Kafka gives the listener of the controllers no default, and no broker starts without one.
        let controllers = entry(&entries, CONTROLLER_LISTENER_NAMES);
        assert_eq!(controllers.value.as_deref(), Some(CONTROLLER_LISTENER));
        assert_eq!(controllers.source, STATIC_BROKER_CONFIG);
        assert_eq!(
            controllers.synonyms,
            [(
                CONTROLLER_LISTENER_NAMES,
                CONTROLLER_LISTENER.to_owned(),
                STATIC_BROKER_CONFIG
            )]
        );
        let advertised = entry(&entries, ADVERTISED_LISTENERS);
        assert_eq!(advertised.value, Some(format!("PLAINTEXT://{HOST}:{PORT}")));
        assert_eq!(advertised.source, STATIC_BROKER_CONFIG);

        // A node that no client reaches advertises nothing, as a broker of Kafka that leaves the property out.
        let unreached = broker_entries(&ClusterConfigs::default(), NODE, None);
        let advertised = entry(&unreached, ADVERTISED_LISTENERS);
        assert_eq!(advertised.value, None);
        assert_eq!(advertised.source, DEFAULT_CONFIG);
        assert_eq!(advertised.synonyms, []);
        Ok(())
    }

    #[test]
    fn properties_that_count_for_one_value_are_described_with_those_that_count_behind_them() -> anyhow::Result<()> {
        let mut configs = ClusterConfigs::default();
        configs.topic_defaults.set("log.retention.ms", "-1")?;
        configs.topic_defaults.set("log.flush.scheduler.interval.ms", "1000")?;
        let entries = broker_entries(&configs, NODE, None);

        let (millis, minutes, hours) = ("log.retention.ms", "log.retention.minutes", "log.retention.hours");
        assert_eq!(entry(&entries, millis).value.as_deref(), Some("-1"));
        assert_eq!(entry(&entries, millis).source, STATIC_BROKER_CONFIG);
        assert_eq!(
            entry(&entries, millis).synonyms,
            [
                (millis, "-1".to_owned(), STATIC_BROKER_CONFIG),
                (hours, A_WEEK_OF_HOURS.to_owned(), DEFAULT_CONFIG),
            ]
        );
        // The minutes have no value, and Kafka lists nothing before the property itself: nothing is left.
        assert_eq!(entry(&entries, minutes).value, None);
        assert_eq!(entry(&entries, minutes).source, DEFAULT_CONFIG);
        assert_eq!(entry(&entries, minutes).synonyms, []);
        assert_eq!(entry(&entries, hours).value.as_deref(), Some(A_WEEK_OF_HOURS));
        assert_eq!(entry(&entries, hours).source, DEFAULT_CONFIG);
        assert_eq!(
            entry(&entries, hours).synonyms,
            [(hours, A_WEEK_OF_HOURS.to_owned(), DEFAULT_CONFIG)]
        );

        // The interval of a flush falls back to the interval of the scheduler, and that one to nothing.
        let (interval, scheduler) = ("log.flush.interval.ms", "log.flush.scheduler.interval.ms");
        assert_eq!(entry(&entries, interval).value, None);
        assert_eq!(entry(&entries, interval).source, DEFAULT_CONFIG);
        assert_eq!(entry(&entries, interval).synonyms, []);
        assert_eq!(entry(&entries, scheduler).value.as_deref(), Some("1000"));
        assert_eq!(
            entry(&entries, scheduler).synonyms,
            [
                (scheduler, "1000".to_owned(), STATIC_BROKER_CONFIG),
                (scheduler, NEVER.to_owned(), DEFAULT_CONFIG),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_broker_tells_a_value_as_kafka_read_it_and_what_it_sets_as_it_was_written() -> anyhow::Result<()> {
        let mut configs = ClusterConfigs::default();
        configs.topic_defaults.set("log.segment.bytes", "+0002097152")?;
        let entries = broker_entries(&configs, NODE, None);

        let segment = entry(&entries, "log.segment.bytes");
        assert_eq!(segment.value.as_deref(), Some("2097152"));
        assert_eq!(
            segment.synonyms.first(),
            Some(&("log.segment.bytes", "+0002097152".to_owned(), STATIC_BROKER_CONFIG))
        );
        Ok(())
    }

    #[test]
    fn a_group_takes_its_session_timeout_from_the_cluster() {
        let configs = ClusterConfigs {
            group_consumer_session_timeout: Duration::from_secs(30),
            ..ClusterConfigs::default()
        };
        let entries = group_entries(&configs);

        let timeout = entry(&entries, "consumer.session.timeout.ms");
        assert_eq!(timeout.value.as_deref(), Some("30000"));
        assert_eq!(timeout.source, STATIC_BROKER_CONFIG);
        assert!(!timeout.read_only);
        assert_eq!(
            timeout.synonyms,
            [
                (
                    GROUP_CONSUMER_SESSION_TIMEOUT_MS,
                    "30000".to_owned(),
                    STATIC_BROKER_CONFIG
                ),
                (GROUP_CONSUMER_SESSION_TIMEOUT_MS, "45000".to_owned(), DEFAULT_CONFIG),
            ]
        );
    }
}
