//! The written form of a world definition, as the file of a world holds it.
//!
//! The keys of a world come in the order of the table of the specification when GaslightMQ writes one:
//! `name`, `title`, `seed`, `start`, `brokers`, `configs`, `lists`, `topics` and `groups`.
//! A key that the tables do not have is a reading error, and so is a property of the cluster that the broker does not
//! act on. A topic takes every property of a topic of Kafka, with the checks of Kafka.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::{Lists, Records, Seed};
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq, Serializer};
use serde::{Deserialize, Serialize};

use crate::config::{
    ClusterConfigs, ClusterProperty, ConsumerAssignor, MigrationPolicy, TopicConfigs, TopicDefaultsError,
};
use crate::definition::{Brokers, TopicDefinition, WorldDefinition};
use crate::name::{WorldName, WorldTitle};
use crate::number::double_text;
use crate::start::{default_start, instant_of};
use crate::topic_property::{BOOLEAN, Check, Kind, LIST, Refused, TEXT, Value, int};

/// The keys of a world, in the order in which GaslightMQ writes them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenWorld {
    name: WorldName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<WorldTitle>,
    #[serde(default)]
    seed: u64,
    #[serde(default = "default_start", with = "start_text")]
    start: UtcInstant,
    #[serde(default)]
    brokers: Brokers,
    #[serde(default, skip_serializing_if = "is_default")]
    configs: ClusterConfigs,
    #[serde(default, skip_serializing_if = "Lists::is_empty")]
    lists: Lists,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    topics: Vec<TopicDefinition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    groups: Vec<WrittenGroup>,
}

/// A group of a world: `- name: analytics-etl`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenGroup {
    name: GroupId,
}

/// The keys of a topic, in the order in which GaslightMQ writes them.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WrittenTopic {
    name: TopicName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partitions: Option<PartitionCount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replication: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "is_default")]
    configs: TopicConfigs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    records: Option<Records>,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

/// Writes the keys of the world in their order, and leaves out a title, configs, lists, topics and groups that it
/// does not have.
impl Serialize for WorldDefinition {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WrittenWorld {
            name: self.name().clone(),
            title: self.title().cloned(),
            seed: self.seed().value(),
            start: self.start(),
            brokers: self.brokers().clone(),
            configs: self.configs().clone(),
            lists: self.lists().clone(),
            topics: self.topics().to_vec(),
            groups: self
                .groups()
                .iter()
                .map(|group| WrittenGroup { name: group.clone() })
                .collect(),
        }
        .serialize(serializer)
    }
}

/// Reads the keys of a world, each with its default when it is not there.
impl<'de> Deserialize<'de> for WorldDefinition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let written = WrittenWorld::deserialize(deserializer)?;
        let mut world = WorldDefinition::new(written.name)
            .with_seed(Seed::new(written.seed))
            .starting_at(written.start)
            .with_brokers(written.brokers)
            .with_configs(written.configs)
            .with_lists(written.lists);
        if let Some(title) = written.title {
            world = world.with_title(title);
        }
        for topic in written.topics {
            world = world.with_topic(topic);
        }
        for group in written.groups {
            world = world.with_group(group.name);
        }
        Ok(world)
    }
}

/// Writes the keys of the topic in their order, and leaves out what the topic takes from the cluster.
impl Serialize for TopicDefinition {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WrittenTopic {
            name: self.name().clone(),
            partitions: self.partitions(),
            replication: self.replication(),
            configs: self.configs().clone(),
            records: self.records().cloned(),
        }
        .serialize(serializer)
    }
}

/// Reads the keys of a topic.
impl<'de> Deserialize<'de> for TopicDefinition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let written = WrittenTopic::deserialize(deserializer)?;
        let mut topic = TopicDefinition::new(written.name).with_configs(written.configs);
        if let Some(partitions) = written.partitions {
            topic = topic.with_partitions(partitions);
        }
        if let Some(replication) = written.replication {
            topic = topic.with_replication(replication);
        }
        if let Some(records) = written.records {
            topic = topic.with_records(records);
        }
        Ok(topic)
    }
}

/// Writes a count as a number, and a list of IDs as a list.
impl Serialize for Brokers {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Brokers::Count(nodes) => serializer.serialize_u32(nodes.get()),
            Brokers::List(ids) => {
                let mut list = serializer.serialize_seq(Some(ids.len()))?;
                for id in ids {
                    list.serialize_element(id)?;
                }
                list.end()
            }
        }
    }
}

/// Reads a number as a count, and a list as the IDs of the nodes.
impl<'de> Deserialize<'de> for Brokers {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CountOrList;

        impl<'de> Visitor<'de> for CountOrList {
            type Value = Brokers;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("how many broker nodes, or the list of their IDs")
            }

            fn visit_u64<E: de::Error>(self, nodes: u64) -> Result<Brokers, E> {
                let nodes = u32::try_from(nodes)
                    .map_err(|_| E::custom(format!("{nodes} broker nodes are more than broker IDs go up to")))?;
                Brokers::count(nodes).map_err(E::custom)
            }

            fn visit_i64<E: de::Error>(self, nodes: i64) -> Result<Brokers, E> {
                match u64::try_from(nodes) {
                    Ok(nodes) => self.visit_u64(nodes),
                    Err(_) => Err(E::custom("a world has at least one broker node")),
                }
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Brokers, A::Error> {
                let mut ids = Vec::new();
                while let Some(id) = seq.next_element::<BrokerId>()? {
                    ids.push(id);
                }
                Brokers::list(ids).map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_any(CountOrList)
    }
}

/// A value of a property, as a file writes it: a boolean, a whole number, a number with a fraction or text.
enum PropertyValue {
    Boolean(bool),
    Number(i128),
    Fraction(f64),
    Text(String),
}

impl PropertyValue {
    /// The value as Kafka writes it: text.
    fn text(&self) -> String {
        match self {
            Self::Boolean(boolean) => boolean.to_string(),
            Self::Number(number) => number.to_string(),
            // As Kafka writes such a number, which is text that Kafka reads: `0.5`, and `Infinity` for `.inf`.
            Self::Fraction(number) => double_text(*number),
            Self::Text(text) => text.clone(),
        }
    }
}

impl<'de> Deserialize<'de> for PropertyValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AnyValue;

        impl Visitor<'_> for AnyValue {
            type Value = PropertyValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("the value of a property: a boolean, a number or text")
            }

            fn visit_bool<E: de::Error>(self, boolean: bool) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Boolean(boolean))
            }

            fn visit_u64<E: de::Error>(self, number: u64) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Number(i128::from(number)))
            }

            fn visit_i64<E: de::Error>(self, number: i64) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Number(i128::from(number)))
            }

            fn visit_f64<E: de::Error>(self, number: f64) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Fraction(number))
            }

            fn visit_str<E: de::Error>(self, text: &str) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Text(text.to_owned()))
            }
        }

        deserializer.deserialize_any(AnyValue)
    }
}

const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";
const MAX_MESSAGE_BYTES: &str = "max.message.bytes";
const MESSAGE_TIMESTAMP_TYPE: &str = "message.timestamp.type";

/// A property of a cluster or a topic, as a file writes it: a boolean, a number or text.
enum Written {
    Boolean(bool),
    Number(u64),
    Text(String),
}

impl Serialize for Written {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Boolean(boolean) => serializer.serialize_bool(*boolean),
            Self::Number(number) => serializer.serialize_u64(*number),
            Self::Text(text) => serializer.serialize_str(text),
        }
    }
}

fn written_millis(duration: Duration) -> Written {
    Written::Number(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
}

fn assignors_text(assignors: &[ConsumerAssignor]) -> String {
    assignors
        .iter()
        .map(|assignor| assignor.name())
        .collect::<Vec<_>>()
        .join(",")
}

/// Writes the properties that differ from their defaults, by their names in Kafka, in the order of the
/// specification's table.
impl Serialize for ClusterConfigs {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let default = ClusterConfigs::default();
        let mut properties: Vec<(&str, Written)> = Vec::new();
        // A property is written when the brokers set it: to another value than its default, or to the default.
        let mut differs = |property: ClusterProperty, differs: bool, value: Written| {
            if differs || self.set_to_default.contains(&property) {
                properties.push((property.name(), value));
            }
        };
        differs(
            ClusterProperty::AutoCreateTopicsEnable,
            self.auto_create_topics_enable != default.auto_create_topics_enable,
            Written::Boolean(self.auto_create_topics_enable),
        );
        differs(
            ClusterProperty::NumPartitions,
            self.num_partitions != default.num_partitions,
            Written::Number(u64::from(self.num_partitions.value())),
        );
        differs(
            ClusterProperty::DefaultReplicationFactor,
            self.default_replication_factor != default.default_replication_factor,
            Written::Number(u64::from(self.default_replication_factor.get())),
        );
        differs(
            ClusterProperty::MessageMaxBytes,
            self.message_max_bytes != default.message_max_bytes,
            Written::Number(u64::from(self.message_max_bytes)),
        );
        differs(
            ClusterProperty::MinInsyncReplicas,
            self.min_insync_replicas != default.min_insync_replicas,
            Written::Number(u64::from(self.min_insync_replicas.get())),
        );
        differs(
            ClusterProperty::OffsetMetadataMaxBytes,
            self.offset_metadata_max_bytes != default.offset_metadata_max_bytes,
            Written::Number(u64::from(self.offset_metadata_max_bytes)),
        );
        differs(
            ClusterProperty::GroupInitialRebalanceDelayMs,
            self.group_initial_rebalance_delay != default.group_initial_rebalance_delay,
            written_millis(self.group_initial_rebalance_delay),
        );
        differs(
            ClusterProperty::GroupMinSessionTimeoutMs,
            self.group_min_session_timeout != default.group_min_session_timeout,
            written_millis(self.group_min_session_timeout),
        );
        differs(
            ClusterProperty::GroupMaxSessionTimeoutMs,
            self.group_max_session_timeout != default.group_max_session_timeout,
            written_millis(self.group_max_session_timeout),
        );
        differs(
            ClusterProperty::GroupConsumerSessionTimeoutMs,
            self.group_consumer_session_timeout != default.group_consumer_session_timeout,
            written_millis(self.group_consumer_session_timeout),
        );
        differs(
            ClusterProperty::GroupConsumerHeartbeatIntervalMs,
            self.group_consumer_heartbeat_interval != default.group_consumer_heartbeat_interval,
            written_millis(self.group_consumer_heartbeat_interval),
        );
        differs(
            ClusterProperty::GroupConsumerMigrationPolicy,
            self.group_consumer_migration_policy != default.group_consumer_migration_policy,
            Written::Text(self.group_consumer_migration_policy.name().to_owned()),
        );
        differs(
            ClusterProperty::GroupConsumerAssignors,
            self.group_consumer_assignors != default.group_consumer_assignors,
            Written::Text(assignors_text(&self.group_consumer_assignors)),
        );
        for (name, value) in self.topic_defaults.written() {
            properties.push((name, Written::Text(value.to_owned())));
        }
        let mut map = serializer.serialize_map(Some(properties.len()))?;
        for (name, value) in &properties {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

/// Reads the properties of the cluster by their names in Kafka, each value as Kafka reads it from its text. A
/// property that the broker neither acts on nor keeps for its topics is an error.
impl<'de> Deserialize<'de> for ClusterConfigs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Properties;

        impl<'de> Visitor<'de> for Properties {
            type Value = ClusterConfigs;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of the properties of the cluster, by their names in Kafka")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<ClusterConfigs, A::Error> {
                let mut configs = ClusterConfigs::default();
                while let Some((name, value)) = map.next_entry::<String, PropertyValue>()? {
                    cluster_property(&mut configs, &name, &value).map_err(de::Error::custom)?;
                }
                Ok(configs)
            }
        }

        deserializer.deserialize_map(Properties)
    }
}

/// What Kafka 4.4 says of a word that is no migration policy. Kafka keeps the policies in a set of Java, in upper
/// case, and names them in the order of that set, which is neither the order of its documentation nor of its code.
const NO_MIGRATION_POLICY: &str =
    "String must be one of (case insensitive): DISABLED, DOWNGRADE, UPGRADE, BIDIRECTIONAL";

/// Sets the property of that name, or says what is wrong with it.
fn cluster_property(configs: &mut ClusterConfigs, name: &str, value: &PropertyValue) -> Result<(), String> {
    let Some(property) = ClusterProperty::named(name) else {
        return configs
            .topic_defaults
            .set(name, &value.text())
            .map_err(|error| match error {
                TopicDefaultsError::UnknownName { .. } => {
                    format!("`{name}` is no property of the cluster that the broker acts on or keeps for its topics")
                }
                refused => refused.to_string(),
            });
    };
    // Kafka reads the value from its text, by the rules of Java, and refuses what it does not take in its own words.
    let read = kind_of(property)
        .read(name, &value.text())
        .map_err(|refused| refused.in_the_words_of_kafka(name))?;
    // The World counts and waits from nothing up, where Kafka takes a number below nothing.
    let count = || {
        read.whole()
            .and_then(|number| u32::try_from(number).ok())
            .ok_or_else(|| format!("`{name}` is at least 0, and not {}", read.written()))
    };
    let at_least_one = || NonZeroU32::new(count()?).ok_or_else(|| format!("`{name}` is at least 1"));
    let millis = || count().map(|millis| Duration::from_millis(u64::from(millis)));
    let before = configs.clone();
    match property {
        ClusterProperty::AutoCreateTopicsEnable => configs.auto_create_topics_enable = read == Value::Boolean(true),
        ClusterProperty::NumPartitions => {
            configs.num_partitions = PartitionCount::new(count()?).map_err(|error| format!("`{name}`: {error}"))?;
        }
        ClusterProperty::DefaultReplicationFactor => configs.default_replication_factor = at_least_one()?,
        ClusterProperty::MessageMaxBytes => configs.message_max_bytes = count()?,
        ClusterProperty::MinInsyncReplicas => configs.min_insync_replicas = at_least_one()?,
        ClusterProperty::OffsetMetadataMaxBytes => configs.offset_metadata_max_bytes = count()?,
        ClusterProperty::GroupInitialRebalanceDelayMs => configs.group_initial_rebalance_delay = millis()?,
        ClusterProperty::GroupMinSessionTimeoutMs => configs.group_min_session_timeout = millis()?,
        ClusterProperty::GroupMaxSessionTimeoutMs => configs.group_max_session_timeout = millis()?,
        ClusterProperty::GroupConsumerSessionTimeoutMs => configs.group_consumer_session_timeout = millis()?,
        ClusterProperty::GroupConsumerHeartbeatIntervalMs => configs.group_consumer_heartbeat_interval = millis()?,
        ClusterProperty::GroupConsumerAssignors => {
            configs.group_consumer_assignors = assignors_of(name, &read)?;
        }
        ClusterProperty::GroupConsumerMigrationPolicy => {
            let word = read.written();
            configs.group_consumer_migration_policy = MigrationPolicy::named(&word).ok_or_else(|| {
                let refused = Refused::Invalid {
                    value: word.clone(),
                    reason: NO_MIGRATION_POLICY.to_owned(),
                };
                refused.in_the_words_of_kafka(name)
            })?;
        }
    }
    // The file sets the property to what it was: to its default, which Kafka tells from a property that nobody set.
    if *configs == before {
        configs.set_to_default.insert(property);
    }
    Ok(())
}

/// What a value of the property is to a broker of Kafka 4.4, and the values that Kafka takes for it.
///
/// Kafka checks a list of assignors and a migration policy further than their type says: [`assignors_of`] has the
/// checks of the list, and a policy is one of four words, in any case.
fn kind_of(property: ClusterProperty) -> Kind {
    match property {
        ClusterProperty::AutoCreateTopicsEnable => BOOLEAN,
        ClusterProperty::NumPartitions
        | ClusterProperty::MinInsyncReplicas
        | ClusterProperty::GroupConsumerSessionTimeoutMs
        | ClusterProperty::GroupConsumerHeartbeatIntervalMs => int(Check::AtLeast(1)),
        ClusterProperty::MessageMaxBytes => int(Check::AtLeast(0)),
        ClusterProperty::DefaultReplicationFactor
        | ClusterProperty::OffsetMetadataMaxBytes
        | ClusterProperty::GroupInitialRebalanceDelayMs
        | ClusterProperty::GroupMinSessionTimeoutMs
        | ClusterProperty::GroupMaxSessionTimeoutMs => int(Check::Any),
        ClusterProperty::GroupConsumerAssignors => LIST,
        ClusterProperty::GroupConsumerMigrationPolicy => TEXT,
    }
}

/// The assignors that a list names, with what Kafka requires of the list in Kafka's words: an assignor at least, none
/// of them twice, and no element that is empty.
fn assignors_of(name: &str, read: &Value) -> Result<Vec<ConsumerAssignor>, String> {
    let empty: &[String] = &[];
    let names = match read {
        Value::List(names) => names.as_slice(),
        _ => empty,
    };
    if names.is_empty() {
        return Err(format!(
            "Configuration '{name}' must not be empty. Valid values include: any non-empty value"
        ));
    }
    let distinct: BTreeSet<&String> = names.iter().collect();
    if distinct.len() != names.len() {
        return Err(format!("Configuration '{name}' values must not be duplicated."));
    }
    if names.iter().any(String::is_empty) {
        return Err(format!("Configuration '{name}' values must not be empty."));
    }
    names
        .iter()
        .map(|word| {
            ConsumerAssignor::named(word)
                .ok_or_else(|| format!("`{name}` names the assignors `uniform` and `range`, and not {word:?}"))
        })
        .collect()
}

/// Writes the properties that the topic sets, by their names in Kafka: those that the World acts on, and then the
/// others that it keeps. A count of bytes or of replicas is a number, and every other value is its text.
impl Serialize for TopicConfigs {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let acted_on = [MAX_MESSAGE_BYTES, MIN_INSYNC_REPLICAS, MESSAGE_TIMESTAMP_TYPE];
        let written = |value: &str| match value.parse::<u64>() {
            Ok(number) if number.to_string() == value => Written::Number(number),
            _ => Written::Text(value.to_owned()),
        };
        let mut properties: Vec<(&str, Written)> = Vec::new();
        for acted_on in acted_on {
            if let Some((name, value)) = self.written().find(|(name, _)| *name == acted_on) {
                let value = if name == MESSAGE_TIMESTAMP_TYPE {
                    Written::Text(value.to_owned())
                } else {
                    written(value)
                };
                properties.push((name, value));
            }
        }
        for (name, value) in self.written().filter(|(name, _)| !acted_on.contains(name)) {
            properties.push((name, Written::Text(value.to_owned())));
        }
        let mut map = serializer.serialize_map(Some(properties.len()))?;
        for (name, value) in &properties {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

/// Reads the properties of a topic by their names in Kafka, with the checks of Kafka: every property of a topic of
/// Kafka reads, and a name that Kafka does not know or a value that Kafka does not take is an error.
impl<'de> Deserialize<'de> for TopicConfigs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Properties;

        impl<'de> Visitor<'de> for Properties {
            type Value = TopicConfigs;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of the properties of a topic, by their names in Kafka")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<TopicConfigs, A::Error> {
                let mut configs = TopicConfigs::default();
                while let Some((name, value)) = map.next_entry::<String, PropertyValue>()? {
                    configs.set(&name, &value.text()).map_err(de::Error::custom)?;
                }
                Ok(configs)
            }
        }

        deserializer.deserialize_map(Properties)
    }
}

/// The start of a world as its text: to the second or to the millisecond.
mod start_text {
    use gaslightmq_clock::UtcInstant;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "the signature that `serde(with)` asks for"
    )]
    pub(super) fn serialize<S: Serializer>(start: &UtcInstant, serializer: S) -> Result<S::Ok, S::Error> {
        start.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UtcInstant, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        super::instant_of(&text).map_err(serde::de::Error::custom)
    }
}
