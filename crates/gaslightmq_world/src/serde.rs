//! The written form of a world definition, as the file of a world holds it.
//!
//! The keys of a world come in the order of the table of the specification when GaslightMQ writes one:
//! `name`, `title`, `seed`, `start`, `brokers`, `configs`, `lists`, `topics` and `groups`.
//! A key that the tables do not have is a reading error, and so is a property that the broker does not act on.

use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_clock::UtcInstant;
use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::{Lists, Records, Seed};
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{self, SerializeMap, SerializeSeq, Serializer};
use serde::{Deserialize, Serialize};

use crate::config::{ClusterConfigs, ConsumerAssignor, MigrationPolicy, TimestampType, TopicConfigs};
use crate::definition::{Brokers, TopicDefinition, WorldDefinition};
use crate::name::{WorldName, WorldTitle};
use crate::start::{default_start, instant_of};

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

/// A value of a property, as a file writes it: a boolean, a number or text.
enum PropertyValue {
    Boolean(bool),
    Number(i128),
    Text(String),
}

impl PropertyValue {
    /// The value as Kafka writes it: text.
    fn text(&self) -> String {
        match self {
            Self::Boolean(boolean) => boolean.to_string(),
            Self::Number(number) => number.to_string(),
            Self::Text(text) => text.clone(),
        }
    }

    fn boolean(&self, name: &str) -> Result<bool, String> {
        match self {
            Self::Boolean(boolean) => Ok(*boolean),
            Self::Text(text) if text.eq_ignore_ascii_case("true") => Ok(true),
            Self::Text(text) if text.eq_ignore_ascii_case("false") => Ok(false),
            _ => Err(format!("`{name}` is `true` or `false`, and not {}", self.text())),
        }
    }

    fn whole(&self, name: &str) -> Result<u64, String> {
        let number = match self {
            Self::Number(number) => Some(*number),
            Self::Text(text) => text.trim().parse().ok(),
            Self::Boolean(_) => None,
        };
        number
            .and_then(|number| u64::try_from(number).ok())
            .ok_or_else(|| format!("`{name}` is a whole number of at least 0, and not {}", self.text()))
    }

    fn int(&self, name: &str) -> Result<u32, String> {
        let whole = self.whole(name)?;
        u32::try_from(whole)
            .ok()
            .filter(|int| i32::try_from(*int).is_ok())
            .ok_or_else(|| format!("`{name}` is at most {}, and not {whole}", i32::MAX))
    }

    fn at_least_one(&self, name: &str) -> Result<NonZeroU32, String> {
        NonZeroU32::new(self.int(name)?).ok_or_else(|| format!("`{name}` is at least 1"))
    }

    fn millis(&self, name: &str) -> Result<Duration, String> {
        self.int(name).map(|millis| Duration::from_millis(u64::from(millis)))
    }

    fn word(&self, name: &str) -> Result<String, String> {
        match self {
            Self::Text(text) => Ok(text.trim().to_owned()),
            _ => Err(format!("`{name}` is text, and not {}", self.text())),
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

            fn visit_str<E: de::Error>(self, text: &str) -> Result<PropertyValue, E> {
                Ok(PropertyValue::Text(text.to_owned()))
            }
        }

        deserializer.deserialize_any(AnyValue)
    }
}

const AUTO_CREATE_TOPICS_ENABLE: &str = "auto.create.topics.enable";
const NUM_PARTITIONS: &str = "num.partitions";
const DEFAULT_REPLICATION_FACTOR: &str = "default.replication.factor";
const MESSAGE_MAX_BYTES: &str = "message.max.bytes";
const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";
const GROUP_INITIAL_REBALANCE_DELAY_MS: &str = "group.initial.rebalance.delay.ms";
const GROUP_MIN_SESSION_TIMEOUT_MS: &str = "group.min.session.timeout.ms";
const GROUP_MAX_SESSION_TIMEOUT_MS: &str = "group.max.session.timeout.ms";
const GROUP_CONSUMER_SESSION_TIMEOUT_MS: &str = "group.consumer.session.timeout.ms";
const GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS: &str = "group.consumer.heartbeat.interval.ms";
const GROUP_CONSUMER_ASSIGNORS: &str = "group.consumer.assignors";
const GROUP_CONSUMER_MIGRATION_POLICY: &str = "group.consumer.migration.policy";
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
        let mut differs = |name: &'static str, differs: bool, value: Written| {
            if differs {
                properties.push((name, value));
            }
        };
        differs(
            AUTO_CREATE_TOPICS_ENABLE,
            self.auto_create_topics_enable != default.auto_create_topics_enable,
            Written::Boolean(self.auto_create_topics_enable),
        );
        differs(
            NUM_PARTITIONS,
            self.num_partitions != default.num_partitions,
            Written::Number(u64::from(self.num_partitions.value())),
        );
        differs(
            DEFAULT_REPLICATION_FACTOR,
            self.default_replication_factor != default.default_replication_factor,
            Written::Number(u64::from(self.default_replication_factor.get())),
        );
        differs(
            MESSAGE_MAX_BYTES,
            self.message_max_bytes != default.message_max_bytes,
            Written::Number(u64::from(self.message_max_bytes)),
        );
        differs(
            MIN_INSYNC_REPLICAS,
            self.min_insync_replicas != default.min_insync_replicas,
            Written::Number(u64::from(self.min_insync_replicas.get())),
        );
        differs(
            GROUP_INITIAL_REBALANCE_DELAY_MS,
            self.group_initial_rebalance_delay != default.group_initial_rebalance_delay,
            written_millis(self.group_initial_rebalance_delay),
        );
        differs(
            GROUP_MIN_SESSION_TIMEOUT_MS,
            self.group_min_session_timeout != default.group_min_session_timeout,
            written_millis(self.group_min_session_timeout),
        );
        differs(
            GROUP_MAX_SESSION_TIMEOUT_MS,
            self.group_max_session_timeout != default.group_max_session_timeout,
            written_millis(self.group_max_session_timeout),
        );
        differs(
            GROUP_CONSUMER_SESSION_TIMEOUT_MS,
            self.group_consumer_session_timeout != default.group_consumer_session_timeout,
            written_millis(self.group_consumer_session_timeout),
        );
        differs(
            GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS,
            self.group_consumer_heartbeat_interval != default.group_consumer_heartbeat_interval,
            written_millis(self.group_consumer_heartbeat_interval),
        );
        differs(
            GROUP_CONSUMER_MIGRATION_POLICY,
            self.group_consumer_migration_policy != default.group_consumer_migration_policy,
            Written::Text(self.group_consumer_migration_policy.name().to_owned()),
        );
        differs(
            GROUP_CONSUMER_ASSIGNORS,
            self.group_consumer_assignors != default.group_consumer_assignors,
            Written::Text(assignors_text(&self.group_consumer_assignors)),
        );
        let mut map = serializer.serialize_map(Some(properties.len()))?;
        for (name, value) in &properties {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

/// Reads the properties of the cluster by their names in Kafka. A property that the broker does not act on is an
/// error.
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

/// Sets the property of that name, or says what is wrong with it.
fn cluster_property(configs: &mut ClusterConfigs, name: &str, value: &PropertyValue) -> Result<(), String> {
    match name {
        AUTO_CREATE_TOPICS_ENABLE => configs.auto_create_topics_enable = value.boolean(name)?,
        NUM_PARTITIONS => {
            configs.num_partitions =
                PartitionCount::new(value.int(name)?).map_err(|error| format!("`{name}`: {error}"))?;
        }
        DEFAULT_REPLICATION_FACTOR => configs.default_replication_factor = value.at_least_one(name)?,
        MESSAGE_MAX_BYTES => configs.message_max_bytes = value.int(name)?,
        MIN_INSYNC_REPLICAS => configs.min_insync_replicas = value.at_least_one(name)?,
        GROUP_INITIAL_REBALANCE_DELAY_MS => configs.group_initial_rebalance_delay = value.millis(name)?,
        GROUP_MIN_SESSION_TIMEOUT_MS => configs.group_min_session_timeout = value.millis(name)?,
        GROUP_MAX_SESSION_TIMEOUT_MS => configs.group_max_session_timeout = value.millis(name)?,
        GROUP_CONSUMER_SESSION_TIMEOUT_MS => configs.group_consumer_session_timeout = value.millis(name)?,
        GROUP_CONSUMER_HEARTBEAT_INTERVAL_MS => configs.group_consumer_heartbeat_interval = value.millis(name)?,
        GROUP_CONSUMER_ASSIGNORS => {
            let text = value.word(name)?;
            let assignors = text
                .split(',')
                .map(str::trim)
                .map(|word| {
                    ConsumerAssignor::named(word)
                        .ok_or_else(|| format!("`{name}` names the assignors `uniform` and `range`, and not {word:?}"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            configs.group_consumer_assignors = assignors;
        }
        GROUP_CONSUMER_MIGRATION_POLICY => {
            let word = value.word(name)?;
            configs.group_consumer_migration_policy = MigrationPolicy::named(&word).ok_or_else(|| {
                format!("`{name}` is `disabled`, `upgrade`, `downgrade` or `bidirectional`, and not {word:?}")
            })?;
        }
        _ => {
            return Err(format!(
                "`{name}` is no property of the cluster that the broker acts on"
            ));
        }
    }
    Ok(())
}

/// The name that Kafka writes for a timestamp type.
fn timestamp_type(timestamp: TimestampType) -> &'static str {
    match timestamp {
        TimestampType::CreateTime => "CreateTime",
        TimestampType::LogAppendTime => "LogAppendTime",
    }
}

/// Writes the properties that the topic sets, by their names in Kafka.
///
/// A property that the broker keeps and does not act on cannot be written: a world could not read it.
impl Serialize for TopicConfigs {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(name) = self.others.keys().next() {
            return Err(ser::Error::custom(format!(
                "`{name}` is no property of a topic that the broker acts on, so a world cannot hold it"
            )));
        }
        let mut properties: Vec<(&str, Written)> = Vec::new();
        if let Some(bytes) = self.max_message_bytes {
            properties.push((MAX_MESSAGE_BYTES, Written::Number(u64::from(bytes))));
        }
        if let Some(replicas) = self.min_insync_replicas {
            properties.push((MIN_INSYNC_REPLICAS, Written::Number(u64::from(replicas.get()))));
        }
        if self.message_timestamp_type != TimestampType::default() {
            properties.push((
                MESSAGE_TIMESTAMP_TYPE,
                Written::Text(timestamp_type(self.message_timestamp_type).to_owned()),
            ));
        }
        let mut map = serializer.serialize_map(Some(properties.len()))?;
        for (name, value) in &properties {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

/// Reads the properties of a topic by their names in Kafka. A property that the broker does not act on is an
/// error.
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
                    topic_property(&mut configs, &name, &value).map_err(de::Error::custom)?;
                }
                Ok(configs)
            }
        }

        deserializer.deserialize_map(Properties)
    }
}

/// Sets the property of that name, or says what is wrong with it.
fn topic_property(configs: &mut TopicConfigs, name: &str, value: &PropertyValue) -> Result<(), String> {
    match name {
        MAX_MESSAGE_BYTES => configs.max_message_bytes = Some(value.int(name)?),
        MIN_INSYNC_REPLICAS => configs.min_insync_replicas = Some(value.at_least_one(name)?),
        MESSAGE_TIMESTAMP_TYPE => {
            configs.message_timestamp_type = match value.word(name)?.as_str() {
                "CreateTime" => TimestampType::CreateTime,
                "LogAppendTime" => TimestampType::LogAppendTime,
                other => {
                    return Err(format!(
                        "`{name}` is `CreateTime` or `LogAppendTime`, and not {other:?}"
                    ));
                }
            };
        }
        _ => return Err(format!("`{name}` is no property of a topic that the broker acts on")),
    }
    Ok(())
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
