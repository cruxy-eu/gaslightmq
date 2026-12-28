//! The properties of a simulated cluster and of its topics: Kafka's own, with Kafka's defaults.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_incident::PartitionCount;

use crate::number::{int_of, trimmed};
use crate::topic_property::{
    BrokerProperty, Definition, FLUSH_MS, LOG_MESSAGE_TIMESTAMP_TYPE, LONGEST_VALUE, MAX_COMPACTION_LAG_MS,
    MAX_MESSAGE_BYTES, MESSAGE_MAX_BYTES, MESSAGE_TIMESTAMP_TYPE, MIN_COMPACTION_LAG_MS, MIN_INSYNC_REPLICAS,
    REMOTE_STORAGE_ENABLE, RETENTION_MS, Refused, SEGMENT_JITTER_MS, SEGMENT_MS, TOPIC_PROPERTIES, Value,
    broker_property, definition, in_the_order_of_kafka,
};

/// The properties of the cluster, as a broker of Kafka has them.
///
/// Each field is a property of a broker of Kafka, with its name, its meaning, its unit and its default.
/// The cluster has a property only for behaviour that it has, and keeps what its brokers set for their topics.
/// [`Default`] gives every property its default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfigs {
    /// `auto.create.topics.enable`: whether a Metadata request that names a topic the World does not have creates it.
    pub auto_create_topics_enable: bool,
    /// `num.partitions`: how many partitions a topic gets when nobody says how many.
    pub num_partitions: PartitionCount,
    /// `default.replication.factor`: how many replicas a partition gets when nobody says how many.
    pub default_replication_factor: NonZeroU32,
    /// `message.max.bytes`: the largest batch of a topic that sets no `max.message.bytes`.
    pub message_max_bytes: u32,
    /// `min.insync.replicas`: the in-sync replicas that a Produce for all of them needs, in a topic that sets none.
    pub min_insync_replicas: NonZeroU32,
    /// `offset.metadata.max.bytes`: the most metadata that a group commits beside an offset.
    pub offset_metadata_max_bytes: u32,
    /// `group.initial.rebalance.delay.ms`: how long an empty group waits for more members before its first rebalance.
    pub group_initial_rebalance_delay: Duration,
    /// `group.min.session.timeout.ms`: the shortest session timeout of a member of the classic protocol.
    pub group_min_session_timeout: Duration,
    /// `group.max.session.timeout.ms`: the longest session timeout of a member of the classic protocol.
    pub group_max_session_timeout: Duration,
    /// `group.consumer.session.timeout.ms`: how long a member of the consumer protocol stays after its last heartbeat.
    pub group_consumer_session_timeout: Duration,
    /// `group.consumer.heartbeat.interval.ms`: how often a member of the consumer protocol sends a heartbeat.
    pub group_consumer_heartbeat_interval: Duration,
    /// `group.consumer.assignors`: the assignors that a member of the consumer protocol may ask for.
    /// The first one assigns the partitions of a group whose members ask for none.
    pub group_consumer_assignors: Vec<ConsumerAssignor>,
    /// `group.consumer.migration.policy`: whether a group with members of one protocol takes a member of the other
    /// and migrates. A group without members takes a member of either protocol, whatever the policy.
    pub group_consumer_migration_policy: MigrationPolicy,
    /// What the brokers set for the topics that set nothing themselves: `log.retention.ms`, `log.cleanup.policy` and
    /// the other properties of a broker that a topic takes a property from.
    pub topic_defaults: TopicDefaults,
    /// The properties above that the brokers set to the value that is their default anyway.
    ///
    /// Kafka tells a property that a broker sets from one that nobody set, whatever its value.
    /// A property with another value than its default is set, and so is one that this holds.
    pub set_to_default: BTreeSet<ClusterProperty>,
}

impl Default for ClusterConfigs {
    fn default() -> Self {
        Self {
            auto_create_topics_enable: true,
            num_partitions: PartitionCount::ONE,
            default_replication_factor: NonZeroU32::MIN,
            message_max_bytes: 1_048_588,
            min_insync_replicas: NonZeroU32::MIN,
            offset_metadata_max_bytes: 4096,
            group_initial_rebalance_delay: Duration::from_secs(3),
            group_min_session_timeout: Duration::from_secs(6),
            group_max_session_timeout: Duration::from_mins(30),
            group_consumer_session_timeout: Duration::from_secs(45),
            group_consumer_heartbeat_interval: Duration::from_secs(5),
            group_consumer_assignors: vec![ConsumerAssignor::Uniform, ConsumerAssignor::Range],
            group_consumer_migration_policy: MigrationPolicy::Bidirectional,
            topic_defaults: TopicDefaults::default(),
            set_to_default: BTreeSet::new(),
        }
    }
}

impl ClusterConfigs {
    /// What the brokers set for the property of a broker of that name, as their configuration writes it.
    /// `None` for a property that they leave at its default, and for one that no topic takes a property from.
    fn set_for_topics(&self, name: &str) -> Option<String> {
        let default = Self::default();
        match name {
            MESSAGE_MAX_BYTES => (self.message_max_bytes != default.message_max_bytes
                || self.set_to_default.contains(&ClusterProperty::MessageMaxBytes))
            .then(|| self.message_max_bytes.to_string()),
            MIN_INSYNC_REPLICAS => (self.min_insync_replicas != default.min_insync_replicas
                || self.set_to_default.contains(&ClusterProperty::MinInsyncReplicas))
            .then(|| self.min_insync_replicas.to_string()),
            _ => self.topic_defaults.written.get(name).cloned(),
        }
    }

    /// The first of the properties of a broker that the brokers set, with what they set it to.
    fn first_set_for_topics(&self, properties: &'static [BrokerProperty]) -> Option<(&'static BrokerProperty, String)> {
        properties
            .iter()
            .find_map(|property| Some((property, self.set_for_topics(property.name)?)))
    }

    /// The value that a topic without the property takes from the brokers, as a broker of Kafka works it out from
    /// its own properties. `None` when the brokers set none of them.
    fn value_for_topics(&self, definition: &Definition) -> Option<Value> {
        let (property, set) = self.first_set_for_topics(definition.of_brokers)?;
        let read = property.kind.read(property.name, &set).ok()?;
        let value = match (property.unit.millis(), read.whole()) {
            (Some(millis), Some(count)) => Value::Long(count.saturating_mul(millis)),
            _ => read,
        };
        // A broker that retains for less than no time retains for ever, which Kafka writes as -1.
        let retains_for_ever = definition.name == RETENTION_MS && value.whole().is_some_and(|millis| millis < 0);
        Some(if retains_for_ever { Value::Long(FOR_EVER) } else { value })
    }

    /// The properties of a broker that a topic takes the property from, each with its value and where that comes
    /// from, as `DescribeConfigs` of Kafka lists them: what the cluster sets for every broker, what the brokers set
    /// themselves, and the defaults.
    fn synonyms_for_topics(&self, definition: &Definition) -> Vec<PropertySynonym> {
        let properties = definition.of_brokers;
        let of_the_cluster = properties
            .iter()
            .filter(|property| property.name == MIN_INSYNC_REPLICAS)
            .map(|property| PropertySynonym {
                name: property.name,
                value: self.min_insync_replicas.to_string(),
                source: ConfigSource::Cluster,
            });
        let of_the_brokers = properties.iter().filter_map(|property| {
            Some(PropertySynonym {
                name: property.name,
                value: self.set_for_topics(property.name)?,
                source: ConfigSource::Brokers,
            })
        });
        let defaults = properties.iter().filter_map(|property| {
            Some(PropertySynonym {
                name: property.name,
                value: property.default?.to_owned(),
                source: ConfigSource::Default,
            })
        });
        // Kafka lists nothing before the property that counts first. So a topic whose brokers set only a property
        // that counts later, as `log.retention.hours` does, has no synonym at all.
        let first = properties.first().map(|property| property.name);
        of_the_cluster
            .chain(of_the_brokers)
            .chain(defaults)
            .skip_while(|synonym| Some(synonym.name) != first)
            .collect()
    }
}

/// `retention.ms` of a topic that keeps its records for ever.
const FOR_EVER: i64 = -1;

/// A property of the cluster that [`ClusterConfigs`] has a field for, as Kafka names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ClusterProperty {
    /// `auto.create.topics.enable`.
    AutoCreateTopicsEnable,
    /// `num.partitions`.
    NumPartitions,
    /// `default.replication.factor`.
    DefaultReplicationFactor,
    /// `message.max.bytes`.
    MessageMaxBytes,
    /// `min.insync.replicas`.
    MinInsyncReplicas,
    /// `offset.metadata.max.bytes`.
    OffsetMetadataMaxBytes,
    /// `group.initial.rebalance.delay.ms`.
    GroupInitialRebalanceDelayMs,
    /// `group.min.session.timeout.ms`.
    GroupMinSessionTimeoutMs,
    /// `group.max.session.timeout.ms`.
    GroupMaxSessionTimeoutMs,
    /// `group.consumer.session.timeout.ms`.
    GroupConsumerSessionTimeoutMs,
    /// `group.consumer.heartbeat.interval.ms`.
    GroupConsumerHeartbeatIntervalMs,
    /// `group.consumer.assignors`.
    GroupConsumerAssignors,
    /// `group.consumer.migration.policy`.
    GroupConsumerMigrationPolicy,
}

impl ClusterProperty {
    /// Every property that [`ClusterConfigs`] has a field for.
    pub const ALL: [ClusterProperty; 13] = [
        ClusterProperty::AutoCreateTopicsEnable,
        ClusterProperty::NumPartitions,
        ClusterProperty::DefaultReplicationFactor,
        ClusterProperty::MessageMaxBytes,
        ClusterProperty::MinInsyncReplicas,
        ClusterProperty::OffsetMetadataMaxBytes,
        ClusterProperty::GroupInitialRebalanceDelayMs,
        ClusterProperty::GroupMinSessionTimeoutMs,
        ClusterProperty::GroupMaxSessionTimeoutMs,
        ClusterProperty::GroupConsumerSessionTimeoutMs,
        ClusterProperty::GroupConsumerHeartbeatIntervalMs,
        ClusterProperty::GroupConsumerAssignors,
        ClusterProperty::GroupConsumerMigrationPolicy,
    ];

    /// The name of the property, as Kafka writes it.
    pub fn name(self) -> &'static str {
        match self {
            Self::AutoCreateTopicsEnable => "auto.create.topics.enable",
            Self::NumPartitions => "num.partitions",
            Self::DefaultReplicationFactor => "default.replication.factor",
            Self::MessageMaxBytes => MESSAGE_MAX_BYTES,
            Self::MinInsyncReplicas => MIN_INSYNC_REPLICAS,
            Self::OffsetMetadataMaxBytes => "offset.metadata.max.bytes",
            Self::GroupInitialRebalanceDelayMs => "group.initial.rebalance.delay.ms",
            Self::GroupMinSessionTimeoutMs => "group.min.session.timeout.ms",
            Self::GroupMaxSessionTimeoutMs => "group.max.session.timeout.ms",
            Self::GroupConsumerSessionTimeoutMs => "group.consumer.session.timeout.ms",
            Self::GroupConsumerHeartbeatIntervalMs => "group.consumer.heartbeat.interval.ms",
            Self::GroupConsumerAssignors => "group.consumer.assignors",
            Self::GroupConsumerMigrationPolicy => "group.consumer.migration.policy",
        }
    }

    /// The property that Kafka writes as `name`, if [`ClusterConfigs`] has a field for it.
    pub fn named(name: &str) -> Option<ClusterProperty> {
        Self::ALL.into_iter().find(|property| property.name() == name)
    }
}

/// What the brokers of a cluster set for the topics that set nothing themselves: the properties of a broker of
/// Kafka 4.4 that a topic takes a property from, such as `log.retention.ms` for `retention.ms`.
///
/// The World keeps and shows them, and acts on `log.message.timestamp.type`.
/// `message.max.bytes` and `min.insync.replicas` are properties of [`ClusterConfigs`] itself, and none of these.
/// [`Default`] sets none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicDefaults {
    /// What the brokers set, by name, each value as their configuration writes it.
    written: BTreeMap<&'static str, String>,
}

impl TopicDefaults {
    /// Sets the property of a broker of that name to `value`, as Kafka writes the value, with the checks of Kafka for
    /// one property.
    ///
    /// ```
    /// use gaslightmq_world::{TopicDefaults, TopicDefaultsError};
    ///
    /// let mut defaults = TopicDefaults::default();
    /// defaults.set("log.retention.ms", "-1")?;
    /// assert_eq!(defaults.written().collect::<Vec<_>>(), [("log.retention.ms", "-1")]);
    /// assert_eq!(
    ///     defaults.set("log.roll.hours", "0").map_err(|error| error.to_string()),
    ///     Err("Invalid value 0 for configuration log.roll.hours: Value must be at least 1".to_owned()),
    /// );
    /// # Ok::<(), TopicDefaultsError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`TopicDefaultsError::UnknownName`] for a name that is no such property, and the other variants for a value
    /// that Kafka does not take. Nothing changes then. What a broker of Kafka requires of its properties together
    /// when it starts is not checked here: a World checks it when it starts, with every property set.
    pub fn set(&mut self, name: &str, value: &str) -> Result<(), TopicDefaultsError> {
        let property = broker_property(name)
            .filter(|property| ![MESSAGE_MAX_BYTES, MIN_INSYNC_REPLICAS].contains(&property.name))
            .ok_or_else(|| TopicDefaultsError::UnknownName { name: name.to_owned() })?;
        property
            .kind
            .read(property.name, value)
            .map_err(|refused| match refused {
                Refused::Invalid { value, reason } => TopicDefaultsError::InvalidValue {
                    name: name.to_owned(),
                    value,
                    reason,
                },
                Refused::EmptyElement => TopicDefaultsError::EmptyListElement { name: name.to_owned() },
            })?;
        self.written.insert(property.name, value.to_owned());
        Ok(())
    }

    /// The value that a topic takes for its property `of_a_topic` from what the brokers set, in the unit of the
    /// topic. `None` when they set nothing that it takes the property from.
    fn taken(&self, of_a_topic: &str) -> Option<i64> {
        let (property, set) = definition(of_a_topic)?
            .of_brokers
            .iter()
            .find_map(|property| Some((property, self.written.get(property.name)?)))?;
        let count = property.kind.read(property.name, set).ok()?.whole()?;
        Some(
            property
                .unit
                .millis()
                .map_or(count, |millis| count.saturating_mul(millis)),
        )
    }

    /// The value that a topic takes for its property `of_a_topic` from the brokers: what they set, or else the
    /// default of Kafka. `None` for a property without a default that the brokers do not set.
    fn taken_or_default(&self, of_a_topic: &str) -> Option<i64> {
        self.taken(of_a_topic).or_else(|| {
            let definition = definition(of_a_topic)?;
            definition.kind.read(definition.name, definition.default?).ok()?.whole()
        })
    }

    /// What a broker of Kafka 4.4 requires when it starts, of the values that its topics take from its properties.
    ///
    /// Kafka reads every property first, and requires each thing of the value that counts: of `log.retention.hours`
    /// only when the brokers set neither `log.retention.ms` nor `log.retention.minutes`, in whatever order they
    /// were set.
    pub(crate) fn check_start(&self) -> Result<(), TopicDefaultsStartError> {
        if self.taken(SEGMENT_MS).is_some_and(|millis| millis < 1) {
            return Err(TopicDefaultsStartError::RollsTooSoon);
        }
        if self.taken(SEGMENT_JITTER_MS).is_some_and(|millis| millis < 0) {
            return Err(TopicDefaultsStartError::NegativeRollJitter);
        }
        // Less than no time is for ever, and no time at all is nothing that Kafka takes.
        if self.taken(RETENTION_MS) == Some(0) {
            return Err(TopicDefaultsStartError::NoRetention);
        }
        // Kafka checks the two lags against each other as those of a topic, just before it builds the properties
        // that a topic has by default. Each of them is what the brokers set, or else its default.
        if let (Some(min), Some(max)) = (
            self.taken_or_default(MIN_COMPACTION_LAG_MS),
            self.taken_or_default(MAX_COMPACTION_LAG_MS),
        ) && min > max
        {
            return Err(TopicDefaultsStartError::CompactionLags { min, max });
        }
        // Kafka checks the interval as the `flush.ms` of a topic, when it builds the properties that a topic has
        // by default.
        if let Some(millis) = self.taken(FLUSH_MS)
            && millis < 0
        {
            return Err(TopicDefaultsStartError::NegativeFlushInterval { millis });
        }
        Ok(())
    }

    /// What the brokers set, in the order of the names: each property with its value as it was written.
    pub fn written(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.written.iter().map(|(name, value)| (*name, value.as_str()))
    }

    /// What the brokers set, in the order of the names: each property with its value as Kafka read it, which is how a
    /// broker of Kafka shows the value of its own property. `007` is `7`, and `TRUE` is `true`.
    ///
    /// ```
    /// use gaslightmq_world::{TopicDefaults, TopicDefaultsError};
    ///
    /// let mut defaults = TopicDefaults::default();
    /// defaults.set("log.retention.ms", "+0060000")?;
    /// assert_eq!(defaults.written().collect::<Vec<_>>(), [("log.retention.ms", "+0060000")]);
    /// assert_eq!(defaults.read().collect::<Vec<_>>(), [("log.retention.ms", "60000".to_owned())]);
    /// # Ok::<(), TopicDefaultsError>(())
    /// ```
    pub fn read(&self) -> impl Iterator<Item = (&'static str, String)> {
        self.written.iter().map(|(name, written)| {
            let read = broker_property(name)
                .and_then(|property| property.kind.read(property.name, written).ok())
                .map_or_else(|| written.clone(), |value| value.written());
            (*name, read)
        })
    }

    /// `log.message.timestamp.type`: whose timestamps the records of a topic keep that does not say so itself.
    fn message_timestamp_type(&self) -> TimestampType {
        self.written
            .get(LOG_MESSAGE_TIMESTAMP_TYPE)
            .and_then(|written| TimestampType::named(trimmed(written)))
            .unwrap_or_default()
    }
}

/// Why the brokers cannot set a property for their topics, in the words of Kafka.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicDefaultsError {
    /// No topic takes a property from a property of a broker of that name.
    #[error("{name} is no property of a broker that a topic takes a property from")]
    UnknownName { name: String },
    /// Kafka does not take that value for the property. `reason` says why, as Kafka says it.
    #[error("Invalid value {value} for configuration {name}: {reason}")]
    InvalidValue {
        name: String,
        value: String,
        reason: String,
    },
    /// The value is a list with an element that is empty, as `delete,,compact` has one.
    #[error("Configuration '{name}' values must not be empty.")]
    EmptyListElement { name: String },
}

/// Why no broker of Kafka starts with what the brokers set for their topics, in the words of Kafka.
///
/// Kafka requires each thing of the value that counts, and names the property of milliseconds also where the value
/// comes from the hours or the minutes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicDefaultsStartError {
    /// A segment would roll after less than a millisecond: `log.roll.ms` is below 1.
    #[error("requirement failed: log.roll.ms must be greater than or equal to 1")]
    RollsTooSoon,
    /// `log.roll.jitter.ms` is below 0.
    #[error("requirement failed: log.roll.jitter.ms must be greater than or equal to 0")]
    NegativeRollJitter,
    /// The brokers keep a record for no time at all: `log.retention.ms` is 0, or the minutes or the hours that
    /// count in its place.
    #[error("requirement failed: log.retention.ms must be unlimited (-1) or, greater than or equal to 1")]
    NoRetention,
    /// A record would have to stay uncompacted for longer than it may: `log.cleaner.min.compaction.lag.ms` is above
    /// `log.cleaner.max.compaction.lag.ms`. Kafka names the properties of the topic.
    #[error("conflict topic config setting min.compaction.lag.ms ({min}) > max.compaction.lag.ms ({max})")]
    CompactionLags { min: i64, max: i64 },
    /// A topic would flush after less than no time: `log.flush.interval.ms` is below 0, or
    /// `log.flush.scheduler.interval.ms` that counts in its place. Kafka names the property of the topic.
    #[error("Invalid value {millis} for configuration flush.ms: Value must be at least 0")]
    NegativeFlushInterval { millis: i64 },
}

/// An assignor that a broker of Kafka has built in for the consumer protocol, as `group.consumer.assignors` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConsumerAssignor {
    /// `uniform`: every member gets as many partitions as the others, give or take one,
    /// and keeps as many of those it had as it can.
    Uniform,
    /// `range`: each member gets a range of the partitions of each topic that it subscribes to,
    /// and keeps as many of those it had as it can.
    Range,
}

impl ConsumerAssignor {
    /// Every assignor that Kafka has built in.
    pub const ALL: [ConsumerAssignor; 2] = [ConsumerAssignor::Uniform, ConsumerAssignor::Range];

    /// The name of the assignor, as a member asks for it and as `group.consumer.assignors` lists it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Uniform => "uniform",
            Self::Range => "range",
        }
    }

    /// The assignor that Kafka has built in under `name`, if there is one.
    pub fn named(name: &str) -> Option<ConsumerAssignor> {
        Self::ALL.into_iter().find(|assignor| assignor.name() == name)
    }
}

/// `group.consumer.migration.policy`: which way a group with members migrates between the protocols, as Kafka names
/// the values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MigrationPolicy {
    /// `disabled`: a group with members refuses a member of the other protocol, and never migrates.
    Disabled,
    /// `upgrade`: a group of the classic protocol becomes a group of the consumer protocol when a member of the
    /// consumer protocol joins it.
    Upgrade,
    /// `downgrade`: a group of the consumer protocol becomes a group of the classic protocol when its last member of
    /// the consumer protocol leaves.
    Downgrade,
    /// `bidirectional`: both.
    Bidirectional,
}

impl MigrationPolicy {
    /// Every value of the property.
    pub const ALL: [MigrationPolicy; 4] = [
        MigrationPolicy::Disabled,
        MigrationPolicy::Upgrade,
        MigrationPolicy::Downgrade,
        MigrationPolicy::Bidirectional,
    ];

    /// The value as Kafka writes it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Upgrade => "upgrade",
            Self::Downgrade => "downgrade",
            Self::Bidirectional => "bidirectional",
        }
    }

    /// The value that Kafka writes as `name`, in any case, if there is one.
    pub fn named(name: &str) -> Option<MigrationPolicy> {
        Self::ALL
            .into_iter()
            .find(|policy| policy.name().eq_ignore_ascii_case(name))
    }

    /// Whether a group of the classic protocol with members becomes a group of the consumer protocol.
    pub fn upgrades(self) -> bool {
        matches!(self, Self::Upgrade | Self::Bidirectional)
    }

    /// Whether a group of the consumer protocol whose last member of that protocol leaves becomes classic.
    pub fn downgrades(self) -> bool {
        matches!(self, Self::Downgrade | Self::Bidirectional)
    }
}

/// The properties that a topic sets itself: every other one it takes from the brokers of the cluster, or from the
/// default of Kafka.
///
/// A topic takes every property of a topic of Kafka 4.4, with the values that Kafka takes for it.
/// The World acts on `max.message.bytes`, `min.insync.replicas` and `message.timestamp.type`, and keeps the others
/// to show them. [`Default`] sets none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicConfigs {
    /// What the topic sets, by name, each value as whoever set it wrote it.
    written: BTreeMap<&'static str, String>,
    /// The properties that the World acts on, as Kafka reads what the topic sets.
    max_message_bytes: Option<u32>,
    min_insync_replicas: Option<NonZeroU32>,
    message_timestamp_type: Option<TimestampType>,
}

impl TopicConfigs {
    /// The properties of a new topic that sets each name of `written` to its value, with the checks of Kafka 4.4 in
    /// the order of Kafka: the lengths of the values, the names, each value, and then what the values say together
    /// with those of the `cluster`. The last value of a name counts.
    ///
    /// ```
    /// use gaslightmq_world::{ClusterConfigs, NewTopicConfigsError, TopicConfigs, TopicConfigsConflict};
    ///
    /// let cluster = ClusterConfigs::default();
    /// let configs = TopicConfigs::of([("cleanup.policy", "compact"), ("max.message.bytes", "4096")], &cluster)?;
    /// assert_eq!(configs.max_message_bytes(&cluster), 4096);
    /// assert_eq!(
    ///     TopicConfigs::of([("min.compaction.lag.ms", "9"), ("max.compaction.lag.ms", "3")], &cluster),
    ///     Err(NewTopicConfigsError::Conflict {
    ///         error: TopicConfigsConflict::CompactionLags { min: 9, max: 3 },
    ///     }),
    /// );
    /// # Ok::<(), NewTopicConfigsError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// The first thing that Kafka refuses: [`NewTopicConfigsError::Property`] for a property that it does not take,
    /// and [`NewTopicConfigsError::Conflict`] for properties that do not go together, or not with the cluster.
    pub fn of<'a>(
        written: impl IntoIterator<Item = (&'a str, &'a str)>,
        cluster: &ClusterConfigs,
    ) -> Result<Self, NewTopicConfigsError> {
        let property = |error: TopicConfigError| NewTopicConfigsError::Property { error };
        let mut names = Vec::new();
        let mut values = BTreeMap::new();
        for (name, value) in written {
            if values.insert(name, value).is_none() {
                names.push(name);
            }
        }
        if values.values().any(|value| is_too_long(value)) {
            return Err(property(TopicConfigError::ValueTooLong));
        }
        if let Some(unknown) = in_the_order_of_kafka(&names)
            .into_iter()
            .find(|name| definition(name).is_none())
        {
            return Err(property(TopicConfigError::UnknownName {
                name: unknown.to_owned(),
            }));
        }
        let mut configs = Self::default();
        for definition in &TOPIC_PROPERTIES {
            if let Some(value) = values.get(definition.name) {
                configs.set(definition.name, value).map_err(property)?;
            }
        }
        configs
            .check_in(cluster)
            .map_err(|error| NewTopicConfigsError::Conflict { error })?;
        Ok(configs)
    }

    /// Sets the property of that name to `value`, as Kafka writes the value, with the checks of Kafka 4.4 for one
    /// property.
    ///
    /// ```
    /// use gaslightmq_world::{TopicConfigError, TopicConfigs};
    ///
    /// let mut configs = TopicConfigs::default();
    /// configs.set("cleanup.policy", "compact")?;
    /// assert_eq!(configs.written().collect::<Vec<_>>(), [("cleanup.policy", "compact")]);
    /// assert_eq!(
    ///     configs.set("retention.ms", "soon").map_err(|error| error.to_string()),
    ///     Err("Invalid value soon for configuration retention.ms: Not a number of type LONG".to_owned()),
    /// );
    /// # Ok::<(), TopicConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`TopicConfigError::UnknownName`] for a name that a topic of Kafka does not have, and another variant for a
    /// value that Kafka does not take. Nothing changes then. What the properties say together is not checked here:
    /// [`of`](Self::of) checks it for a new topic, and a World when it starts.
    pub fn set(&mut self, name: &str, value: &str) -> Result<(), TopicConfigError> {
        let definition = definition(name).ok_or_else(|| TopicConfigError::UnknownName { name: name.to_owned() })?;
        if is_too_long(value) {
            return Err(TopicConfigError::ValueTooLong);
        }
        let read = definition
            .kind
            .read(definition.name, value)
            .map_err(|refused| match refused {
                Refused::Invalid { value, reason } => TopicConfigError::InvalidValue {
                    name: name.to_owned(),
                    value,
                    reason,
                },
                Refused::EmptyElement => TopicConfigError::EmptyListElement { name: name.to_owned() },
            })?;
        match (definition.name, &read) {
            (MAX_MESSAGE_BYTES, Value::Int(bytes)) => self.max_message_bytes = u32::try_from(*bytes).ok(),
            (MIN_INSYNC_REPLICAS, Value::Int(replicas)) => {
                self.min_insync_replicas = u32::try_from(*replicas).ok().and_then(NonZeroU32::new);
            }
            (MESSAGE_TIMESTAMP_TYPE, Value::Text(word)) => self.message_timestamp_type = TimestampType::named(word),
            _ => {}
        }
        self.written.insert(definition.name, value.to_owned());
        Ok(())
    }

    /// These properties, and the property of that name set to `value`: [`set`](Self::set), for a chain of calls.
    ///
    /// # Errors
    ///
    /// As [`set`](Self::set).
    pub fn with(mut self, name: &str, value: &str) -> Result<Self, TopicConfigError> {
        self.set(name, value)?;
        Ok(self)
    }

    /// What the topic sets, in the order of the names: each property with its value as it was written.
    pub fn written(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.written.iter().map(|(name, value)| (*name, value.as_str()))
    }

    /// `max.message.bytes`: the largest batch that the topic takes, from its own property or from
    /// `message.max.bytes` of the cluster.
    pub fn max_message_bytes(&self, cluster: &ClusterConfigs) -> u32 {
        self.max_message_bytes.unwrap_or(cluster.message_max_bytes)
    }

    /// `min.insync.replicas`: the in-sync replicas that a Produce for all of them needs, from the topic or from the
    /// cluster.
    pub fn min_insync_replicas(&self, cluster: &ClusterConfigs) -> NonZeroU32 {
        self.min_insync_replicas.unwrap_or(cluster.min_insync_replicas)
    }

    /// `message.timestamp.type`: whose timestamps a record keeps, from the topic or from
    /// `log.message.timestamp.type` of the brokers.
    pub fn message_timestamp_type(&self, cluster: &ClusterConfigs) -> TimestampType {
        self.message_timestamp_type
            .unwrap_or_else(|| cluster.topic_defaults.message_timestamp_type())
    }

    /// Every property of the topic as `DescribeConfigs` of Kafka 4.4 describes it, in the order of the names.
    ///
    /// A property that the topic sets has the value that Kafka read, written again: `TRUE` is `true`, and `007`
    /// is `7`. Every other one has what the brokers of the `cluster` give it, or the default of Kafka.
    /// A property that Kafka keeps to itself, as `internal.segment.bytes`, is there only for a topic that sets it.
    pub fn described(&self, cluster: &ClusterConfigs) -> Vec<TopicProperty> {
        let mut properties: Vec<TopicProperty> = TOPIC_PROPERTIES
            .iter()
            .filter_map(|definition| self.described_one(definition, cluster))
            .collect();
        properties.sort_by_key(|property| property.name);
        properties
    }

    fn described_one(&self, definition: &Definition, cluster: &ClusterConfigs) -> Option<TopicProperty> {
        let own = self.written.get(definition.name);
        let described = |value: String, source: ConfigSource, synonyms: Vec<PropertySynonym>| TopicProperty {
            name: definition.name,
            config_type: definition.kind.config_type,
            documentation: definition.documentation,
            value,
            source,
            synonyms,
        };
        if definition.internal {
            // Kafka shows such a property as the topic wrote it, and not as it read it.
            let own = own?;
            let synonym = PropertySynonym {
                name: definition.name,
                value: own.clone(),
                source: ConfigSource::Topic,
            };
            return Some(described(own.clone(), ConfigSource::Topic, vec![synonym]));
        }
        let value = self.value(definition, cluster)?.written();
        let mut synonyms = cluster.synonyms_for_topics(definition);
        if own.is_some() {
            let synonym = PropertySynonym {
                name: definition.name,
                value: value.clone(),
                source: ConfigSource::Topic,
            };
            synonyms.insert(0, synonym);
        }
        let source = synonyms.first().map_or(ConfigSource::Default, |synonym| synonym.source);
        Some(described(value, source, synonyms))
    }

    /// Every property of the topic as the answer of Kafka 4.4 to `CreateTopics` tells it, in the order of the names.
    ///
    /// The controller of Kafka answers there, and it tells a property otherwise than a broker describes it: a value
    /// that the topic or a broker sets is there as it was written, and a property that nobody sets has the default
    /// of a topic, whatever the default of a broker would make of it.
    pub fn at_creation(&self, cluster: &ClusterConfigs) -> Vec<CreatedTopicProperty> {
        let mut properties: Vec<CreatedTopicProperty> = TOPIC_PROPERTIES
            .iter()
            .filter_map(|definition| self.at_creation_one(definition, cluster))
            .collect();
        properties.sort_by_key(|property| property.name);
        properties
    }

    fn at_creation_one(&self, definition: &Definition, cluster: &ClusterConfigs) -> Option<CreatedTopicProperty> {
        let created = |value: String, source: ConfigSource| CreatedTopicProperty {
            name: definition.name,
            value,
            source,
        };
        if let Some(own) = self.written.get(definition.name) {
            return Some(created(own.clone(), ConfigSource::Topic));
        }
        if definition.internal {
            return None;
        }
        if definition.name == MIN_INSYNC_REPLICAS {
            return Some(created(cluster.min_insync_replicas.to_string(), ConfigSource::Cluster));
        }
        if let Some((property, set)) = cluster.first_set_for_topics(definition.of_brokers) {
            let value = match property.unit.millis() {
                // The controller counts a number that it cannot read as 0.
                Some(millis) => i64::from(int_of(trimmed(&set)).unwrap_or(0))
                    .saturating_mul(millis)
                    .to_string(),
                None => set,
            };
            return Some(created(value, ConfigSource::Brokers));
        }
        Some(created(definition.default?.to_owned(), ConfigSource::Default))
    }

    /// The value of the property as a broker of Kafka reads it: what the topic sets, else what the brokers give it,
    /// else the default.
    fn value(&self, definition: &Definition, cluster: &ClusterConfigs) -> Option<Value> {
        let read = |written: &str| definition.kind.read(definition.name, written).ok();
        match self.written.get(definition.name) {
            Some(own) => read(own),
            None => cluster
                .value_for_topics(definition)
                .or_else(|| definition.default.and_then(read)),
        }
    }

    /// What Kafka checks when it has read every value: the properties against each other, with those that the
    /// topic takes from the brokers, and against what the cluster can do.
    pub(crate) fn check_in(&self, cluster: &ClusterConfigs) -> Result<(), TopicConfigsConflict> {
        let value = |name: &str| definition(name).and_then(|definition| self.value(definition, cluster));
        let whole = |name: &str| value(name).and_then(|value| value.whole());
        if let (Some(min), Some(max)) = (whole(MIN_COMPACTION_LAG_MS), whole(MAX_COMPACTION_LAG_MS))
            && min > max
        {
            return Err(TopicConfigsConflict::CompactionLags { min, max });
        }
        // A simulated cluster has no tiered storage: Kafka's `remote.log.storage.system.enable` is `false`.
        if value(REMOTE_STORAGE_ENABLE) == Some(Value::Boolean(true)) {
            return Err(TopicConfigsConflict::NoTieredStorage);
        }
        Ok(())
    }
}

/// Whether Kafka stores no value that long. It counts the units of UTF-16, as Java does.
fn is_too_long(value: &str) -> bool {
    value.encode_utf16().count() > LONGEST_VALUE
}

/// Why a topic cannot set a property, in the words of Kafka.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicConfigError {
    /// A topic of Kafka has no property of that name.
    #[error("Unknown topic config name: {name}")]
    UnknownName { name: String },
    /// Kafka does not take that value for the property. `reason` says why, as Kafka says it, and `value` is what
    /// Kafka shows of the value: what was written when it does not read, and what Kafka read otherwise.
    #[error("Invalid value {value} for configuration {name}: {reason}")]
    InvalidValue {
        name: String,
        value: String,
        reason: String,
    },
    /// The value is a list with an element that is empty, as `delete,,compact` has one.
    #[error("Configuration '{name}' values must not be empty.")]
    EmptyListElement { name: String },
    /// The value is longer than Kafka stores.
    #[error(
        "The configuration value cannot be added because it exceeds the maximum value size of {LONGEST_VALUE} bytes."
    )]
    ValueTooLong,
}

/// Why the properties of a topic do not go together, or not with those of its cluster, in the words of Kafka: what
/// Kafka refuses a new topic for when it has read every value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicConfigsConflict {
    /// A record would have to stay uncompacted for longer than it may: `min.compaction.lag.ms` is above
    /// `max.compaction.lag.ms`, of the topic or of the brokers.
    #[error("conflict topic config setting min.compaction.lag.ms ({min}) > max.compaction.lag.ms ({max})")]
    CompactionLags { min: i64, max: i64 },
    /// The topic sets `remote.storage.enable`, and a simulated cluster has no tiered storage.
    #[error(
        "Tiered Storage functionality is disabled in the broker. Topic cannot be configured with remote log storage."
    )]
    NoTieredStorage,
}

/// Why a new topic cannot have the properties that it sets, in the words of Kafka.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NewTopicConfigsError {
    /// Kafka does not take one of the properties.
    #[error("{error}")]
    Property { error: TopicConfigError },
    /// Kafka takes each property, and they do not go together, or not with those of the cluster.
    #[error("{error}")]
    Conflict { error: TopicConfigsConflict },
}

/// Where the value of a property comes from, as Kafka tells the origins apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConfigSource {
    /// The topic sets it: Kafka's `DYNAMIC_TOPIC_CONFIG`.
    Topic,
    /// The cluster sets it for every broker, while it runs: `DYNAMIC_DEFAULT_BROKER_CONFIG`.
    /// A cluster of Kafka 4.4 sets its `min.insync.replicas` so, when it starts for the first time.
    Cluster,
    /// The brokers set it in their own configuration: `STATIC_BROKER_CONFIG`.
    Brokers,
    /// Nobody sets it: `DEFAULT_CONFIG`.
    Default,
}

/// One property of a topic, as `DescribeConfigs` of Kafka describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicProperty {
    /// The name of the property, as Kafka writes it.
    pub name: &'static str,
    /// The type of its value.
    pub config_type: ConfigType,
    /// What Kafka says about the property, word for word.
    pub documentation: &'static str,
    /// Its value, as Kafka writes it.
    pub value: String,
    /// Where the value comes from.
    pub source: ConfigSource,
    /// The property itself when the topic sets it, and the properties of a broker that it falls back to, the one
    /// that counts first.
    pub synonyms: Vec<PropertySynonym>,
}

/// A property that the value of a property of a topic comes from or would come from: that of the topic itself, or
/// one of a broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertySynonym {
    /// The name of the property, as Kafka writes it.
    pub name: &'static str,
    /// Its value, as Kafka writes it.
    pub value: String,
    /// Who sets that value.
    pub source: ConfigSource,
}

/// One property of a topic, as the answer of Kafka to `CreateTopics` tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedTopicProperty {
    /// The name of the property, as Kafka writes it.
    pub name: &'static str,
    /// Its value: as it was written, when the topic or a broker sets it.
    pub value: String,
    /// Where the value comes from.
    pub source: ConfigSource,
}

/// The type of the value of a property, as Kafka names it in `DescribeConfigs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConfigType {
    /// `BOOLEAN`.
    Boolean,
    /// `STRING`.
    String,
    /// `INT`.
    Int,
    /// `LONG`.
    Long,
    /// `DOUBLE`.
    Double,
    /// `LIST`.
    List,
}

/// `message.timestamp.type`: whose timestamps the records of a topic keep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum TimestampType {
    /// `CreateTime`: the timestamps that the producer wrote.
    #[default]
    CreateTime,
    /// `LogAppendTime`: the time at which the broker appended the batch.
    LogAppendTime,
}

impl TimestampType {
    /// The value as Kafka writes it: `CreateTime` or `LogAppendTime`.
    pub fn name(self) -> &'static str {
        match self {
            Self::CreateTime => "CreateTime",
            Self::LogAppendTime => "LogAppendTime",
        }
    }

    /// The value that Kafka writes as `name`, if there is one.
    pub fn named(name: &str) -> Option<TimestampType> {
        [Self::CreateTime, Self::LogAppendTime]
            .into_iter()
            .find(|timestamp| timestamp.name() == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many properties Kafka 4.4 shows for a topic that sets none.
    const SHOWN_PROPERTIES: usize = 37;

    /// A value with one unit of UTF-16 more than Kafka stores.
    fn too_long() -> String {
        "1".repeat(LONGEST_VALUE + 1)
    }

    fn described(configs: &TopicConfigs, cluster: &ClusterConfigs, name: &str) -> TopicProperty {
        configs
            .described(cluster)
            .into_iter()
            .find(|property| property.name == name)
            .expect("the property")
    }

    fn at_creation(configs: &TopicConfigs, cluster: &ClusterConfigs, name: &str) -> (String, ConfigSource) {
        configs
            .at_creation(cluster)
            .into_iter()
            .find(|property| property.name == name)
            .map(|property| (property.value, property.source))
            .expect("the property")
    }

    fn synonym(name: &'static str, value: &str, source: ConfigSource) -> PropertySynonym {
        PropertySynonym {
            name,
            value: value.to_owned(),
            source,
        }
    }

    fn brokers_that_set(name: &str, value: &str) -> ClusterConfigs {
        let mut cluster = ClusterConfigs::default();
        cluster.topic_defaults.set(name, value).expect("a property of a broker");
        cluster
    }

    #[test]
    fn a_topic_that_sets_nothing_has_every_property_at_the_default_of_kafka() {
        let cluster = ClusterConfigs::default();
        let properties = TopicConfigs::default().described(&cluster);

        assert_eq!(properties.len(), SHOWN_PROPERTIES);
        assert!(properties.is_sorted_by_key(|property| property.name));
        let retention = described(&TopicConfigs::default(), &cluster, "retention.ms");
        assert_eq!(retention.value, "604800000");
        assert_eq!(retention.source, ConfigSource::Default);
        // `log.retention.ms` counts first and has no default, so Kafka lists no synonym at all.
        assert_eq!(retention.synonyms, []);
        let policy = described(&TopicConfigs::default(), &cluster, "cleanup.policy");
        assert_eq!(policy.source, ConfigSource::Default);
        assert_eq!(
            policy.synonyms,
            [synonym("log.cleanup.policy", "delete", ConfigSource::Default)]
        );
    }

    #[test]
    fn the_cluster_sets_the_in_sync_replicas_of_every_topic() {
        let cluster = ClusterConfigs::default();
        let replicas = described(&TopicConfigs::default(), &cluster, "min.insync.replicas");

        assert_eq!(replicas.source, ConfigSource::Cluster);
        assert_eq!(
            replicas.synonyms,
            [
                synonym("min.insync.replicas", "1", ConfigSource::Cluster),
                synonym("min.insync.replicas", "1", ConfigSource::Default),
            ]
        );
        assert_eq!(
            at_creation(&TopicConfigs::default(), &cluster, "min.insync.replicas"),
            ("1".to_owned(), ConfigSource::Cluster)
        );
    }

    #[test]
    fn a_property_that_the_topic_sets_is_described_as_kafka_read_it_and_created_as_it_was_written()
    -> Result<(), NewTopicConfigsError> {
        let cluster = ClusterConfigs::default();
        let configs = TopicConfigs::of([("preallocate", "TRUE"), ("retention.ms", "0060000")], &cluster)?;

        let preallocate = described(&configs, &cluster, "preallocate");
        assert_eq!(preallocate.value, "true");
        assert_eq!(preallocate.source, ConfigSource::Topic);
        assert_eq!(
            preallocate.synonyms,
            [
                synonym("preallocate", "true", ConfigSource::Topic),
                synonym("log.preallocate", "false", ConfigSource::Default),
            ]
        );
        assert_eq!(described(&configs, &cluster, "retention.ms").value, "60000");
        assert_eq!(
            at_creation(&configs, &cluster, "preallocate"),
            ("TRUE".to_owned(), ConfigSource::Topic)
        );
        assert_eq!(
            at_creation(&configs, &cluster, "retention.ms"),
            ("0060000".to_owned(), ConfigSource::Topic)
        );
        Ok(())
    }

    #[test]
    fn a_property_set_to_its_default_is_still_one_that_the_topic_sets() -> Result<(), TopicConfigError> {
        let cluster = ClusterConfigs::default();
        let configs = TopicConfigs::default().with("message.timestamp.type", "CreateTime")?;

        assert_eq!(
            described(&configs, &cluster, "message.timestamp.type").source,
            ConfigSource::Topic
        );
        Ok(())
    }

    #[test]
    fn a_topic_takes_what_the_brokers_set() {
        let cluster = brokers_that_set("log.retention.ms", "-1");
        let retention = described(&TopicConfigs::default(), &cluster, "retention.ms");

        assert_eq!(retention.value, "-1");
        assert_eq!(retention.source, ConfigSource::Brokers);
        assert_eq!(
            retention.synonyms,
            [
                synonym("log.retention.ms", "-1", ConfigSource::Brokers),
                synonym("log.retention.hours", "168", ConfigSource::Default),
            ]
        );
        assert_eq!(
            at_creation(&TopicConfigs::default(), &cluster, "retention.ms"),
            ("-1".to_owned(), ConfigSource::Brokers)
        );
    }

    #[test]
    fn hours_of_the_brokers_are_milliseconds_of_the_topic_and_kafka_lists_no_synonym_for_them() {
        let cluster = brokers_that_set("log.retention.hours", "24");
        let retention = described(&TopicConfigs::default(), &cluster, "retention.ms");

        assert_eq!(retention.value, "86400000");
        assert_eq!(retention.source, ConfigSource::Default);
        assert_eq!(retention.synonyms, []);
        assert_eq!(
            at_creation(&TopicConfigs::default(), &cluster, "retention.ms"),
            ("86400000".to_owned(), ConfigSource::Brokers)
        );
    }

    #[test]
    fn minutes_of_the_brokers_count_before_their_hours_and_less_than_no_time_is_for_ever()
    -> Result<(), TopicDefaultsError> {
        let mut cluster = brokers_that_set("log.retention.hours", "24");
        cluster.topic_defaults.set("log.retention.minutes", "-5")?;
        let retention = described(&TopicConfigs::default(), &cluster, "retention.ms");

        assert_eq!(retention.value, "-1");
        assert_eq!(retention.source, ConfigSource::Default);
        assert_eq!(retention.synonyms, []);
        // The controller of Kafka tells the minutes in milliseconds, and leaves them below zero.
        assert_eq!(
            at_creation(&TopicConfigs::default(), &cluster, "retention.ms"),
            ("-300000".to_owned(), ConfigSource::Brokers)
        );
        Ok(())
    }

    #[test]
    fn hours_in_the_digits_of_another_script_are_hours_to_the_broker_and_to_the_controller() {
        let cluster = brokers_that_set("log.roll.hours", " ٢٤ ");
        let segment = described(&TopicConfigs::default(), &cluster, "segment.ms");

        assert_eq!(segment.value, "86400000");
        assert_eq!(
            at_creation(&TopicConfigs::default(), &cluster, "segment.ms"),
            ("86400000".to_owned(), ConfigSource::Brokers)
        );
    }

    #[test]
    fn a_topic_keeps_the_timestamps_that_its_brokers_say() -> Result<(), TopicConfigError> {
        let cluster = brokers_that_set("log.message.timestamp.type", "LogAppendTime");

        assert_eq!(
            TopicConfigs::default().message_timestamp_type(&cluster),
            TimestampType::LogAppendTime
        );
        let own = TopicConfigs::default().with("message.timestamp.type", "CreateTime")?;
        assert_eq!(own.message_timestamp_type(&cluster), TimestampType::CreateTime);
        Ok(())
    }

    #[test]
    fn the_internal_property_is_taken_and_shown_only_for_a_topic_that_sets_it() -> Result<(), NewTopicConfigsError> {
        let cluster = ClusterConfigs::default();
        let configs = TopicConfigs::of([("internal.segment.bytes", "1024")], &cluster)?;

        assert_eq!(configs.described(&cluster).len(), SHOWN_PROPERTIES + 1);
        assert_eq!(
            at_creation(&configs, &cluster, "internal.segment.bytes"),
            ("1024".to_owned(), ConfigSource::Topic)
        );
        assert_eq!(TopicConfigs::default().at_creation(&cluster).len(), SHOWN_PROPERTIES);
        Ok(())
    }

    #[test]
    fn kafka_checks_the_lengths_then_the_names_then_the_values_in_its_own_order() {
        let cluster = ClusterConfigs::default();
        let long = too_long();

        assert_eq!(
            TopicConfigs::of([("first.unknown", "1"), ("retention.ms", long.as_str())], &cluster),
            Err(NewTopicConfigsError::Property {
                error: TopicConfigError::ValueTooLong
            })
        );
        // Kafka meets `second.unknown` before `first.unknown`: see `in_the_order_of_kafka`.
        assert_eq!(
            TopicConfigs::of(
                [
                    ("retention.ms", "soon"),
                    ("first.unknown", "1"),
                    ("second.unknown", "1")
                ],
                &cluster
            ),
            Err(NewTopicConfigsError::Property {
                error: TopicConfigError::UnknownName {
                    name: "second.unknown".to_owned()
                }
            })
        );
        // Kafka defines `segment.bytes` before `retention.ms`, and reads it first.
        assert_eq!(
            TopicConfigs::of([("retention.ms", "soon"), ("segment.bytes", "1")], &cluster)
                .map_err(|error| error.to_string()),
            Err("Invalid value 1 for configuration segment.bytes: Value must be at least 1048576".to_owned())
        );
    }

    #[test]
    fn kafka_holds_the_compaction_lags_against_each_other_and_against_those_of_the_brokers() {
        let cluster = ClusterConfigs::default();
        assert_eq!(
            TopicConfigs::of(
                [("min.compaction.lag.ms", "9"), ("max.compaction.lag.ms", "3")],
                &cluster
            )
            .map_err(|error| error.to_string()),
            Err("conflict topic config setting min.compaction.lag.ms (9) > max.compaction.lag.ms (3)".to_owned())
        );
        let brokers = brokers_that_set("log.cleaner.max.compaction.lag.ms", "3");
        assert_eq!(
            TopicConfigs::of([("min.compaction.lag.ms", "9")], &brokers),
            Err(NewTopicConfigsError::Conflict {
                error: TopicConfigsConflict::CompactionLags { min: 9, max: 3 }
            })
        );
    }

    #[test]
    fn a_simulated_cluster_has_no_tiered_storage() {
        let cluster = ClusterConfigs::default();

        assert_eq!(
            TopicConfigs::of([("remote.storage.enable", "true")], &cluster),
            Err(NewTopicConfigsError::Conflict {
                error: TopicConfigsConflict::NoTieredStorage
            })
        );
        assert!(TopicConfigs::of([("remote.storage.enable", "false")], &cluster).is_ok());
    }

    #[test]
    fn the_brokers_set_only_what_a_topic_takes_a_property_from() {
        let mut defaults = TopicDefaults::default();

        assert_eq!(
            defaults.set("message.max.bytes", "1"),
            Err(TopicDefaultsError::UnknownName {
                name: "message.max.bytes".to_owned()
            })
        );
        assert_eq!(
            defaults.set("log.cleanup.policy", "delete,,compact"),
            Err(TopicDefaultsError::EmptyListElement {
                name: "log.cleanup.policy".to_owned()
            })
        );
        assert_eq!(defaults.written().count(), 0);
    }

    #[test]
    fn no_broker_of_kafka_starts_with_what_kafka_requires_otherwise_in_whatever_order_it_was_set() {
        let start = |sets: &[(&str, &str)]| {
            let mut defaults = TopicDefaults::default();
            for (name, value) in sets {
                defaults
                    .set(name, value)
                    .expect("a value that Kafka takes for the property");
            }
            defaults.check_start()
        };
        let no_retention = Err(TopicDefaultsStartError::NoRetention);

        assert_eq!(start(&[]), Ok(()));
        assert_eq!(
            start(&[("log.roll.ms", "0")]),
            Err(TopicDefaultsStartError::RollsTooSoon)
        );
        assert_eq!(start(&[("log.roll.ms", "1")]), Ok(()));
        assert_eq!(
            start(&[("log.roll.jitter.ms", "-1")]),
            Err(TopicDefaultsStartError::NegativeRollJitter)
        );
        assert_eq!(start(&[("log.roll.jitter.ms", "0")]), Ok(()));
        assert_eq!(start(&[("log.retention.ms", "0")]), no_retention);
        assert_eq!(start(&[("log.retention.minutes", "0")]), no_retention);
        assert_eq!(start(&[("log.retention.hours", "0")]), no_retention);
        // Less than no time is for ever.
        assert_eq!(start(&[("log.retention.ms", "-5")]), Ok(()));
        assert_eq!(start(&[("log.retention.hours", "-5")]), Ok(()));
        // The property that counts first decides, whichever was set first: Kafka does not look at the hours behind
        // the milliseconds.
        assert_eq!(
            start(&[("log.retention.ms", "1000"), ("log.retention.hours", "0")]),
            Ok(())
        );
        assert_eq!(
            start(&[("log.retention.hours", "0"), ("log.retention.ms", "1000")]),
            Ok(())
        );
        assert_eq!(
            start(&[("log.retention.hours", "24"), ("log.retention.minutes", "0")]),
            no_retention
        );
        assert_eq!(
            start(&[("log.retention.minutes", "0"), ("log.retention.hours", "24")]),
            no_retention
        );
        // The two lags of the cleaner contradict each other: Kafka says so as of the two lags of a topic, and before
        // it looks at the interval of a flush.
        let lags = Err(TopicDefaultsStartError::CompactionLags { min: 9, max: 3 });
        let (min_lag, max_lag) = ("log.cleaner.min.compaction.lag.ms", "log.cleaner.max.compaction.lag.ms");
        assert_eq!(start(&[(min_lag, "9"), (max_lag, "3")]), lags);
        assert_eq!(start(&[(max_lag, "3"), (min_lag, "9")]), lags);
        assert_eq!(
            start(&[(min_lag, "9"), (max_lag, "3"), ("log.flush.interval.ms", "-1")]),
            lags
        );
        assert_eq!(start(&[(min_lag, "3"), (max_lag, "3")]), Ok(()));
        // One lag alone stands beside the default of the other: no lag at all, and a lag without an end.
        assert_eq!(start(&[(min_lag, "9")]), Ok(()));
        assert_eq!(start(&[(max_lag, "3")]), Ok(()));
        assert_eq!(
            lags.map_err(|error| error.to_string()),
            Err("conflict topic config setting min.compaction.lag.ms (9) > max.compaction.lag.ms (3)".to_owned())
        );
        // Kafka checks the interval of a flush as the `flush.ms` of a topic, and says so.
        let negative = Err(TopicDefaultsStartError::NegativeFlushInterval { millis: -1 });
        assert_eq!(start(&[("log.flush.interval.ms", "-1")]), negative);
        assert_eq!(start(&[("log.flush.scheduler.interval.ms", "-1")]), negative);
        assert_eq!(
            start(&[
                ("log.flush.scheduler.interval.ms", "-1"),
                ("log.flush.interval.ms", "0")
            ]),
            Ok(())
        );
        assert_eq!(
            start(&[
                ("log.flush.interval.ms", "0"),
                ("log.flush.scheduler.interval.ms", "-1")
            ]),
            Ok(())
        );
        assert_eq!(
            negative.map_err(|error| error.to_string()),
            Err("Invalid value -1 for configuration flush.ms: Value must be at least 0".to_owned())
        );
    }

    #[test]
    fn a_property_of_the_cluster_that_a_broker_sets_to_its_default_is_one_that_the_brokers_set() {
        let mut cluster = ClusterConfigs::default();
        cluster.set_to_default.insert(ClusterProperty::MessageMaxBytes);
        let bytes = described(&TopicConfigs::default(), &cluster, "max.message.bytes");

        assert_eq!(bytes.source, ConfigSource::Brokers);
        assert_eq!(
            bytes.synonyms,
            [
                synonym("message.max.bytes", "1048588", ConfigSource::Brokers),
                synonym("message.max.bytes", "1048588", ConfigSource::Default),
            ]
        );
    }
}
