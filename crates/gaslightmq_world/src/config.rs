//! The properties of a simulated cluster and of its topics: Kafka's own, with Kafka's defaults.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_incident::PartitionCount;

/// The properties of the cluster, as a broker of Kafka has them.
///
/// Each field is a property of a broker of Kafka, with its name, its meaning, its unit and its default.
/// The cluster has a property only for behaviour that it has.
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
    /// `group.consumer.assignment.interval.ms`: how long a group of the consumer protocol waits after it computed a
    /// target assignment before it computes the next one.
    pub group_consumer_assignment_interval: Duration,
    /// `group.consumer.assignors`: the assignors that a member of the consumer protocol may ask for.
    /// The first one assigns the partitions of a group whose members ask for none.
    pub group_consumer_assignors: Vec<ConsumerAssignor>,
    /// `group.consumer.migration.policy`: whether a group with members of one protocol takes a member of the other
    /// and migrates. A group without members takes a member of either protocol, whatever the policy.
    pub group_consumer_migration_policy: MigrationPolicy,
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
            group_consumer_assignment_interval: Duration::from_secs(1),
            group_consumer_assignors: vec![ConsumerAssignor::Uniform, ConsumerAssignor::Range],
            group_consumer_migration_policy: MigrationPolicy::Bidirectional,
        }
    }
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

/// The properties of a topic that differ from those of the cluster.
///
/// [`Default`] sets none of them, so the topic takes those of the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicConfigs {
    /// `max.message.bytes`: the largest batch. `None` takes `message.max.bytes` of the cluster.
    pub max_message_bytes: Option<u32>,
    /// `min.insync.replicas`. `None` takes the one of the cluster.
    pub min_insync_replicas: Option<NonZeroU32>,
    /// `message.timestamp.type`: whose timestamps a record keeps.
    pub message_timestamp_type: TimestampType,
    /// The other properties of a topic of Kafka that the topic sets, by name, with their values as Kafka writes
    /// them: `cleanup.policy`, `retention.ms` and the rest. The World keeps and shows them, and acts on none of them.
    pub others: BTreeMap<String, String>,
}

impl TopicConfigs {
    /// Sets the property of that name to `value`, as Kafka writes the value, with the checks of Kafka 4.4.
    ///
    /// The World acts on `max.message.bytes`, `min.insync.replicas` and `message.timestamp.type`, and keeps every
    /// other property of a topic of Kafka in [`others`](Self::others), to show it.
    /// The value is read without the white space around it.
    ///
    /// ```
    /// use gaslightmq_world::{TopicConfigError, TopicConfigs};
    ///
    /// let mut configs = TopicConfigs::default();
    /// configs.set("cleanup.policy", "compact")?;
    /// configs.set("max.message.bytes", "4096")?;
    /// assert_eq!(configs.others.get("cleanup.policy").map(String::as_str), Some("compact"));
    /// assert_eq!(configs.max_message_bytes, Some(4096));
    /// assert_eq!(
    ///     configs.set("retention.ms", "soon").map_err(|error| error.to_string()),
    ///     Err("Invalid value soon for configuration retention.ms: Not a number of type LONG".to_owned()),
    /// );
    /// # Ok::<(), TopicConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`TopicConfigError::UnknownName`] for a name that a topic of Kafka does not have, and
    /// [`TopicConfigError::InvalidValue`] for a value that Kafka does not take. Nothing changes then.
    pub fn set(&mut self, name: &str, value: &str) -> Result<(), TopicConfigError> {
        let value = value.trim();
        let invalid = |reason: &str| TopicConfigError::InvalidValue {
            name: name.to_owned(),
            value: value.to_owned(),
            reason: reason.to_owned(),
        };
        match name {
            MAX_MESSAGE_BYTES => {
                let bytes: i32 = value.parse().map_err(|_| invalid("Not a number of type INT"))?;
                let bytes = u32::try_from(bytes).map_err(|_| invalid("Value must be at least 0"))?;
                self.max_message_bytes = Some(bytes);
            }
            MIN_INSYNC_REPLICAS => {
                let replicas: i32 = value.parse().map_err(|_| invalid("Not a number of type INT"))?;
                let replicas = u32::try_from(replicas)
                    .ok()
                    .and_then(NonZeroU32::new)
                    .ok_or_else(|| invalid("Value must be at least 1"))?;
                self.min_insync_replicas = Some(replicas);
            }
            MESSAGE_TIMESTAMP_TYPE => {
                self.message_timestamp_type = TimestampType::named(value)
                    .ok_or_else(|| invalid("String must be one of: CreateTime, LogAppendTime"))?;
            }
            _ => {
                let kind = kept(name).ok_or_else(|| TopicConfigError::UnknownName { name: name.to_owned() })?;
                if let Some(reason) = kind.refuses(value) {
                    return Err(invalid(&reason));
                }
                self.others.insert(name.to_owned(), value.to_owned());
            }
        }
        Ok(())
    }

    /// A property of a topic that the World keeps and does not act on: its name as Kafka writes it, and the type of
    /// its value. `None` for a name that is no such property.
    pub fn kept_property(name: &str) -> Option<(&'static str, ConfigType)> {
        KEPT.iter()
            .find(|(kept, _)| *kept == name)
            .map(|(kept, kind)| (*kept, kind.config_type()))
    }

    /// The largest batch that the topic takes, from its own property or from that of the cluster.
    pub fn max_message_bytes(&self, cluster: &ClusterConfigs) -> u32 {
        self.max_message_bytes.unwrap_or(cluster.message_max_bytes)
    }

    /// The in-sync replicas that a Produce for all of them needs, from the topic or from the cluster.
    pub fn min_insync_replicas(&self, cluster: &ClusterConfigs) -> NonZeroU32 {
        self.min_insync_replicas.unwrap_or(cluster.min_insync_replicas)
    }
}

const MAX_MESSAGE_BYTES: &str = "max.message.bytes";
const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";
const MESSAGE_TIMESTAMP_TYPE: &str = "message.timestamp.type";

/// Why a property of a topic cannot be set, in the words of Kafka.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TopicConfigError {
    /// A topic of Kafka has no property of that name.
    #[error("Unknown topic config name: {name}")]
    UnknownName { name: String },
    /// Kafka does not take that value for the property. `reason` says why, as Kafka says it.
    #[error("Invalid value {value} for configuration {name}: {reason}")]
    InvalidValue {
        name: String,
        value: String,
        reason: String,
    },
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

/// What a value of a property of a topic of Kafka is, and the values that Kafka takes for it.
#[derive(Clone, Copy)]
enum Kind {
    Boolean,
    /// A whole number of 32 bits, at least `min`, at most `max`.
    Int {
        min: i64,
        max: i64,
    },
    /// A level of gzip: 1 to 9, or -1 for the default of the library.
    GzipLevel,
    /// A whole number of 64 bits, at least `min`.
    Long {
        min: i64,
    },
    /// A number with a fraction, from `min` to `max`.
    Double {
        min: f64,
        max: f64,
    },
    /// One of these words.
    OneOf(&'static [&'static str]),
    /// A list of these words, separated by commas.
    ListOf(&'static [&'static str]),
    /// The replicas that Kafka throttles: `*`, or `partition:broker` pairs separated by commas.
    Throttled,
}

impl Kind {
    /// The type of the value, as Kafka names it.
    fn config_type(self) -> ConfigType {
        match self {
            Kind::Boolean => ConfigType::Boolean,
            Kind::Int { .. } | Kind::GzipLevel => ConfigType::Int,
            Kind::Long { .. } => ConfigType::Long,
            Kind::Double { .. } => ConfigType::Double,
            Kind::OneOf(_) => ConfigType::String,
            Kind::ListOf(_) | Kind::Throttled => ConfigType::List,
        }
    }

    /// Why Kafka does not take `value`, or `None` when it does.
    fn refuses(self, value: &str) -> Option<String> {
        match self {
            Kind::Boolean => (!value.eq_ignore_ascii_case("true") && !value.eq_ignore_ascii_case("false"))
                .then(|| "Expected value to be either true or false".to_owned()),
            Kind::Int { min, max } => match value.parse::<i32>() {
                Err(_) => Some("Not a number of type INT".to_owned()),
                Ok(number) if i64::from(number) < min => Some(format!("Value must be at least {min}")),
                Ok(number) if i64::from(number) > max => Some(format!("Value must be no more than {max}")),
                Ok(_) => None,
            },
            Kind::GzipLevel => match value.parse::<i32>() {
                Err(_) => Some("Not a number of type INT".to_owned()),
                Ok(-1 | 1..=9) => None,
                Ok(_) => Some("Value must be between 1 and 9 or equal to -1".to_owned()),
            },
            Kind::Long { min } => match value.parse::<i64>() {
                Err(_) => Some("Not a number of type LONG".to_owned()),
                Ok(number) if number < min => Some(format!("Value must be at least {min}")),
                Ok(_) => None,
            },
            Kind::Double { min, max } => match value.parse::<f64>() {
                Ok(number) if (min..=max).contains(&number) => None,
                Ok(_) => Some(format!("Value must be between {min} and {max}")),
                Err(_) => Some("Not a number of type DOUBLE".to_owned()),
            },
            Kind::OneOf(words) => {
                (!words.contains(&value)).then(|| format!("String must be one of: {}", words.join(", ")))
            }
            Kind::ListOf(words) => value
                .split(',')
                .map(str::trim)
                .find(|word| !words.contains(word))
                .map(|_| format!("Valid values are: {}", words.join(", "))),
            Kind::Throttled => {
                let pair = |pair: &str| {
                    pair.split_once(':').is_some_and(|(partition, broker)| {
                        partition.trim().parse::<u32>().is_ok() && broker.trim().parse::<u32>().is_ok()
                    })
                };
                let valid = value.trim() == "*" || value.trim().is_empty() || value.split(',').all(pair);
                (!valid).then(|| {
                    "Must be the wildcard (*) or a list of replicas in the form [PartitionId]:[BrokerId]".to_owned()
                })
            }
        }
    }
}

/// The properties of a topic of Kafka 4.4 that the World keeps and does not act on, with the values that Kafka takes.
const KEPT: [(&str, Kind); 34] = [
    ("cleanup.policy", Kind::ListOf(&["compact", "delete"])),
    ("compression.gzip.level", Kind::GzipLevel),
    ("compression.lz4.level", Kind::Int { min: 1, max: 17 }),
    (
        "compression.type",
        Kind::OneOf(&["uncompressed", "zstd", "lz4", "snappy", "gzip", "producer"]),
    ),
    ("compression.zstd.level", Kind::Int { min: -131_072, max: 22 }),
    ("delete.retention.ms", Kind::Long { min: 0 }),
    ("errors.deadletterqueue.group.enable", Kind::Boolean),
    ("file.delete.delay.ms", Kind::Long { min: 0 }),
    ("flush.messages", Kind::Long { min: 1 }),
    ("flush.ms", Kind::Long { min: 0 }),
    ("follower.replication.throttled.replicas", Kind::Throttled),
    (
        "index.interval.bytes",
        Kind::Int {
            min: 0,
            max: i32::MAX as i64,
        },
    ),
    ("leader.replication.throttled.replicas", Kind::Throttled),
    ("local.retention.bytes", Kind::Long { min: -2 }),
    ("local.retention.ms", Kind::Long { min: -2 }),
    ("max.compaction.lag.ms", Kind::Long { min: 1 }),
    (
        "max.decompressed.message.bytes",
        Kind::Int {
            min: 1,
            // Kafka's `Records.SOFT_MAX_ARRAY_LENGTH`: the longest array that every Java runtime allocates.
            max: i32::MAX as i64 - 8,
        },
    ),
    ("message.timestamp.after.max.ms", Kind::Long { min: 0 }),
    ("message.timestamp.before.max.ms", Kind::Long { min: 0 }),
    ("min.cleanable.dirty.ratio", Kind::Double { min: 0.0, max: 1.0 }),
    ("min.compaction.lag.ms", Kind::Long { min: 0 }),
    ("preallocate", Kind::Boolean),
    ("remote.copy.lag.bytes", Kind::Long { min: -1 }),
    ("remote.copy.lag.ms", Kind::Long { min: -1 }),
    ("remote.log.copy.disable", Kind::Boolean),
    ("remote.log.delete.on.disable", Kind::Boolean),
    ("remote.storage.enable", Kind::Boolean),
    ("retention.bytes", Kind::Long { min: i64::MIN }),
    ("retention.ms", Kind::Long { min: -1 }),
    (
        "segment.bytes",
        Kind::Int {
            min: 1_048_576,
            max: i32::MAX as i64,
        },
    ),
    (
        "segment.index.bytes",
        Kind::Int {
            min: 4,
            max: i32::MAX as i64,
        },
    ),
    ("segment.jitter.ms", Kind::Long { min: 0 }),
    ("segment.ms", Kind::Long { min: 1 }),
    ("unclean.leader.election.enable", Kind::Boolean),
];

/// The kind of a property that the World keeps, by its name.
fn kept(name: &str) -> Option<Kind> {
    KEPT.iter().find(|(kept, _)| *kept == name).map(|(_, kind)| *kind)
}
