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
}

impl Default for ClusterConfigs {
    fn default() -> Self {
        Self {
            auto_create_topics_enable: true,
            num_partitions: PartitionCount::ONE,
            default_replication_factor: NonZeroU32::MIN,
            message_max_bytes: 1_048_588,
            min_insync_replicas: NonZeroU32::MIN,
            group_initial_rebalance_delay: Duration::from_secs(3),
            group_min_session_timeout: Duration::from_secs(6),
            group_max_session_timeout: Duration::from_mins(30),
            group_consumer_session_timeout: Duration::from_secs(45),
            group_consumer_heartbeat_interval: Duration::from_secs(5),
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
    /// The largest batch that the topic takes, from its own property or from that of the cluster.
    pub fn max_message_bytes(&self, cluster: &ClusterConfigs) -> u32 {
        self.max_message_bytes.unwrap_or(cluster.message_max_bytes)
    }

    /// The in-sync replicas that a Produce for all of them needs, from the topic or from the cluster.
    pub fn min_insync_replicas(&self, cluster: &ClusterConfigs) -> NonZeroU32 {
        self.min_insync_replicas.unwrap_or(cluster.min_insync_replicas)
    }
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
