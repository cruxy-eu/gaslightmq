//! The World of an environment with a broker, as the control plane shows it: its clock, its topics and its groups.
//!
//! These types are the control plane's own view of the World. They share none with the crate of the World, which a
//! browser never builds: the server turns the state that the broker gives into them.

use std::fmt;
use std::str::FromStr;

use gaslightmq_clock::{Instant, Speed, UtcInstant};
use gaslightmq_environment::{EnvironmentName, WorldName};
use gaslightmq_journal::RecordingId;
use gaslightmq_kernel::{
    BrokerId, ClusterId, GroupId, LeaderEpoch, Offset, PartitionNumber, TopicId, TopicName, TopicPartition,
};
use serde::{Deserialize, Serialize};

use crate::Operation;

/// Get the state of the World of an environment: its clock, its topics with their partitions, and its groups.
///
/// Reading changes nothing, and it waits for no call of a client.
/// The brokers of the World are no part of it: [`GetBackend`](crate::GetBackend) answers with them, for a real
/// cluster as for a broker.
///
/// A [`WorldChanged`](crate::StreamMessage::WorldChanged) says when to ask again. Offsets move with every Produce and
/// with every tick of an arriving topic, and no message says so: a client that shows them asks again with every
/// [`Stats`](crate::Stats), for as long as it shows them.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let get = GetWorld { environment: "orders-sim".parse().expect("an environment name") };
/// let request = serde_json::to_value(AnyOperation::from(get)).expect("a request has a form");
/// assert_eq!(request, serde_json::json!({ "operation": "get-world", "environment": "orders-sim" }));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetWorld {
    /// The environment.
    pub environment: EnvironmentName,
}

impl Operation for GetWorld {
    type Answer = WorldState;
    type Error = WorldError;
}

/// The World of an environment as it is now.
///
/// With `serde`, it is a map:
/// `{ "world": "orders-world", "cluster": "BdoTmaWXRK-i_lgFwYKMMg", "clock": { … }, "topics": [ … ], "groups": [ … ] }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorldState {
    /// The name of the world definition that the World started from, or `None` for a World that started empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub world: Option<WorldName>,
    /// The ID of the cluster.
    pub cluster: ClusterId,
    /// The clock of the environment.
    pub clock: ClockState,
    /// Every topic, in the order of their names.
    #[serde(default)]
    pub topics: Vec<TopicState>,
    /// Every consumer group, in the order of their IDs.
    #[serde(default)]
    pub groups: Vec<GroupState>,
}

/// The clock of an environment with a broker: where it stands, and how fast it runs.
///
/// With `serde`, it is `{ "now": "2026-01-01T00:03:20.000Z", "at": 200000000000, "speed": 1 }`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClockState {
    /// The instant of the clock in UTC: the `start` of the world, and the time that the clock has run.
    pub now: UtcInstant,
    /// The time that the clock has run, as the `at` of a journal entry and the timing of a call say it.
    pub at: Instant,
    /// How many times real time the clock runs. [`Speed::PAUSED`] is a clock that stands still.
    pub speed: Speed,
}

/// A topic of the World: its ID, where its records come from, and its partitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicState {
    /// The name of the topic.
    pub topic: TopicName,
    /// The ID of the topic.
    pub id: TopicId,
    /// Where the records of the topic come from.
    pub records: TopicRecords,
    /// Every partition of the topic, in the order of their numbers.
    pub partitions: Vec<PartitionState>,
}

/// Where the records of a topic come from.
///
/// Clients produce to every topic, whatever its source.
///
/// With `serde`, it is a map whose `source` key says which one it is:
/// `{ "source": "virtual", "existing": 100000000, "arriving": "50/s", "format": "avro" }`,
/// `{ "source": "file", "file": "data/payments.jsonl", "format": "json" }`,
/// `{ "source": "recording", "recording": "staging-proxy.2026-11-21T14-02-11.527Z" }` or `{ "source": "produced" }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "kebab-case", deny_unknown_fields)]
pub enum TopicRecords {
    /// The broker makes up every record at the moment a consumer asks for it.
    Virtual {
        /// How many records the topic held when the World started, over all its partitions.
        #[serde(default)]
        existing: u64,
        /// How many records keep arriving while the clock runs, over all its partitions.
        /// `None` for a topic whose records do not arrive.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        arriving: Option<ArrivalRate>,
        /// How a record is written.
        format: RecordFormat,
    },
    /// The records of a data file of the workspace.
    File {
        /// The path of the file, relative to the directory of the workspace: `data/payments.jsonl`.
        file: String,
        /// How a record is written.
        format: RecordFormat,
    },
    /// The records that a recording captured.
    Recording {
        /// The recording.
        recording: RecordingId,
    },
    /// Only what clients produce: the topic started empty.
    Produced,
}

/// How a record of a topic is written: `json`, `avro` or `protobuf`.
///
/// A [preview](crate::PreviewRecords) gives the value of a record of a topic with a format as JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RecordFormat {
    /// JSON text, with or without a JSON Schema.
    Json,
    /// Avro's binary encoding, with an Avro schema.
    Avro,
    /// Protobuf's encoding, with a Protobuf schema.
    Protobuf,
}

/// How many records arrive in a topic, as a count for each second, minute or hour: `50/s`, `90/m`, `1000/h`.
///
/// It is the rate as the world definition writes it.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let rate: ArrivalRate = "50/s".parse()?;
/// assert_eq!(rate, ArrivalRate::new(50, RatePeriod::Second));
/// assert_eq!(rate.to_string(), "50/s");
/// assert!("50 per second".parse::<ArrivalRate>().is_err());
/// # Ok::<(), ArrivalRateError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ArrivalRate {
    count: u64,
    period: RatePeriod,
}

impl ArrivalRate {
    /// `count` records in every `period`.
    pub const fn new(count: u64, period: RatePeriod) -> Self {
        Self { count, period }
    }

    /// How many records arrive in each period.
    pub const fn count(self) -> u64 {
        self.count
    }

    /// The period that the count is for.
    pub const fn period(self) -> RatePeriod {
        self.period
    }
}

/// Writes the count and the period: `50/s`.
impl fmt::Display for ArrivalRate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.count, self.period.unit())
    }
}

impl FromStr for ArrivalRate {
    type Err = ArrivalRateError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let malformed = || ArrivalRateError::Malformed { input: text.to_owned() };
        let (count, unit) = text.split_once('/').ok_or_else(malformed)?;
        if !count.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(malformed());
        }
        let count = count.parse().map_err(|_| malformed())?;
        let period = match unit {
            "s" => RatePeriod::Second,
            "m" => RatePeriod::Minute,
            "h" => RatePeriod::Hour,
            _ => return Err(malformed()),
        };
        Ok(Self { count, period })
    }
}

impl TryFrom<String> for ArrivalRate {
    type Error = ArrivalRateError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl From<ArrivalRate> for String {
    fn from(rate: ArrivalRate) -> Self {
        rate.to_string()
    }
}

/// Why a text is no [`ArrivalRate`].
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = "50/d".parse::<ArrivalRate>().expect_err("a day is no period of a rate");
/// assert_eq!(error.to_string(), "arrival rate \"50/d\" is not a whole number and `/s`, `/m` or `/h`");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArrivalRateError {
    /// The text is not a whole number, a `/` and one of `s`, `m` and `h`.
    #[error("arrival rate {input:?} is not a whole number and `/s`, `/m` or `/h`")]
    Malformed { input: String },
}

/// The period that the count of an [`ArrivalRate`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RatePeriod {
    /// A second: `/s`.
    Second,
    /// A minute: `/m`.
    Minute,
    /// An hour: `/h`.
    Hour,
}

impl RatePeriod {
    /// The unit as a rate writes it: `s`, `m` or `h`.
    const fn unit(self) -> &'static str {
        match self {
            RatePeriod::Second => "s",
            RatePeriod::Minute => "m",
            RatePeriod::Hour => "h",
        }
    }
}

/// A partition of a topic of the World: who leads it, its replicas, and where its log starts and ends.
///
/// With `serde`, it is a map:
/// `{ "partition": 0, "leader": 1, "epoch": 0, "replicas": [1, 2, 3], "in_sync": [1, 2, 3], "log_start": 0, "end": 16666700 }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionState {
    /// The number of the partition.
    pub partition: PartitionNumber,
    /// The broker that leads the partition, or `None` while it has no leader.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader: Option<BrokerId>,
    /// The leader epoch of the partition.
    pub epoch: LeaderEpoch,
    /// The brokers that hold a replica of the partition, the first replica first.
    pub replicas: Vec<BrokerId>,
    /// The replicas that are in sync: those on brokers that are live.
    #[serde(default)]
    pub in_sync: Vec<BrokerId>,
    /// The offset at which the log starts.
    pub log_start: Offset,
    /// The offset after the last record of the log: the high watermark.
    pub end: Offset,
}

/// A consumer group of the World: its protocol, its generation or group epoch, its members, its coordinator, and
/// its committed offsets.
///
/// With `serde`, it is a map:
/// `{ "group": "analytics-etl", "protocol": "classic", "epoch": 4, "members": 2, "coordinator": 2, "committed": [ … ] }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupState {
    /// The ID of the group.
    pub group: GroupId,
    /// The protocol of the group, or `None` while the group never had a member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<GroupProtocol>,
    /// The generation of a group of the classic protocol, or the group epoch of a group of the consumer protocol.
    #[serde(default)]
    pub epoch: u32,
    /// How many members the group has.
    #[serde(default)]
    pub members: u32,
    /// The broker that hosts the coordinator of the group. The group has no coordinator while that broker is down.
    pub coordinator: BrokerId,
    /// The offsets that the group committed, in the order of their partitions.
    #[serde(default)]
    pub committed: Vec<CommittedOffset>,
}

/// Which protocol a consumer group follows: `classic` or `consumer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GroupProtocol {
    /// The classic protocol of `JoinGroup` and `SyncGroup`, with a generation.
    Classic,
    /// The consumer protocol of `ConsumerGroupHeartbeat`, with a group epoch.
    Consumer,
}

/// The offset that a group committed on a partition.
///
/// With `serde`, it is `{ "partition": "orders.eu/0", "offset": 16666000 }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedOffset {
    /// The partition.
    pub partition: TopicPartition,
    /// The offset that the group committed: the next record that it reads.
    pub offset: Offset,
}

/// Why the control plane did not read the World of an environment, or did not change its clock.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = WorldError::NoBroker { environment: "staging-proxy".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" has no broker: a real cluster holds its own truth");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum WorldError {
    /// The environment does not run.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment stands in front of a real cluster, which has no World.
    #[error("environment {:?} has no broker: a real cluster holds its own truth", .environment.as_str())]
    NoBroker { environment: EnvironmentName },
    /// The broker of the environment failed, and its World went with it: the environment answers no call any more.
    /// Whoever wants a World there stops the environment and starts it again.
    #[error("the broker of environment {:?} stopped", .environment.as_str())]
    BrokerStopped { environment: EnvironmentName },
}
