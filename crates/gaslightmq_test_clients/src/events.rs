//! What Kafka's verifiable tools print: one event per line, as a JSON object with its name in `name`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::Deserialize;

/// One partition of a topic, as an event of a tool names it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: u32,
}

impl TopicPartition {
    pub fn new(topic: impl Into<String>, partition: u32) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }

    /// Every partition of a topic of `partitions` partitions, which a consumer that is alone in its group holds.
    ///
    /// ```
    /// use gaslightmq_test_clients::TopicPartition;
    ///
    /// let orders = TopicPartition::every("orders", 2);
    /// assert!(orders.contains(&TopicPartition::new("orders", 1)));
    /// assert_eq!(orders.len(), 2);
    /// ```
    pub fn every(topic: &str, partitions: u32) -> BTreeSet<Self> {
        (0..partitions).map(|partition| Self::new(topic, partition)).collect()
    }
}

/// `orders/1`, as the World names a partition.
impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.topic, self.partition)
    }
}

/// What one poll of the verifiable consumer read of one partition.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumedRecords {
    pub topic: String,
    pub partition: u32,
    /// How many records the poll read of the partition.
    pub count: u64,
    /// The offsets of the first and of the last of them.
    pub min_offset: i64,
    pub max_offset: i64,
}

/// The offset that the verifiable consumer committed for one partition: the one after the last record it read.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CommittedOffset {
    pub topic: String,
    pub partition: u32,
    pub offset: i64,
}

/// An event of Kafka's verifiable consumer.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "name", rename_all = "snake_case")]
pub enum ConsumerEvent {
    /// The consumer is made, and subscribes next.
    StartupComplete,
    /// A rebalance gave the consumer these partitions.
    PartitionsAssigned { partitions: Vec<TopicPartition> },
    /// A rebalance took these partitions from the consumer.
    PartitionsRevoked { partitions: Vec<TopicPartition> },
    /// One poll read `count` records.
    RecordsConsumed {
        count: u64,
        partitions: Vec<ConsumedRecords>,
    },
    /// The consumer committed what it read, and the coordinator answered. `error` is what it answered when the
    /// commit failed.
    OffsetsCommitted {
        success: bool,
        #[serde(default)]
        error: Option<String>,
        #[serde(default)]
        offsets: Vec<CommittedOffset>,
    },
    /// The consumer left its group and closed.
    ShutdownComplete,
    /// An event that this crate does not read, such as each record of a consumer that runs with `--verbose`.
    #[serde(other)]
    Other,
}

/// The events that a verifiable consumer printed so far, in their order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConsumerEvents(Vec<ConsumerEvent>);

impl ConsumerEvents {
    /// The events, in the order that the consumer printed them.
    pub fn all(&self) -> &[ConsumerEvent] {
        &self.0
    }

    /// The partitions that the consumer holds: what its rebalances gave it, without what they took.
    pub fn assignment(&self) -> BTreeSet<TopicPartition> {
        let mut assignment = BTreeSet::new();
        for event in &self.0 {
            match event {
                ConsumerEvent::PartitionsAssigned { partitions } => assignment.extend(partitions.iter().cloned()),
                ConsumerEvent::PartitionsRevoked { partitions } => {
                    for partition in partitions {
                        assignment.remove(partition);
                    }
                }
                _ => {}
            }
        }
        assignment
    }

    /// How many times a rebalance gave the consumer partitions.
    pub fn assignments(&self) -> usize {
        let assigned = |event: &&ConsumerEvent| matches!(event, ConsumerEvent::PartitionsAssigned { .. });
        self.0.iter().filter(assigned).count()
    }

    /// How many records the consumer read.
    pub fn consumed(&self) -> u64 {
        self.0
            .iter()
            .map(|event| match event {
                ConsumerEvent::RecordsConsumed { count, .. } => *count,
                _ => 0,
            })
            .sum()
    }

    /// What the consumer read of each partition, poll by poll.
    pub fn consumed_of(&self, partition: &TopicPartition) -> Vec<&ConsumedRecords> {
        self.0
            .iter()
            .filter_map(|event| match event {
                ConsumerEvent::RecordsConsumed { partitions, .. } => Some(partitions),
                _ => None,
            })
            .flatten()
            .filter(|records| records.topic == partition.topic && records.partition == partition.partition)
            .collect()
    }

    /// The offset of the last record of `partition` that the consumer read, or `None` while it read none of it.
    pub fn read_up_to(&self, partition: &TopicPartition) -> Option<i64> {
        let polls = self.consumed_of(partition);
        polls.iter().map(|records| records.max_offset).max()
    }

    /// The offset that the consumer committed last for each partition, of the commits that the coordinator took.
    pub fn committed(&self) -> BTreeMap<TopicPartition, i64> {
        let mut committed = BTreeMap::new();
        for event in &self.0 {
            if let ConsumerEvent::OffsetsCommitted {
                success: true, offsets, ..
            } = event
            {
                for offset in offsets {
                    committed.insert(TopicPartition::new(&offset.topic, offset.partition), offset.offset);
                }
            }
        }
        committed
    }

    /// What the coordinator answered to each commit that it refused.
    pub fn failed_commits(&self) -> Vec<&str> {
        self.0
            .iter()
            .filter_map(|event| match event {
                ConsumerEvent::OffsetsCommitted {
                    success: false, error, ..
                } => Some(error.as_deref().unwrap_or_default()),
                _ => None,
            })
            .collect()
    }

    /// Whether the consumer left its group and closed.
    pub fn shut_down(&self) -> bool {
        self.0.contains(&ConsumerEvent::ShutdownComplete)
    }
}

/// A record that the verifiable producer sent, and the cluster acknowledged.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AcknowledgedRecord {
    pub topic: String,
    pub partition: u32,
    /// The offset that the cluster gave the record.
    pub offset: i64,
    #[serde(default)]
    pub key: Option<String>,
    /// The value of the record: the producer counts its records from 0.
    pub value: String,
}

/// A record that the verifiable producer sent, and gave up on.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct FailedRecord {
    pub topic: String,
    #[serde(default)]
    pub key: Option<String>,
    pub value: String,
    /// The class of the exception that the producer ended the send with, and its message.
    pub exception: String,
    #[serde(default)]
    pub message: Option<String>,
}

/// An event of Kafka's verifiable producer.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "name", rename_all = "snake_case")]
pub enum ProducerEvent {
    /// The producer is made, and sends next.
    StartupComplete,
    /// The cluster acknowledged a record.
    ProducerSendSuccess(AcknowledgedRecord),
    /// The producer gave up on a record.
    ProducerSendError(FailedRecord),
    /// The producer flushed and closed.
    ShutdownComplete,
    /// What the producer did as a whole, which it prints last: how many records it sent, and how many of them the
    /// cluster acknowledged.
    ToolData { sent: u64, acked: u64 },
    /// An event that this crate does not read.
    #[serde(other)]
    Other,
}

/// The events that a verifiable producer printed so far, in their order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProducerEvents(Vec<ProducerEvent>);

impl ProducerEvents {
    /// The events, in the order that the producer printed them.
    pub fn all(&self) -> &[ProducerEvent] {
        &self.0
    }

    /// The records that the cluster acknowledged, in the order of their acknowledgements.
    pub fn acknowledged(&self) -> Vec<&AcknowledgedRecord> {
        self.0
            .iter()
            .filter_map(|event| match event {
                ProducerEvent::ProducerSendSuccess(record) => Some(record),
                _ => None,
            })
            .collect()
    }

    /// The records that the producer gave up on.
    pub fn failed(&self) -> Vec<&FailedRecord> {
        self.0
            .iter()
            .filter_map(|event| match event {
                ProducerEvent::ProducerSendError(record) => Some(record),
                _ => None,
            })
            .collect()
    }

    /// The offsets that the cluster gave the acknowledged records of each partition, in the order of their
    /// acknowledgements.
    pub fn offsets(&self) -> BTreeMap<TopicPartition, Vec<i64>> {
        let mut offsets: BTreeMap<TopicPartition, Vec<i64>> = BTreeMap::new();
        for record in self.acknowledged() {
            offsets
                .entry(TopicPartition::new(&record.topic, record.partition))
                .or_default()
                .push(record.offset);
        }
        offsets
    }

    /// How many records of `partition` the cluster acknowledged.
    pub fn acknowledged_on(&self, partition: &TopicPartition) -> usize {
        let on_the_partition =
            |record: &&AcknowledgedRecord| record.topic == partition.topic && record.partition == partition.partition;
        self.acknowledged().into_iter().filter(on_the_partition).count()
    }

    /// How many records the producer sent and how many of them the cluster acknowledged, as the producer says last,
    /// or `None` while it runs.
    pub fn totals(&self) -> Option<(u64, u64)> {
        self.0.iter().find_map(|event| match event {
            ProducerEvent::ToolData { sent, acked } => Some((*sent, *acked)),
            _ => None,
        })
    }

    /// Whether the producer flushed and closed.
    pub fn shut_down(&self) -> bool {
        self.0.contains(&ProducerEvent::ShutdownComplete)
    }
}

/// The events of a tool, read from the lines that it printed: each one a JSON object.
pub(crate) trait Events: Default {
    /// Read `line` as the next event.
    ///
    /// # Errors
    ///
    /// What the line is not, when it is no event.
    fn take(&mut self, line: &str) -> Result<(), String>;
}

impl Events for ConsumerEvents {
    fn take(&mut self, line: &str) -> Result<(), String> {
        let event = serde_json::from_str(line).map_err(|error| error.to_string())?;
        self.0.push(event);
        Ok(())
    }
}

impl Events for ProducerEvents {
    fn take(&mut self, line: &str) -> Result<(), String> {
        let event = serde_json::from_str(line).map_err(|error| error.to_string())?;
        self.0.push(event);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The topic and the partitions of the events of these tests.
    const ORDERS: &str = "orders";

    /// What a verifiable consumer of Kafka 4.4 prints while it joins a group, reads, commits, loses a partition to
    /// a second member and leaves.
    const CONSUMER_LINES: [&str; 8] = [
        r#"{"timestamp":1765700000000,"name":"startup_complete"}"#,
        r#"{"timestamp":1765700000100,"name":"partitions_assigned","partitions":[{"topic":"orders","partition":0},{"topic":"orders","partition":1}]}"#,
        r#"{"timestamp":1765700000200,"name":"records_consumed","count":5,"partitions":[{"topic":"orders","partition":0,"count":3,"minOffset":0,"maxOffset":2},{"topic":"orders","partition":1,"count":2,"minOffset":0,"maxOffset":1}]}"#,
        r#"{"timestamp":1765700000300,"name":"offsets_committed","offsets":[{"topic":"orders","partition":0,"offset":3},{"topic":"orders","partition":1,"offset":2}],"success":true}"#,
        r#"{"timestamp":1765700000400,"name":"partitions_revoked","partitions":[{"topic":"orders","partition":1}]}"#,
        r#"{"timestamp":1765700000500,"name":"offsets_committed","offsets":[],"error":"the group is rebalancing","success":false}"#,
        r#"{"timestamp":1765700000600,"name":"record_data","key":null,"value":"7","topic":"orders","partition":0,"offset":3}"#,
        r#"{"timestamp":1765700000700,"name":"shutdown_complete"}"#,
    ];

    /// What a verifiable producer of Kafka 4.4 prints for two records, one of which it gives up on.
    const PRODUCER_LINES: [&str; 5] = [
        r#"{"timestamp":1765700000000,"name":"startup_complete"}"#,
        r#"{"timestamp":1765700000100,"name":"producer_send_success","key":null,"value":"0","offset":41,"topic":"orders","partition":2}"#,
        r#"{"timestamp":1765700000200,"name":"producer_send_error","key":null,"value":"1","topic":"orders","exception":"class org.apache.kafka.common.errors.TimeoutException","message":"Expiring 1 record(s)"}"#,
        r#"{"timestamp":1765700000300,"name":"shutdown_complete"}"#,
        r#"{"timestamp":1765700000400,"name":"tool_data","sent":2,"acked":1,"target_throughput":-1,"avg_throughput":20.0}"#,
    ];

    fn read<E: Events>(lines: &[&str]) -> E {
        let mut events = E::default();
        for line in lines {
            events.take(line).unwrap_or_else(|reason| panic!("{line}: {reason}"));
        }
        events
    }

    #[test]
    fn a_consumer_holds_what_its_rebalances_gave_it_without_what_they_took() {
        let events: ConsumerEvents = read(&CONSUMER_LINES);

        assert_eq!(events.all().len(), CONSUMER_LINES.len());
        assert_eq!(events.assignment(), BTreeSet::from([TopicPartition::new(ORDERS, 0)]));
        assert_eq!(events.assignments(), 1);
        assert!(events.shut_down());
    }

    #[test]
    fn a_consumer_counts_what_it_read_and_keeps_the_commits_that_the_coordinator_took() {
        let events: ConsumerEvents = read(&CONSUMER_LINES);

        assert_eq!(events.consumed(), 5);
        let of_the_first = events.consumed_of(&TopicPartition::new(ORDERS, 0));
        assert_eq!(of_the_first.len(), 1);
        assert_eq!((of_the_first[0].min_offset, of_the_first[0].max_offset), (0, 2));
        assert_eq!(events.read_up_to(&TopicPartition::new(ORDERS, 0)), Some(2));
        assert_eq!(events.read_up_to(&TopicPartition::new(ORDERS, 2)), None);
        assert_eq!(
            events.committed(),
            BTreeMap::from([(TopicPartition::new(ORDERS, 0), 3), (TopicPartition::new(ORDERS, 1), 2)])
        );
        assert_eq!(events.failed_commits(), ["the group is rebalancing"]);
    }

    #[test]
    fn an_event_that_the_crate_does_not_read_is_another_event() {
        let events: ConsumerEvents = read(&CONSUMER_LINES);

        assert_eq!(events.all()[6], ConsumerEvent::Other);
    }

    #[test]
    fn a_producer_names_what_the_cluster_acknowledged_and_what_it_gave_up_on() {
        let events: ProducerEvents = read(&PRODUCER_LINES);

        let acknowledged = events.acknowledged();
        assert_eq!(acknowledged.len(), 1);
        assert_eq!(acknowledged[0].value, "0");
        assert_eq!(
            events.offsets(),
            BTreeMap::from([(TopicPartition::new(ORDERS, 2), vec![41])])
        );
        assert_eq!(events.acknowledged_on(&TopicPartition::new(ORDERS, 2)), 1);
        assert_eq!(events.acknowledged_on(&TopicPartition::new(ORDERS, 0)), 0);
        let failed = events.failed();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].message.as_deref(), Some("Expiring 1 record(s)"));
        assert_eq!(events.totals(), Some((2, 1)));
        assert!(events.shut_down());
    }

    #[test]
    fn a_line_that_is_no_event_does_not_read() {
        let mut events = ConsumerEvents::default();

        assert!(events.take("SLF4J: No SLF4J providers were found.").is_err());
        assert_eq!(events.all(), []);
    }
}
