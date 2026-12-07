//! What the calls of a recording show of the cluster behind them.
//!
//! A reading hands every call of a recording to [`Seen`], which reads the frames of three APIs and keeps what the
//! cluster answered: its brokers and its topics from the answers to Metadata, and the offsets and the batches of
//! each partition from the accepted Produce calls and the answers to Fetch.
//!
//! A call counts with its truth: the answer of the backend. A call that a lie ended before it was forwarded has
//! none, and neither has a call whose frames the recording withheld, so neither shows anything.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_recording::{CallView, FrameSlot};
use gaslightmq_wire::messages::{ApiKey as WireApi, FetchResponse, MetadataResponse, ProduceRequest, ProduceResponse};
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{StoredBatch, StoredLog};

use crate::batch::{WholeBatch, whole_batches};

/// The error code with which a cluster says that nothing is wrong.
const NO_ERROR: i16 = 0;

/// The topic ID that names no topic: a message of a version that names its topics by their names holds it.
const NO_TOPIC_ID: [u8; 16] = [0; 16];

/// Whether a reading keeps the batches of the partitions, or only says which partitions it saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Batches {
    /// The reading copies every batch out of the recording.
    Kept,
    /// The reading keeps no batch and no offset: it wants the structure of the cluster alone.
    Skipped,
}

/// A topic as a message names it: by its name, or by its ID alone in the later versions of Produce and Fetch.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum NamedTopic {
    Name(TopicName),
    Id([u8; 16]),
}

impl NamedTopic {
    /// The topic that a message names with `name` and `id`, or `None` when it names none that reads.
    fn of(name: &str, id: [u8; 16]) -> Option<Self> {
        if !name.is_empty() {
            TopicName::new(name).ok().map(Self::Name)
        } else if id != NO_TOPIC_ID {
            Some(Self::Id(id))
        } else {
            None
        }
    }
}

/// What the answers to Metadata told of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ToldTopic {
    partitions: u32,
    replication: Option<NonZeroU32>,
    internal: bool,
}

/// What the calls showed of the log of one partition.
#[derive(Debug, Clone, Default)]
struct SeenLog {
    /// The lowest offset that an answer of the cluster named for the partition.
    lowest: Option<Offset>,
    /// The offset after the highest that an answer of the cluster named.
    end: Option<Offset>,
    /// The batches by their base offsets, each once.
    batches: BTreeMap<Offset, StoredBatch>,
}

impl SeenLog {
    /// An answer named `offset` as one that the log holds, or starts at. Kafka writes "no offset" as `-1`.
    fn holds(&mut self, offset: i64) {
        if let Ok(offset) = Offset::try_from(offset) {
            self.lowest = Some(self.lowest.map_or(offset, |lowest| lowest.min(offset)));
        }
    }

    /// An answer named `offset` as the end of the log: the offset after its last record.
    fn ends_at(&mut self, offset: i64) {
        if let Ok(offset) = Offset::try_from(offset) {
            self.end = Some(self.end.map_or(offset, |end| end.max(offset)));
        }
    }

    /// The cluster holds `batch` at `base_offset`. The log keeps the first batch that it saw at an offset.
    fn batch(&mut self, base_offset: i64, batch: &WholeBatch, bytes: impl FnOnce() -> Bytes) {
        let Ok(base_offset) = Offset::try_from(base_offset) else {
            return;
        };
        self.holds(base_offset.into());
        if let Some(next) = base_offset.checked_add(u64::from(batch.offsets.get())) {
            self.ends_at(next.into());
            self.batches
                .entry(base_offset)
                .or_insert_with(|| StoredBatch::new(base_offset, batch.offsets, bytes()));
        }
    }

    /// The log as a World stores it, or `None` when no answer named an offset of the partition.
    ///
    /// The batches lie in the order of their offsets. A batch that lies over the one before it is left out: the
    /// recording saw the same offsets twice, and the log holds each once.
    fn stored(self) -> Option<StoredLog> {
        let first = self.batches.keys().next().copied();
        let log_start = [self.lowest, first].into_iter().flatten().min().or(self.end)?;
        let mut next = log_start;
        let mut batches = Vec::new();
        for batch in self.batches.into_values() {
            if batch.base_offset() < next {
                continue;
            }
            let Some(after) = batch.next_offset() else {
                continue;
            };
            next = after;
            batches.push(batch);
        }
        let high_watermark = self.end.map_or(next, |end| end.max(next));
        Some(StoredLog {
            log_start,
            high_watermark,
            batches,
        })
    }
}

/// What the calls of a recording show of the cluster behind them, while a reading goes through them.
#[derive(Debug, Clone)]
pub(crate) struct Seen {
    batches: Batches,
    brokers: BTreeSet<BrokerId>,
    topics: BTreeMap<TopicName, ToldTopic>,
    names: BTreeMap<[u8; 16], TopicName>,
    logs: BTreeMap<(NamedTopic, PartitionNumber), SeenLog>,
}

impl Seen {
    /// Nothing yet, for a reading that keeps the batches or skips them.
    pub(crate) fn new(batches: Batches) -> Self {
        Self {
            batches,
            brokers: BTreeSet::new(),
            topics: BTreeMap::new(),
            names: BTreeMap::new(),
            logs: BTreeMap::new(),
        }
    }

    /// Takes what `call` shows: the truth of a Metadata, a Produce or a Fetch, with the request that it answers.
    /// Every other call, and a call without frames that decode, shows nothing.
    pub(crate) fn call(&mut self, call: &CallView<'_>) {
        let frame = |slot| call.frame(slot).ok().and_then(|recorded| recorded.frame());
        let Some(request) = frame(FrameSlot::Request).and_then(|frame| Request::decode(frame).ok()) else {
            return;
        };
        let api = request.api();
        if !matches!(api.known(), Some(WireApi::Metadata | WireApi::Produce | WireApi::Fetch)) {
            return;
        }
        let Some(truth) = frame(FrameSlot::Truth).and_then(|frame| Response::decode(api, frame).ok()) else {
            return;
        };
        match api.known() {
            Some(WireApi::Metadata) => {
                if let Ok(answer) = truth.body::<MetadataResponse>() {
                    self.metadata(&answer);
                }
            }
            Some(WireApi::Produce) => {
                if let (Ok(produce), Ok(answer)) = (request.body::<ProduceRequest>(), truth.body::<ProduceResponse>()) {
                    self.produce(&produce, &answer);
                }
            }
            Some(WireApi::Fetch) => {
                if let Ok(answer) = truth.body::<FetchResponse>() {
                    self.fetch(&answer);
                }
            }
            _ => {}
        }
    }

    /// The brokers and the topics that an answer to Metadata names.
    fn metadata(&mut self, answer: &MetadataResponse) {
        for broker in &answer.brokers {
            self.broker(broker.node_id.0);
        }
        for topic in answer.topics.iter().filter(|topic| topic.error_code == NO_ERROR) {
            let Some(name) = topic.name.as_ref().and_then(|name| TopicName::new(name.as_str()).ok()) else {
                continue;
            };
            let id = topic.topic_id.into_bytes();
            if id != NO_TOPIC_ID {
                self.names.insert(id, name.clone());
            }
            let replicas = topic
                .partitions
                .iter()
                .map(|partition| partition.replica_nodes.len())
                .max();
            for replica in topic.partitions.iter().flat_map(|partition| &partition.replica_nodes) {
                self.broker(replica.0);
            }
            let told = ToldTopic {
                partitions: u32::try_from(topic.partitions.len()).unwrap_or(u32::MAX),
                replication: replicas
                    .and_then(|replicas| u32::try_from(replicas).ok())
                    .and_then(NonZeroU32::new),
                internal: topic.is_internal,
            };
            // A topic only gains partitions, so the answer with the most of them is the latest.
            let known = self.topics.entry(name).or_insert(told);
            if told.partitions >= known.partitions {
                *known = told;
            }
        }
    }

    /// The batches of a Produce that the cluster accepted, at the offsets that its answer gave them.
    fn produce(&mut self, produce: &ProduceRequest, answer: &ProduceResponse) {
        let mut accepted = BTreeMap::new();
        for topic in &answer.responses {
            let Some(named) = NamedTopic::of(topic.name.as_str(), topic.topic_id.into_bytes()) else {
                continue;
            };
            for partition in topic
                .partition_responses
                .iter()
                .filter(|partition| partition.error_code == NO_ERROR)
            {
                if let Ok(number) = PartitionNumber::try_from(partition.index) {
                    accepted.insert(
                        (named.clone(), number),
                        (partition.base_offset, partition.log_start_offset),
                    );
                }
            }
        }
        for topic in &produce.topic_data {
            let Some(named) = NamedTopic::of(topic.name.as_str(), topic.topic_id.into_bytes()) else {
                continue;
            };
            for partition in &topic.partition_data {
                let Ok(number) = PartitionNumber::try_from(partition.index) else {
                    continue;
                };
                let Some((base_offset, log_start)) = accepted.get(&(named.clone(), number)).copied() else {
                    continue;
                };
                let Some(log) = self.log_of(named.clone(), number) else {
                    continue;
                };
                log.holds(log_start);
                // The batches of a partition take the offsets from the one that the answer names on, in their order.
                let mut at = base_offset;
                for batch in partition.records.as_ref().map_or_default(whole_batches) {
                    log.batch(at, &batch, || batch.copied_at(at));
                    at = at.saturating_add(i64::from(batch.offsets.get()));
                }
            }
        }
    }

    /// The batches of an answer to a Fetch, and where the answer says the log of each partition starts and ends.
    fn fetch(&mut self, answer: &FetchResponse) {
        for topic in &answer.responses {
            let Some(named) = NamedTopic::of(topic.topic.as_str(), topic.topic_id.into_bytes()) else {
                continue;
            };
            for partition in topic
                .partitions
                .iter()
                .filter(|partition| partition.error_code == NO_ERROR)
            {
                let Ok(number) = PartitionNumber::try_from(partition.partition_index) else {
                    continue;
                };
                let Some(log) = self.log_of(named.clone(), number) else {
                    continue;
                };
                log.holds(partition.log_start_offset);
                log.ends_at(partition.high_watermark);
                for batch in partition.records.as_ref().map_or_default(whole_batches) {
                    log.batch(batch.base_offset, &batch, || batch.copied());
                }
            }
        }
    }

    /// The log of a partition that an answer of the cluster named without an error, for a reading that keeps the
    /// batches. Every reading notes that the cluster has the partition.
    fn log_of(&mut self, topic: NamedTopic, partition: PartitionNumber) -> Option<&mut SeenLog> {
        let log = self.logs.entry((topic, partition)).or_default();
        (self.batches == Batches::Kept).then_some(log)
    }

    /// An answer named the broker with this ID. Kafka writes "no broker" as `-1`.
    fn broker(&mut self, id: i32) {
        if let Ok(broker) = BrokerId::try_from(id) {
            self.brokers.insert(broker);
        }
    }

    /// What the calls showed, with every topic by its name.
    ///
    /// A partition that a message named by the ID of its topic belongs to the topic that an answer to Metadata gave
    /// that ID. A partition whose topic ID no answer named is left out: nothing says which topic it is.
    pub(crate) fn shown(self) -> Shown {
        let mut topics: BTreeMap<TopicName, ShownTopic> = self
            .topics
            .into_iter()
            .map(|(name, told)| {
                let shown = ShownTopic {
                    partitions: told.partitions,
                    replication: told.replication,
                    internal: told.internal,
                    logs: BTreeMap::new(),
                };
                (name, shown)
            })
            .collect();
        for ((named, partition), log) in self.logs {
            let name = match named {
                NamedTopic::Name(name) => name,
                NamedTopic::Id(id) => match self.names.get(&id) {
                    Some(name) => name.clone(),
                    None => continue,
                },
            };
            let topic = topics.entry(name).or_default();
            topic.partitions = topic.partitions.max(partition.value().saturating_add(1));
            if let Some(stored) = log.stored() {
                topic.logs.insert(partition, stored);
            }
        }
        Shown {
            brokers: self.brokers,
            topics,
        }
    }
}

/// What the calls of a recording showed of the cluster behind them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Shown {
    /// The ID of every broker that an answer to Metadata named: as a node of the cluster, or as a replica.
    pub(crate) brokers: BTreeSet<BrokerId>,
    /// Every topic that the cluster knew, by its name.
    pub(crate) topics: BTreeMap<TopicName, ShownTopic>,
}

/// A topic that the cluster knew: an answer to Metadata told of it, or the cluster answered a Produce or a Fetch on
/// one of its partitions without an error.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ShownTopic {
    /// How many partitions the topic has: as many as the latest answer to Metadata told, and at least one more than
    /// the highest number of a partition that the cluster answered on.
    pub(crate) partitions: u32,
    /// How many replicas a partition of the topic has, when an answer to Metadata told.
    pub(crate) replication: Option<NonZeroU32>,
    /// Whether the topic is one of the cluster's own, such as `__consumer_offsets`.
    pub(crate) internal: bool,
    /// The log of each partition whose offsets an answer named, for a reading that keeps the batches.
    pub(crate) logs: BTreeMap<PartitionNumber, StoredLog>,
}
