//! The records of a recording, as the source of the topics of a World.

use std::collections::BTreeMap;

use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{StoredLog, TopicRecords};

use crate::seen::Shown;

/// The records that a recording captured, as the logs that the topics of a World start with.
///
/// [`read`](RecordedRecords::read) reads them from a recording, and whoever starts a broker from a world whose
/// topics name that recording gives each topic its logs with [`of`](RecordedRecords::of).
///
/// | The log of a partition | Is |
/// |---|---|
/// | Its batches | Those of the Produce calls that the cluster accepted, at the offsets that the cluster gave them, and those of the answers to Fetch, each once. A batch is the bytes that it was: its offsets, its timestamps, its keys, its values and its headers. |
/// | Its start | The lowest offset that a batch or an answer of the cluster named for the partition. |
/// | Its end | The offset after the highest that a batch or an answer of the cluster named. |
/// | Between two batches | Empty where the recording saw no batch, as in a topic that Kafka compacted. |
///
/// The batches are copies of their own, so the records keep no buffer of the recording in memory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedRecords {
    logs: BTreeMap<TopicName, BTreeMap<PartitionNumber, StoredLog>>,
}

impl RecordedRecords {
    /// The records of what the calls of a recording showed.
    pub(crate) fn of_the_shown(shown: Shown) -> Self {
        let logs = shown
            .topics
            .into_iter()
            .map(|(name, topic)| (name, topic.logs))
            .filter(|(_, logs)| !logs.is_empty())
            .collect();
        Self { logs }
    }

    /// The records that a topic of `partitions` partitions starts with: the stored log of each of its partitions
    /// that the recording saw.
    ///
    /// A partition that the recording saw nothing of starts empty, and so does a topic that it saw nothing of.
    /// A log of a partition that the topic does not have is left out.
    pub fn of(&self, topic: &TopicName, partitions: PartitionCount) -> TopicRecords {
        let logs = self.logs.get(topic).into_iter().flatten();
        TopicRecords::Stored(
            logs.filter(|(partition, _)| partition.value() < partitions.value())
                .map(|(partition, log)| (*partition, log.clone()))
                .collect(),
        )
    }

    /// The log of one partition, or `None` when the recording saw no offset of it.
    pub fn log(&self, partition: &TopicPartition) -> Option<&StoredLog> {
        self.logs.get(partition.topic())?.get(&partition.partition())
    }

    /// Every topic that the recording holds a log of, in the order of their names.
    pub fn topics(&self) -> impl Iterator<Item = &TopicName> {
        self.logs.keys()
    }
}
