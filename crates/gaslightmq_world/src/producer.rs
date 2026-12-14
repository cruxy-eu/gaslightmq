//! Idempotent producers: their IDs, their epochs and their sequence numbers.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;

/// How many of its last batches on a partition the World remembers of an idempotent producer, as Kafka does.
///
/// A producer has at most that many batches in flight on a connection, so a retry is always one of them.
pub const PRODUCER_BATCHES_RETAINED: usize = 5;

/// A batch that an idempotent producer appended to a partition: what tells a retry of it from a new batch,
/// and what the answer to that retry says again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProducerBatch {
    /// The epoch of the producer that wrote the batch.
    pub epoch: ProducerEpoch,
    /// The sequence number of its first record.
    pub first_sequence: i32,
    /// The sequence number of its last record.
    pub last_sequence: i32,
    /// The offset of its first record.
    pub base_offset: Offset,
    /// The offset of its last record.
    pub last_offset: Offset,
    /// The highest timestamp of its records, in milliseconds since 1970: the time at which the log appended it, for a
    /// topic whose records keep the time of their append. Kafka answers the retry of the batch with it.
    pub max_timestamp: i64,
}

/// An idempotent producer that the World gave an ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Producer {
    epoch: ProducerEpoch,
    sequences: BTreeMap<TopicPartition, i32>,
    batches: BTreeMap<TopicPartition, Vec<ProducerBatch>>,
}

impl Producer {
    fn new() -> Self {
        Self {
            epoch: ProducerEpoch::from(0),
            sequences: BTreeMap::new(),
            batches: BTreeMap::new(),
        }
    }

    /// The epoch of the producer's ID.
    pub fn epoch(&self) -> ProducerEpoch {
        self.epoch
    }

    /// The sequence number of the last batch that the producer appended to each partition.
    pub fn sequences(&self) -> &BTreeMap<TopicPartition, i32> {
        &self.sequences
    }

    /// The sequence numbers, to change.
    pub fn sequences_mut(&mut self) -> &mut BTreeMap<TopicPartition, i32> {
        &mut self.sequences
    }

    /// The last batches that the producer appended to `partition`, oldest first,
    /// at most [`PRODUCER_BATCHES_RETAINED`] of them.
    pub fn batches(&self, partition: &TopicPartition) -> &[ProducerBatch] {
        self.batches.get(partition).map_or(&[], Vec::as_slice)
    }

    /// Remember that the producer appended `batch` to `partition`, with the sequence number of its last record.
    ///
    /// A batch of a newer epoch than the ones before it starts the producer's batches on that partition again.
    /// The oldest batch goes when the producer has more than [`PRODUCER_BATCHES_RETAINED`].
    pub fn appended(&mut self, partition: TopicPartition, batch: ProducerBatch) {
        self.sequences.insert(partition.clone(), batch.last_sequence);
        let batches = self.batches.entry(partition).or_default();
        if batches.last().is_some_and(|last| last.epoch != batch.epoch) {
            batches.clear();
        }
        batches.push(batch);
        if batches.len() > PRODUCER_BATCHES_RETAINED {
            batches.remove(0);
        }
    }
}

/// The producers of a World, and the ID that the next one gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Producers {
    next: u64,
    producers: BTreeMap<ProducerId, Producer>,
}

impl Producers {
    /// No producer has an ID yet, and the first gets the ID 0.
    pub(crate) fn new() -> Self {
        Self {
            next: 0,
            producers: BTreeMap::new(),
        }
    }

    /// Give the next producer its ID, with the epoch 0.
    ///
    /// Returns `None` when every producer ID is taken.
    pub fn init(&mut self) -> Option<ProducerId> {
        let mut id = ProducerId::new(self.next).ok()?;
        // A producer may have written with an ID before the World gave it out: that ID is taken.
        while self.producers.contains_key(&id) {
            self.next += 1;
            id = ProducerId::new(self.next).ok()?;
        }
        self.next += 1;
        self.producers.insert(id, Producer::new());
        Some(id)
    }

    /// The producer with this ID, which the World adds, with the epoch 0, when it never gave the ID out.
    ///
    /// A broker of Kafka takes the batches of a producer ID that it did not give out, as it takes those of any
    /// producer without batches in a partition: the World remembers them the same way.
    pub fn get_or_insert(&mut self, id: ProducerId) -> &mut Producer {
        self.producers.entry(id).or_insert_with(Producer::new)
    }

    /// The producer with this ID.
    pub fn get(&self, id: ProducerId) -> Option<&Producer> {
        self.producers.get(&id)
    }

    /// The producer with this ID, to change.
    pub fn get_mut(&mut self, id: ProducerId) -> Option<&mut Producer> {
        self.producers.get_mut(&id)
    }

    /// Every producer, by ID.
    pub fn iter(&self) -> impl Iterator<Item = (ProducerId, &Producer)> {
        self.producers.iter().map(|(id, producer)| (*id, producer))
    }

    /// Forget the sequence numbers on the partitions of `topic`.
    pub(crate) fn forget_topic(&mut self, topic: &TopicName) {
        for producer in self.producers.values_mut() {
            producer.sequences.retain(|partition, _| partition.topic() != topic);
            producer.batches.retain(|partition, _| partition.topic() != topic);
        }
    }
}
