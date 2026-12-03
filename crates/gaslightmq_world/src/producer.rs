//! Idempotent producers: their IDs, their epochs and their sequence numbers.

use std::collections::BTreeMap;

use gaslightmq_kernel::prelude::*;

/// An idempotent producer that the World gave an ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Producer {
    epoch: ProducerEpoch,
    sequences: BTreeMap<TopicPartition, i32>,
}

impl Producer {
    fn new() -> Self {
        Self {
            epoch: ProducerEpoch::from(0),
            sequences: BTreeMap::new(),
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
        let id = ProducerId::new(self.next).ok()?;
        self.next += 1;
        self.producers.insert(id, Producer::new());
        Some(id)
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
        }
    }
}
