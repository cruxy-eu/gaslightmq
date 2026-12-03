//! Topics and their partitions.

use gaslightmq_kernel::prelude::*;

use crate::config::TopicConfigs;
use crate::log::{EpochStart, Log};

/// Where the records of a topic come from, apart from what clients produce.
///
/// Clients produce to every topic, whatever its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecordSource {
    /// Nothing: the topic starts empty.
    Produced,
    /// A data file or a recording, whose batches the World stores.
    Stored,
    /// Virtual records, made up from a template or a schema.
    Virtual,
}

/// A topic of the World.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topic {
    id: TopicId,
    configs: TopicConfigs,
    source: RecordSource,
    partitions: Vec<Partition>,
}

impl Topic {
    pub(crate) fn new(id: TopicId, configs: TopicConfigs, source: RecordSource, partitions: Vec<Partition>) -> Self {
        Self {
            id,
            configs,
            source,
            partitions,
        }
    }

    /// The topic ID.
    pub fn id(&self) -> TopicId {
        self.id
    }

    /// The properties of the topic that differ from those of the cluster.
    pub fn configs(&self) -> &TopicConfigs {
        &self.configs
    }

    /// Where its records come from.
    pub fn source(&self) -> RecordSource {
        self.source
    }

    /// Its partitions, in the order of their numbers, from 0 on.
    pub fn partitions(&self) -> &[Partition] {
        &self.partitions
    }

    /// The partition with this number.
    pub fn partition(&self, partition: PartitionNumber) -> Option<&Partition> {
        self.partitions.get(usize::try_from(partition.value()).ok()?)
    }

    /// The partition with this number, to change its log.
    pub fn partition_mut(&mut self, partition: PartitionNumber) -> Option<&mut Partition> {
        self.partitions.get_mut(usize::try_from(partition.value()).ok()?)
    }

    pub(crate) fn partitions_mut(&mut self) -> &mut Vec<Partition> {
        &mut self.partitions
    }
}

/// A partition of a topic: its replicas, its leader and its log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    replicas: Vec<BrokerId>,
    in_sync_replicas: Vec<BrokerId>,
    leader: Option<BrokerId>,
    leader_epoch: LeaderEpoch,
    leader_epochs: Vec<EpochStart>,
    log: Log,
}

impl Partition {
    /// A partition whose first in-sync replica leads, with the leader epoch 0.
    /// The records that the log starts with were written under that epoch.
    pub(crate) fn new(replicas: Vec<BrokerId>, in_sync_replicas: Vec<BrokerId>, log: Log) -> Self {
        let leader_epoch = LeaderEpoch::from(0);
        let leader_epochs = vec![EpochStart {
            epoch: leader_epoch,
            start_offset: log.log_start(),
        }];
        Self {
            leader: in_sync_replicas.first().copied(),
            replicas,
            in_sync_replicas,
            leader_epoch,
            leader_epochs,
            log,
        }
    }

    /// The nodes that hold a replica, the preferred leader first.
    pub fn replicas(&self) -> &[BrokerId] {
        &self.replicas
    }

    /// The replicas on nodes that are not down, in the order of the replicas.
    pub fn in_sync_replicas(&self) -> &[BrokerId] {
        &self.in_sync_replicas
    }

    /// The node that leads the partition, or `None` while it has no leader.
    pub fn leader(&self) -> Option<BrokerId> {
        self.leader
    }

    /// The current leader epoch.
    pub fn leader_epoch(&self) -> LeaderEpoch {
        self.leader_epoch
    }

    /// Every leader epoch that the log still has records or an end for, oldest first, each with its first offset.
    pub fn leader_epochs(&self) -> &[EpochStart] {
        &self.leader_epochs
    }

    /// The log of the partition.
    pub fn log(&self) -> &Log {
        &self.log
    }

    /// The log of the partition, to append to.
    pub fn log_mut(&mut self) -> &mut Log {
        &mut self.log
    }

    /// The next leader epoch, or `None` when the epoch is the highest.
    pub(crate) fn next_epoch(&self) -> Option<LeaderEpoch> {
        self.leader_epoch.checked_next()
    }

    /// Give the partition `leader`, or no leader, under the next epoch, which the caller checked exists.
    pub(crate) fn elect(&mut self, leader: Option<BrokerId>, epoch: LeaderEpoch) {
        self.leader = leader;
        self.begin_epoch(epoch);
    }

    /// Let the log end at `offset`, under the next epoch, which the caller checked exists.
    pub(crate) fn truncate(&mut self, offset: Offset, epoch: LeaderEpoch) {
        self.log.end_at(offset);
        self.begin_epoch(epoch);
    }

    fn begin_epoch(&mut self, epoch: LeaderEpoch) {
        let start_offset = self.log.high_watermark();
        // As in Kafka, the new epoch replaces every epoch that starts at its offset or later:
        // nothing was written under those, or what was written is gone.
        self.leader_epochs.retain(|start| start.start_offset < start_offset);
        self.leader_epochs.push(EpochStart { epoch, start_offset });
        self.leader_epoch = epoch;
    }

    /// Take `broker` out of the in-sync replicas.
    pub(crate) fn fall_out_of_sync(&mut self, broker: BrokerId) {
        self.in_sync_replicas.retain(|replica| *replica != broker);
    }

    /// Put `broker` back among the in-sync replicas, when it is a replica, in the order of the replicas.
    pub(crate) fn come_in_sync(&mut self, broker: BrokerId) {
        if self.replicas.contains(&broker) && !self.in_sync_replicas.contains(&broker) {
            let in_sync = &self.in_sync_replicas;
            self.in_sync_replicas = self
                .replicas
                .iter()
                .copied()
                .filter(|replica| *replica == broker || in_sync.contains(replica))
                .collect();
        }
    }
}
