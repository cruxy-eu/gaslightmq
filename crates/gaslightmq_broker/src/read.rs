//! Reading the World without being a client: its state at the instant of the clock, and the records of a partition.

use gaslightmq_clock::Clock;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{Log, Stretch, World};

use crate::broker::Broker;

/// A record of the log of a partition, as whoever reads the World without being a client finds it.
///
/// [`Broker::records`] gives them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    /// The record as a consumer reads it, with its offset and its timestamp.
    pub record: Record,
    /// Whether the broker made the record up, as a virtual record, or holds it: a record that a client produced, or
    /// one of a data file.
    pub made_up: bool,
}

impl Broker {
    /// The World at the instant of the clock: the virtual records that arrived by now lie in its logs, as the next
    /// call of a client finds them.
    ///
    /// [`world`](Self::world) is the World as the last call left it.
    pub fn world_now(&mut self) -> &World {
        let now = self.clock().now();
        self.log.arrive(&mut self.world, now);
        &self.world
    }

    /// The records of `partition` from `offset` on, `count` of them at most, as its log holds them at the instant of
    /// the clock.
    ///
    /// It reads the log as a consumer would, without being one: no call happens, no node is asked, so a partition
    /// without a leader reads too, and nothing waits. An offset outside the log gives no record, and so does the
    /// offset of its end. The read ends early at virtual records that cannot be made.
    ///
    /// `None` when the World has no such partition.
    pub fn records(&mut self, partition: &TopicPartition, offset: Offset, count: usize) -> Option<Vec<LogRecord>> {
        let now = self.clock().now();
        let log = self.world_now().partition(partition)?.log();
        let mut records = Vec::new();
        if offset < log.log_start() || log.high_watermark() <= offset {
            return Some(records);
        }
        let mut next = offset;
        while records.len() < count {
            let from = next;
            let batch = self.log.batch_at(&mut self.world, partition, from, now);
            let Some(Ok(batches)) = batch.as_ref().map(RecordBatch::decode_all) else {
                break;
            };
            let log = self.world.partition(partition)?.log();
            // A batch holds the records before the offset too.
            let at_or_after = batches
                .into_iter()
                .flat_map(|batch| batch.records)
                .filter_map(|record| Some((Offset::new(record.offset?.value()).ok()?, record)))
                .filter(|(at, _)| *at >= from);
            for (at, record) in at_or_after.take(count - records.len()) {
                records.push(LogRecord {
                    record,
                    made_up: made_up(log, at),
                });
                next = at.checked_add(1)?;
            }
            // The end of the log.
            if next == from {
                break;
            }
        }
        Some(records)
    }
}

/// Whether the record at `offset` of the log is a virtual record: it lies in a stretch that the World stores no
/// batch for.
fn made_up(log: &Log, offset: Offset) -> bool {
    let stretches = log.stretches();
    let after = stretches.partition_point(|stretch| stretch.base_offset() <= offset);
    after
        .checked_sub(1)
        .and_then(|at| stretches.get(at))
        .is_some_and(|stretch| !matches!(stretch, Stretch::Stored(_)))
}
