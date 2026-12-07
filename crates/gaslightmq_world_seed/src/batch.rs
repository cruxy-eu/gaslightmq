//! The record batches of a `records` field, each as the bytes that it is.
//!
//! A World stores a batch as its bytes, and knows where it lies. This module cuts the `records` of a partition into
//! its whole batches, and reads from the header of each where it lies: its base offset, and how many offsets it
//! spans. It decodes no record.

use std::num::NonZeroU32;

use bytes::{Bytes, BytesMut};

/// The base offset (8 bytes) and the length of the rest (4 bytes), in front of every batch.
const PREFIX: usize = 12;
/// The whole header of a batch of the current format: 61 bytes, before its first record.
const HEADER: usize = 61;
/// The magic byte of the current format, the only one whose header says how many offsets a batch spans.
const CURRENT_MAGIC: u8 = 2;

const BASE_OFFSET: std::ops::Range<usize> = 0..8;
const LENGTH: std::ops::Range<usize> = 8..12;
const MAGIC: usize = 16;
const LAST_OFFSET_DELTA: std::ops::Range<usize> = 23..27;

/// One whole batch of the current format, where it lies in the `records` of a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WholeBatch {
    /// The base offset that the batch says: its own in an answer to a Fetch, and zero in a Produce.
    pub(crate) base_offset: i64,
    /// How many offsets the batch spans: its last offset delta and one.
    pub(crate) offsets: NonZeroU32,
    /// The bytes of the batch, as a slice of the `records` that held it.
    bytes: Bytes,
}

impl WholeBatch {
    /// The bytes of the batch as they are, in a buffer of their own.
    pub(crate) fn copied(&self) -> Bytes {
        Bytes::copy_from_slice(&self.bytes)
    }

    /// The bytes of the batch at `base_offset`, in a buffer of their own.
    ///
    /// The base offset lies outside the checksum of a batch, so the batch stays intact.
    pub(crate) fn copied_at(&self, base_offset: i64) -> Bytes {
        let mut bytes = BytesMut::from(&self.bytes[..]);
        bytes[BASE_OFFSET].copy_from_slice(&base_offset.to_be_bytes());
        bytes.freeze()
    }
}

/// The whole batches of the current format in the `records` of a partition, in their order.
///
/// An answer to a Fetch may end in the middle of a batch, when the broker cut it off at the size the client asked
/// for: that last piece is left out, as a client of Kafka skips it. So is a batch of an older format, whose header
/// does not say how many offsets it spans, and everything behind a length that no batch has.
pub(crate) fn whole_batches(records: &Bytes) -> Vec<WholeBatch> {
    let mut batches = Vec::new();
    let mut rest = records.clone();
    while rest.len() >= PREFIX {
        let Ok(length) = usize::try_from(read_i32(&rest, LENGTH)) else {
            break;
        };
        let Some(whole) = PREFIX.checked_add(length).filter(|whole| *whole <= rest.len()) else {
            break;
        };
        let bytes = rest.split_to(whole);
        if bytes.len() < HEADER || bytes[MAGIC] != CURRENT_MAGIC {
            continue;
        }
        let spans = u32::try_from(read_i32(&bytes, LAST_OFFSET_DELTA))
            .ok()
            .and_then(|delta| delta.checked_add(1))
            .and_then(NonZeroU32::new);
        if let Some(offsets) = spans {
            batches.push(WholeBatch {
                base_offset: read_i64(&bytes, BASE_OFFSET),
                offsets,
                bytes,
            });
        }
    }
    batches
}

fn read_i32(bytes: &[u8], at: std::ops::Range<usize>) -> i32 {
    bytes
        .get(at)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(-1, i32::from_be_bytes)
}

fn read_i64(bytes: &[u8], at: std::ops::Range<usize>) -> i64 {
    bytes
        .get(at)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(-1, i64::from_be_bytes)
}

#[cfg(test)]
mod tests {
    use gaslightmq_wire::{Record, RecordBatch};

    use super::*;

    /// The offsets that a cluster gave the two records of a batch of these tests.
    const GIVEN_BY_THE_CLUSTER: [u64; 2] = [40, 41];

    /// How many orders a batch of these tests holds.
    const TWO_ORDERS: usize = 2;
    const THREE_ORDERS: usize = 3;

    fn orders(count: usize) -> Bytes {
        let records: Vec<Record> = (0..count)
            .map(|number| Record::new(format!("order-{number}")))
            .collect();
        RecordBatch::new(records).encode().unwrap()
    }

    #[test]
    fn the_batches_of_a_field_come_one_by_one_with_the_offsets_that_each_spans() {
        let (two, three) = (orders(TWO_ORDERS), orders(THREE_ORDERS));
        let field = Bytes::from([&two[..], &three[..]].concat());

        let batches = whole_batches(&field);

        let spans: Vec<usize> = batches.iter().map(|batch| batch.offsets.get() as usize).collect();
        assert_eq!(spans, [TWO_ORDERS, THREE_ORDERS]);
        assert_eq!(batches[0].copied(), two);
        assert_eq!(batches[1].copied(), three);
    }

    #[test]
    fn a_last_batch_that_is_cut_off_is_left_out() {
        let whole = orders(TWO_ORDERS);
        let cut = Bytes::from([&whole[..], &whole[..whole.len() - 3]].concat());

        assert_eq!(whole_batches(&cut).len(), 1);
        assert_eq!(whole_batches(&Bytes::new()), []);
    }

    #[test]
    fn a_batch_at_another_base_offset_still_decodes_with_its_records_there() {
        let produced = orders(TWO_ORDERS);

        let [first, _] = GIVEN_BY_THE_CLUSTER.map(u64::cast_signed);
        let stored = whole_batches(&produced)[0].copied_at(first);

        let decoded = RecordBatch::decode_all(&stored).unwrap();
        let offsets: Vec<u64> = decoded[0]
            .records
            .iter()
            .filter_map(|record| record.offset.map(|offset| offset.value()))
            .collect();
        assert_eq!(offsets, GIVEN_BY_THE_CLUSTER);
        assert_eq!(whole_batches(&stored)[0].base_offset, first);
    }
}
