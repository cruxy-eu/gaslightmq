//! The records of a data file: one JSON object on each line, stored in batches.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use bytes::Bytes;
use gaslightmq_clock::UtcInstant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Schema, SchemaId, Value};
use gaslightmq_virtual_log::BatchSize;
use gaslightmq_wire::{Record, RecordBatch};
use serde_json::value::RawValue;

use crate::log::StoredBatch;
use crate::start::{StoredLog, instant_of};

/// The milliseconds between two lines without a timestamp.
const LINE_SPACING_MILLIS: u64 = 1000;

/// The keys that a line may have.
const KEYS: [&str; 5] = ["value", "key", "headers", "partition", "timestamp"];

/// What a data file needs of its topic.
pub(super) struct Topic<'a> {
    /// The partitions of the topic.
    pub(super) partitions: NonZeroU32,
    /// The schema of the topic, with the ID of its subject.
    pub(super) schema: Option<&'a (Schema, SchemaId)>,
    /// How many records one batch holds.
    pub(super) batch: BatchSize,
    /// The start of the World, which the last line takes as its timestamp.
    pub(super) start: UtcInstant,
}

/// One line of a data file, as the World stores its record.
struct Line {
    partition: PartitionNumber,
    record: Record,
}

/// Reads the lines of a data file into the stored log of each partition that holds a record.
///
/// # Errors
///
/// What is wrong, with the number of the line, counted from one.
pub(super) fn read(text: &str, topic: &Topic<'_>) -> Result<BTreeMap<PartitionNumber, StoredLog>, String> {
    let lines: Vec<(usize, &str)> = text
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(index, line)| (index + 1, line))
        .collect();
    let count = u64::try_from(lines.len()).unwrap_or(u64::MAX);
    let mut keyless = 0_u32;
    let mut records: BTreeMap<PartitionNumber, Vec<Record>> = BTreeMap::new();
    for (place, (number, line)) in (0_u64..).zip(&lines) {
        let spaced = (count - 1 - place).saturating_mul(LINE_SPACING_MILLIS);
        let line = read_line(line, topic, spaced, &mut keyless).map_err(|reason| format!("line {number}: {reason}"))?;
        records.entry(line.partition).or_default().push(line.record);
    }
    let mut logs = BTreeMap::new();
    for (partition, records) in records {
        logs.insert(partition, stored_log(records, topic.batch)?);
    }
    Ok(logs)
}

/// Reads one line, `spaced` milliseconds before the start when it has no timestamp.
fn read_line(line: &str, topic: &Topic<'_>, spaced: u64, keyless: &mut u32) -> Result<Line, String> {
    let keys: BTreeMap<String, &RawValue> =
        serde_json::from_str(line).map_err(|error| format!("a line is one JSON object: {error}"))?;
    if let Some(unknown) = keys.keys().find(|key| !KEYS.contains(&key.as_str())) {
        return Err(format!(
            "`{unknown}` is no key of a line, which has `value`, `key`, `headers`, `partition` and `timestamp`"
        ));
    }
    let field = |name: &str| keys.get(name).filter(|raw| raw.get() != "null");
    let key: Option<String> = field("key")
        .map(|raw| serde_json::from_str(raw.get()).map_err(|_| "`key` is text".to_owned()))
        .transpose()?;
    let headers: BTreeMap<String, String> = field("headers")
        .map(|raw| {
            serde_json::from_str(raw.get())
                .map_err(|_| "`headers` is a map from the name of a header to its text".to_owned())
        })
        .transpose()?
        .unwrap_or_default();
    let partition = match field("partition") {
        Some(raw) => {
            let partition: u32 = serde_json::from_str(raw.get())
                .map_err(|_| format!("`partition` is a partition number, and not {}", raw.get()))?;
            if partition >= topic.partitions.get() {
                return Err(format!(
                    "`partition` is {partition}, and the topic has {} partitions",
                    topic.partitions
                ));
            }
            partition
        }
        None => {
            if let Some(key) = &key {
                kafka_partition(key.as_bytes(), topic.partitions)
            } else {
                let partition = *keyless % topic.partitions;
                *keyless = keyless.wrapping_add(1);
                partition
            }
        }
    };
    let timestamp = match field("timestamp") {
        Some(raw) => {
            let text: String = serde_json::from_str(raw.get())
                .map_err(|_| "`timestamp` is an instant, written as the `start` of a world is".to_owned())?;
            let instant = instant_of(&text).map_err(|error| format!("`timestamp`: {error}"))?;
            instant.unix_millis()
        }
        None => topic
            .start
            .unix_millis()
            .checked_sub(spaced)
            .ok_or_else(|| "the line lies before 1970: start the world later".to_owned())?,
    };
    let mut record = match field("value") {
        None => Record::empty(),
        Some(raw) => Record::new(value_bytes(raw.get(), topic)?),
    };
    if let Some(key) = key {
        record = record.with_key(key.into_bytes());
    }
    for (name, text) in headers {
        record = record.with_header(name, text.into_bytes());
    }
    record = record.with_timestamp(i64::try_from(timestamp).unwrap_or(i64::MAX));
    let partition = PartitionNumber::new(partition).map_err(|error| format!("`partition`: {error}"))?;
    Ok(Line { partition, record })
}

/// The bytes of the value: the JSON text as the line writes it in a topic of JSON, with the frame of its schema in
/// front when it has one, and the encoding of the schema in every other format.
fn value_bytes(written: &str, topic: &Topic<'_>) -> Result<Vec<u8>, String> {
    let Some((schema, id)) = topic.schema else {
        return Ok(written.as_bytes().to_vec());
    };
    let value = Value::from_json(written).map_err(|error| format!("`value`: {error}"))?;
    let mut bytes = Vec::new();
    schema.frame(*id).write(&mut bytes);
    match schema.format() {
        gaslightmq_schema::Format::Json => {
            schema.fits(&value).map_err(|misfit| format!("`value`: {misfit}"))?;
            bytes.extend_from_slice(written.as_bytes());
        }
        _ => bytes.extend(schema.encode(&value).map_err(|misfit| format!("`value`: {misfit}"))?),
    }
    Ok(bytes)
}

/// The stored log of one partition: its records at the offsets from 0 on, in batches of `batch` records.
fn stored_log(records: Vec<Record>, batch: BatchSize) -> Result<StoredLog, String> {
    let mut batches = Vec::new();
    let mut next = 0_u64;
    let size = usize::try_from(batch.get()).unwrap_or(usize::MAX);
    let mut records = records.into_iter().peekable();
    while records.peek().is_some() {
        let base = next;
        let chunk: Vec<Record> = records
            .by_ref()
            .take(size)
            .zip(base..)
            .map(|(record, offset)| record.with_offset(offset))
            .collect();
        let length = u32::try_from(chunk.len()).unwrap_or(u32::MAX);
        let bytes: Bytes = RecordBatch::new(chunk)
            .encode_as_leader(0)
            .map_err(|error| format!("the records from offset {base} on do not make a batch: {error}"))?;
        let offsets = NonZeroU32::new(length).unwrap_or(NonZeroU32::MIN);
        let base_offset = Offset::new(base).unwrap_or(Offset::ZERO);
        batches.push(StoredBatch::new(base_offset, offsets, bytes));
        next = base + u64::from(length);
    }
    Ok(StoredLog {
        log_start: Offset::ZERO,
        high_watermark: Offset::new(next).unwrap_or(Offset::ZERO),
        batches,
    })
}

/// The partition that Kafka's default partitioner picks for a key: its `murmur2`, with the sign bit cleared, and
/// the rest after a division by the number of partitions.
fn kafka_partition(key: &[u8], partitions: NonZeroU32) -> u32 {
    (murmur2(key) & 0x7fff_ffff) % partitions
}

/// The `murmur2` hash of Kafka's clients, over the bytes of a key.
fn murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let length = data.len();
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Kafka hashes the length as a 32-bit number"
    )]
    let mut h = SEED ^ (length as u32);
    let (chunks, rest) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k = u32::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if rest.len() >= 3 {
        h ^= u32::from(rest[2]) << 16;
    }
    if rest.len() >= 2 {
        h ^= u32::from(rest[1]) << 8;
    }
    if let Some(first) = rest.first() {
        h ^= u32::from(*first);
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_of_example_11_go_where_a_producer_of_kafka_sends_them() {
        let three = NonZeroU32::new(3).unwrap();
        let partitions: Vec<u32> = ["pay-1001", "pay-1002", "pay-1003", "pay-1004"]
            .iter()
            .map(|key| kafka_partition(key.as_bytes(), three))
            .collect();

        assert_eq!(partitions, [2, 1, 2, 2]);
    }

    #[test]
    fn murmur2_gives_what_the_clients_of_kafka_give() {
        // The cases of the test of `murmur2` in Kafka's `UtilsTest`.
        let cases: [(&[u8], i32); 6] = [
            (b"21", -973_932_308),
            (b"foobar", -790_332_482),
            (b"a-little-bit-long-string", -985_981_536),
            (b"a-little-bit-longer-string", -1_486_304_829),
            (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58_897_971),
            (b"abc", 479_470_107),
        ];

        for (key, hash) in cases {
            assert_eq!(murmur2(key).cast_signed(), hash, "{:?}", String::from_utf8_lossy(key));
        }
    }
}
