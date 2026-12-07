//! A preview of the records of a partition of the World, from an offset on, decoded.

use gaslightmq_clock::UtcInstant;
use gaslightmq_environment::EnvironmentName;
use gaslightmq_kernel::{Offset, PartitionNumber, TopicName, TopicPartition};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::Operation;

/// Read the records of a partition of the World from an offset on, decoded with the schema of their topic.
///
/// A preview reads the log as a consumer would, without being one: no call happens, no session opens, and no
/// recording and no journal holds it. It changes nothing.
///
/// The answer holds as many records as the request asks for, and at most as many as the process gives in one answer.
/// An offset outside the log gives no record, and the answer still says where the log starts and ends.
///
/// ```
/// use gaslightmq_control_api::kernel::{Offset, PartitionNumber};
/// use gaslightmq_control_api::prelude::*;
///
/// let preview = PreviewRecords {
///     environment: "orders-sim".parse().expect("an environment name"),
///     topic: "orders".parse().expect("a topic name"),
///     partition: PartitionNumber::from(0),
///     offset: Offset::from(30_000_000),
///     count: 1,
/// };
/// let request = serde_json::to_value(AnyOperation::from(preview)).expect("a request has a form");
/// assert_eq!(
///     request,
///     serde_json::json!({
///         "operation": "preview-records",
///         "environment": "orders-sim",
///         "topic": "orders",
///         "partition": 0,
///         "offset": 30_000_000,
///         "count": 1,
///     }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRecords {
    /// The environment.
    pub environment: EnvironmentName,
    /// The topic.
    pub topic: TopicName,
    /// The partition of the topic.
    pub partition: PartitionNumber,
    /// The offset of the first record.
    pub offset: Offset,
    /// How many records the answer holds at most.
    pub count: u32,
}

impl Operation for PreviewRecords {
    type Answer = PreviewedRecords;
    type Error = PreviewRecordsError;
}

/// The records of a partition from an offset on, with where its log starts and ends.
///
/// With `serde`, it is `{ "log_start": 0, "end": 33333334, "records": [ … ] }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewedRecords {
    /// The offset at which the log of the partition starts.
    pub log_start: Offset,
    /// The offset after the last record of the log.
    pub end: Offset,
    /// The records from the offset on, in the order of their offsets.
    #[serde(default)]
    pub records: Vec<PreviewedRecord>,
}

/// One record of a [preview](PreviewRecords), decoded.
///
/// With `serde`, it is a map:
/// `{ "offset": 30000000, "timestamp": "2025-09-07T06:13:21.000Z", "virtual": true, "key": "order-90000000", "value": { … } }`.
/// A record that the broker holds leaves `virtual` out, and a record without a key, a value or headers leaves that out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewedRecord {
    /// The offset of the record.
    pub offset: Offset,
    /// The timestamp of the record.
    pub timestamp: UtcInstant,
    /// Whether the broker made the record up, as a virtual record, or holds it.
    #[serde(rename = "virtual", default, skip_serializing_if = "std::ops::Not::not")]
    pub made_up: bool,
    /// The key of the record, or `None` for a record without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<RecordData>,
    /// The value of the record, or `None` for a record without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<RecordData>,
    /// The headers of the record, in their order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<RecordHeader>,
}

/// A header of a [previewed record](PreviewedRecord): its name and its value.
///
/// With `serde`, it is `{ "key": "trace-id", "value": "4bf92f35" }`, which leaves out a value that the header does not
/// have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordHeader {
    /// The name of the header.
    pub key: String,
    /// The value of the header, or `None` for a header without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<RecordData>,
}

/// A key, a value or the value of a header of a [previewed record](PreviewedRecord), decoded where it can be.
///
/// - A value of a topic with a [format](crate::RecordFormat) is decoded, and given as JSON.
/// - A value of a topic without one, a value that does not decode, a key and the value of a header are given as text
///   when they are UTF-8: a JSON string.
/// - Anything else is given as its bytes.
///
/// With `serde`, JSON is itself, and bytes are `{ "bytes": "…" }` in Base64.
/// A map that holds only a `bytes` key with Base64 in it reads as bytes.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let bytes = RecordData::Bytes(vec![0, 0, 0, 0, 1, 0xff]);
/// assert_eq!(serde_json::to_value(&bytes).expect("a form"), serde_json::json!({ "bytes": "AAAAAAH/" }));
/// assert_eq!(serde_json::from_value::<RecordData>(serde_json::json!({ "bytes": "AAAAAAH/" })).expect("bytes"), bytes);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordData {
    /// The data as JSON: decoded with the format of its topic, or UTF-8 text as a JSON string.
    Json(Value),
    /// The data as its bytes, which are neither decoded nor UTF-8.
    Bytes(Vec<u8>),
}

/// The key of the map that holds bytes.
const BYTES: &str = "bytes";

impl Serialize for RecordData {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            RecordData::Json(value) => value.serialize(serializer),
            RecordData::Bytes(bytes) => {
                let mut map = serde_json::Map::new();
                map.insert(BYTES.to_owned(), Value::String(base64::encode(bytes)));
                map.serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for RecordData {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if let Value::Object(map) = &value
            && map.len() == 1
            && let Some(Value::String(text)) = map.get(BYTES)
        {
            return base64::decode(text)
                .map(RecordData::Bytes)
                .ok_or_else(|| D::Error::custom(format_args!("{text:?} is no Base64")));
        }
        Ok(RecordData::Json(value))
    }
}

/// Why the control plane did not [preview the records](PreviewRecords) of a partition.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = PreviewRecordsError::UnknownPartition {
///     environment: "orders-sim".parse().expect("an environment name"),
///     partition: "orders.eu/9".parse().expect("a topic partition"),
/// };
/// assert_eq!(error.to_string(), "the World of environment \"orders-sim\" has no partition orders.eu/9");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum PreviewRecordsError {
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
    /// The World has no such topic, or the topic has no such partition.
    #[error("the World of environment {:?} has no partition {partition}", .environment.as_str())]
    UnknownPartition {
        environment: EnvironmentName,
        partition: TopicPartition,
    },
}

/// Base64 with its standard alphabet and padding, as bytes of a record travel.
mod base64 {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const PAD: u8 = b'=';

    /// The Base64 text of `bytes`.
    pub(super) fn encode(bytes: &[u8]) -> String {
        let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
        for chunk in bytes.chunks(3) {
            let group = chunk.iter().enumerate().fold(0u32, |group, (index, &byte)| {
                group | (u32::from(byte) << (16 - 8 * index))
            });
            for place in 0..4 {
                if place <= chunk.len() {
                    let sextet = (group >> (18 - 6 * place)) & 0x3f;
                    text.push(char::from(ALPHABET[sextet as usize]));
                } else {
                    text.push(char::from(PAD));
                }
            }
        }
        text
    }

    /// The bytes of a Base64 text, or `None` when the text is no Base64.
    pub(super) fn decode(text: &str) -> Option<Vec<u8>> {
        let text = text.as_bytes();
        if !text.len().is_multiple_of(4) {
            return None;
        }
        let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
        let quads = text.chunks(4).count();
        for (index, quad) in text.chunks(4).enumerate() {
            let padding = quad.iter().rev().take_while(|&&character| character == PAD).count();
            if padding > 2 || (padding > 0 && index + 1 != quads) {
                return None;
            }
            let mut group = 0u32;
            for &character in &quad[..4 - padding] {
                let sextet = ALPHABET.iter().position(|&letter| letter == character)?;
                group = (group << 6) | u32::try_from(sextet).ok()?;
            }
            group <<= 6 * padding;
            let [_, first, second, third] = group.to_be_bytes();
            bytes.extend_from_slice(&[first, second, third][..3 - padding]);
        }
        Some(bytes)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn base64_writes_and_reads_the_vectors_of_its_standard() {
            // RFC 4648, section 10.
            let vectors = [
                ("", ""),
                ("f", "Zg=="),
                ("fo", "Zm8="),
                ("foo", "Zm9v"),
                ("foob", "Zm9vYg=="),
                ("fooba", "Zm9vYmE="),
                ("foobar", "Zm9vYmFy"),
            ];
            for (bytes, text) in vectors {
                assert_eq!(encode(bytes.as_bytes()), text);
                assert_eq!(decode(text), Some(bytes.as_bytes().to_vec()), "{text}");
            }
        }

        #[test]
        fn base64_keeps_every_byte() {
            let bytes: Vec<u8> = (0..=255).collect();
            assert_eq!(decode(&encode(&bytes)), Some(bytes));
        }

        #[test]
        fn what_is_no_base64_does_not_read() {
            for text in ["Zg=", "Zg===", "Z===", "Zm9v!A==", "Zg==Zg==", "Zm 9"] {
                assert_eq!(decode(text), None, "{text}");
            }
        }
    }
}
