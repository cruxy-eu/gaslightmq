//! A sample of a message, written from Kafka's definition of it, as a broker or a client of Kafka writes the message.
//!
//! The sample of a message at a version holds every field that the version has, each with a value that is not its
//! default: a tagged field is only written when it differs from its default, so only such a value shows whether a
//! codec knows the field. Every array has one element, and no field is null.
//!
//! The encoding is the one of Kafka's protocol guide: numbers in network byte order; a string and bytes with their
//! length in front; an array with its count in front; in a flexible version the lengths and counts as unsigned
//! varints of one more, and the tagged fields behind the fields of every structure, in the order of their tags.

use crate::kafka_definitions::{FieldDefinition, MessageDefinition};

/// Why no sample of a message could be written.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SampleError {
    /// A field has a type that the definitions of this Kafka did not have when the check was written.
    #[error("field {field} has the type {kind}, which the check does not know")]
    UnknownType { field: String, kind: String },
    /// A field is tagged in a version, and its definition gives it no tag.
    #[error("field {field} is a tagged field without a tag")]
    NoTag { field: String },
}

/// The bytes of a sample of `message` at `version`.
pub fn sample(message: &MessageDefinition, version: i16) -> Result<Vec<u8>, SampleError> {
    let mut writer = Writer {
        message,
        version,
        flexible: message.flexible_versions.contains(version),
        written: 0,
    };
    let mut out = Vec::new();
    writer.structure(&mut out, &message.fields)?;
    Ok(out)
}

/// What writes the sample of one message at one version.
struct Writer<'a> {
    message: &'a MessageDefinition,
    version: i16,
    flexible: bool,
    /// How many values the sample holds so far: every value differs from the one before it, so a codec that reads
    /// two fields in the wrong order writes other bytes back.
    written: u8,
}

impl Writer<'_> {
    /// The fields of a structure that the version has, and behind them its tagged fields, in a flexible version.
    fn structure(&mut self, out: &mut Vec<u8>, fields: &[FieldDefinition]) -> Result<(), SampleError> {
        let version = self.version;
        let mut tagged = Vec::new();
        for field in fields.iter().filter(|field| field.versions.contains(version)) {
            if field.tagged_versions.contains(version) {
                let tag = field.tag.ok_or_else(|| SampleError::NoTag {
                    field: field.name.clone(),
                })?;
                tagged.push((tag, field));
            } else {
                self.field(out, field)?;
            }
        }
        if self.flexible {
            tagged.sort_by_key(|(tag, _)| *tag);
            unsigned_varint(out, tagged.len());
            for (tag, field) in tagged {
                let mut value = Vec::new();
                self.field(&mut value, field)?;
                unsigned_varint(out, tag as usize);
                unsigned_varint(out, value.len());
                out.extend(value);
            }
        }
        Ok(())
    }

    /// One field: an array of one element, or one value.
    fn field(&mut self, out: &mut Vec<u8>, field: &FieldDefinition) -> Result<(), SampleError> {
        if let Some(element) = field.kind.strip_prefix("[]") {
            self.length(out, 1);
            return self.value(out, field, element);
        }
        // A structure that may be null says with a byte in front of it whether it is there.
        let is_a_structure = !is_primitive(&field.kind);
        if is_a_structure && field.nullable_versions.contains(self.version) {
            out.push(1);
        }
        self.value(out, field, &field.kind)
    }

    /// One value of the type `kind` of `field`.
    fn value(&mut self, out: &mut Vec<u8>, field: &FieldDefinition, kind: &str) -> Result<(), SampleError> {
        self.written = self.written % 100 + 1;
        let number = i64::from(self.written);
        // A value that is the default of its field would not be written as a tagged field.
        let number = if default_number(field) == Some(number) {
            number + 1
        } else {
            number
        };
        match kind {
            "bool" => out.push(u8::from(default_bool(field) != Some(true))),
            "int8" => out.extend(i8::try_from(number).unwrap_or(1).to_be_bytes()),
            "int16" => out.extend(i16::try_from(number).unwrap_or(1).to_be_bytes()),
            "uint16" => out.extend(u16::try_from(number).unwrap_or(1).to_be_bytes()),
            "int32" => out.extend(i32::try_from(number).unwrap_or(1).to_be_bytes()),
            "uint32" => out.extend(u32::try_from(number).unwrap_or(1).to_be_bytes()),
            "int64" => out.extend(number.to_be_bytes()),
            "float64" => out.extend((f64::from(self.written) + 0.5).to_be_bytes()),
            "uuid" => out.extend([self.written; 16]),
            "string" => {
                let text = format!("text-{}", self.written);
                if self.flexible {
                    unsigned_varint(out, text.len() + 1);
                } else {
                    out.extend(i16::try_from(text.len()).unwrap_or(0).to_be_bytes());
                }
                out.extend(text.as_bytes());
            }
            "bytes" | "records" => {
                let bytes = [self.written; 3];
                self.length(out, bytes.len());
                out.extend(bytes);
            }
            structure => {
                let fields = if field.fields.is_empty() {
                    let shared = self
                        .message
                        .common_structs
                        .iter()
                        .find(|shared| shared.name == structure);
                    &shared
                        .ok_or_else(|| SampleError::UnknownType {
                            field: field.name.clone(),
                            kind: structure.to_owned(),
                        })?
                        .fields
                } else {
                    &field.fields
                };
                self.structure(out, fields)?;
            }
        }
        Ok(())
    }

    /// The count of an array, or the length of bytes: an unsigned varint of one more in a flexible version, and a
    /// number of 32 bits otherwise.
    fn length(&self, out: &mut Vec<u8>, length: usize) {
        if self.flexible {
            unsigned_varint(out, length + 1);
        } else {
            out.extend(i32::try_from(length).unwrap_or(0).to_be_bytes());
        }
    }
}

/// Whether `kind` is a type of the protocol itself, and no structure that a definition names.
fn is_primitive(kind: &str) -> bool {
    [
        "bool", "int8", "int16", "uint16", "int32", "uint32", "int64", "float64", "uuid", "string", "bytes", "records",
    ]
    .contains(&kind)
}

/// The default of a field that holds a number, when its definition gives one: `-1`, or `0x7fffffff`.
fn default_number(field: &FieldDefinition) -> Option<i64> {
    match field.default.as_ref()? {
        serde_json::Value::Number(number) => number.as_i64(),
        serde_json::Value::String(text) => match text.strip_prefix("0x") {
            Some(hexadecimal) => i64::from_str_radix(hexadecimal, 16).ok(),
            None => text.parse().ok(),
        },
        _ => None,
    }
}

/// The default of a field that holds a boolean, when its definition gives one: `true`, or `"true"`.
fn default_bool(field: &FieldDefinition) -> Option<bool> {
    match field.default.as_ref()? {
        serde_json::Value::Bool(default) => Some(*default),
        serde_json::Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

/// `value` as an unsigned varint: seven bits a byte, the lowest first, and the high bit on every byte but the last.
fn unsigned_varint(out: &mut Vec<u8>, value: usize) {
    let mut rest = value;
    loop {
        let low = u8::try_from(rest & 0x7f).unwrap_or(0);
        rest >>= 7;
        if rest == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(json: &str) -> MessageDefinition {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn a_sample_holds_the_fields_of_its_version_with_their_lengths_in_front() {
        let request = message(
            r#"{ "apiKey": 3, "type": "request", "name": "MetadataRequest", "validVersions": "0-13",
                 "flexibleVersions": "9+", "fields": [
                   { "name": "Topics", "type": "[]MetadataRequestTopic", "versions": "0+", "fields": [
                     { "name": "TopicId", "type": "uuid", "versions": "10+" },
                     { "name": "Name", "type": "string", "versions": "0+" } ] },
                   { "name": "AllowAutoTopicCreation", "type": "bool", "versions": "4+", "default": "true" } ] }"#,
        );

        // One topic, whose name is the second value of the sample: no topic ID and no flag yet.
        assert_eq!(
            sample(&request, 0),
            Ok([&[0, 0, 0, 1][..], &[0, 6], b"text-2"].concat())
        );
        // The flag is not its default, the count and the length are varints of one more, and every structure ends
        // with the count of its tagged fields.
        assert_eq!(
            sample(&request, 10),
            Ok([&[2][..], &[2; 16], &[7], b"text-3", &[0], &[0], &[0]].concat())
        );
    }

    #[test]
    fn a_tagged_field_follows_the_fields_with_its_tag_and_its_size() {
        let request = message(
            r#"{ "apiKey": 1, "type": "request", "name": "FetchRequest", "validVersions": "4-18",
                 "flexibleVersions": "12+", "fields": [
                   { "name": "ClusterId", "type": "string", "versions": "12+", "nullableVersions": "12+",
                     "default": "null", "taggedVersions": "12+", "tag": 0 },
                   { "name": "ReplicaState", "type": "ReplicaState", "versions": "15+", "taggedVersions": "15+",
                     "tag": 1, "fields": [
                       { "name": "ReplicaId", "type": "int32", "versions": "15+", "default": "-1" } ] },
                   { "name": "MaxWaitMs", "type": "int32", "versions": "0+" } ] }"#,
        );

        assert_eq!(sample(&request, 11), Ok(vec![0, 0, 0, 1]));
        assert_eq!(
            sample(&request, 15),
            Ok([
                &[0, 0, 0, 1][..],
                // Two tagged fields: tag 0 with a string of 7 bytes, and tag 1 with a structure of 5 bytes.
                &[2],
                &[0, 7, 7],
                b"text-2",
                &[1, 5],
                &[0, 0, 0, 4, 0],
            ]
            .concat())
        );
    }

    #[test]
    fn a_structure_that_several_fields_share_is_found_by_its_name_and_one_that_nobody_defines_is_not() {
        let shared = message(
            r#"{ "apiKey": 1, "type": "response", "name": "FetchResponse", "validVersions": "4-18",
                 "flexibleVersions": "12+", "fields": [
                   { "name": "CurrentLeader", "type": "LeaderIdAndEpoch", "versions": "4+" },
                   { "name": "Missing", "type": "Unknown", "versions": "18+" } ],
                 "commonStructs": [ { "name": "LeaderIdAndEpoch", "versions": "4+", "fields": [
                   { "name": "LeaderId", "type": "int32", "versions": "4+" } ] } ] }"#,
        );

        assert_eq!(sample(&shared, 4), Ok(vec![0, 0, 0, 2]));
        assert_eq!(
            sample(&shared, 18),
            Err(SampleError::UnknownType {
                field: "Missing".to_owned(),
                kind: "Unknown".to_owned()
            })
        );
    }

    #[test]
    fn an_unsigned_varint_takes_seven_bits_a_byte() {
        let varint = |value| {
            let mut out = Vec::new();
            unsigned_varint(&mut out, value);
            out
        };

        assert_eq!(varint(0), [0]);
        assert_eq!(varint(127), [0x7f]);
        assert_eq!(varint(128), [0x80, 0x01]);
        assert_eq!(varint(300), [0xac, 0x02]);
    }
}
