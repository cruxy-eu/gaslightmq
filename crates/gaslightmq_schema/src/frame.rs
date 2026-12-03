//! The formats of a record, and the frame that the clients of a schema registry read in front of a record.

use std::fmt;
use std::str::FromStr;

/// How a record is written: the key `format` of a topic's records.
///
/// JSON needs no schema. The other formats arrive with their features.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Format {
    /// JSON text, with or without a JSON Schema: `json`.
    Json,
}

impl Format {
    /// The word of the format, as a world definition writes it: `json`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
        }
    }
}

impl fmt::Display for Format {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Format {
    type Err = FormatError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "json" => Ok(Self::Json),
            _ => Err(FormatError { text: text.to_owned() }),
        }
    }
}

/// A word that names no format of this build.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{text:?} is no record format")]
pub struct FormatError {
    /// The word.
    pub text: String,
}

/// The ID of a schema, as a schema registry gives it and a frame carries it.
///
/// Every four bytes are an ID, so the type checks nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SchemaId(u32);

impl SchemaId {
    /// The ID.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl From<u32> for SchemaId {
    fn from(id: u32) -> Self {
        Self(id)
    }
}

impl From<SchemaId> for u32 {
    fn from(id: SchemaId) -> Self {
        id.0
    }
}

impl fmt::Display for SchemaId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The frame in front of a record with a schema: a zero byte, and the ID of the schema as four bytes with the
/// highest first.
///
/// A record of JSON with a JSON Schema is the frame and then the JSON text.
/// A JSON record without a schema has no frame.
///
/// ```
/// use gaslightmq_schema::{Format, Frame, FrameError, SchemaId};
///
/// let mut record = Vec::new();
/// Frame::new(SchemaId::from(1)).write(&mut record);
/// record.extend_from_slice(br#"{"id":"order-0"}"#);
/// assert_eq!(&record[..5], [0, 0, 0, 0, 1]);
///
/// let (frame, body) = Frame::read(Format::Json, &record)?;
/// assert_eq!(frame.id(), SchemaId::from(1));
/// assert_eq!(body, br#"{"id":"order-0"}"#);
/// # Ok::<(), FrameError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Frame {
    id: SchemaId,
}

/// The first byte of a frame.
const MAGIC_BYTE: u8 = 0;

/// The bytes of a frame of a schema that is no message of Protobuf.
const FRAME_LEN: usize = 5;

impl Frame {
    /// The frame of the schema with that ID.
    pub const fn new(id: SchemaId) -> Self {
        Self { id }
    }

    /// The ID of the schema.
    pub const fn id(self) -> SchemaId {
        self.id
    }

    /// Appends the bytes of the frame.
    pub fn write(self, out: &mut Vec<u8>) {
        out.push(MAGIC_BYTE);
        out.extend_from_slice(&self.id.0.to_be_bytes());
    }

    /// Reads the frame at the start of a record of that format, and returns it with the rest of the record.
    ///
    /// # Errors
    ///
    /// A [`FrameError`] when the record does not start with a frame.
    pub fn read(format: Format, record: &[u8]) -> Result<(Self, &[u8]), FrameError> {
        match format {
            Format::Json => {}
        }
        let Some((head, body)) = record.split_first_chunk::<FRAME_LEN>() else {
            return Err(FrameError::TooShort { length: record.len() });
        };
        let [magic, id @ ..] = *head;
        if magic != MAGIC_BYTE {
            return Err(FrameError::NoMagicByte { first: magic });
        }
        Ok((Self::new(SchemaId(u32::from_be_bytes(id))), body))
    }
}

/// A record that does not start with a frame.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    /// The record is shorter than a frame.
    #[error("a record of {length} bytes is shorter than the frame of a schema")]
    TooShort {
        /// The bytes of the record.
        length: usize,
    },
    /// The record starts with another byte than the zero of a frame.
    #[error("a record that starts with the byte {first} has no frame of a schema, which starts with 0")]
    NoMagicByte {
        /// The first byte of the record.
        first: u8,
    },
}
