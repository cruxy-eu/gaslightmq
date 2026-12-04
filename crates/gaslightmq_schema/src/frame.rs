//! The formats of a record, and the frame that the clients of a schema registry read in front of a record.

use std::fmt;
use std::str::FromStr;

/// How a record is written: the key `format` of a topic's records.
///
/// JSON needs no schema. Avro and Protobuf arrive with their features.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Format {
    /// JSON text, with or without a JSON Schema: `json`.
    Json,
    /// Avro's binary encoding, with an Avro schema: `avro`.
    #[cfg(feature = "avro")]
    Avro,
    /// Protobuf's encoding of a message of a `.proto` file: `protobuf`.
    #[cfg(feature = "protobuf")]
    Protobuf,
}

impl Format {
    /// The word of the format, as a world definition writes it: `json`, `avro` or `protobuf`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            #[cfg(feature = "avro")]
            Self::Avro => "avro",
            #[cfg(feature = "protobuf")]
            Self::Protobuf => "protobuf",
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
            #[cfg(feature = "avro")]
            "avro" => Ok(Self::Avro),
            #[cfg(feature = "protobuf")]
            "protobuf" => Ok(Self::Protobuf),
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

/// The frame in front of a record with a schema: a zero byte, the ID of the schema as four bytes with the highest
/// first, and for Protobuf the [place of the message](MessagePlace) in its file.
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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Frame {
    id: SchemaId,
    message: Option<MessagePlace>,
}

/// The first byte of a frame.
const MAGIC_BYTE: u8 = 0;

/// The bytes of a frame before the place of a Protobuf message.
const FRAME_LEN: usize = 5;

impl Frame {
    /// The frame of the schema with that ID, for a record that is no message of Protobuf.
    pub const fn new(id: SchemaId) -> Self {
        Self { id, message: None }
    }

    /// The frame of the schema with that ID, for a record that is the message at that place of the schema's file.
    pub const fn of_message(id: SchemaId, message: MessagePlace) -> Self {
        Self {
            id,
            message: Some(message),
        }
    }

    /// The ID of the schema.
    pub const fn id(&self) -> SchemaId {
        self.id
    }

    /// The place of the message in its file, for a record of Protobuf.
    pub const fn message(&self) -> Option<&MessagePlace> {
        self.message.as_ref()
    }

    /// Appends the bytes of the frame.
    pub fn write(&self, out: &mut Vec<u8>) {
        out.push(MAGIC_BYTE);
        out.extend_from_slice(&self.id.0.to_be_bytes());
        if let Some(message) = &self.message {
            message.write(out);
        }
    }

    /// Reads the frame at the start of a record of that format, and returns it with the rest of the record.
    ///
    /// A record of Protobuf has the place of its message in the frame, and the rest is the message.
    ///
    /// # Errors
    ///
    /// A [`FrameError`] when the record does not start with a frame.
    pub fn read(format: Format, record: &[u8]) -> Result<(Self, &[u8]), FrameError> {
        let Some((head, body)) = record.split_first_chunk::<FRAME_LEN>() else {
            return Err(FrameError::TooShort { length: record.len() });
        };
        let [magic, id @ ..] = *head;
        if magic != MAGIC_BYTE {
            return Err(FrameError::NoMagicByte { first: magic });
        }
        let id = SchemaId(u32::from_be_bytes(id));
        match format {
            Format::Json => Ok((Self::new(id), body)),
            #[cfg(feature = "avro")]
            Format::Avro => Ok((Self::new(id), body)),
            #[cfg(feature = "protobuf")]
            Format::Protobuf => {
                let (message, body) = MessagePlace::read(body)?;
                Ok((Self::of_message(id, message), body))
            }
        }
    }
}

/// The place of a Protobuf message in its file: the index of its outermost message in the file, then of each message
/// inside it, each counted from zero.
///
/// A frame writes it as the count of the indexes and then each index, as variable-length numbers in zigzag form.
/// The first message of a file, whose list is `[0]`, is written as the single byte zero.
///
/// ```
/// use gaslightmq_schema::MessagePlace;
///
/// let mut first = Vec::new();
/// MessagePlace::first().write(&mut first);
/// assert_eq!(first, [0]);
///
/// let mut nested = Vec::new();
/// MessagePlace::new(1, [0]).write(&mut nested);
/// assert_eq!(nested, [4, 2, 0]);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MessagePlace(Vec<u32>);

impl MessagePlace {
    /// The first message of a file: `[0]`.
    pub fn first() -> Self {
        Self(vec![0])
    }

    /// The message at that index of the file, and then at each index inside the one before.
    pub fn new(outermost: u32, inside: impl IntoIterator<Item = u32>) -> Self {
        Self(std::iter::once(outermost).chain(inside).collect())
    }

    /// The indexes, the outermost first. There is at least one.
    pub fn indexes(&self) -> &[u32] {
        &self.0
    }

    /// Appends the bytes of the place, as a frame writes them.
    pub fn write(&self, out: &mut Vec<u8>) {
        if self.0 == [0] {
            out.push(0);
            return;
        }
        write_zigzag(u64::try_from(self.0.len()).unwrap_or(u64::MAX), out);
        for &index in &self.0 {
            write_zigzag(u64::from(index), out);
        }
    }

    #[cfg(feature = "protobuf")]
    fn read(bytes: &[u8]) -> Result<(Self, &[u8]), FrameError> {
        let mut rest = bytes;
        let count = read_zigzag(&mut rest)?;
        if count == 0 {
            return Ok((Self::first(), rest));
        }
        // Each index takes a byte at least, so a count beyond the bytes that are left is no place.
        let count = usize::try_from(count)
            .ok()
            .filter(|count| *count <= rest.len())
            .ok_or_else(|| {
                invalid_place(format!(
                    "{count} indexes do not fit the {} bytes that follow",
                    rest.len()
                ))
            })?;
        let mut indexes = Vec::with_capacity(count);
        for _ in 0..count {
            indexes.push(read_zigzag(&mut rest)?);
        }
        Ok((Self(indexes), rest))
    }
}

/// A number of a place, which is an `int` of Protobuf in zigzag form, as a variable-length number.
fn write_zigzag(number: u64, out: &mut Vec<u8>) {
    let mut zigzag = number << 1;
    while zigzag >= 0x80 {
        out.push(u8::try_from(zigzag & 0x7f).unwrap_or(0) | 0x80);
        zigzag >>= 7;
    }
    out.push(u8::try_from(zigzag).unwrap_or(0));
}

/// Reads a number of a place: a whole number from zero up to the largest `int` of Protobuf.
#[cfg(feature = "protobuf")]
fn read_zigzag(bytes: &mut &[u8]) -> Result<u32, FrameError> {
    let mut zigzag: u64 = 0;
    for shift in (0..35).step_by(7) {
        let Some((&byte, rest)) = bytes.split_first() else {
            return Err(invalid_place("the bytes end inside a number".to_owned()));
        };
        *bytes = rest;
        zigzag |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            if zigzag & 1 == 1 {
                return Err(invalid_place("a number is below zero".to_owned()));
            }
            return u32::try_from(zigzag >> 1)
                .ok()
                .filter(|number| i32::try_from(*number).is_ok())
                .ok_or_else(|| invalid_place("a number is larger than an `int` of Protobuf".to_owned()));
        }
    }
    Err(invalid_place("a number is longer than five bytes".to_owned()))
}

#[cfg(feature = "protobuf")]
fn invalid_place(reason: String) -> FrameError {
    FrameError::InvalidMessagePlace { reason }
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
    /// The frame of a Protobuf record holds no place of a message after the ID.
    #[cfg(feature = "protobuf")]
    #[error("the frame holds no place of a Protobuf message: {reason}")]
    InvalidMessagePlace {
        /// What is wrong with the place.
        reason: String,
    },
}
