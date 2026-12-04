//! A schema, read from its text, and what it does with a value.

use std::fmt;
use std::sync::Arc;

use crate::frame::{Format, Frame, MessagePlace, SchemaId};
use crate::made_up::Draws;
use crate::value::{Value, ValuePath};

/// A schema of the value of a record, read from its text.
///
/// It encodes a value, decodes the bytes back into a value, says where a value does not fit, and makes up a value
/// from its types. [`encode`](Schema::encode) and [`decode`](Schema::decode) write and read the body of a record;
/// the [`Frame`] goes in front.
///
/// Two schemas are equal when their format reads them as the same schema:
/// the spacing does not count, and neither does the order of the keys of a JSON document.
/// Two schemas of one `.proto` file are equal whatever message each names, as a schema registry has one schema for
/// the file.
#[derive(Clone)]
pub struct Schema {
    text: Arc<str>,
    read: Arc<dyn ReadSchema>,
}

/// A schema as its format reads it. Each format implements it behind its feature.
pub(crate) trait ReadSchema: Send + Sync {
    /// The format of the schema.
    fn format(&self) -> Format;

    /// The text that two equal schemas share, and two different ones do not.
    fn canonical(&self) -> &str;

    /// The first place where the value does not fit, and why.
    fn misfit(&self, value: &Value) -> Option<(ValuePath, String)>;

    /// The body of a record that holds a value that fits.
    fn encode(&self, value: &Value) -> Vec<u8>;

    /// The value in the body of a record, or what is wrong with the body.
    fn decode(&self, body: &[u8]) -> Result<Value, String>;

    /// A value made up from the types of the schema.
    fn make_up(&self, draws: &dyn Draws) -> Result<Value, Misfit>;

    /// The place of the message of a record in its file, for a schema of Protobuf.
    fn place(&self) -> Option<MessagePlace> {
        None
    }

    /// The same schema, whose records are the message of that name.
    fn named(&self, _name: &str) -> Result<Arc<dyn ReadSchema>, String> {
        Err(format!("a schema of the format {} has no messages", self.format()))
    }

    /// The same schema, whose records are the message at that place of the file.
    fn placed(&self, _place: &MessagePlace) -> Result<Arc<dyn ReadSchema>, String> {
        Err(format!("a schema of the format {} has no messages", self.format()))
    }
}

impl Schema {
    #[cfg_attr(
        not(any(feature = "json", feature = "avro", feature = "protobuf")),
        expect(dead_code, reason = "the formats of the features read schemas")
    )]
    pub(crate) fn new(text: &str, read: impl ReadSchema + 'static) -> Self {
        Self {
            text: Arc::from(text),
            read: Arc::new(read),
        }
    }

    /// The format of the schema.
    pub fn format(&self) -> Format {
        self.read.format()
    }

    /// The schema as it was written.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The frame in front of a record of this schema, when the schema has that ID.
    ///
    /// The frame of a Protobuf schema holds the place of its message in the file.
    pub fn frame(&self, id: SchemaId) -> Frame {
        match self.read.place() {
            Some(message) => Frame::of_message(id, message),
            None => Frame::new(id),
        }
    }

    /// The same schema, whose records are the message of that name: by its full name, `shop.Order`, or by its name
    /// in the package of the file, `Order` or `Order.Item`.
    ///
    /// A world names the message of a topic with the key `message`.
    ///
    /// # Errors
    ///
    /// A [`SchemaError`] when the schema is no `.proto` file, or the file has no message of that name.
    pub fn message(&self, name: &str) -> Result<Self, SchemaError> {
        let read = self.read.named(name).map_err(|reason| SchemaError {
            format: self.format(),
            reason,
        })?;
        Ok(Self {
            text: Arc::clone(&self.text),
            read,
        })
    }

    /// Checks that the value fits the schema.
    ///
    /// # Errors
    ///
    /// A [`Misfit`] that names the first field that does not fit.
    pub fn fits(&self, value: &Value) -> Result<(), Misfit> {
        match self.read.misfit(value) {
            None => Ok(()),
            Some((path, reason)) => Err(Misfit { path, reason }),
        }
    }

    /// The body of a record that holds the value, in the encoding of the format.
    ///
    /// # Errors
    ///
    /// A [`Misfit`] when the value does not fit the schema.
    pub fn encode(&self, value: &Value) -> Result<Vec<u8>, Misfit> {
        self.fits(value)?;
        Ok(self.read.encode(value))
    }

    /// The value in the body of a record.
    ///
    /// It reads what the encoding holds, and leaves it to [`fits`](Schema::fits) to check the value.
    ///
    /// # Errors
    ///
    /// A [`DecodeError`] when the body is not a value in the encoding of the format.
    pub fn decode(&self, body: &[u8]) -> Result<Value, DecodeError> {
        self.read.decode(body).map_err(|reason| DecodeError {
            format: self.format(),
            reason,
        })
    }

    /// The value in the body of a record after its frame.
    ///
    /// A record of Protobuf is the message at the place that its frame holds, whatever message this schema names.
    /// A record of another format is read as [`decode`](Schema::decode) reads it.
    ///
    /// # Errors
    ///
    /// A [`DecodeError`] when the file has no message at the place of the frame, or the body is not a value in the
    /// encoding of the format.
    pub fn decode_framed(&self, frame: &Frame, body: &[u8]) -> Result<Value, DecodeError> {
        let error = |reason| DecodeError {
            format: self.format(),
            reason,
        };
        match frame.message() {
            Some(place) => self.read.placed(place).map_err(error)?.decode(body).map_err(error),
            None => self.decode(body),
        }
    }

    /// A value made up from the types of the schema, with the draws of one record.
    ///
    /// The same draws give the same value.
    /// See [`Draws`] for how each type is made up.
    ///
    /// # Errors
    ///
    /// A [`Misfit`] that names the field whose made-up value does not fit the schema.
    /// A template gives that field its value.
    pub fn make_up(&self, draws: &impl Draws) -> Result<Value, Misfit> {
        let value = self.read.make_up(draws)?;
        self.fits(&value)?;
        Ok(value)
    }
}

impl PartialEq for Schema {
    fn eq(&self, other: &Self) -> bool {
        self.format() == other.format() && self.read.canonical() == other.read.canonical()
    }
}

impl Eq for Schema {}

impl fmt::Debug for Schema {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Schema")
            .field("format", &self.format())
            .field("text", &self.text)
            .finish_non_exhaustive()
    }
}

/// A schema that does not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the {format} schema does not read: {reason}")]
pub struct SchemaError {
    /// The format of the schema.
    pub format: Format,
    /// What is wrong with it.
    pub reason: String,
}

/// A value that does not fit its schema, with the place of the first field that does not.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{path} does not fit its schema: {reason}")]
pub struct Misfit {
    /// Where the value does not fit.
    pub path: ValuePath,
    /// Why it does not fit.
    pub reason: String,
}

/// The body of a record that is not a value in the encoding of its format.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the body of the record is no {format} value: {reason}")]
pub struct DecodeError {
    /// The format of the schema.
    pub format: Format,
    /// What is wrong with the body.
    pub reason: String,
}
