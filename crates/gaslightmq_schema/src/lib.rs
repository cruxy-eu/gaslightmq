//! The formats and schemas of records: the value of a record as one tree that every format shares, a schema read
//! from its text, the frame that the clients of a schema registry read, and the subjects of a World.
//!
//! | Type | Is |
//! |---|---|
//! | [`Value`] | The value of a record: what a template fills, a data file holds and a decoder reads back. |
//! | [`Number`] | A number of a value, as JSON writes it, so `5.00` keeps its decimals. |
//! | [`ValuePath`] | Where a value stands in a record, as a JSON pointer. |
//! | [`Format`] | How a record is written: `json`, and the formats of the features. |
//! | [`MessagePlace`] | Where a Protobuf message stands in its file, as its frame writes it. |
//! | [`Schema`] | A schema read from its text: it encodes, decodes, checks and makes up a value. |
//! | [`Frame`] | The zero byte and the [`SchemaId`] in front of a record with a schema. |
//! | [`Subjects`] | The subjects of a World, each a [`Subject`] with its schema and the ID of that schema. |
//! | [`Draws`] | The draws of one record, from which a schema makes up a value. |
//! | [`ValueType`] | What a value can be at each place of a record, known without making it: [`Schema::fits_every`] checks it. |
//!
//! A topic of the format `json` without a schema writes [`Value::to_json`], and nothing in front of it.
//! A topic with a schema writes the [`Frame`] of its subject's ID, and then [`Schema::encode`] of the value.
//!
//! ```
//! use gaslightmq_schema::{Format, Frame, Schema, SchemaError, SubjectName, Subjects, Value};
//!
//! let order = Schema::json(
//!     r#"{"type": "object", "properties": {"id": {"type": "string"}, "amount": {"type": "integer"}}}"#,
//! )?;
//! let subjects = Subjects::new([(SubjectName::value_of("orders"), order)]).expect("one subject");
//! let subject = subjects.get(&SubjectName::value_of("orders")).expect("the subject of orders");
//!
//! let value = Value::object([("id", Value::from("order-0")), ("amount", Value::from(493))]);
//! let mut record = Vec::new();
//! subject.schema().frame(subject.id()).write(&mut record);
//! record.extend(subject.schema().encode(&value).expect("an order that fits"));
//! assert_eq!(record, b"\0\0\0\0\x01{\"id\":\"order-0\",\"amount\":493}");
//!
//! let (frame, body) = Frame::read(Format::Json, &record).expect("a frame");
//! let schema = subjects.schema(frame.id()).expect("the schema of the frame");
//! assert_eq!(schema.decode(body).expect("JSON"), value);
//! # Ok::<(), SchemaError>(())
//! ```
//!
//! # Features
//!
//! | Feature | Default | Gives |
//! |---|---|---|
//! | `json` | On | [`Schema::json`]: a JSON Schema. |
//! | `avro` | Off | `Schema::avro`: an Avro schema, and records in Avro's binary encoding. |
//! | `protobuf` | Off | `Schema::protobuf`: a `.proto` file, `Schema::message` to name the message of a record, and records in Protobuf's encoding. |
//!
//! The crate reads no file and asks no registry.

#[cfg(feature = "avro")]
mod avro;
mod frame;
mod json;
#[cfg(feature = "json")]
mod json_schema;
mod made_up;
#[cfg(feature = "protobuf")]
mod protobuf;
mod schema;
mod subjects;
mod value;
mod value_type;

pub use frame::{Format, FormatError, Frame, FrameError, MessagePlace, SchemaId};
pub use json::{JsonError, JsonLimits};
pub use made_up::Draws;
pub use schema::{DecodeError, Misfit, Schema, SchemaError};
pub use subjects::{Subject, SubjectName, SubjectNameError, Subjects, SubjectsError};
pub use value::{Number, NumberError, Value, ValuePath};
pub use value_type::ValueType;
