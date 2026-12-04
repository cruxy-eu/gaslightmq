//! The format `protobuf`: a message of a `.proto` file, and a record in Protobuf's encoding.
//!
//! The library reads the file and decodes a message. The crate writes a message itself, in the one encoding that
//! the broker writes: the fields in the order of their numbers, a field without presence that holds the default of
//! its type left out, repeated numbers packed, and the entries of a map in the order of the value.

use std::fmt::Write as _;
use std::sync::Arc;

use protox::file::{File, FileResolver, GoogleFileResolver};
use protox::prost::Message as _;
use protox::prost_reflect::{
    self, DynamicMessage, EnumDescriptor, FieldDescriptor, Kind, MapKey, MessageDescriptor, ReflectMessage as _,
};

use crate::frame::{Format, MessagePlace};
use crate::made_up::{self, Draws};
use crate::schema::{Misfit, ReadSchema, Schema, SchemaError};
use crate::value::{Number, Value, ValuePath};

/// The name of the file of a schema, for the compiler: a schema is one file, and imports only the files that
/// Protobuf itself ships, such as `google/protobuf/timestamp.proto`.
const FILE: &str = "schema.proto";

/// The message of Protobuf's own point in time.
const TIMESTAMP: &str = "google.protobuf.Timestamp";

impl Schema {
    /// Reads a `.proto` file from its text. A record is its first message, until [`message`](Schema::message)
    /// names another.
    ///
    /// The file is the schema, as a schema registry has it: two schemas of one file are equal whatever message
    /// each names, and share an ID. The [`Frame`](crate::Frame) of a record holds the place of its message, and
    /// [`decode_framed`](Schema::decode_framed) reads the message at that place.
    ///
    /// A message is an [`Object`](Value::Object) with its fields under the names of the file, in the order of the
    /// file. A 64-bit number is a [`Number`], an enum is the name of its value, bytes are [`Bytes`](Value::Bytes) or
    /// text of the characters U+0000 to U+00FF, a repeated field is a [`List`](Value::List), and a map is an
    /// [`Object`](Value::Object) whose keys are the keys of the map as text. A field that a value leaves out, or
    /// that is null, is not set. A decoded message holds every field that is not set only when it holds something:
    /// a message, a field of a `oneof` or an `optional` field appears when it is set, and every other field always.
    ///
    /// ```
    /// use gaslightmq_schema::{Schema, SchemaError, Value};
    ///
    /// let shop = Schema::protobuf(
    ///     r#"syntax = "proto3";
    ///     package shop;
    ///     message Customer { string name = 1; }
    ///     message Order {
    ///         string id = 1;
    ///         int64 amount = 2;
    ///     }"#,
    /// )?;
    /// let order = shop.message("Order")?;
    /// assert_eq!(order, shop, "one file, one schema");
    ///
    /// let fits = Value::object([("id", Value::from("order-0")), ("amount", Value::from(493))]);
    /// assert_eq!(order.encode(&fits).ok(), Some(b"\x0a\x07order-0\x10\xed\x03".to_vec()));
    ///
    /// let misfit = order.fits(&Value::object([("amount", Value::from("lots"))])).unwrap_err();
    /// assert_eq!(misfit.path.as_str(), "/amount");
    /// # Ok::<(), SchemaError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A [`SchemaError`] when the text is no `.proto` file, imports another file than Protobuf's own, or has no
    /// message.
    pub fn protobuf(text: &str) -> Result<Self, SchemaError> {
        let error = |reason: String| SchemaError {
            format: Format::Protobuf,
            reason,
        };
        let mut compiler = protox::Compiler::with_file_resolver(OneFile {
            text: text.to_owned(),
            protobuf: GoogleFileResolver::new(),
        });
        compiler.include_source_info(false);
        compiler.open_file(FILE).map_err(|invalid| error(invalid.to_string()))?;
        let pool = compiler.descriptor_pool();
        let file = pool
            .get_file_by_name(FILE)
            .ok_or_else(|| error("the compiler holds no file of the schema".to_owned()))?;
        let message = file
            .messages()
            .next()
            .ok_or_else(|| error("the file has no message".to_owned()))?;
        // The descriptor of the file without the places and the comments of its source.
        let mut descriptor = file.file_descriptor_proto().clone();
        descriptor.source_code_info = None;
        let canonical = descriptor.encode_to_vec().iter().fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });
        Ok(Self::new(
            text,
            ProtobufSchema {
                place: place_of(&message),
                message,
                canonical: Arc::from(canonical),
            },
        ))
    }
}

/// The files that a schema reaches: its own, and the ones that Protobuf ships.
struct OneFile {
    text: String,
    protobuf: GoogleFileResolver,
}

impl FileResolver for OneFile {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        if name == FILE {
            File::from_source(FILE, &self.text)
        } else {
            self.protobuf.open_file(name)
        }
    }
}

/// The indexes of the message, and of each message around it, in its file.
fn place_of(message: &MessageDescriptor) -> MessagePlace {
    let mut indexes = Vec::new();
    let mut at = message.clone();
    loop {
        let index = match at.parent_message() {
            Some(parent) => parent.child_messages().position(|child| child == at),
            None => at.parent_file().messages().position(|child| child == at),
        };
        indexes.push(index.and_then(|index| u32::try_from(index).ok()).unwrap_or(0));
        match at.parent_message() {
            Some(parent) => at = parent,
            None => break,
        }
    }
    indexes.reverse();
    let (outermost, inside) = indexes
        .split_first()
        .map_or((0, &[][..]), |(first, rest)| (*first, rest));
    MessagePlace::new(outermost, inside.iter().copied())
}

/// A `.proto` file, and the message of its records.
struct ProtobufSchema {
    message: MessageDescriptor,
    place: MessagePlace,
    /// The descriptor of the file, which every message of the file shares.
    canonical: Arc<str>,
}

impl ProtobufSchema {
    fn with(&self, message: MessageDescriptor) -> Arc<dyn ReadSchema> {
        Arc::new(Self {
            place: place_of(&message),
            message,
            canonical: Arc::clone(&self.canonical),
        })
    }
}

impl ReadSchema for ProtobufSchema {
    fn format(&self) -> Format {
        Format::Protobuf
    }

    fn canonical(&self) -> &str {
        &self.canonical
    }

    fn misfit(&self, value: &Value) -> Option<(ValuePath, String)> {
        write_message(&self.message, value, &ValuePath::root(), &mut Vec::new()).err()
    }

    fn encode(&self, value: &Value) -> Vec<u8> {
        let mut out = Vec::new();
        // The value fits: `Schema::encode` checked it.
        let _ = write_message(&self.message, value, &ValuePath::root(), &mut out);
        out
    }

    fn decode(&self, body: &[u8]) -> Result<Value, String> {
        let message = DynamicMessage::decode(self.message.clone(), body).map_err(|invalid| invalid.to_string())?;
        message_value(&message)
    }

    fn make_up(&self, draws: &dyn Draws) -> Result<Value, Misfit> {
        let mut making = MakingUp {
            draws,
            messages: Vec::new(),
        };
        making.message(&self.message, &ValuePath::root())
    }

    fn place(&self) -> Option<MessagePlace> {
        Some(self.place.clone())
    }

    fn named(&self, name: &str) -> Result<Arc<dyn ReadSchema>, String> {
        let file = self.message.parent_file();
        let pool = self.message.parent_pool();
        let in_package = format!("{}.{name}", file.package_name());
        [name, in_package.as_str()]
            .into_iter()
            .filter_map(|name| pool.get_message_by_name(name))
            .find(|message| message.parent_file().name() == FILE && !message.is_map_entry())
            .map(|message| self.with(message))
            .ok_or_else(|| format!("the file has no message `{name}`"))
    }

    fn placed(&self, place: &MessagePlace) -> Result<Arc<dyn ReadSchema>, String> {
        let missing = || format!("the file has no message at the place {:?}", place.indexes());
        let (&outermost, inside) = place.indexes().split_first().ok_or_else(missing)?;
        let file = self.message.parent_file();
        let mut message = file
            .messages()
            .nth(usize::try_from(outermost).map_err(|_| missing())?)
            .ok_or_else(missing)?;
        for &index in inside {
            let child = message
                .child_messages()
                .nth(usize::try_from(index).map_err(|_| missing())?)
                .ok_or_else(missing)?;
            message = child;
        }
        Ok(self.with(message))
    }
}

/// Where a value does not fit, and why.
type Unfit = (ValuePath, String);

fn unfit(path: &ValuePath, reason: impl Into<String>) -> Unfit {
    (path.clone(), reason.into())
}

/// The fields of a message in the order of the file.
fn declared(message: &MessageDescriptor) -> impl Iterator<Item = FieldDescriptor> + '_ {
    message
        .descriptor_proto()
        .field
        .iter()
        .filter_map(|field| message.get_field_by_name(field.name()))
}

/// The `oneof` that a field belongs to, unless it is the one that Protobuf makes for an `optional` field.
fn oneof_of(field: &FieldDescriptor) -> Option<String> {
    field
        .containing_oneof()
        .filter(|oneof| !oneof.is_synthetic())
        .map(|oneof| oneof.name().to_owned())
}

/// The wire types of Protobuf.
const VARINT: u64 = 0;
const FIXED64: u64 = 1;
const LENGTH: u64 = 2;
const GROUP_START: u64 = 3;
const GROUP_END: u64 = 4;
const FIXED32: u64 = 5;

fn write_varint(mut number: u64, out: &mut Vec<u8>) {
    while number >= 0x80 {
        out.push(u8::try_from(number & 0x7f).unwrap_or(0) | 0x80);
        number >>= 7;
    }
    out.push(u8::try_from(number).unwrap_or(0));
}

fn write_tag(number: u32, wire: u64, out: &mut Vec<u8>) {
    write_varint((u64::from(number) << 3) | wire, out);
}

fn write_length(bytes: &[u8], out: &mut Vec<u8>) {
    write_varint(u64::try_from(bytes.len()).unwrap_or(u64::MAX), out);
    out.extend_from_slice(bytes);
}

/// Writes the fields of a message, without a tag of its own.
fn write_message(message: &MessageDescriptor, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
    let Value::Object(values) = value else {
        return Err(unfit(
            path,
            format!("{} is no message `{}`", kind_of(value), message.name()),
        ));
    };
    let mut oneofs: Vec<(String, &str)> = Vec::new();
    for (name, value) in values {
        let field = message.get_field_by_name(name).ok_or_else(|| {
            unfit(
                &path.field(name),
                format!("the message `{}` has no such field", message.name()),
            )
        })?;
        if *value == Value::Null {
            continue;
        }
        if let Some(oneof) = oneof_of(&field) {
            if let Some((_, earlier)) = oneofs.iter().find(|(own, _)| *own == oneof) {
                return Err(unfit(
                    &path.field(name),
                    format!("the oneof `{oneof}` holds `{earlier}` already"),
                ));
            }
            oneofs.push((oneof, name));
        }
    }
    for field in message.fields() {
        let path = path.field(field.name());
        match value.field(field.name()) {
            None | Some(Value::Null) if field.is_required() => {
                return Err(unfit(&path, "the field is required, and missing"));
            }
            None | Some(Value::Null) => {}
            Some(value) => write_field(&field, value, &path, out)?,
        }
    }
    Ok(())
}

fn write_field(field: &FieldDescriptor, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
    let number = field.number();
    if field.is_map() {
        let Value::Object(entries) = value else {
            return Err(unfit(path, format!("{} is no map", kind_of(value))));
        };
        let Kind::Message(entry) = field.kind() else {
            return Err(unfit(path, "the map has no entry"));
        };
        let (key_field, value_field) = (entry.map_entry_key_field(), entry.map_entry_value_field());
        for (key, value) in entries {
            let path = path.field(key);
            let mut written = Vec::new();
            let key =
                map_key(&key_field.kind(), key).ok_or_else(|| unfit(&path, format!("{key:?} is no key of the map")))?;
            write_singular(&key_field, &key, &path, &mut written)?;
            write_singular(&value_field, value, &path, &mut written)?;
            write_tag(number, LENGTH, out);
            write_length(&written, out);
        }
        return Ok(());
    }
    if field.is_list() {
        let Value::List(items) = value else {
            return Err(unfit(path, format!("{} is no list", kind_of(value))));
        };
        if is_packable(&field.kind()) {
            if items.is_empty() {
                return Ok(());
            }
            let mut packed = Vec::new();
            for (index, item) in items.iter().enumerate() {
                write_scalar(&field.kind(), item, &path.item(index), &mut packed)?;
            }
            write_tag(number, LENGTH, out);
            write_length(&packed, out);
        } else {
            for (index, item) in items.iter().enumerate() {
                write_one(field, item, &path.item(index), out)?;
            }
        }
        return Ok(());
    }
    write_singular(field, value, path, out)
}

/// Writes one value of a field that is no list and no map, and leaves out the default of a field without presence.
fn write_singular(field: &FieldDescriptor, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
    if !field.supports_presence() && !matches!(field.kind(), Kind::Message(_)) {
        let mut scalar = Vec::new();
        write_scalar(&field.kind(), value, path, &mut scalar)?;
        if is_default(&field.kind(), &scalar) {
            return Ok(());
        }
    }
    write_one(field, value, path, out)
}

/// Writes the tag of the field and one value of it.
fn write_one(field: &FieldDescriptor, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
    let kind = field.kind();
    match &kind {
        Kind::Message(message) if field.is_group() => {
            write_tag(field.number(), GROUP_START, out);
            write_message(message, value, path, out)?;
            write_tag(field.number(), GROUP_END, out);
        }
        Kind::Message(message) => {
            let mut written = Vec::new();
            write_message(message, value, path, &mut written)?;
            write_tag(field.number(), LENGTH, out);
            write_length(&written, out);
        }
        Kind::String | Kind::Bytes => {
            let mut written = Vec::new();
            write_scalar(&kind, value, path, &mut written)?;
            write_tag(field.number(), LENGTH, out);
            write_length(&written, out);
        }
        _ => {
            write_tag(field.number(), wire_of(&kind), out);
            write_scalar(&kind, value, path, out)?;
        }
    }
    Ok(())
}

fn wire_of(kind: &Kind) -> u64 {
    match kind {
        Kind::Double | Kind::Fixed64 | Kind::Sfixed64 => FIXED64,
        Kind::Float | Kind::Fixed32 | Kind::Sfixed32 => FIXED32,
        Kind::String | Kind::Bytes | Kind::Message(_) => LENGTH,
        _ => VARINT,
    }
}

fn is_packable(kind: &Kind) -> bool {
    !matches!(kind, Kind::String | Kind::Bytes | Kind::Message(_))
}

/// Whether the bytes of a scalar are those of the default of its type: zero, false, or nothing.
fn is_default(kind: &Kind, scalar: &[u8]) -> bool {
    match kind {
        Kind::String | Kind::Bytes => scalar.is_empty(),
        _ => scalar.iter().all(|byte| *byte == 0),
    }
}

/// Writes a scalar without a tag: a string and bytes without their length.
fn write_scalar(kind: &Kind, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
    let whole = |low: i128, high: i128| -> Result<i128, Unfit> {
        let Value::Number(number) = value else {
            return Err(unfit(path, format!("{} is no whole number", kind_of(value))));
        };
        number
            .as_i128()
            .filter(|whole| (low..=high).contains(whole))
            .ok_or_else(|| unfit(path, format!("{number} is no whole number from {low} to {high}")))
    };
    let decimal = || -> Result<f64, Unfit> {
        match value {
            Value::Number(number) => Ok(number.to_f64()),
            other => Err(unfit(path, format!("{} is no number", kind_of(other)))),
        }
    };
    let (i32_low, i32_high) = (i128::from(i32::MIN), i128::from(i32::MAX));
    let (i64_low, i64_high) = (i128::from(i64::MIN), i128::from(i64::MAX));
    #[expect(
        clippy::cast_possible_truncation,
        reason = "each number was checked to lie within its type"
    )]
    #[expect(
        clippy::cast_sign_loss,
        reason = "a negative `int32` or `int64` is written as ten bytes"
    )]
    match kind {
        Kind::Int32 | Kind::Int64 => {
            let (low, high) = if matches!(kind, Kind::Int32) {
                (i32_low, i32_high)
            } else {
                (i64_low, i64_high)
            };
            write_varint(whole(low, high)? as i64 as u64, out);
        }
        Kind::Uint32 => write_varint(whole(0, i128::from(u32::MAX))? as u64, out),
        Kind::Uint64 => write_varint(whole(0, i128::from(u64::MAX))? as u64, out),
        Kind::Sint32 | Kind::Sint64 => {
            let (low, high) = if matches!(kind, Kind::Sint32) {
                (i32_low, i32_high)
            } else {
                (i64_low, i64_high)
            };
            let number = whole(low, high)? as i64;
            write_varint(((number << 1) ^ (number >> 63)) as u64, out);
        }
        Kind::Fixed32 => out.extend_from_slice(&(whole(0, i128::from(u32::MAX))? as u32).to_le_bytes()),
        Kind::Fixed64 => out.extend_from_slice(&(whole(0, i128::from(u64::MAX))? as u64).to_le_bytes()),
        Kind::Sfixed32 => out.extend_from_slice(&(whole(i32_low, i32_high)? as i32).to_le_bytes()),
        Kind::Sfixed64 => out.extend_from_slice(&(whole(i64_low, i64_high)? as i64).to_le_bytes()),
        Kind::Double => out.extend_from_slice(&decimal()?.to_le_bytes()),
        Kind::Float => {
            let float = decimal()? as f32;
            if !float.is_finite() {
                return Err(unfit(path, format!("{} lies outside a `float`", kind_of(value))));
            }
            out.extend_from_slice(&float.to_le_bytes());
        }
        Kind::Bool => match value {
            Value::Boolean(boolean) => out.push(u8::from(*boolean)),
            other => return Err(unfit(path, format!("{} is no boolean", kind_of(other)))),
        },
        Kind::String => match value {
            Value::Text(text) => out.extend_from_slice(text.as_bytes()),
            other => return Err(unfit(path, format!("{} is no text", kind_of(other)))),
        },
        Kind::Bytes => match value {
            Value::Bytes(bytes) => out.extend_from_slice(bytes),
            Value::Text(text) => out.extend(
                text.chars()
                    .map(|character| u8::try_from(u32::from(character)).ok())
                    .collect::<Option<Vec<u8>>>()
                    .ok_or_else(|| unfit(path, "text of bytes holds only the characters U+0000 to U+00FF"))?,
            ),
            other => return Err(unfit(path, format!("{} is no bytes", kind_of(other)))),
        },
        Kind::Enum(enumeration) => {
            let number = enum_number(enumeration, value, path)?;
            write_varint(i64::from(number) as u64, out);
        }
        Kind::Message(message) => {
            return Err(unfit(path, format!("the message `{}` is no scalar", message.name())));
        }
    }
    Ok(())
}

/// The number of an enum value: the name of one of its values, or a whole number of 32 bits.
fn enum_number(enumeration: &EnumDescriptor, value: &Value, path: &ValuePath) -> Result<i32, Unfit> {
    match value {
        Value::Text(name) => enumeration
            .get_value_by_name(name)
            .map(|value| value.number())
            .ok_or_else(|| {
                unfit(
                    path,
                    format!("{name:?} is no value of the enum `{}`", enumeration.name()),
                )
            }),
        Value::Number(number) => number
            .as_i64()
            .and_then(|number| i32::try_from(number).ok())
            .ok_or_else(|| unfit(path, format!("{number} is no number of an enum"))),
        other => Err(unfit(
            path,
            format!("{} is no value of the enum `{}`", kind_of(other), enumeration.name()),
        )),
    }
}

/// The key of a map, which a value holds as text, as the value of the key's field.
fn map_key(kind: &Kind, key: &str) -> Option<Value> {
    match kind {
        Kind::String => Some(Value::from(key)),
        Kind::Bool => match key {
            "true" => Some(Value::Boolean(true)),
            "false" => Some(Value::Boolean(false)),
            _ => None,
        },
        _ => key.parse::<Number>().ok().filter(Number::is_whole).map(Value::Number),
    }
}

/// What kind of value a value is, in a message.
fn kind_of(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Boolean(boolean) => boolean.to_string(),
        Value::Number(number) => number.to_string(),
        Value::Text(text) => format!("{text:?}"),
        Value::Bytes(_) => "bytes".to_owned(),
        Value::List(_) => "a list".to_owned(),
        Value::Object(_) => "an object".to_owned(),
    }
}

/// The value of a decoded message.
fn message_value(message: &DynamicMessage) -> Result<Value, String> {
    let descriptor = message.descriptor();
    let mut fields = Vec::new();
    for field in declared(&descriptor) {
        let shown = field.is_list() || field.is_map() || !field.supports_presence() || message.has_field(&field);
        if shown {
            fields.push((
                field.name().to_owned(),
                field_value(&field.kind(), &message.get_field(&field))?,
            ));
        }
    }
    Ok(Value::Object(fields))
}

fn field_value(kind: &Kind, value: &prost_reflect::Value) -> Result<Value, String> {
    use prost_reflect::Value as Decoded;
    Ok(match value {
        Decoded::Bool(boolean) => Value::Boolean(*boolean),
        Decoded::I32(number) => Value::from(*number),
        Decoded::I64(number) => Value::from(*number),
        Decoded::U32(number) => Value::from(*number),
        Decoded::U64(number) => Value::from(*number),
        Decoded::F32(float) => {
            if !float.is_finite() {
                return Err(format!("the float {float} is no number that a value holds"));
            }
            Value::Number(Number::new(float.to_string()).map_err(|invalid| invalid.to_string())?)
        }
        Decoded::F64(double) => Value::Number(Number::try_from(*double).map_err(|invalid| invalid.to_string())?),
        Decoded::String(text) => Value::Text(text.clone()),
        Decoded::Bytes(bytes) => Value::Bytes(bytes.to_vec()),
        Decoded::EnumNumber(number) => match kind {
            Kind::Enum(enumeration) => enumeration
                .get_value(*number)
                .map_or_else(|| Value::from(*number), |value| Value::from(value.name())),
            _ => Value::from(*number),
        },
        Decoded::Message(message) => message_value(message)?,
        Decoded::List(items) => Value::List(
            items
                .iter()
                .map(|item| field_value(kind, item))
                .collect::<Result<_, _>>()?,
        ),
        Decoded::Map(entries) => {
            let value_kind = match kind {
                Kind::Message(entry) => entry.map_entry_value_field().kind(),
                other => other.clone(),
            };
            let mut entries: Vec<(&MapKey, &prost_reflect::Value)> = entries.iter().collect();
            entries.sort_by_key(|(key, _)| *key);
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| Ok((key_text(key), field_value(&value_kind, value)?)))
                    .collect::<Result<_, String>>()?,
            )
        }
    })
}

fn key_text(key: &MapKey) -> String {
    match key {
        MapKey::Bool(boolean) => boolean.to_string(),
        MapKey::I32(number) => number.to_string(),
        MapKey::I64(number) => number.to_string(),
        MapKey::U32(number) => number.to_string(),
        MapKey::U64(number) => number.to_string(),
        MapKey::String(text) => text.clone(),
    }
}

/// Making up one message.
struct MakingUp<'a> {
    draws: &'a dyn Draws,
    /// The messages that the value being made up stands inside, to make a message that holds itself once.
    messages: Vec<MessageDescriptor>,
}

impl MakingUp<'_> {
    fn message(&mut self, message: &MessageDescriptor, path: &ValuePath) -> Result<Value, Misfit> {
        if message.full_name() == TIMESTAMP {
            let millis = self.draws.timestamp();
            return Ok(Value::object([
                ("seconds", Value::from(millis.div_euclid(1000))),
                ("nanos", Value::from(millis.rem_euclid(1000) * 1_000_000)),
            ]));
        }
        self.messages.push(message.clone());
        let made = self.fields(message, path);
        self.messages.pop();
        made
    }

    fn fields(&mut self, message: &MessageDescriptor, path: &ValuePath) -> Result<Value, Misfit> {
        let mut oneofs: Vec<String> = Vec::new();
        let mut fields = Vec::new();
        for field in declared(message) {
            if let Some(oneof) = oneof_of(&field) {
                if oneofs.contains(&oneof) {
                    continue;
                }
                oneofs.push(oneof);
            }
            let path = path.field(field.name());
            let comes_again =
                matches!(field.kind(), Kind::Message(ref inner) if self.messages.contains(inner) && !field.is_map());
            let value = if field.is_map() {
                self.map(&field, &path)?
            } else if field.is_list() {
                if comes_again {
                    Value::List(Vec::new())
                } else {
                    Value::List(vec![self.one(&field, field.name(), &path.item(0))?])
                }
            } else if comes_again {
                if field.is_required() {
                    return Err(Misfit {
                        path,
                        reason: "the message holds itself here, and requires the field".to_owned(),
                    });
                }
                continue;
            } else {
                self.one(&field, field.name(), &path)?
            };
            fields.push((field.name().to_owned(), value));
        }
        Ok(Value::Object(fields))
    }

    /// A map of one entry, under the key `key`, or under zero when its keys are numbers.
    fn map(&mut self, field: &FieldDescriptor, path: &ValuePath) -> Result<Value, Misfit> {
        let Kind::Message(entry) = field.kind() else {
            return Ok(Value::Object(Vec::new()));
        };
        let value_field = entry.map_entry_value_field();
        if matches!(value_field.kind(), Kind::Message(ref inner) if self.messages.contains(inner)) {
            return Ok(Value::Object(Vec::new()));
        }
        let key = match entry.map_entry_key_field().kind() {
            Kind::String => "key",
            Kind::Bool => "false",
            _ => "0",
        };
        let value = self.one(&value_field, key, &path.field(key))?;
        Ok(Value::object([(key, value)]))
    }

    /// One value of the type of the field, under that name.
    fn one(&mut self, field: &FieldDescriptor, name: &str, path: &ValuePath) -> Result<Value, Misfit> {
        let draw = self.draws.draw(path);
        Ok(match field.kind() {
            Kind::Message(message) => return self.message(&message, path),
            Kind::Double | Kind::Float => made_up::decimal(draw),
            Kind::Bool => made_up::boolean(draw),
            Kind::String => made_up::text(name, draw),
            Kind::Bytes => made_up::bytes(draw),
            Kind::Enum(enumeration) => {
                let names: Vec<Value> = enumeration.values().map(|value| Value::from(value.name())).collect();
                made_up::one_of(&names, draw).unwrap_or(Value::Null)
            }
            _ => made_up::whole(draw),
        })
    }
}
