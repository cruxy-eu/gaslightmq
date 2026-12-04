//! The format `avro`: a schema of Avro, and a record in Avro's binary encoding.
//!
//! The library reads the schema. The crate turns it into a tree of its own types, with every named type in one
//! table, and writes, reads and makes up a value over that tree.

use std::collections::HashMap;
use std::fmt::Write as _;

use apache_avro::schema::{InnerDecimalSchema, UuidSchema};

use crate::frame::Format;
use crate::json::{self, JsonLimits};
use crate::made_up::{self, Draws};
use crate::schema::{Misfit, ReadSchema, Schema, SchemaError};
use crate::value::{Number, Value, ValuePath};

impl Schema {
    /// Reads an Avro schema from its text: the JSON of an `.avsc` file.
    ///
    /// A record is an [`Object`](Value::Object) with its fields in the order of the schema, an enum symbol is
    /// [`Text`](Value::Text), bytes and a fixed are [`Bytes`](Value::Bytes) or text of the characters U+0000 to U+00FF,
    /// and a decimal, a date, a time or a timestamp is a [`Number`] in the unit of its type.
    /// A union holds the value of one of its types, without the name of the type: the first type that fits it is the
    /// one written. A field that a value leaves out takes its default.
    ///
    /// ```
    /// use gaslightmq_schema::{Schema, SchemaError, Value};
    ///
    /// let order = Schema::avro(
    ///     r#"{"type": "record", "name": "Order", "fields": [
    ///         {"name": "id", "type": "string"},
    ///         {"name": "amount", "type": "long"}
    ///     ]}"#,
    /// )?;
    /// let fits = Value::object([("id", Value::from("order-0")), ("amount", Value::from(493))]);
    /// assert_eq!(order.encode(&fits).ok(), Some(b"\x0eorder-0\xda\x07".to_vec()));
    ///
    /// let misfit = order.fits(&Value::object([("id", Value::from("order-0")), ("amount", Value::from("lots"))]));
    /// assert_eq!(misfit.unwrap_err().path.as_str(), "/amount");
    /// # Ok::<(), SchemaError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// A [`SchemaError`] when the text is no JSON, or no Avro schema.
    /// A schema is one document: it names no type that it does not define itself.
    pub fn avro(text: &str) -> Result<Self, SchemaError> {
        let error = |reason: String| SchemaError {
            format: Format::Avro,
            reason,
        };
        let document = Value::from_json(text).map_err(|json| error(json.to_string()))?;
        let read = apache_avro::Schema::parse_str(text).map_err(|invalid| error(invalid.to_string()))?;
        let mut types = Types::default();
        let root = types.of(&read).map_err(error)?;
        Ok(Self::new(
            text,
            AvroSchema {
                root,
                named: types.named,
                canonical: json::sorted(&document).to_json(),
            },
        ))
    }
}

struct AvroSchema {
    root: Type,
    /// Every record, enum and fixed of the schema, which [`Type::Named`] points into.
    named: Vec<Named>,
    canonical: String,
}

/// A type of an Avro schema, as the crate writes, reads and makes up its values.
#[derive(Debug, Clone)]
enum Type {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Array(Box<Type>),
    Map(Box<Type>),
    Union(Vec<Type>),
    /// A record, an enum or a fixed, at that index of the table of named types.
    Named(usize),
    /// A decimal of a fixed scale, in bytes, or in a fixed of that size.
    Decimal {
        precision: usize,
        scale: usize,
        size: Option<usize>,
    },
    /// A decimal of any scale: its digits and its scale, in bytes.
    BigDecimal,
    /// A UUID, as text, or in a fixed of sixteen bytes.
    Uuid {
        fixed: bool,
    },
    /// Days since 1970-01-01, in an `int`.
    Date,
    /// Milliseconds since midnight, in an `int`.
    TimeMillis,
    /// Microseconds since midnight, in a `long`.
    TimeMicros,
    /// A point in time since 1970, in a `long`, in units of a second divided by that number.
    Timestamp {
        per_second: i64,
    },
    /// Months, days and milliseconds in a fixed of twelve bytes.
    Duration,
}

/// A named type of an Avro schema.
#[derive(Debug, Clone)]
enum Named {
    Record(Vec<Field>),
    Enum(Vec<String>),
    Fixed(usize),
}

#[derive(Debug, Clone)]
struct Field {
    name: String,
    of: Type,
    /// The default of the field, as the schema writes it.
    default: Option<Value>,
}

/// The table of named types, while the crate reads a schema.
#[derive(Default)]
struct Types {
    named: Vec<Named>,
    index: HashMap<String, usize>,
}

impl Types {
    fn of(&mut self, schema: &apache_avro::Schema) -> Result<Type, String> {
        use apache_avro::Schema as Avro;
        Ok(match schema {
            Avro::Null => Type::Null,
            Avro::Boolean => Type::Boolean,
            Avro::Int => Type::Int,
            Avro::Long => Type::Long,
            Avro::Float => Type::Float,
            Avro::Double => Type::Double,
            Avro::Bytes => Type::Bytes,
            Avro::String => Type::String,
            Avro::Array(array) => Type::Array(Box::new(self.of(&array.items)?)),
            Avro::Map(map) => Type::Map(Box::new(self.of(&map.types)?)),
            Avro::Union(union) => Type::Union(
                union
                    .variants()
                    .iter()
                    .map(|variant| self.of(variant))
                    .collect::<Result<_, _>>()?,
            ),
            Avro::Record(record) => {
                let at = self.define(&record.name.fullname(None), Named::Record(Vec::new()));
                let mut fields = Vec::with_capacity(record.fields.len());
                for field in &record.fields {
                    let default = field
                        .default
                        .as_ref()
                        .map(|default| Value::from_json(&default.to_string()))
                        .transpose()
                        .map_err(|json| format!("the default of the field `{}` is no value: {json}", field.name))?;
                    fields.push(Field {
                        name: field.name.clone(),
                        of: self.of(&field.schema)?,
                        default,
                    });
                }
                self.named[at] = Named::Record(fields);
                Type::Named(at)
            }
            Avro::Enum(enumeration) => Type::Named(self.define(
                &enumeration.name.fullname(None),
                Named::Enum(enumeration.symbols.clone()),
            )),
            Avro::Fixed(fixed) => Type::Named(self.define(&fixed.name.fullname(None), Named::Fixed(fixed.size))),
            Avro::Decimal(decimal) => {
                let size = match &decimal.inner {
                    InnerDecimalSchema::Bytes => None,
                    InnerDecimalSchema::Fixed(fixed) => {
                        self.define(&fixed.name.fullname(None), Named::Fixed(fixed.size));
                        Some(fixed.size)
                    }
                };
                Type::Decimal {
                    precision: decimal.precision.get(),
                    scale: decimal.scale,
                    size,
                }
            }
            Avro::BigDecimal => Type::BigDecimal,
            Avro::Uuid(UuidSchema::String) => Type::Uuid { fixed: false },
            Avro::Uuid(UuidSchema::Bytes) => Type::Uuid { fixed: true },
            Avro::Uuid(UuidSchema::Fixed(fixed)) => {
                self.define(&fixed.name.fullname(None), Named::Fixed(fixed.size));
                Type::Uuid { fixed: true }
            }
            Avro::Date => Type::Date,
            Avro::TimeMillis => Type::TimeMillis,
            Avro::TimeMicros => Type::TimeMicros,
            Avro::TimestampMillis | Avro::LocalTimestampMillis => Type::Timestamp { per_second: 1000 },
            Avro::TimestampMicros | Avro::LocalTimestampMicros => Type::Timestamp { per_second: 1_000_000 },
            Avro::TimestampNanos | Avro::LocalTimestampNanos => Type::Timestamp {
                per_second: 1_000_000_000,
            },
            Avro::Duration(fixed) => {
                self.define(&fixed.name.fullname(None), Named::Fixed(fixed.size));
                Type::Duration
            }
            Avro::Ref { name } => {
                let full = name.fullname(None);
                Type::Named(
                    *self.index.get(&full).ok_or_else(|| {
                        format!("the schema names the type `{full}`, and defines no type of that name")
                    })?,
                )
            }
        })
    }

    /// The index of a named type, which the schema defines here.
    fn define(&mut self, name: &str, named: Named) -> usize {
        let at = self.named.len();
        self.named.push(named);
        self.index.insert(name.to_owned(), at);
        at
    }
}

impl ReadSchema for AvroSchema {
    fn format(&self) -> Format {
        Format::Avro
    }

    fn canonical(&self) -> &str {
        &self.canonical
    }

    fn misfit(&self, value: &Value) -> Option<(ValuePath, String)> {
        self.write(&self.root, value, &ValuePath::root(), &mut Vec::new()).err()
    }

    fn encode(&self, value: &Value) -> Vec<u8> {
        let mut out = Vec::new();
        // The value fits: `Schema::encode` checked it.
        let _ = self.write(&self.root, value, &ValuePath::root(), &mut out);
        out
    }

    fn decode(&self, body: &[u8]) -> Result<Value, String> {
        let mut reading = Reading {
            named: &self.named,
            bytes: body,
            nesting: JsonLimits::default().nesting,
        };
        let value = reading.value(&self.root, 0)?;
        if reading.bytes.is_empty() {
            Ok(value)
        } else {
            Err(format!("{} bytes follow the value", reading.bytes.len()))
        }
    }

    fn make_up(&self, draws: &dyn Draws) -> Result<Value, Misfit> {
        let mut making = MakingUp {
            named: &self.named,
            draws,
            records: Vec::new(),
        };
        let root = ValuePath::root();
        making.value(&self.root, &root, "")?.ok_or_else(|| Misfit {
            path: root,
            reason: "the schema holds itself, and allows no null and no empty value here".to_owned(),
        })
    }
}

/// Where a value does not fit, and why.
type Unfit = (ValuePath, String);

fn unfit(path: &ValuePath, reason: impl Into<String>) -> Unfit {
    (path.clone(), reason.into())
}

impl AvroSchema {
    /// Writes the value of that type in Avro's binary encoding, or says where it does not fit.
    fn write(&self, of: &Type, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
        match (of, value) {
            (Type::Null, Value::Null) => {}
            (Type::Boolean, Value::Boolean(boolean)) => out.push(u8::from(*boolean)),
            (Type::Int | Type::Date | Type::TimeMillis, _) => {
                let whole = whole(value, path)?;
                let int = i32::try_from(whole).map_err(|_| unfit(path, format!("{whole} lies outside an `int`")))?;
                write_long(i64::from(int), out);
            }
            (Type::Long | Type::TimeMicros | Type::Timestamp { .. }, _) => write_long(whole(value, path)?, out),
            (Type::Float, Value::Number(number)) => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "a `float` holds the nearest number it can"
                )]
                let float = number.to_f64() as f32;
                if !float.is_finite() {
                    return Err(unfit(path, format!("{number} lies outside a `float`")));
                }
                out.extend_from_slice(&float.to_le_bytes());
            }
            (Type::Double, Value::Number(number)) => out.extend_from_slice(&number.to_f64().to_le_bytes()),
            (Type::String, Value::Text(text)) => write_bytes(text.as_bytes(), out),
            (Type::Bytes, _) => write_bytes(&bytes(value, path)?, out),
            (Type::Uuid { fixed }, Value::Text(text)) => {
                let uuid = uuid_bytes(text).ok_or_else(|| unfit(path, format!("{text:?} is no UUID")))?;
                if *fixed {
                    out.extend_from_slice(&uuid);
                } else {
                    write_bytes(text.as_bytes(), out);
                }
            }
            (Type::Decimal { precision, scale, size }, Value::Number(number)) => {
                let unscaled = unscaled(number, *precision, *scale).ok_or_else(|| {
                    unfit(
                        path,
                        format!("{number} is no decimal of {precision} digits with {scale} decimals"),
                    )
                })?;
                let digits = signed_bytes(unscaled);
                match size {
                    None => write_bytes(&digits, out),
                    Some(size) => {
                        if digits.len() > *size {
                            return Err(unfit(path, format!("{number} does not fit {size} bytes")));
                        }
                        let sign = if unscaled < 0 { 0xff } else { 0 };
                        out.extend(std::iter::repeat_n(sign, size - digits.len()));
                        out.extend_from_slice(&digits);
                    }
                }
            }
            (Type::BigDecimal, Value::Number(number)) => {
                let (unscaled, scale) = number
                    .as_decimal()
                    .ok_or_else(|| unfit(path, format!("{number} is no decimal of 128 bits without an exponent")))?;
                let mut digits = Vec::new();
                write_bytes(&signed_bytes(unscaled), &mut digits);
                write_long(i64::from(scale), &mut digits);
                write_bytes(&digits, out);
            }
            (Type::Duration, _) => {
                let bytes = bytes(value, path)?;
                if bytes.len() != 12 {
                    return Err(unfit(path, format!("a duration is 12 bytes, and not {}", bytes.len())));
                }
                out.extend_from_slice(&bytes);
            }
            (Type::Array(item), Value::List(items)) => {
                if !items.is_empty() {
                    write_long(i64::try_from(items.len()).unwrap_or(i64::MAX), out);
                    for (index, value) in items.iter().enumerate() {
                        self.write(item, value, &path.item(index), out)?;
                    }
                }
                write_long(0, out);
            }
            (Type::Map(entry), Value::Object(entries)) => {
                if !entries.is_empty() {
                    write_long(i64::try_from(entries.len()).unwrap_or(i64::MAX), out);
                    for (key, value) in entries {
                        write_bytes(key.as_bytes(), out);
                        self.write(entry, value, &path.field(key), out)?;
                    }
                }
                write_long(0, out);
            }
            (Type::Union(variants), _) => self.write_union(variants, value, path, out)?,
            (Type::Named(at), _) => self.write_named(*at, value, path, out)?,
            _ => return Err(unfit(path, format!("{} is no {}", kind(value), self.name(of)))),
        }
        Ok(())
    }

    /// Writes the index of the first type of the union that the value fits, and the value in that type.
    fn write_union(&self, variants: &[Type], value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
        let mut misfits = Vec::new();
        for (index, variant) in variants.iter().enumerate() {
            let mut written = Vec::new();
            write_long(i64::try_from(index).unwrap_or(i64::MAX), &mut written);
            match self.write(variant, value, path, &mut written) {
                Ok(()) => {
                    out.extend(written);
                    return Ok(());
                }
                Err(misfit) if !matches!(variant, Type::Null) => misfits.push(misfit),
                Err(_) => {}
            }
        }
        match <[Unfit; 1]>::try_from(misfits) {
            // A union of one type and null, such as an optional field, says why the value does not fit that type.
            Ok([misfit]) => Err(misfit),
            Err(_) => Err(unfit(
                path,
                format!(
                    "{} fits none of the types {}",
                    kind(value),
                    variants
                        .iter()
                        .map(|variant| self.name(variant))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )),
        }
    }

    fn write_named(&self, at: usize, value: &Value, path: &ValuePath, out: &mut Vec<u8>) -> Result<(), Unfit> {
        match (&self.named[at], value) {
            (Named::Record(fields), Value::Object(values)) => {
                if let Some((name, _)) = values
                    .iter()
                    .find(|(name, _)| !fields.iter().any(|field| field.name == *name))
                {
                    return Err(unfit(&path.field(name), "the record has no such field"));
                }
                for field in fields {
                    let path = path.field(&field.name);
                    let value = value
                        .field(&field.name)
                        .or(field.default.as_ref())
                        .ok_or_else(|| unfit(&path, "the field is missing, and has no default"))?;
                    self.write(&field.of, value, &path, out)?;
                }
                Ok(())
            }
            (Named::Enum(symbols), Value::Text(symbol)) => {
                let index = symbols.iter().position(|own| own == symbol).ok_or_else(|| {
                    unfit(
                        path,
                        format!("{symbol:?} is none of the symbols {}", symbols.join(", ")),
                    )
                })?;
                write_long(i64::try_from(index).unwrap_or(i64::MAX), out);
                Ok(())
            }
            (Named::Fixed(size), _) => {
                let bytes = bytes(value, path)?;
                if bytes.len() != *size {
                    return Err(unfit(
                        path,
                        format!("the fixed holds {size} bytes, and not {}", bytes.len()),
                    ));
                }
                out.extend_from_slice(&bytes);
                Ok(())
            }
            _ => Err(unfit(
                path,
                format!("{} is no {}", kind(value), self.name(&Type::Named(at))),
            )),
        }
    }

    /// The name of a type in a message.
    fn name(&self, of: &Type) -> String {
        match of {
            Type::Null => "null".to_owned(),
            Type::Boolean => "boolean".to_owned(),
            Type::Int => "int".to_owned(),
            Type::Long => "long".to_owned(),
            Type::Float => "float".to_owned(),
            Type::Double => "double".to_owned(),
            Type::Bytes => "bytes".to_owned(),
            Type::String => "string".to_owned(),
            Type::Array(_) => "array".to_owned(),
            Type::Map(_) => "map".to_owned(),
            Type::Union(_) => "union".to_owned(),
            Type::Named(at) => match &self.named[*at] {
                Named::Record(_) => "record".to_owned(),
                Named::Enum(_) => "enum".to_owned(),
                Named::Fixed(_) => "fixed".to_owned(),
            },
            Type::Decimal { .. } | Type::BigDecimal => "decimal".to_owned(),
            Type::Uuid { .. } => "UUID".to_owned(),
            Type::Date => "date".to_owned(),
            Type::TimeMillis | Type::TimeMicros => "time".to_owned(),
            Type::Timestamp { .. } => "timestamp".to_owned(),
            Type::Duration => "duration".to_owned(),
        }
    }
}

/// What kind of value a value is, in a message.
fn kind(value: &Value) -> String {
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

fn whole(value: &Value, path: &ValuePath) -> Result<i64, Unfit> {
    match value {
        Value::Number(number) => number
            .as_i64()
            .ok_or_else(|| unfit(path, format!("{number} is no whole number of 64 bits"))),
        other => Err(unfit(path, format!("{} is no whole number", kind(other)))),
    }
}

/// Bytes, or text of the characters U+0000 to U+00FF, as JSON writes bytes.
fn bytes(value: &Value, path: &ValuePath) -> Result<Vec<u8>, Unfit> {
    match value {
        Value::Bytes(bytes) => Ok(bytes.clone()),
        Value::Text(text) => text
            .chars()
            .map(|character| u8::try_from(u32::from(character)).ok())
            .collect::<Option<Vec<u8>>>()
            .ok_or_else(|| unfit(path, "text of bytes holds only the characters U+0000 to U+00FF")),
        other => Err(unfit(path, format!("{} is no bytes", kind(other)))),
    }
}

/// The digits of the number at that scale, when it has no more decimals and no more digits than the type holds.
fn unscaled(number: &Number, precision: usize, scale: usize) -> Option<i128> {
    let (digits, decimals) = number.as_decimal()?;
    let scale = u32::try_from(scale).ok()?;
    let digits = digits.checked_mul(10_i128.checked_pow(scale.checked_sub(decimals)?)?)?;
    let precision = u32::try_from(precision).ok()?;
    (digits.unsigned_abs() < 10_u128.checked_pow(precision).unwrap_or(u128::MAX)).then_some(digits)
}

/// The shortest two's complement of the number, the highest byte first.
fn signed_bytes(number: i128) -> Vec<u8> {
    let bytes = number.to_be_bytes();
    let sign = if number < 0 { 0xff } else { 0 };
    let mut start = 0;
    while start < bytes.len() - 1 && bytes[start] == sign && (bytes[start + 1] & 0x80 == sign & 0x80) {
        start += 1;
    }
    bytes[start..].to_vec()
}

/// The sixteen bytes of a UUID written as `8-4-4-4-12` hexadecimal digits.
fn uuid_bytes(text: &str) -> Option<[u8; 16]> {
    let groups: Vec<&str> = text.split('-').collect();
    if groups.iter().map(|group| group.len()).collect::<Vec<_>>() != [8, 4, 4, 4, 12] {
        return None;
    }
    let digits: String = groups.concat();
    let mut bytes = [0_u8; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(digits.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(bytes)
}

fn write_long(number: i64, out: &mut Vec<u8>) {
    #[expect(
        clippy::cast_sign_loss,
        reason = "zigzag form maps every `long` onto an unsigned number"
    )]
    let mut zigzag = ((number << 1) ^ (number >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push(u8::try_from(zigzag & 0x7f).unwrap_or(0) | 0x80);
        zigzag >>= 7;
    }
    out.push(u8::try_from(zigzag).unwrap_or(0));
}

fn write_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    write_long(i64::try_from(bytes.len()).unwrap_or(i64::MAX), out);
    out.extend_from_slice(bytes);
}

/// Reading a value from the body of a record.
struct Reading<'a> {
    named: &'a [Named],
    bytes: &'a [u8],
    /// How deep arrays, maps and records nest at most, as in a value read from JSON.
    nesting: usize,
}

impl Reading<'_> {
    fn take(&mut self, count: usize) -> Result<&[u8], String> {
        if count > self.bytes.len() {
            return Err(format!("the body ends {} bytes early", count - self.bytes.len()));
        }
        let (taken, rest) = self.bytes.split_at(count);
        self.bytes = rest;
        Ok(taken)
    }

    fn long(&mut self) -> Result<i64, String> {
        let mut zigzag: u64 = 0;
        for shift in (0..70).step_by(7) {
            let [byte] = *self.take(1)? else {
                return Err("the body ends inside a number".to_owned());
            };
            zigzag |= u64::from(byte & 0x7f).checked_shl(shift).unwrap_or(0);
            if byte & 0x80 == 0 {
                #[expect(
                    clippy::cast_possible_wrap,
                    reason = "zigzag form maps an unsigned number onto a `long`"
                )]
                return Ok((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
            }
        }
        Err("a number is longer than ten bytes".to_owned())
    }

    fn int(&mut self) -> Result<i32, String> {
        let long = self.long()?;
        i32::try_from(long).map_err(|_| format!("{long} lies outside an `int`"))
    }

    /// A count of bytes or of items, which the bytes that are left must hold.
    fn count(&mut self) -> Result<usize, String> {
        let count = self.long()?;
        usize::try_from(count)
            .ok()
            .filter(|count| *count <= self.bytes.len())
            .ok_or_else(|| {
                format!(
                    "a count of {count} does not fit the {} bytes that are left",
                    self.bytes.len()
                )
            })
    }

    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let count = self.count()?;
        Ok(self.take(count)?.to_vec())
    }

    fn text(&mut self) -> Result<String, String> {
        String::from_utf8(self.bytes()?).map_err(|invalid| format!("a string is no UTF-8: {invalid}"))
    }

    fn value(&mut self, of: &Type, depth: usize) -> Result<Value, String> {
        Ok(match of {
            Type::Null => Value::Null,
            Type::Boolean => match self.take(1)? {
                [0] => Value::Boolean(false),
                [1] => Value::Boolean(true),
                other => return Err(format!("the byte {other:?} is no boolean")),
            },
            Type::Int | Type::Date | Type::TimeMillis => Value::from(self.int()?),
            Type::Long | Type::TimeMicros | Type::Timestamp { .. } => Value::from(self.long()?),
            Type::Float => {
                let float = f32::from_le_bytes(self.fixed::<4>()?);
                if !float.is_finite() {
                    return Err(format!("the float {float} is no number that a value holds"));
                }
                Value::Number(Number::new(float.to_string()).map_err(|invalid| invalid.to_string())?)
            }
            Type::Double => Value::Number(
                Number::try_from(f64::from_le_bytes(self.fixed::<8>()?)).map_err(|invalid| invalid.to_string())?,
            ),
            Type::Bytes => Value::Bytes(self.bytes()?),
            Type::String | Type::Uuid { fixed: false } => Value::Text(self.text()?),
            Type::Uuid { fixed: true } => Value::Text(uuid_text(&self.fixed::<16>()?)),
            Type::Decimal { scale, size, .. } => {
                let digits = match size {
                    None => self.bytes()?,
                    Some(size) => self.take(*size)?.to_vec(),
                };
                let scale = u32::try_from(*scale).map_err(|_| format!("a scale of {scale} is too large"))?;
                Value::Number(Number::decimal(unscaled_of(&digits)?, scale))
            }
            Type::BigDecimal => {
                let count = self.count()?;
                let (named, nesting) = (self.named, self.nesting);
                let mut inner = Reading {
                    named,
                    bytes: self.take(count)?,
                    nesting,
                };
                let digits = inner.bytes()?;
                let scale = inner.long()?;
                let scale = u32::try_from(scale).map_err(|_| format!("a scale of {scale} is no scale of a value"))?;
                Value::Number(Number::decimal(unscaled_of(&digits)?, scale))
            }
            Type::Duration => Value::Bytes(self.take(12)?.to_vec()),
            Type::Array(item) => {
                let depth = self.nest(depth)?;
                let mut items = Vec::new();
                while let Some(count) = self.block()? {
                    for _ in 0..count {
                        items.push(self.value(item, depth)?);
                    }
                }
                Value::List(items)
            }
            Type::Map(entry) => {
                let depth = self.nest(depth)?;
                let mut entries = Vec::new();
                while let Some(count) = self.block()? {
                    for _ in 0..count {
                        let key = self.text()?;
                        entries.push((key, self.value(entry, depth)?));
                    }
                }
                Value::Object(entries)
            }
            Type::Union(variants) => {
                let index = self.long()?;
                let variant = usize::try_from(index)
                    .ok()
                    .and_then(|index| variants.get(index))
                    .ok_or_else(|| format!("the union has no type at the index {index}"))?;
                self.value(variant, depth)?
            }
            Type::Named(at) => match &self.named[*at] {
                Named::Record(fields) => {
                    let depth = self.nest(depth)?;
                    let mut values = Vec::with_capacity(fields.len());
                    for field in fields {
                        values.push((field.name.clone(), self.value(&field.of, depth)?));
                    }
                    Value::Object(values)
                }
                Named::Enum(symbols) => {
                    let index = self.long()?;
                    let symbol = usize::try_from(index)
                        .ok()
                        .and_then(|index| symbols.get(index))
                        .ok_or_else(|| format!("the enum has no symbol at the index {index}"))?;
                    Value::Text(symbol.clone())
                }
                Named::Fixed(size) => Value::Bytes(self.take(*size)?.to_vec()),
            },
        })
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let mut bytes = [0; N];
        bytes.copy_from_slice(self.take(N)?);
        Ok(bytes)
    }

    fn nest(&self, depth: usize) -> Result<usize, String> {
        if depth >= self.nesting {
            Err(format!("the value nests deeper than {}", self.nesting))
        } else {
            Ok(depth + 1)
        }
    }

    /// The count of items of the next block of an array or a map, and `None` at the end.
    fn block(&mut self) -> Result<Option<usize>, String> {
        let count = self.long()?;
        if count == 0 {
            return Ok(None);
        }
        if count < 0 {
            // A negative count is followed by the size of the block in bytes.
            self.long()?;
        }
        let count = usize::try_from(count.unsigned_abs())
            .ok()
            .filter(|count| *count <= self.bytes.len())
            .ok_or_else(|| {
                format!(
                    "a block of {count} items does not fit the {} bytes that are left",
                    self.bytes.len()
                )
            })?;
        Ok(Some(count))
    }
}

/// The number of a two's complement, the highest byte first.
fn unscaled_of(digits: &[u8]) -> Result<i128, String> {
    if digits.len() > 16 {
        return Err(format!("a decimal of {} bytes does not fit 128 bits", digits.len()));
    }
    let sign = if digits.first().is_some_and(|first| first & 0x80 != 0) {
        0xff
    } else {
        0
    };
    let mut bytes = [sign; 16];
    bytes[16 - digits.len()..].copy_from_slice(digits);
    Ok(i128::from_be_bytes(bytes))
}

fn uuid_text(bytes: &[u8; 16]) -> String {
    let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// Making up one value from an Avro schema.
struct MakingUp<'a> {
    named: &'a [Named],
    draws: &'a dyn Draws,
    /// The records that the value being made up stands inside, to make a record that holds itself once.
    records: Vec<usize>,
}

impl MakingUp<'_> {
    /// The value of that type at that place, under the name of its field, and `None` where a record comes again.
    fn value(&mut self, of: &Type, path: &ValuePath, name: &str) -> Result<Option<Value>, Misfit> {
        let draws = self.draws;
        let draw = || draws.draw(path);
        let timestamp = draws.timestamp();
        Ok(Some(match of {
            Type::Null => Value::Null,
            Type::Boolean => made_up::boolean(draw()),
            Type::Int | Type::Long => made_up::whole(draw()),
            Type::Float | Type::Double | Type::BigDecimal => made_up::decimal(draw()),
            Type::Bytes => made_up::bytes(draw()),
            Type::String => made_up::text(name, draw()),
            Type::Uuid { .. } => made_up::uuid(draws, draw()),
            Type::Decimal { precision, scale, .. } => made_up::scaled(draw(), *precision, *scale),
            Type::Date => Value::from(made_up::days(timestamp)),
            Type::TimeMillis => Value::from(made_up::millis_of_day(timestamp)),
            Type::TimeMicros => Value::from(made_up::millis_of_day(timestamp) * 1000),
            Type::Timestamp { per_second } => Value::from(i128::from(timestamp) * i128::from(*per_second) / 1000),
            Type::Duration => made_up::fixed(draws, draw(), 12),
            Type::Array(item) => Value::List(self.value(item, &path.item(0), name)?.into_iter().collect()),
            Type::Map(entry) => {
                let key = path.field("key");
                Value::Object(
                    self.value(entry, &key, "key")?
                        .map(|value| ("key".to_owned(), value))
                        .into_iter()
                        .collect(),
                )
            }
            Type::Union(variants) => {
                for variant in variants.iter().filter(|variant| !matches!(variant, Type::Null)) {
                    if let Some(value) = self.value(variant, path, name)? {
                        return Ok(Some(value));
                    }
                }
                if variants.iter().any(|variant| matches!(variant, Type::Null)) {
                    Value::Null
                } else {
                    return Ok(None);
                }
            }
            Type::Named(at) => match &self.named[*at] {
                Named::Record(fields) => {
                    if self.records.contains(at) {
                        return Ok(None);
                    }
                    self.records.push(*at);
                    let record = self.record(fields, path);
                    self.records.pop();
                    record?
                }
                Named::Enum(symbols) => {
                    let symbols: Vec<Value> = symbols.iter().map(|symbol| Value::from(symbol.as_str())).collect();
                    made_up::one_of(&symbols, draw()).ok_or_else(|| Misfit {
                        path: path.clone(),
                        reason: "the enum has no symbols".to_owned(),
                    })?
                }
                Named::Fixed(size) => made_up::fixed(draws, draw(), *size),
            },
        }))
    }

    fn record(&mut self, fields: &[Field], path: &ValuePath) -> Result<Value, Misfit> {
        let mut values = Vec::with_capacity(fields.len());
        for field in fields {
            let path = path.field(&field.name);
            match self.value(&field.of, &path, &field.name)? {
                Some(value) => values.push((field.name.clone(), value)),
                // The field takes its default where its record comes again.
                None if field.default.is_some() => {}
                None => {
                    return Err(Misfit {
                        path,
                        reason: "the schema holds itself here, and allows no null, no default and no empty value"
                            .to_owned(),
                    });
                }
            }
        }
        Ok(Value::Object(values))
    }
}
