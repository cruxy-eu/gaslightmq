//! The value of a record, as one tree that every format shares.

use std::fmt;
use std::str::FromStr;

use crate::json::{self, JsonError, JsonLimits};

/// The value of a record: what a template fills, a data file holds, a schema makes up and a decoder reads back.
///
/// Every format reads into this tree and writes from it.
/// A record of Avro or a message of Protobuf is an [`Object`](Value::Object), with its fields in the order of
/// its schema. The name of an enum symbol is [`Text`](Value::Text), and a point in time is a [`Number`](Value::Number)
/// in the unit of its type.
///
/// ```
/// use gaslightmq_schema::{JsonError, Value};
///
/// let order = Value::object([("id", Value::from("order-0")), ("amount", Value::from(493))]);
/// assert_eq!(order.to_json(), r#"{"id":"order-0","amount":493}"#);
/// assert_eq!(Value::from_json(r#"{ "id": "order-0", "amount": 493 }"#)?, order);
/// # Ok::<(), JsonError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// No value.
    Null,
    /// True or false.
    Boolean(bool),
    /// A number, whole or with decimals, as it is written.
    Number(Number),
    /// Text.
    Text(String),
    /// Bytes, which JSON does not have: see [`to_json`](Value::to_json).
    Bytes(Vec<u8>),
    /// A list of values.
    List(Vec<Value>),
    /// Named fields, in their order.
    Object(Vec<(String, Value)>),
}

impl Value {
    /// An object of these fields, in this order.
    pub fn object<K: Into<String>>(fields: impl IntoIterator<Item = (K, Value)>) -> Self {
        Self::Object(fields.into_iter().map(|(name, value)| (name.into(), value)).collect())
    }

    /// A list of these items.
    pub fn list(items: impl IntoIterator<Item = Value>) -> Self {
        Self::List(items.into_iter().collect())
    }

    /// The field of an object with that name, and `None` for a missing field or a value that is no object.
    pub fn field(&self, name: &str) -> Option<&Value> {
        match self {
            Self::Object(fields) => fields.iter().find(|(own, _)| own == name).map(|(_, value)| value),
            _ => None,
        }
    }

    /// Reads a value from JSON text.
    ///
    /// A number keeps its text, so `129.50` stays `129.50`.
    /// An object keeps the order of its keys, and a key that appears twice is an error.
    ///
    /// # Errors
    ///
    /// A [`JsonError`] when the text is no JSON, or nests deeper than the [default limits](JsonLimits), with the
    /// byte at which it does.
    pub fn from_json(text: &str) -> Result<Self, JsonError> {
        Self::from_json_within(text, JsonLimits::default())
    }

    /// Reads a value from JSON text, as [`from_json`](Value::from_json) does, within those limits.
    ///
    /// # Errors
    ///
    /// A [`JsonError`] when the text is no JSON, or goes past a limit, with the byte at which it does.
    pub fn from_json_within(text: &str, limits: JsonLimits) -> Result<Self, JsonError> {
        json::read(text, limits)
    }

    /// The value as JSON text, as a template writes it.
    ///
    /// The keys of every object in their order, no space and no line break outside a string,
    /// a number as it is written, and a string with the escapes that JSON demands and no others.
    /// Bytes are a string with one character for each byte, from U+0000 to U+00FF, as the JSON encoding of Avro
    /// writes them.
    pub fn to_json(&self) -> String {
        json::write(self)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Boolean(value)
    }
}

impl From<Number> for Value {
    fn from(value: Number) -> Self {
        Self::Number(value)
    }
}

macro_rules! from_whole {
    ($($whole:ty),*) => {$(
        impl From<$whole> for Value {
            fn from(value: $whole) -> Self {
                Self::Number(Number::from(value))
            }
        }

        impl From<$whole> for Number {
            fn from(value: $whole) -> Self {
                Self(value.to_string())
            }
        }
    )*};
}

from_whole!(i32, i64, i128, u32, u64);

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<Vec<Value>> for Value {
    fn from(items: Vec<Value>) -> Self {
        Self::List(items)
    }
}

/// A number of a value, whole or with decimals, as JSON writes it.
///
/// A number keeps its text: `5.00` and `5` are two numbers, and both say five.
/// Two numbers are equal when they are written the same.
///
/// ```
/// use gaslightmq_schema::{Number, NumberError};
///
/// assert_eq!(Number::decimal(16817, 2).as_str(), "168.17");
/// assert_eq!("129.50".parse::<Number>()?.as_str(), "129.50");
/// assert_eq!(Number::from(493).as_i64(), Some(493));
/// assert!("1.2.3".parse::<Number>().is_err());
/// # Ok::<(), NumberError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Number(String);

impl Number {
    /// Reads a number from its text, as JSON writes a number: `-12`, `129.50`, `1e3`.
    ///
    /// # Errors
    ///
    /// [`NumberError::NotANumber`] for text that JSON does not read as a number.
    pub fn new(text: impl Into<String>) -> Result<Self, NumberError> {
        let text = text.into();
        if json::is_number(&text) {
            Ok(Self(text))
        } else {
            Err(NumberError::NotANumber { text })
        }
    }

    /// The number `unscaled` divided by ten to the power of `scale`, written with `scale` decimals.
    pub fn decimal(unscaled: i128, scale: u32) -> Self {
        if scale == 0 {
            return Self(unscaled.to_string());
        }
        let digits = unscaled.unsigned_abs().to_string();
        let scale = usize::try_from(scale).unwrap_or(usize::MAX);
        let padded = if digits.len() <= scale {
            format!("{digits:0>width$}", width = scale + 1)
        } else {
            digits
        };
        let (whole, decimals) = padded.split_at(padded.len() - scale);
        let sign = if unscaled < 0 { "-" } else { "" };
        Self(format!("{sign}{whole}.{decimals}"))
    }

    /// The number as JSON writes it.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the number is written without decimals and without an exponent.
    pub fn is_whole(&self) -> bool {
        !self.0.contains(['.', 'e', 'E'])
    }

    /// The number as a whole number, when it is written as one and fits.
    pub fn as_i64(&self) -> Option<i64> {
        if self.is_whole() { self.0.parse().ok() } else { None }
    }

    /// The number as a whole number of 128 bits, when it is written as one and fits.
    pub fn as_i128(&self) -> Option<i128> {
        if self.is_whole() { self.0.parse().ok() } else { None }
    }

    /// The nearest floating-point number.
    pub fn to_f64(&self) -> f64 {
        self.0.parse().unwrap_or(f64::NAN)
    }

    /// The number as its digits without the point, and the count of its decimals: `168.17` is `(16817, 2)`.
    ///
    /// `None` for a number with an exponent, or whose digits do not fit 128 bits.
    pub fn as_decimal(&self) -> Option<(i128, u32)> {
        if self.0.contains(['e', 'E']) {
            return None;
        }
        let (whole, decimals) = self.0.split_once('.').unwrap_or((&self.0, ""));
        let unscaled = format!("{whole}{decimals}").parse().ok()?;
        Some((unscaled, u32::try_from(decimals.len()).ok()?))
    }
}

impl fmt::Display for Number {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for Number {
    type Err = NumberError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::new(text)
    }
}

impl TryFrom<&str> for Number {
    type Error = NumberError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl TryFrom<String> for Number {
    type Error = NumberError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

/// The shortest text that reads back as the same floating-point number: `732.72`.
impl TryFrom<f64> for Number {
    type Error = NumberError;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        if value.is_finite() {
            Ok(Self(value.to_string()))
        } else {
            Err(NumberError::NotFinite { value })
        }
    }
}

impl From<Number> for String {
    fn from(number: Number) -> Self {
        number.0
    }
}

/// What is wrong with a [`Number`].
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum NumberError {
    /// The text is not a number as JSON writes one.
    #[error("{text:?} is not a number as JSON writes one")]
    NotANumber {
        /// The text.
        text: String,
    },
    /// The floating-point number is infinite or not a number, which JSON cannot write.
    #[error("{value} is no number that JSON can write")]
    NotFinite {
        /// The floating-point number.
        value: f64,
    },
}

/// Where a value stands in a record, as a JSON pointer: `/customer`, `/items/0/price`, and the empty text for the
/// record itself.
///
/// It names the field that does not fit a schema, and it is the `path` that a made-up value draws with.
///
/// ```
/// use gaslightmq_schema::ValuePath;
///
/// let price = ValuePath::root().field("items").item(0).field("price");
/// assert_eq!(price.as_str(), "/items/0/price");
/// assert_eq!(ValuePath::root().field("a/b").as_str(), "/a~1b");
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ValuePath(String);

impl ValuePath {
    /// The record itself.
    pub fn root() -> Self {
        Self(String::new())
    }

    /// Reads a JSON pointer, as it is written: `/items/0/price`.
    pub fn from_pointer(pointer: impl Into<String>) -> Self {
        Self(pointer.into())
    }

    /// The field of that name below this place.
    #[must_use]
    pub fn field(&self, name: &str) -> Self {
        Self(format!("{}/{}", self.0, name.replace('~', "~0").replace('/', "~1")))
    }

    /// The item at that index below this place.
    #[must_use]
    pub fn item(&self, index: usize) -> Self {
        Self(format!("{}/{index}", self.0))
    }

    /// Whether this is the record itself.
    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// The JSON pointer.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Writes `` `/customer` ``, or `the record` for the record itself.
impl fmt::Display for ValuePath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_root() {
            formatter.write_str("the record")
        } else {
            write!(formatter, "`{}`", self.0)
        }
    }
}
