//! What a schema makes up for a field from its type, with the draws of one record.

#![cfg_attr(
    not(any(feature = "json", feature = "avro", feature = "protobuf")),
    expect(dead_code, reason = "the formats of the features make values up")
)]

#[cfg(any(feature = "json", feature = "avro"))]
use std::fmt::Write;

use crate::value::{Number, Value, ValuePath};

/// The draws of one record, from the deriving function of the World.
///
/// A schema makes up the value of a record without a template from these draws alone,
/// so the same draws give the same value in every run and on every machine.
/// The crate that holds the deriving function implements it for a record of a topic.
///
/// | Type | Made up |
/// |---|---|
/// | Text | The name of the field, a hyphen, and `draw mod 10000`: `customer-7095`. An item of a list has the name of the list's field. The record itself has no name, and is the number alone. |
/// | Whole number | `draw mod 1000`, or `minimum + draw mod (maximum − minimum + 1)` with both bounds. With one bound, the number it would be without, added to the `minimum` or taken from the `maximum`. |
/// | Number with decimals | `draw mod 100000`, divided by a hundred: from `0.00` to `999.99`. With both bounds, counted in steps of the decimals of the bounds. With one bound, as for a whole number. |
/// | Boolean | True when `draw` is odd. |
/// | One of a set of values | The value at `draw mod` the number of values. |
/// | Bytes | The eight bytes of `draw`, the highest first. A type of a fixed size takes `draw`, `mix(draw)`, `mix(mix(draw))` and so on, and cuts at its size. |
/// | A point in time, a date or a time of day | The [timestamp](Draws::timestamp) of the record, in the unit of the type. |
/// | A UUID | `draw` and then [`mix`](Draws::mix) of it, as the deriving function writes a UUID. |
/// | A decimal of a fixed scale | `draw mod 100000` as its digits, at the scale of the type, and fewer digits when the type holds fewer. |
/// | A list | One item. |
/// | A map | One entry, under the key `key`, or under zero when its keys are numbers. |
/// | A record, a message or an object | Every field, each made up from its type. |
/// | A choice of types | The first type that is not null. |
pub trait Draws {
    /// The draw of the value at that place in the record: `derive(record xor hash(path), 0)`.
    fn draw(&self, path: &ValuePath) -> u64;

    /// One step of the deriving function, `mix`: the next number after a draw, for a value that needs more than
    /// one.
    fn mix(&self, value: u64) -> u64;

    /// The timestamp of the record, in milliseconds since 1970.
    fn timestamp(&self) -> i64;
}

/// The name of a field and the number of its draw: `customer-7095`.
pub(crate) fn text(name: &str, draw: u64) -> Value {
    let number = draw % 10_000;
    if name.is_empty() {
        Value::from(number.to_string())
    } else {
        Value::from(format!("{name}-{number}"))
    }
}

/// A whole number: `draw mod 1000`.
pub(crate) fn whole(draw: u64) -> Value {
    Value::from(draw % 1000)
}

/// A number with two decimals: `draw mod 100000`, divided by a hundred.
pub(crate) fn decimal(draw: u64) -> Value {
    Value::from(Number::decimal(i128::from(draw % 100_000), 2))
}

/// `low + draw mod (high − low + 1)`, counted in steps of the most decimals of the two bounds.
///
/// `None` when a bound has an exponent, or `low` lies above `high`.
#[cfg(feature = "json")]
pub(crate) fn between(low: &Number, high: &Number, draw: u64) -> Option<Value> {
    let (low, high, scale) = aligned(low, high)?;
    let steps = u128::try_from(high.checked_sub(low)?).ok()?.checked_add(1)?;
    let step = i128::try_from(u128::from(draw) % steps).ok()?;
    Some(Value::from(Number::decimal(low.checked_add(step)?, scale)))
}

/// A made-up number moved to stand above `low`: `low + made`, at the most decimals of the two.
///
/// `None` when a number has an exponent, or the sum does not fit.
#[cfg(feature = "json")]
pub(crate) fn above(low: &Number, made: &Number) -> Option<Value> {
    let (low, made, scale) = aligned(low, made)?;
    Some(Value::from(Number::decimal(low.checked_add(made)?, scale)))
}

/// A made-up number moved to stand below `high`: `high − made`, at the most decimals of the two.
///
/// `None` when a number has an exponent, or the difference does not fit.
#[cfg(feature = "json")]
pub(crate) fn below(high: &Number, made: &Number) -> Option<Value> {
    let (high, made, scale) = aligned(high, made)?;
    Some(Value::from(Number::decimal(high.checked_sub(made)?, scale)))
}

/// The digits of two numbers at the most decimals of the two, and those decimals.
#[cfg(feature = "json")]
fn aligned(left: &Number, right: &Number) -> Option<(i128, i128, u32)> {
    let (left, left_scale) = left.as_decimal()?;
    let (right, right_scale) = right.as_decimal()?;
    let scale = left_scale.max(right_scale);
    let left = left.checked_mul(10_i128.checked_pow(scale - left_scale)?)?;
    let right = right.checked_mul(10_i128.checked_pow(scale - right_scale)?)?;
    Some((left, right, scale))
}

/// The eight bytes of the draw, the highest first.
#[cfg(any(feature = "avro", feature = "protobuf"))]
pub(crate) fn bytes(draw: u64) -> Value {
    Value::Bytes(draw.to_be_bytes().to_vec())
}

/// `size` bytes: those of `draw`, `mix(draw)`, `mix(mix(draw))` and so on, cut at the size.
#[cfg(feature = "avro")]
pub(crate) fn fixed(draws: &dyn Draws, draw: u64, size: usize) -> Value {
    let mut bytes = Vec::with_capacity(size);
    let mut next = draw;
    while bytes.len() < size {
        bytes.extend_from_slice(&next.to_be_bytes());
        next = draws.mix(next);
    }
    bytes.truncate(size);
    Value::Bytes(bytes)
}

/// `draw mod 100000` as the digits of a decimal at that scale, and `draw mod 10^precision` when the precision holds
/// fewer than five digits.
#[cfg(feature = "avro")]
pub(crate) fn scaled(draw: u64, precision: usize, scale: usize) -> Value {
    let digits = u32::try_from(precision.min(5)).unwrap_or(5);
    let unscaled = draw % 10_u64.pow(digits);
    Value::from(Number::decimal(
        i128::from(unscaled),
        u32::try_from(scale).unwrap_or(u32::MAX),
    ))
}

/// The milliseconds of the timestamp since midnight in UTC.
#[cfg(feature = "avro")]
pub(crate) fn millis_of_day(millis: i64) -> i64 {
    millis.rem_euclid(MILLIS_PER_DAY)
}

/// The days of the timestamp since 1970-01-01 in UTC.
#[cfg(feature = "avro")]
pub(crate) fn days(millis: i64) -> i64 {
    millis.div_euclid(MILLIS_PER_DAY)
}

/// True when the draw is odd.
pub(crate) fn boolean(draw: u64) -> Value {
    Value::Boolean(draw % 2 == 1)
}

/// The item at `draw mod` the number of items.
pub(crate) fn one_of(items: &[Value], draw: u64) -> Option<Value> {
    let count = u64::try_from(items.len()).ok().filter(|count| *count > 0)?;
    items.get(usize::try_from(draw % count).ok()?).cloned()
}

/// Sixteen bytes, `draw` and `mix(draw)`, with the version 4 and the variant of RFC 4122, in lower-case hexadecimal.
#[cfg(any(feature = "json", feature = "avro"))]
pub(crate) fn uuid(draws: &dyn Draws, draw: u64) -> Value {
    let mut bytes = [0_u8; 16];
    bytes[..8].copy_from_slice(&draw.to_be_bytes());
    bytes[8..].copy_from_slice(&draws.mix(draw).to_be_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    Value::from(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

#[cfg(any(feature = "json", feature = "avro"))]
const MILLIS_PER_DAY: i64 = 86_400_000;

/// The timestamp as a date and a time in UTC, as RFC 3339 writes it: `2025-12-20T10:13:21.000Z`.
#[cfg(feature = "json")]
pub(crate) fn date_time(millis: i64) -> Value {
    Value::from(format!("{}T{}", date_text(millis), time_text(millis)))
}

/// The day of the timestamp in UTC: `2025-12-20`.
#[cfg(feature = "json")]
pub(crate) fn date(millis: i64) -> Value {
    Value::from(date_text(millis))
}

/// The time of day of the timestamp in UTC: `10:13:21.000Z`.
#[cfg(feature = "json")]
pub(crate) fn time(millis: i64) -> Value {
    Value::from(time_text(millis))
}

#[cfg(feature = "json")]
fn date_text(millis: i64) -> String {
    let (year, month, day) = civil(millis.div_euclid(MILLIS_PER_DAY));
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(feature = "json")]
fn time_text(millis: i64) -> String {
    let of_day = millis.rem_euclid(MILLIS_PER_DAY);
    let (hours, minutes) = (of_day / 3_600_000, of_day / 60_000 % 60);
    let (seconds, millis) = (of_day / 1000 % 60, of_day % 1000);
    format!("{hours:02}:{minutes:02}:{seconds:02}.{millis:03}Z")
}

/// The year, month and day of a count of days since 1970-01-01, in the proleptic Gregorian calendar.
#[cfg(feature = "json")]
fn civil(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let day_of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}
