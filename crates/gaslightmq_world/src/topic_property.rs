//! The properties of a topic of Kafka 4.4, and the properties of a broker that a topic takes them from: the values
//! that Kafka takes for each, how it reads a value and how it writes one.

use crate::config::ConfigType;
use crate::topic_documentation as documentation;

/// How many units of UTF-16 the longest value has that Kafka stores for a property: its `Short.MAX_VALUE`.
pub(crate) const LONGEST_VALUE: usize = 32_767;

/// How many milliseconds a minute and an hour have.
const MILLIS_OF_A_MINUTE: i64 = 60_000;
const MILLIS_OF_AN_HOUR: i64 = 3_600_000;

/// The table size that a `HashMap` of Java starts with, and how full it gets before it doubles: 3 in 4.
const JAVA_MAP_SIZE: usize = 16;
const JAVA_MAP_LOAD: (usize, usize) = (3, 4);

/// Kafka's `Records.SOFT_MAX_ARRAY_LENGTH`: the longest array that every Java runtime allocates.
const SOFT_MAX_ARRAY_LENGTH: i64 = i32::MAX as i64 - 8;

/// The words that Kafka takes for `cleanup.policy`, for `compression.type` and for `message.timestamp.type`, in the
/// order in which it names them when it refuses another one.
const CLEANUP_POLICIES: &[&str] = &["compact", "delete"];
const COMPRESSION_TYPES: &[&str] = &["uncompressed", "zstd", "lz4", "snappy", "gzip", "producer"];
const TIMESTAMP_TYPES: &[&str] = &["CreateTime", "LogAppendTime"];

/// What a value of a property is, and the values that Kafka takes for it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Kind {
    pub(crate) config_type: ConfigType,
    check: Check,
}

/// The values of a type that Kafka takes.
#[derive(Debug, Clone, Copy)]
enum Check {
    /// Every value of the type.
    Any,
    /// A number that is at least this.
    AtLeast(i64),
    /// A number from the first to the second.
    Between(i64, i64),
    /// A level of gzip: 1 to 9, or -1 for the default of the library.
    GzipLevel,
    /// One of these words.
    OneOf(&'static [&'static str]),
    /// A list of these words, each of them once: Kafka drops the ones that come again.
    ListOf(&'static [&'static str]),
    /// The replicas that Kafka throttles: `*`, or `partition:broker` pairs.
    Throttled,
}

const BOOLEAN: Kind = Kind {
    config_type: ConfigType::Boolean,
    check: Check::Any,
};

const fn int(check: Check) -> Kind {
    Kind {
        config_type: ConfigType::Int,
        check,
    }
}

const fn long(check: Check) -> Kind {
    Kind {
        config_type: ConfigType::Long,
        check,
    }
}

const fn one_of(words: &'static [&'static str]) -> Kind {
    Kind {
        config_type: ConfigType::String,
        check: Check::OneOf(words),
    }
}

/// A number with a fraction, from 0 to 1.
const RATIO: Kind = Kind {
    config_type: ConfigType::Double,
    check: Check::Between(0, 1),
};

const CLEANUP_POLICY: Kind = Kind {
    config_type: ConfigType::List,
    check: Check::ListOf(CLEANUP_POLICIES),
};

const THROTTLED: Kind = Kind {
    config_type: ConfigType::List,
    check: Check::Throttled,
};

/// A value of a property, as Kafka read it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Double(f64),
    Text(String),
    List(Vec<String>),
}

impl Value {
    /// The value as Kafka writes it when it describes a property: the elements of a list with commas between them.
    pub(crate) fn written(&self) -> String {
        match self {
            Self::List(elements) => elements.join(","),
            other => other.shown(),
        }
    }

    /// The value as Kafka shows it in a message: a list in brackets, as Java prints one.
    fn shown(&self) -> String {
        match self {
            Self::Boolean(boolean) => boolean.to_string(),
            Self::Int(number) => number.to_string(),
            Self::Long(number) => number.to_string(),
            Self::Double(number) => double_text(*number),
            Self::Text(text) => text.clone(),
            Self::List(elements) => format!("[{}]", elements.join(", ")),
        }
    }

    /// The value as a whole number, when it is one.
    pub(crate) fn whole(&self) -> Option<i64> {
        match self {
            Self::Int(number) => Some(i64::from(*number)),
            Self::Long(number) => Some(*number),
            _ => None,
        }
    }

    /// The value as Kafka compares it with the bounds of a property: as a number with a fraction.
    #[expect(
        clippy::cast_precision_loss,
        reason = "Kafka compares a whole number with its bounds as a double, and so loses the same"
    )]
    fn compared(&self) -> Option<f64> {
        match self {
            Self::Int(number) => Some(f64::from(*number)),
            Self::Long(number) => Some(*number as f64),
            Self::Double(number) => Some(*number),
            _ => None,
        }
    }
}

/// Why Kafka does not take a value for a property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The value does not read as the type of the property, or lies outside what the property takes. `value` is what
    /// Kafka shows of it: what was written when it does not read, and what Kafka read otherwise.
    Invalid { value: String, reason: String },
    /// A list has an element that is empty.
    EmptyElement,
}

impl Kind {
    /// The value that Kafka reads from `written`, by the rules of its `ConfigDef`.
    pub(crate) fn read(self, name: &str, written: &str) -> Result<Value, Refused> {
        let unreadable = |reason: &str| Refused::Invalid {
            value: written.to_owned(),
            reason: reason.to_owned(),
        };
        let text = trimmed(written);
        let value = match self.config_type {
            ConfigType::Boolean if same_ignoring_case(text, "true") => Value::Boolean(true),
            ConfigType::Boolean if same_ignoring_case(text, "false") => Value::Boolean(false),
            ConfigType::Boolean => return Err(unreadable("Expected value to be either true or false")),
            ConfigType::Int => Value::Int(text.parse().map_err(|_| unreadable("Not a number of type INT"))?),
            ConfigType::Long => Value::Long(text.parse().map_err(|_| unreadable("Not a number of type LONG"))?),
            ConfigType::Double => {
                Value::Double(double_of(text).ok_or_else(|| unreadable("Not a number of type DOUBLE"))?)
            }
            ConfigType::String => Value::Text(text.to_owned()),
            ConfigType::List => Value::List(elements_of(text)),
        };
        self.check.passed(name, value)
    }
}

impl Check {
    /// The value, when Kafka takes it for the property: a list without the elements that came before.
    fn passed(self, name: &str, value: Value) -> Result<Value, Refused> {
        let refused = |value: &Value, reason: String| Refused::Invalid {
            value: value.shown(),
            reason,
        };
        match (self, &value) {
            (Check::AtLeast(least), _) => {
                if value.compared().is_some_and(|number| number < bound(least)) {
                    return Err(refused(&value, format!("Value must be at least {least}")));
                }
            }
            (Check::Between(least, most), _) => {
                if value.compared().is_some_and(|number| number < bound(least)) {
                    return Err(refused(&value, format!("Value must be at least {least}")));
                }
                if value.compared().is_some_and(|number| number > bound(most)) {
                    return Err(refused(&value, format!("Value must be no more than {most}")));
                }
            }
            (Check::GzipLevel, Value::Int(level)) => {
                if !matches!(*level, GZIP_DEFAULT_LEVEL | GZIP_MIN_LEVEL..=GZIP_MAX_LEVEL) {
                    let reason = format!(
                        "Value must be between {GZIP_MIN_LEVEL} and {GZIP_MAX_LEVEL} or equal to {GZIP_DEFAULT_LEVEL}"
                    );
                    return Err(refused(&value, reason));
                }
            }
            (Check::OneOf(words), Value::Text(word)) => {
                if !words.contains(&word.as_str()) {
                    return Err(refused(&value, one_of_these(words)));
                }
            }
            (Check::ListOf(words), Value::List(elements)) => {
                let mut once: Vec<String> = Vec::new();
                for element in elements {
                    if !once.contains(element) {
                        once.push(element.clone());
                    }
                }
                for element in &once {
                    if element.is_empty() {
                        return Err(Refused::EmptyElement);
                    }
                    if !words.contains(&element.as_str()) {
                        return Err(Refused::Invalid {
                            value: element.clone(),
                            reason: one_of_these(words),
                        });
                    }
                }
                return Ok(Value::List(once));
            }
            (Check::Throttled, Value::List(elements)) => {
                let replicas: Vec<&str> = elements.iter().map(|element| trimmed(element)).collect();
                if !replicas.iter().all(|replica| is_throttled_replica(replica)) && replicas.concat() != "*" {
                    let reason = format!(
                        "{name} must be the literal '*' or a list of replicas in the following format: \
                         [partitionId]:[brokerId],[partitionId]:[brokerId],..."
                    );
                    return Err(refused(&value, reason));
                }
            }
            _ => {}
        }
        Ok(value)
    }
}

/// The levels of gzip that Kafka takes: the default of the library, and the levels that the library has.
const GZIP_DEFAULT_LEVEL: i32 = -1;
const GZIP_MIN_LEVEL: i32 = 1;
const GZIP_MAX_LEVEL: i32 = 9;

/// A bound of a property as Kafka compares it: as a number with a fraction.
#[expect(
    clippy::cast_precision_loss,
    reason = "Kafka compares a whole number with its bounds as a double, and so loses the same"
)]
fn bound(bound: i64) -> f64 {
    bound as f64
}

/// What Kafka says when a word is none of these.
fn one_of_these(words: &[&str]) -> String {
    format!("String must be one of: {}", words.join(", "))
}

/// Whether the text is one replica of a list of throttled replicas, `partition:broker`, or nothing at all: Kafka
/// takes an empty element there.
fn is_throttled_replica(text: &str) -> bool {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    text.is_empty()
        || text
            .split_once(':')
            .is_some_and(|(partition, broker)| digits(partition) && digits(broker))
}

/// The text without what Java's `String.trim` takes off its ends: every character up to the space.
fn trimmed(text: &str) -> &str {
    text.trim_matches(|character| character <= ' ')
}

/// Whether Java's `equalsIgnoreCase` takes the two for the same: character by character, in either case.
fn same_ignoring_case(text: &str, word: &str) -> bool {
    fn only(mut cased: impl Iterator<Item = char>, otherwise: char) -> char {
        match (cased.next(), cased.next()) {
            (Some(one), None) => one,
            _ => otherwise,
        }
    }
    let upper = |character: char| only(character.to_uppercase(), character);
    let lower = |character: char| only(character.to_lowercase(), character);
    text.chars().count() == word.chars().count()
        && text
            .chars()
            .zip(word.chars())
            .all(|(one, other)| one == other || upper(one) == upper(other) || lower(upper(one)) == lower(upper(other)))
}

/// The elements of a list, as Kafka splits one: at the commas, without the white space around a comma.
fn elements_of(text: &str) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    // What `\s` is to a regular expression of Java.
    let white = |character: char| matches!(character, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r');
    text.split(',')
        .map(|element| element.trim_matches(white).to_owned())
        .collect()
}

/// The number that Java's `Double.parseDouble` reads from a text without white space around it.
///
/// It reads `NaN` and `Infinity` in this case alone, a number with `d` or `f` behind it, and a number in base 16
/// with an exponent of two, as `0x1p-1`.
fn double_of(text: &str) -> Option<f64> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let magnitude = match unsigned {
        "NaN" => f64::NAN,
        "Infinity" => f64::INFINITY,
        _ => {
            let digits = unsigned.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(unsigned);
            match digits.strip_prefix("0x").or_else(|| digits.strip_prefix("0X")) {
                Some(hexadecimal) => hexadecimal_double_of(hexadecimal)?,
                None => decimal_double_of(digits)?,
            }
        }
    };
    Some(if negative { -magnitude } else { magnitude })
}

/// The number that Java reads from digits of base 10: digits, a point among them or none, and an exponent or none.
fn decimal_double_of(text: &str) -> Option<f64> {
    let decimal = text
        .bytes()
        .all(|byte| byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'E' | b'+' | b'-'));
    let starts = text.starts_with(|first: char| first.is_ascii_digit() || first == '.');
    if decimal && starts { text.parse().ok() } else { None }
}

/// The number that Java reads from the digits of base 16 behind `0x`: digits, a point among them or none, and
/// `p` with the power of two that the digits are multiplied by.
fn hexadecimal_double_of(text: &str) -> Option<f64> {
    /// The base, and what one digit behind the point is worth.
    const BASE: f64 = 16.0;
    let (digits, exponent) = text.split_once(['p', 'P'])?;
    let exponent: i32 = exponent.parse().ok()?;
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let digit = |character: char| character.to_digit(16).map(f64::from);
    let mut number = 0.0;
    for character in whole.chars() {
        number = number * BASE + digit(character)?;
    }
    let mut worth = 1.0 / BASE;
    for character in fraction.chars() {
        number += digit(character)? * worth;
        worth /= BASE;
    }
    Some(number * 2.0_f64.powi(exponent))
}

/// A number with a fraction as Java writes it, which is how Kafka shows one: `1.0`, `0.5`, `1.0E-4`.
fn double_text(number: f64) -> String {
    /// From here on down, and from here on up, Java writes a number with an exponent.
    const SMALLEST_PLAIN: f64 = 1e-3;
    const FIRST_LARGE: f64 = 1e7;
    if number.is_nan() {
        return "NaN".to_owned();
    }
    let sign = if number.is_sign_negative() { "-" } else { "" };
    let magnitude = number.abs();
    if magnitude.is_infinite() {
        return format!("{sign}Infinity");
    }
    let with_fraction = |digits: &str| {
        if digits.contains('.') {
            digits.to_owned()
        } else {
            format!("{digits}.0")
        }
    };
    if magnitude == 0.0 || (SMALLEST_PLAIN..FIRST_LARGE).contains(&magnitude) {
        return format!("{sign}{}", with_fraction(&magnitude.to_string()));
    }
    let scientific = format!("{magnitude:e}");
    let (digits, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    format!("{sign}{}E{exponent}", with_fraction(digits))
}

/// The names in the order in which Kafka meets them when it checks the names of the properties of a new topic.
///
/// Kafka keeps what a request sets in a `HashMap` of Java, so it meets the names in the order of their hashes, and
/// names the first one that it does not know. `names` holds each name once.
pub(crate) fn in_the_order_of_kafka<'a>(names: &[&'a str]) -> Vec<&'a str> {
    let mut size = JAVA_MAP_SIZE;
    while names.len() * JAVA_MAP_LOAD.1 > size * JAVA_MAP_LOAD.0 {
        size *= 2;
    }
    let bucket = |name: &str| {
        let hash = name
            .encode_utf16()
            .fold(0_u32, |hash, unit| hash.wrapping_mul(31).wrapping_add(u32::from(unit)));
        usize::try_from((hash ^ (hash >> 16)) & u32::try_from(size - 1).unwrap_or(u32::MAX)).unwrap_or(0)
    };
    let mut ordered = names.to_vec();
    // The sort is stable: the names of one bucket stay in the order of the request.
    ordered.sort_by_key(|name| bucket(name));
    ordered
}

/// How Kafka turns the value of a property of a broker into the value of the property of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unit {
    /// The two properties count the same.
    Same,
    /// The property of the broker counts minutes, and the one of the topic milliseconds.
    Minutes,
    /// The property of the broker counts hours, and the one of the topic milliseconds.
    Hours,
}

impl Unit {
    /// How many milliseconds one of the unit has, for a unit of time.
    pub(crate) fn millis(self) -> Option<i64> {
        match self {
            Self::Same => None,
            Self::Minutes => Some(MILLIS_OF_A_MINUTE),
            Self::Hours => Some(MILLIS_OF_AN_HOUR),
        }
    }
}

/// A property of a broker of Kafka that a topic takes a property from when it does not set it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BrokerProperty {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    /// The default of Kafka as Kafka writes it. `None` for a property that Kafka gives none.
    pub(crate) default: Option<&'static str>,
    pub(crate) unit: Unit,
}

const fn of_brokers(name: &'static str, kind: Kind, default: &'static str) -> BrokerProperty {
    BrokerProperty {
        name,
        kind,
        default: Some(default),
        unit: Unit::Same,
    }
}

/// A property of a broker that Kafka gives no default: another property stands in for it.
const fn without_default(name: &'static str, kind: Kind, unit: Unit) -> BrokerProperty {
    BrokerProperty {
        name,
        kind,
        default: None,
        unit,
    }
}

/// A property of a topic of Kafka.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Definition {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    /// The default of Kafka as Kafka writes it. `None` for a property that Kafka gives none.
    pub(crate) default: Option<&'static str>,
    /// What Kafka says about the property.
    pub(crate) documentation: &'static str,
    /// Whether Kafka keeps the property to itself: it shows such a property only for a topic that sets it.
    pub(crate) internal: bool,
    /// The properties of a broker that a topic without the property takes it from, the one that counts first.
    pub(crate) of_brokers: &'static [BrokerProperty],
}

const fn topic(
    name: &'static str,
    kind: Kind,
    default: &'static str,
    documentation: &'static str,
    of_brokers: &'static [BrokerProperty],
) -> Definition {
    Definition {
        name,
        kind,
        default: Some(default),
        documentation,
        internal: false,
        of_brokers,
    }
}

/// The names of the properties that the World acts on, and of those that it checks against each other.
pub(crate) const MAX_MESSAGE_BYTES: &str = "max.message.bytes";
pub(crate) const MIN_INSYNC_REPLICAS: &str = "min.insync.replicas";
pub(crate) const MESSAGE_TIMESTAMP_TYPE: &str = "message.timestamp.type";
pub(crate) const MIN_COMPACTION_LAG_MS: &str = "min.compaction.lag.ms";
pub(crate) const MAX_COMPACTION_LAG_MS: &str = "max.compaction.lag.ms";
pub(crate) const REMOTE_STORAGE_ENABLE: &str = "remote.storage.enable";
pub(crate) const RETENTION_MS: &str = "retention.ms";

/// The properties of a broker that the cluster has as properties of its own, and that a topic takes a property from.
pub(crate) const MESSAGE_MAX_BYTES: &str = "message.max.bytes";

/// The defaults of Kafka that come more than once.
const NEVER: &str = "9223372036854775807";
const A_WEEK_OF_MILLIS: &str = "604800000";
const A_WEEK_OF_HOURS: &str = "168";
const A_GIBIBYTE: &str = "1073741824";
const MAX_INDEX_BYTES: &str = "10485760";
const INDEX_INTERVAL_BYTES: &str = "4096";
const A_DAY_OF_MILLIS: &str = "86400000";
const A_MINUTE_OF_MILLIS: &str = "60000";
const AN_HOUR_OF_MILLIS: &str = "3600000";
const LARGEST_BATCH: &str = "1048588";
const LARGEST_RECORD: &str = "2147483639";
const FROM_RETENTION: &str = "-2";
const NO_LIMIT: &str = "-1";
const GZIP_LEVEL: &str = "-1";
const LZ4_LEVEL: &str = "9";
const ZSTD_LEVEL: &str = "3";

/// The smallest segment that Kafka takes: a mebibyte.
const SMALLEST_SEGMENT: i64 = 1_048_576;

/// The levels of LZ4 and of Zstandard that Kafka takes.
const LZ4_LEVELS: Check = Check::Between(1, 17);
const ZSTD_LEVELS: Check = Check::Between(-131_072, 22);

/// Every property of a topic of Kafka 4.4, in the order in which Kafka defines them: it reads the values of a new
/// topic in this order, and refuses the topic for the first value that it does not take.
pub(crate) const TOPIC_PROPERTIES: [Definition; 38] = [
    topic(
        "segment.bytes",
        int(Check::AtLeast(SMALLEST_SEGMENT)),
        A_GIBIBYTE,
        documentation::SEGMENT_BYTES,
        &[of_brokers(
            "log.segment.bytes",
            int(Check::AtLeast(SMALLEST_SEGMENT)),
            A_GIBIBYTE,
        )],
    ),
    topic(
        "segment.ms",
        long(Check::AtLeast(1)),
        A_WEEK_OF_MILLIS,
        documentation::SEGMENT_MS,
        &[
            without_default("log.roll.ms", long(Check::Any), Unit::Same),
            BrokerProperty {
                name: "log.roll.hours",
                kind: int(Check::AtLeast(1)),
                default: Some(A_WEEK_OF_HOURS),
                unit: Unit::Hours,
            },
        ],
    ),
    topic(
        "segment.jitter.ms",
        long(Check::AtLeast(0)),
        "0",
        documentation::SEGMENT_JITTER_MS,
        &[
            without_default("log.roll.jitter.ms", long(Check::Any), Unit::Same),
            BrokerProperty {
                name: "log.roll.jitter.hours",
                kind: int(Check::AtLeast(0)),
                default: Some("0"),
                unit: Unit::Hours,
            },
        ],
    ),
    topic(
        "segment.index.bytes",
        int(Check::AtLeast(4)),
        MAX_INDEX_BYTES,
        documentation::SEGMENT_INDEX_BYTES,
        &[of_brokers(
            "log.index.size.max.bytes",
            int(Check::AtLeast(4)),
            MAX_INDEX_BYTES,
        )],
    ),
    topic(
        "flush.messages",
        long(Check::AtLeast(1)),
        NEVER,
        documentation::FLUSH_MESSAGES,
        &[of_brokers(
            "log.flush.interval.messages",
            long(Check::AtLeast(1)),
            NEVER,
        )],
    ),
    topic(
        "flush.ms",
        long(Check::AtLeast(0)),
        NEVER,
        documentation::FLUSH_MS,
        &[
            without_default("log.flush.interval.ms", long(Check::Any), Unit::Same),
            of_brokers("log.flush.scheduler.interval.ms", long(Check::Any), NEVER),
        ],
    ),
    topic(
        "retention.bytes",
        long(Check::Any),
        NO_LIMIT,
        documentation::RETENTION_BYTES,
        &[of_brokers("log.retention.bytes", long(Check::Any), NO_LIMIT)],
    ),
    topic(
        RETENTION_MS,
        long(Check::AtLeast(-1)),
        A_WEEK_OF_MILLIS,
        documentation::RETENTION_MS,
        &[
            without_default("log.retention.ms", long(Check::Any), Unit::Same),
            without_default("log.retention.minutes", int(Check::Any), Unit::Minutes),
            BrokerProperty {
                name: "log.retention.hours",
                kind: int(Check::Any),
                default: Some(A_WEEK_OF_HOURS),
                unit: Unit::Hours,
            },
        ],
    ),
    topic(
        MAX_MESSAGE_BYTES,
        int(Check::AtLeast(0)),
        LARGEST_BATCH,
        documentation::MAX_MESSAGE_BYTES,
        &[of_brokers(MESSAGE_MAX_BYTES, int(Check::AtLeast(0)), LARGEST_BATCH)],
    ),
    topic(
        "max.decompressed.message.bytes",
        int(Check::Between(1, SOFT_MAX_ARRAY_LENGTH)),
        LARGEST_RECORD,
        documentation::MAX_DECOMPRESSED_MESSAGE_BYTES,
        &[of_brokers(
            "max.decompressed.message.bytes",
            int(Check::Between(1, SOFT_MAX_ARRAY_LENGTH)),
            LARGEST_RECORD,
        )],
    ),
    topic(
        "index.interval.bytes",
        int(Check::AtLeast(0)),
        INDEX_INTERVAL_BYTES,
        documentation::INDEX_INTERVAL_BYTES,
        &[of_brokers(
            "log.index.interval.bytes",
            int(Check::AtLeast(0)),
            INDEX_INTERVAL_BYTES,
        )],
    ),
    topic(
        "delete.retention.ms",
        long(Check::AtLeast(0)),
        A_DAY_OF_MILLIS,
        documentation::DELETE_RETENTION_MS,
        &[of_brokers(
            "log.cleaner.delete.retention.ms",
            long(Check::AtLeast(0)),
            A_DAY_OF_MILLIS,
        )],
    ),
    topic(
        MIN_COMPACTION_LAG_MS,
        long(Check::AtLeast(0)),
        "0",
        documentation::MIN_COMPACTION_LAG_MS,
        &[of_brokers(
            "log.cleaner.min.compaction.lag.ms",
            long(Check::AtLeast(0)),
            "0",
        )],
    ),
    topic(
        MAX_COMPACTION_LAG_MS,
        long(Check::AtLeast(1)),
        NEVER,
        documentation::MAX_COMPACTION_LAG_MS,
        &[of_brokers(
            "log.cleaner.max.compaction.lag.ms",
            long(Check::AtLeast(1)),
            NEVER,
        )],
    ),
    topic(
        "file.delete.delay.ms",
        long(Check::AtLeast(0)),
        A_MINUTE_OF_MILLIS,
        documentation::FILE_DELETE_DELAY_MS,
        &[of_brokers(
            "log.segment.delete.delay.ms",
            long(Check::AtLeast(0)),
            A_MINUTE_OF_MILLIS,
        )],
    ),
    topic(
        "min.cleanable.dirty.ratio",
        RATIO,
        "0.5",
        documentation::MIN_CLEANABLE_DIRTY_RATIO,
        &[of_brokers("log.cleaner.min.cleanable.ratio", RATIO, "0.5")],
    ),
    topic(
        "cleanup.policy",
        CLEANUP_POLICY,
        "delete",
        documentation::CLEANUP_POLICY,
        &[of_brokers("log.cleanup.policy", CLEANUP_POLICY, "delete")],
    ),
    topic(
        "unclean.leader.election.enable",
        BOOLEAN,
        "false",
        documentation::UNCLEAN_LEADER_ELECTION_ENABLE,
        &[of_brokers("unclean.leader.election.enable", BOOLEAN, "false")],
    ),
    topic(
        MIN_INSYNC_REPLICAS,
        int(Check::AtLeast(1)),
        "1",
        documentation::MIN_INSYNC_REPLICAS,
        &[of_brokers(MIN_INSYNC_REPLICAS, int(Check::AtLeast(1)), "1")],
    ),
    topic(
        "compression.type",
        one_of(COMPRESSION_TYPES),
        "producer",
        documentation::COMPRESSION_TYPE,
        &[of_brokers("compression.type", one_of(COMPRESSION_TYPES), "producer")],
    ),
    topic(
        "compression.gzip.level",
        int(Check::GzipLevel),
        GZIP_LEVEL,
        documentation::COMPRESSION_GZIP_LEVEL,
        &[of_brokers("compression.gzip.level", int(Check::GzipLevel), GZIP_LEVEL)],
    ),
    topic(
        "compression.lz4.level",
        int(LZ4_LEVELS),
        LZ4_LEVEL,
        documentation::COMPRESSION_LZ4_LEVEL,
        &[of_brokers("compression.lz4.level", int(LZ4_LEVELS), LZ4_LEVEL)],
    ),
    topic(
        "compression.zstd.level",
        int(ZSTD_LEVELS),
        ZSTD_LEVEL,
        documentation::COMPRESSION_ZSTD_LEVEL,
        &[of_brokers("compression.zstd.level", int(ZSTD_LEVELS), ZSTD_LEVEL)],
    ),
    topic(
        "preallocate",
        BOOLEAN,
        "false",
        documentation::PREALLOCATE,
        &[of_brokers("log.preallocate", BOOLEAN, "false")],
    ),
    topic(
        MESSAGE_TIMESTAMP_TYPE,
        one_of(TIMESTAMP_TYPES),
        "CreateTime",
        documentation::MESSAGE_TIMESTAMP_TYPE,
        &[of_brokers(
            LOG_MESSAGE_TIMESTAMP_TYPE,
            one_of(TIMESTAMP_TYPES),
            "CreateTime",
        )],
    ),
    topic(
        "message.timestamp.before.max.ms",
        long(Check::AtLeast(0)),
        NEVER,
        documentation::MESSAGE_TIMESTAMP_BEFORE_MAX_MS,
        &[of_brokers(
            "log.message.timestamp.before.max.ms",
            long(Check::AtLeast(0)),
            NEVER,
        )],
    ),
    topic(
        "message.timestamp.after.max.ms",
        long(Check::AtLeast(0)),
        AN_HOUR_OF_MILLIS,
        documentation::MESSAGE_TIMESTAMP_AFTER_MAX_MS,
        &[of_brokers(
            "log.message.timestamp.after.max.ms",
            long(Check::AtLeast(0)),
            AN_HOUR_OF_MILLIS,
        )],
    ),
    topic(
        "leader.replication.throttled.replicas",
        THROTTLED,
        "",
        documentation::LEADER_REPLICATION_THROTTLED_REPLICAS,
        &[],
    ),
    topic(
        "follower.replication.throttled.replicas",
        THROTTLED,
        "",
        documentation::FOLLOWER_REPLICATION_THROTTLED_REPLICAS,
        &[],
    ),
    topic(
        REMOTE_STORAGE_ENABLE,
        BOOLEAN,
        "false",
        documentation::REMOTE_STORAGE_ENABLE,
        &[],
    ),
    topic(
        "local.retention.ms",
        long(Check::AtLeast(-2)),
        FROM_RETENTION,
        documentation::LOCAL_RETENTION_MS,
        &[of_brokers(
            "log.local.retention.ms",
            long(Check::AtLeast(-2)),
            FROM_RETENTION,
        )],
    ),
    topic(
        "local.retention.bytes",
        long(Check::AtLeast(-2)),
        FROM_RETENTION,
        documentation::LOCAL_RETENTION_BYTES,
        &[of_brokers(
            "log.local.retention.bytes",
            long(Check::AtLeast(-2)),
            FROM_RETENTION,
        )],
    ),
    topic(
        "remote.log.copy.disable",
        BOOLEAN,
        "false",
        documentation::REMOTE_LOG_COPY_DISABLE,
        &[],
    ),
    topic(
        "remote.copy.lag.ms",
        long(Check::AtLeast(-1)),
        "0",
        documentation::REMOTE_COPY_LAG_MS,
        &[of_brokers("log.remote.copy.lag.ms", long(Check::AtLeast(-1)), "0")],
    ),
    topic(
        "remote.copy.lag.bytes",
        long(Check::AtLeast(-1)),
        NO_LIMIT,
        documentation::REMOTE_COPY_LAG_BYTES,
        &[of_brokers(
            "log.remote.copy.lag.bytes",
            long(Check::AtLeast(-1)),
            NO_LIMIT,
        )],
    ),
    topic(
        "remote.log.delete.on.disable",
        BOOLEAN,
        "false",
        documentation::REMOTE_LOG_DELETE_ON_DISABLE,
        &[],
    ),
    topic(
        "errors.deadletterqueue.group.enable",
        BOOLEAN,
        "false",
        documentation::ERRORS_DEADLETTERQUEUE_GROUP_ENABLE,
        &[],
    ),
    Definition {
        name: "internal.segment.bytes",
        kind: int(Check::Any),
        default: None,
        documentation: documentation::INTERNAL_SEGMENT_BYTES,
        internal: true,
        of_brokers: &[],
    },
];

/// The property of a broker that a topic takes `message.timestamp.type` from.
pub(crate) const LOG_MESSAGE_TIMESTAMP_TYPE: &str = "log.message.timestamp.type";

/// The property of a topic of that name, if Kafka has one.
pub(crate) fn definition(name: &str) -> Option<&'static Definition> {
    TOPIC_PROPERTIES.iter().find(|definition| definition.name == name)
}

/// The property of a broker of that name that a topic takes a property from, if Kafka has one.
pub(crate) fn broker_property(name: &str) -> Option<&'static BrokerProperty> {
    TOPIC_PROPERTIES
        .iter()
        .flat_map(|definition| definition.of_brokers)
        .find(|property| property.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many properties of a topic Kafka 4.4 shows for a topic that sets none.
    const SHOWN_PROPERTIES: usize = 37;

    fn read(name: &str, written: &str) -> Result<String, Refused> {
        let definition = definition(name).expect("a property of a topic");
        definition.kind.read(name, written).map(|value| value.written())
    }

    fn invalid(value: &str, reason: &str) -> Refused {
        Refused::Invalid {
            value: value.to_owned(),
            reason: reason.to_owned(),
        }
    }

    #[test]
    fn kafka_shows_every_property_but_the_internal_one() {
        let shown = TOPIC_PROPERTIES.iter().filter(|definition| !definition.internal);
        assert_eq!(shown.count(), SHOWN_PROPERTIES);
    }

    #[test]
    fn every_default_is_a_value_that_kafka_takes_and_writes_the_same() {
        for definition in &TOPIC_PROPERTIES {
            if let Some(default) = definition.default {
                assert_eq!(
                    read(definition.name, default),
                    Ok(default.to_owned()),
                    "{}",
                    definition.name
                );
            }
            for property in definition.of_brokers {
                if let Some(default) = property.default {
                    let read = property.kind.read(property.name, default).map(|value| value.written());
                    assert_eq!(read, Ok(default.to_owned()), "{}", property.name);
                }
            }
        }
    }

    #[test]
    fn a_value_is_written_as_kafka_read_it() {
        assert_eq!(read("preallocate", " TRUE "), Ok("true".to_owned()));
        assert_eq!(read("segment.index.bytes", "007"), Ok("7".to_owned()));
        assert_eq!(read("retention.ms", "+60000"), Ok("60000".to_owned()));
        assert_eq!(read("min.cleanable.dirty.ratio", "1"), Ok("1.0".to_owned()));
        assert_eq!(read("min.cleanable.dirty.ratio", ".25d"), Ok("0.25".to_owned()));
        assert_eq!(read("min.cleanable.dirty.ratio", "0x1p-1"), Ok("0.5".to_owned()));
        assert_eq!(read("min.cleanable.dirty.ratio", "1e-4"), Ok("1.0E-4".to_owned()));
        assert_eq!(
            read("cleanup.policy", " compact , delete "),
            Ok("compact,delete".to_owned())
        );
        assert_eq!(read("cleanup.policy", "delete,delete"), Ok("delete".to_owned()));
        assert_eq!(read("cleanup.policy", ""), Ok(String::new()));
        assert_eq!(read("compression.type", " gzip "), Ok("gzip".to_owned()));
        assert_eq!(
            read("leader.replication.throttled.replicas", "0:1, 1:2"),
            Ok("0:1,1:2".to_owned())
        );
        assert_eq!(read("leader.replication.throttled.replicas", "*"), Ok("*".to_owned()));
        assert_eq!(
            read("leader.replication.throttled.replicas", "0:1,"),
            Ok("0:1,".to_owned())
        );
    }

    #[test]
    fn a_value_that_does_not_read_is_shown_as_it_was_written() {
        assert_eq!(
            read("retention.ms", " soon "),
            Err(invalid(" soon ", "Not a number of type LONG"))
        );
        assert_eq!(
            read("segment.bytes", "1.5"),
            Err(invalid("1.5", "Not a number of type INT"))
        );
        assert_eq!(
            read("preallocate", "yes"),
            Err(invalid("yes", "Expected value to be either true or false"))
        );
        for written in ["nan", "inf", "infinity", "1_0", "", "0x10"] {
            assert_eq!(
                read("min.cleanable.dirty.ratio", written),
                Err(invalid(written, "Not a number of type DOUBLE")),
            );
        }
    }

    #[test]
    fn a_value_outside_its_bounds_is_shown_as_kafka_read_it() {
        assert_eq!(
            read("segment.bytes", " 0010 "),
            Err(invalid("10", "Value must be at least 1048576"))
        );
        assert_eq!(
            read("min.cleanable.dirty.ratio", "2"),
            Err(invalid("2.0", "Value must be no more than 1"))
        );
        assert_eq!(
            read("min.cleanable.dirty.ratio", "-1e9"),
            Err(invalid("-1.0E9", "Value must be at least 0"))
        );
        assert_eq!(
            read("compression.gzip.level", "0"),
            Err(invalid("0", "Value must be between 1 and 9 or equal to -1"))
        );
        assert_eq!(
            read("compression.type", "brotli"),
            Err(invalid(
                "brotli",
                "String must be one of: uncompressed, zstd, lz4, snappy, gzip, producer"
            ))
        );
    }

    #[test]
    fn a_number_that_is_no_number_passes_every_bound_as_it_does_in_kafka() {
        assert_eq!(read("min.cleanable.dirty.ratio", "NaN"), Ok("NaN".to_owned()));
    }

    #[test]
    fn a_list_is_refused_for_an_empty_element_and_for_a_word_that_kafka_does_not_know() {
        assert_eq!(read("cleanup.policy", "delete,,compact"), Err(Refused::EmptyElement));
        assert_eq!(read("cleanup.policy", "delete,"), Err(Refused::EmptyElement));
        assert_eq!(
            read("cleanup.policy", "delete,archive"),
            Err(invalid("archive", "String must be one of: compact, delete"))
        );
        assert_eq!(
            read("follower.replication.throttled.replicas", "0:1,two"),
            Err(invalid(
                "[0:1, two]",
                "follower.replication.throttled.replicas must be the literal '*' or a list of replicas in the \
                 following format: [partitionId]:[brokerId],[partitionId]:[brokerId],..."
            ))
        );
    }

    #[test]
    fn kafka_meets_the_names_in_the_order_of_their_hashes() {
        // The hashes of Java put `second.unknown` in bucket 5 and `first.unknown` in bucket 8 of a table of 16.
        assert_eq!(
            in_the_order_of_kafka(&["first.unknown", "second.unknown"]),
            ["second.unknown", "first.unknown"]
        );
        // `zz` and `aa` share bucket 0, and stay in the order of the request.
        assert_eq!(
            in_the_order_of_kafka(&["zz", "first.unknown", "aa"]),
            ["zz", "aa", "first.unknown"]
        );
    }
}
