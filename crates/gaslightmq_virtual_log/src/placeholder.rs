//! A placeholder of a template, and a string of a template: text with placeholders in it.

use std::cmp::Ordering;
use std::fmt;
use std::str::FromStr;

use gaslightmq_schema::Number;

use crate::lists::{ListName, ListNameError};

/// One placeholder of a template: what stands between `{{` and `}}`.
///
/// It is its name and its arguments, with single spaces between them.
/// Spaces after `{{` and before `}}` do not count.
///
/// ```
/// use gaslightmq_virtual_log::{Placeholder, PlaceholderError};
///
/// let amount: Placeholder = "number 5.00 500.00".parse()?;
/// assert_eq!(amount.to_string(), "{{number 5.00 500.00}}");
/// assert_eq!(" seq ".parse(), Ok(Placeholder::Seq));
/// assert!("number 500 5".parse::<Placeholder>().is_err());
/// # Ok::<(), PlaceholderError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placeholder {
    /// `{{offset}}`: the offset of the record.
    Offset,
    /// `{{partition}}`: the partition of the record.
    Partition,
    /// `{{seq}}`: `offset × P + partition`, unique in the topic.
    Seq,
    /// `{{timestamp}}`: the timestamp of the record, in milliseconds since 1970.
    Timestamp,
    /// `{{uuid}}`: an identifier derived from the partition and the offset, written as a UUID.
    Uuid,
    /// `{{pick <list>}}`: one item of a named list of the world definition.
    Pick {
        /// The list.
        list: ListName,
    },
    /// `{{number <low> <high>}}`: a number from `low` to `high`, both included,
    /// in steps of the most decimals of the two.
    Number {
        /// The lowest number.
        low: Number,
        /// The highest number.
        high: Number,
    },
}

impl Placeholder {
    /// The name of the placeholder: `seq`, `pick`, `number`.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Offset => "offset",
            Self::Partition => "partition",
            Self::Seq => "seq",
            Self::Timestamp => "timestamp",
            Self::Uuid => "uuid",
            Self::Pick { .. } => "pick",
            Self::Number { .. } => "number",
        }
    }
}

impl FromStr for Placeholder {
    type Err = PlaceholderError;

    /// Reads what stands between `{{` and `}}`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let inner = text.trim_matches(' ');
        if inner.is_empty() {
            return Err(PlaceholderError::Empty);
        }
        let words: Vec<&str> = inner.split(' ').collect();
        if words.iter().any(|word| word.is_empty()) {
            return Err(PlaceholderError::NotSingleSpaces { text: inner.to_owned() });
        }
        let (name, arguments) = (words[0], &words[1..]);
        let expect = |expected: usize| {
            if arguments.len() == expected {
                Ok(())
            } else {
                Err(PlaceholderError::Arguments {
                    name: name.to_owned(),
                    expected,
                    found: arguments.len(),
                })
            }
        };
        match name {
            "offset" => expect(0).map(|()| Self::Offset),
            "partition" => expect(0).map(|()| Self::Partition),
            "seq" => expect(0).map(|()| Self::Seq),
            "timestamp" => expect(0).map(|()| Self::Timestamp),
            "uuid" => expect(0).map(|()| Self::Uuid),
            "pick" => {
                expect(1)?;
                let list = ListName::new(arguments[0]).map_err(|error| PlaceholderError::InvalidList { error })?;
                Ok(Self::Pick { list })
            }
            "number" => {
                expect(2)?;
                let (low, high) = (bound(arguments[0])?, bound(arguments[1])?);
                if compare(&low, &high) == Some(Ordering::Greater) {
                    return Err(PlaceholderError::LowAboveHigh { low, high });
                }
                Ok(Self::Number { low, high })
            }
            _ => Err(PlaceholderError::UnknownName { name: name.to_owned() }),
        }
    }
}

/// A bound of `{{number}}`: a number without an exponent.
fn bound(text: &str) -> Result<Number, PlaceholderError> {
    Number::new(text)
        .ok()
        .filter(|number| number.as_decimal().is_some())
        .ok_or_else(|| PlaceholderError::NotABound { text: text.to_owned() })
}

/// Two bounds compared as numbers, at the most decimals of the two.
pub(crate) fn compare(low: &Number, high: &Number) -> Option<Ordering> {
    let (low, high, _) = aligned(low, high)?;
    Some(low.cmp(&high))
}

/// The digits of two numbers at the most decimals of the two, and those decimals.
pub(crate) fn aligned(left: &Number, right: &Number) -> Option<(i128, i128, u32)> {
    let (left, left_scale) = left.as_decimal()?;
    let (right, right_scale) = right.as_decimal()?;
    let scale = left_scale.max(right_scale);
    let left = left.checked_mul(10_i128.checked_pow(scale - left_scale)?)?;
    let right = right.checked_mul(10_i128.checked_pow(scale - right_scale)?)?;
    Some((left, right, scale))
}

/// Writes `{{name arguments}}`.
impl fmt::Display for Placeholder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pick { list } => write!(formatter, "{{{{pick {list}}}}}"),
            Self::Number { low, high } => write!(formatter, "{{{{number {low} {high}}}}}"),
            other => write!(formatter, "{{{{{}}}}}", other.name()),
        }
    }
}

/// What is wrong with a [`Placeholder`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlaceholderError {
    /// Nothing stands between `{{` and `}}`.
    #[error("a placeholder has a name")]
    Empty,
    /// Two words have more than one space between them.
    #[error("the words of the placeholder {text:?} have more than one space between them")]
    NotSingleSpaces {
        /// What stands between `{{` and `}}`.
        text: String,
    },
    /// The name is no placeholder.
    #[error("{name:?} is no placeholder: it is offset, partition, seq, timestamp, uuid, pick or number")]
    UnknownName {
        /// The name.
        name: String,
    },
    /// The placeholder has too many or too few arguments.
    #[error("{{{{{name}}}}} takes {expected} arguments, and has {found}")]
    Arguments {
        /// The name of the placeholder.
        name: String,
        /// How many it takes.
        expected: usize,
        /// How many it has.
        found: usize,
    },
    /// The argument of `{{pick}}` names no list.
    #[error("{{{{pick}}}} names a list: {error}")]
    InvalidList {
        /// What is wrong with the name.
        error: ListNameError,
    },
    /// A bound of `{{number}}` is no number, or has an exponent.
    #[error("{text:?} is no bound of {{{{number}}}}: a bound is a number without an exponent, as `5` or `5.00`")]
    NotABound {
        /// The bound.
        text: String,
    },
    /// The low bound of `{{number}}` lies above the high one.
    #[error("{{{{number {low} {high}}}}} has its low bound above its high one")]
    LowAboveHigh {
        /// The low bound.
        low: Number,
        /// The high bound.
        high: Number,
    },
}

/// A string of a template: text with any number of [`Placeholder`]s in it.
///
/// A string that is one placeholder and nothing else takes the type of the placeholder in a template:
/// `"{{number 5 500}}"` becomes a number. A string with more is text, and each placeholder stands in it as text.
/// The key of a record is one such string.
///
/// Nothing writes a literal `{{`.
///
/// ```
/// use gaslightmq_virtual_log::{Placeholder, TemplateText, TemplateTextError};
///
/// let key: TemplateText = "order-{{seq}}".parse()?;
/// assert_eq!(key.placeholders().collect::<Vec<_>>(), [&Placeholder::Seq]);
/// assert_eq!(key.to_string(), "order-{{seq}}");
///
/// let error = "order-{{seq".parse::<TemplateText>().expect_err("an error");
/// assert_eq!(error, TemplateTextError::Unclosed { at: 6 });
/// # Ok::<(), TemplateTextError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TemplateText {
    text: String,
    parts: Vec<Part>,
}

/// A piece of a [`TemplateText`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Part {
    /// Text as it is.
    Text(String),
    /// A placeholder.
    Placeholder(Placeholder),
}

impl TemplateText {
    /// Reads the placeholders of the text.
    ///
    /// # Errors
    ///
    /// A [`TemplateTextError`] with the byte of the text at which the `{{` of the placeholder stands.
    pub fn new(text: impl Into<String>) -> Result<Self, TemplateTextError> {
        let text = text.into();
        let mut parts = Vec::new();
        let mut rest = 0;
        while let Some(found) = text[rest..].find("{{") {
            let at = rest + found;
            if found > 0 {
                parts.push(Part::Text(text[rest..at].to_owned()));
            }
            let inner_start = at + 2;
            let Some(length) = text[inner_start..].find("}}") else {
                return Err(TemplateTextError::Unclosed { at });
            };
            let placeholder = text[inner_start..inner_start + length]
                .parse()
                .map_err(|error| TemplateTextError::InvalidPlaceholder { at, error })?;
            parts.push(Part::Placeholder(placeholder));
            rest = inner_start + length + 2;
        }
        if rest < text.len() {
            parts.push(Part::Text(text[rest..].to_owned()));
        }
        Ok(Self { text, parts })
    }

    /// The text as it was written.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Its placeholders, in their order.
    pub fn placeholders(&self) -> impl Iterator<Item = &Placeholder> {
        self.parts.iter().filter_map(|part| match part {
            Part::Placeholder(placeholder) => Some(placeholder),
            Part::Text(_) => None,
        })
    }

    /// The placeholder, when the text is one placeholder and nothing else.
    pub fn only_placeholder(&self) -> Option<&Placeholder> {
        match self.parts.as_slice() {
            [Part::Placeholder(placeholder)] => Some(placeholder),
            _ => None,
        }
    }

    pub(crate) fn parts(&self) -> &[Part] {
        &self.parts
    }
}

impl fmt::Display for TemplateText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

impl FromStr for TemplateText {
    type Err = TemplateTextError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::new(text)
    }
}

impl TryFrom<String> for TemplateText {
    type Error = TemplateTextError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<TemplateText> for String {
    fn from(text: TemplateText) -> Self {
        text.text
    }
}

/// What is wrong with a [`TemplateText`], at the byte of the text where the `{{` of the placeholder stands,
/// counted from zero.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TemplateTextError {
    /// A `{{` has no `}}` after it.
    #[error("the placeholder at byte {at} has no closing `}}}}`")]
    Unclosed {
        /// The byte of the `{{`.
        at: usize,
    },
    /// What stands between `{{` and `}}` is no placeholder.
    #[error("the placeholder at byte {at}: {error}")]
    InvalidPlaceholder {
        /// The byte of the `{{`.
        at: usize,
        /// What is wrong with it.
        error: PlaceholderError,
    },
}
