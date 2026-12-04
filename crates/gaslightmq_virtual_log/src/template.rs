//! A template: a JSON value whose strings hold placeholders, which the broker fills for each record.

use gaslightmq_schema::{JsonError, Number, Value, ValuePath};

use crate::deriving::{RecordNumber, uuid_text};
use crate::lists::{ListName, Lists};
use crate::placeholder::{Part, Placeholder, TemplateText, TemplateTextError, aligned};

/// A template of the value of a record: valid JSON, with placeholders in its strings.
///
/// Placeholders stand in the strings of a template and nowhere else; the name of a key holds none.
/// A string that is one placeholder takes the type of the placeholder, and a string with more is text.
///
/// ```
/// use gaslightmq_virtual_log::{Template, TemplateError};
///
/// let order = Template::from_json(r#"{"id": "order-{{seq}}", "amount": "{{number 5 500}}"}"#)?;
/// let lists: Vec<_> = order.lists().collect();
/// assert!(lists.is_empty());
///
/// let error = Template::from_json(r#"{"amount": "{{number 500 5}}"}"#).expect_err("an error");
/// assert_eq!(
///     error.to_string(),
///     "`/amount`: the placeholder at byte 0: {{number 500 5}} has its low bound above its high one",
/// );
/// # Ok::<(), TemplateError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Template {
    source: Value,
    root: Node,
}

/// A part of a template.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Node {
    /// A value without placeholders: a number, a boolean, null.
    Literal(Value),
    /// A string, with its place in the template.
    Text { path: ValuePath, text: TemplateText },
    /// A list.
    List(Vec<Node>),
    /// An object, with its keys in their order.
    Object(Vec<(String, Node)>),
}

impl Template {
    /// Reads a template from its JSON text, as a file of the workspace's `templates/` directory holds it.
    ///
    /// # Errors
    ///
    /// [`TemplateError::NotJson`] for text that is no JSON, and [`TemplateError::InvalidText`] for a string with a
    /// placeholder that does not read.
    pub fn from_json(text: &str) -> Result<Self, TemplateError> {
        let value = Value::from_json(text).map_err(|error| TemplateError::NotJson { error })?;
        Self::new(value)
    }

    /// Reads the placeholders of a value.
    ///
    /// # Errors
    ///
    /// [`TemplateError::InvalidText`] for a string with a placeholder that does not read.
    pub fn new(value: Value) -> Result<Self, TemplateError> {
        let root = node(&value, &ValuePath::root())?;
        Ok(Self { source: value, root })
    }

    /// The template as it was written.
    pub fn as_value(&self) -> &Value {
        &self.source
    }

    /// The lists that its `{{pick}}` placeholders name, each with the place of its string, in their order.
    pub fn lists(&self) -> impl Iterator<Item = (&ValuePath, &ListName)> {
        let mut texts = Vec::new();
        texts_of(&self.root, &mut texts);
        texts.into_iter().flat_map(|(path, text)| {
            text.placeholders().filter_map(move |placeholder| match placeholder {
                Placeholder::Pick { list } => Some((path, list)),
                _ => None,
            })
        })
    }

    /// The template with every placeholder filled for one record.
    pub(crate) fn fill(&self, record: &Filling<'_>) -> Value {
        fill(&self.root, record)
    }
}

impl TryFrom<Value> for Template {
    type Error = TemplateError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// What is wrong with a [`Template`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TemplateError {
    /// The text is no JSON.
    #[error("a template is JSON: {error}")]
    NotJson {
        /// Where the text stops being JSON.
        error: JsonError,
    },
    /// A string of the template has a placeholder that does not read.
    #[error("{path}: {error}")]
    InvalidText {
        /// The place of the string, as a JSON pointer into the template.
        path: ValuePath,
        /// What is wrong in the string.
        error: TemplateTextError,
    },
}

fn node(value: &Value, path: &ValuePath) -> Result<Node, TemplateError> {
    Ok(match value {
        Value::Text(text) => Node::Text {
            path: path.clone(),
            text: TemplateText::new(text.clone()).map_err(|error| TemplateError::InvalidText {
                path: path.clone(),
                error,
            })?,
        },
        Value::List(items) => Node::List(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| node(item, &path.item(index)))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(fields) => Node::Object(
            fields
                .iter()
                .map(|(name, value)| Ok((name.clone(), node(value, &path.field(name))?)))
                .collect::<Result<_, TemplateError>>()?,
        ),
        other => Node::Literal(other.clone()),
    })
}

fn texts_of<'a>(node: &'a Node, texts: &mut Vec<(&'a ValuePath, &'a TemplateText)>) {
    match node {
        Node::Literal(_) => {}
        Node::Text { path, text } => texts.push((path, text)),
        Node::List(items) => items.iter().for_each(|item| texts_of(item, texts)),
        Node::Object(fields) => fields.iter().for_each(|(_, value)| texts_of(value, texts)),
    }
}

/// What a template is filled with for one record.
pub(crate) struct Filling<'a> {
    pub(crate) record: RecordNumber,
    pub(crate) offset: u64,
    pub(crate) partition: u32,
    pub(crate) seq: u128,
    pub(crate) timestamp: i64,
    pub(crate) lists: &'a Lists,
}

fn fill(node: &Node, record: &Filling<'_>) -> Value {
    match node {
        Node::Literal(value) => value.clone(),
        Node::Text { path, text } => match text.only_placeholder() {
            Some(placeholder) => value_of(placeholder, record, path, 0),
            None => Value::Text(text_of(text, record, path)),
        },
        Node::List(items) => Value::List(items.iter().map(|item| fill(item, record)).collect()),
        Node::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, value)| (name.clone(), fill(value, record)))
                .collect(),
        ),
    }
}

/// The text of a string with each placeholder filled, as text.
pub(crate) fn text_of(text: &TemplateText, record: &Filling<'_>, path: &ValuePath) -> String {
    let mut filled = String::new();
    let mut ordinal = 0;
    for part in text.parts() {
        match part {
            Part::Text(text) => filled.push_str(text),
            Part::Placeholder(placeholder) => {
                match value_of(placeholder, record, path, ordinal) {
                    Value::Text(text) => filled.push_str(&text),
                    Value::Number(number) => filled.push_str(number.as_str()),
                    other => filled.push_str(&other.to_json()),
                }
                ordinal += 1;
            }
        }
    }
    filled
}

/// The value of one placeholder, the `ordinal` one of the string at `path`.
fn value_of(placeholder: &Placeholder, record: &Filling<'_>, path: &ValuePath, ordinal: u64) -> Value {
    let draw = || record.record.draw(path, ordinal);
    match placeholder {
        Placeholder::Offset => Value::from(record.offset),
        Placeholder::Partition => Value::from(record.partition),
        Placeholder::Seq => Value::from(Number::decimal(i128::try_from(record.seq).unwrap_or(i128::MAX), 0)),
        Placeholder::Timestamp => Value::from(record.timestamp),
        Placeholder::Uuid => Value::from(uuid_text(draw())),
        Placeholder::Pick { list } => record
            .lists
            .get(list)
            .and_then(|list| {
                let items = list.items();
                let count = u64::try_from(items.len()).ok()?;
                items.get(usize::try_from(draw() % count).ok()?).cloned()
            })
            // A topic checks every list of its template when it is made, so every list is there.
            .unwrap_or(Value::Null),
        Placeholder::Number { low, high } => between(low, high, draw()),
    }
}

/// `low + draw mod (high − low + 1)`, counted in steps of the most decimals of the two bounds.
fn between(low: &Number, high: &Number, draw: u64) -> Value {
    // A placeholder reads only bounds without an exponent and with `low` at most `high`, whose difference fits.
    let Some((low, high, scale)) = aligned(low, high) else {
        return Value::Null;
    };
    let steps = high.abs_diff(low).saturating_add(1);
    let step = u128::from(draw) % steps;
    let unscaled = i128::try_from(step).map_or(high, |step| low.saturating_add(step));
    Value::from(Number::decimal(unscaled, scale))
}
