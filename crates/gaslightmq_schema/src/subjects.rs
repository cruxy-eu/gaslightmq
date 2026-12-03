//! The subjects of a World, each with its schema and the ID of that schema.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use crate::frame::SchemaId;
use crate::schema::Schema;

/// The name under which a schema registry has a schema: `orders.eu-value`.
///
/// ```
/// use gaslightmq_schema::{SubjectName, SubjectNameError};
///
/// assert_eq!(SubjectName::value_of("orders.eu").as_str(), "orders.eu-value");
/// assert_eq!(SubjectName::new("orders")?.as_str(), "orders");
/// assert_eq!(SubjectName::new(""), Err(SubjectNameError::Empty));
/// # Ok::<(), SubjectNameError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubjectName(String);

impl SubjectName {
    /// A subject of that name.
    ///
    /// # Errors
    ///
    /// [`SubjectNameError::Empty`] for the empty text.
    pub fn new(name: impl Into<String>) -> Result<Self, SubjectNameError> {
        let name = name.into();
        if name.is_empty() {
            Err(SubjectNameError::Empty)
        } else {
            Ok(Self(name))
        }
    }

    /// The subject of the values of a topic, unless the topic names another: the name of the topic and `-value`.
    pub fn value_of(topic: &str) -> Self {
        Self(format!("{topic}-value"))
    }

    /// The name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SubjectName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for SubjectName {
    type Err = SubjectNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::new(name)
    }
}

impl TryFrom<&str> for SubjectName {
    type Error = SubjectNameError;

    fn try_from(name: &str) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}

impl TryFrom<String> for SubjectName {
    type Error = SubjectNameError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(name)
    }
}

impl From<SubjectName> for String {
    fn from(name: SubjectName) -> Self {
        name.0
    }
}

/// What is wrong with a [`SubjectName`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SubjectNameError {
    /// The name is empty.
    #[error("subject name is empty")]
    Empty,
}

/// One subject of a World: its name, its schema and the ID of that schema. A subject has one version, 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subject {
    name: SubjectName,
    id: SchemaId,
    schema: Schema,
}

impl Subject {
    /// The name of the subject.
    pub fn name(&self) -> &SubjectName {
        &self.name
    }

    /// The ID of its schema.
    pub fn id(&self) -> SchemaId {
        self.id
    }

    /// Its schema.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
}

/// The subjects of a World, in the order of their names, each with its schema and the ID of that schema.
///
/// The IDs follow from the subjects alone.
/// The schema of the first subject, in the order of the names byte by byte, gets the ID 1.
/// Each next subject whose schema no earlier subject has gets the next number,
/// and one whose schema an earlier subject has shares that ID.
///
/// ```
/// use gaslightmq_schema::{Schema, SchemaId, SubjectName, Subjects};
/// # use gaslightmq_schema::SchemaError;
///
/// let order = Schema::json(r#"{"type": "object"}"#)?;
/// let payment = Schema::json(r#"{"type": "array"}"#)?;
/// let subjects = Subjects::new([
///     (SubjectName::value_of("payments"), payment),
///     (SubjectName::value_of("orders.us"), order.clone()),
///     (SubjectName::value_of("orders.eu"), order),
/// ])
/// .expect("one schema for each subject");
///
/// let ids: Vec<(&str, u32)> = subjects.iter().map(|subject| (subject.name().as_str(), subject.id().get())).collect();
/// assert_eq!(ids, [("orders.eu-value", 1), ("orders.us-value", 1), ("payments-value", 2)]);
/// # Ok::<(), SchemaError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Subjects {
    subjects: Vec<Subject>,
}

impl Subjects {
    /// The subjects that topics name, each with the schema of a topic.
    ///
    /// Two topics may name one subject, and then they name one schema.
    ///
    /// # Errors
    ///
    /// A [`SubjectsError`] when two topics give one subject different schemas.
    pub fn new(subjects: impl IntoIterator<Item = (SubjectName, Schema)>) -> Result<Self, SubjectsError> {
        let mut by_name: BTreeMap<SubjectName, Schema> = BTreeMap::new();
        for (name, schema) in subjects {
            match by_name.get(&name) {
                Some(earlier) if *earlier != schema => return Err(SubjectsError { subject: name }),
                Some(_) => {}
                None => {
                    by_name.insert(name, schema);
                }
            }
        }
        let mut schemas: Vec<&Schema> = Vec::new();
        let mut ids = Vec::with_capacity(by_name.len());
        for schema in by_name.values() {
            let index = schemas
                .iter()
                .position(|earlier| *earlier == schema)
                .unwrap_or_else(|| {
                    schemas.push(schema);
                    schemas.len() - 1
                });
            ids.push(SchemaId::from(u32::try_from(index + 1).unwrap_or(u32::MAX)));
        }
        let subjects = by_name
            .into_iter()
            .zip(ids)
            .map(|((name, schema), id)| Subject { name, id, schema })
            .collect();
        Ok(Self { subjects })
    }

    /// The subjects, in the order of their names.
    pub fn iter(&self) -> std::slice::Iter<'_, Subject> {
        self.subjects.iter()
    }

    /// How many subjects there are.
    pub fn len(&self) -> usize {
        self.subjects.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.subjects.is_empty()
    }

    /// The subject of that name.
    pub fn get(&self, name: &SubjectName) -> Option<&Subject> {
        self.subjects
            .binary_search_by(|subject| subject.name.cmp(name))
            .ok()
            .map(|index| &self.subjects[index])
    }

    /// The schema with that ID.
    pub fn schema(&self, id: SchemaId) -> Option<&Schema> {
        self.with_id(id).next().map(Subject::schema)
    }

    /// The subjects whose schema has that ID, in the order of their names.
    pub fn with_id(&self, id: SchemaId) -> impl Iterator<Item = &Subject> {
        self.subjects.iter().filter(move |subject| subject.id == id)
    }
}

impl<'a> IntoIterator for &'a Subjects {
    type Item = &'a Subject;
    type IntoIter = std::slice::Iter<'a, Subject>;

    fn into_iter(self) -> Self::IntoIter {
        self.subjects.iter()
    }
}

/// Two topics that give one subject different schemas.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the subject `{subject}` has two different schemas")]
pub struct SubjectsError {
    /// The subject.
    pub subject: SubjectName,
}
