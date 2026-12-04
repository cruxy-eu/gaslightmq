//! The registry without its server: the answer to each request of the interface, from the subjects of a World.

use gaslightmq_schema::{Format, Schema, SchemaError, SchemaId, Subject, SubjectName, Subjects};
use http::Method;
use serde::Deserialize;
use serde_json::json;

use crate::answer::{Answer, Refusal};

/// The types of schema that the registry knows, as the interface names them.
const SCHEMA_TYPES: [&str; 3] = ["AVRO", "JSON", "PROTOBUF"];

/// The built-in schema registry, without its server: what it answers to each request, from the subjects it is
/// handed.
///
/// It answers truthfully, and changes nothing: every request that would change something is refused, as a
/// registry in read-only mode refuses it. A registration of the schema that a subject has answers with its ID.
///
/// ```
/// use gaslightmq_schema::{Schema, SubjectName, Subjects};
/// use gaslightmq_schema_registry::prelude::*;
/// # use gaslightmq_schema::SchemaError;
///
/// let order = Schema::json(r#"{"type": "object"}"#)?;
/// let subjects = Subjects::new([(SubjectName::value_of("orders"), order)]).expect("one subject");
/// let registry = Registry::new(subjects);
///
/// let answer = registry.answer(&RegistryRequest::get("/subjects"));
/// assert_eq!(answer.status(), 200);
/// assert_eq!(answer.body(), r#"["orders-value"]"#);
///
/// let registration = r#"{"schemaType": "JSON", "schema": "{ \"type\": \"object\" }"}"#;
/// let answer = registry.answer(&RegistryRequest::post("/subjects/orders-value/versions", registration.as_bytes()));
/// assert_eq!(answer.body(), r#"{"id":1}"#);
/// # Ok::<(), SchemaError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Registry {
    subjects: Subjects,
}

/// One request to the registry: its method, its path and its body.
///
/// The path is the path of the URL, as the client sent it: a subject in it is percent-encoded, and a query after
/// it counts for nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryRequest<'a> {
    method: Method,
    path: &'a str,
    body: &'a [u8],
}

impl<'a> RegistryRequest<'a> {
    /// A request of the method, with its path and body.
    pub fn new(method: Method, path: &'a str, body: &'a [u8]) -> Self {
        Self { method, path, body }
    }

    /// A `GET` of the path, without a body.
    pub fn get(path: &'a str) -> Self {
        Self::new(Method::GET, path, b"")
    }

    /// A `POST` of the body to the path.
    pub fn post(path: &'a str, body: &'a [u8]) -> Self {
        Self::new(Method::POST, path, body)
    }
}

/// The body of a lookup and of a registration: a schema, its type and its references.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SchemaBody {
    schema: String,
    /// `AVRO` when the body names none, as the interface says.
    #[serde(default)]
    schema_type: Option<String>,
    #[serde(default)]
    references: Vec<serde_json::Value>,
}

/// The version that a path names.
enum Version {
    /// `1`, `latest` or `-1`: the one version of a subject.
    One,
    /// Another number, which no subject has.
    Missing(String),
}

impl Registry {
    /// The registry of the subjects.
    pub fn new(subjects: Subjects) -> Self {
        Self { subjects }
    }

    /// The subjects that it serves.
    pub fn subjects(&self) -> &Subjects {
        &self.subjects
    }

    /// What the registry answers to the request.
    pub fn answer(&self, request: &RegistryRequest<'_>) -> Answer {
        self.answered(request).unwrap_or_else(Answer::from)
    }

    fn answered(&self, request: &RegistryRequest<'_>) -> Result<Answer, Refusal> {
        let path = request.path.split_once('?').map_or(request.path, |(path, _)| path);
        let not_found = || Refusal::PathNotFound { path: path.to_owned() };
        let segments = path
            .trim_matches('/')
            .split('/')
            .map(percent_decoded)
            .collect::<Option<Vec<String>>>()
            .ok_or_else(not_found)?;
        let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
        match request.method.as_str() {
            "GET" | "HEAD" => match segments.as_slice() {
                ["subjects"] => Ok(Answer::found(&json!(
                    self.subjects
                        .iter()
                        .map(|subject| subject.name().as_str())
                        .collect::<Vec<_>>()
                ))),
                ["subjects", subject, "versions"] => {
                    self.subject(subject)?;
                    Ok(Answer::found(&json!([1])))
                }
                ["subjects", subject, "versions", version] => {
                    let subject = self.version(subject, version)?;
                    Ok(Answer::found(&described(subject)))
                }
                ["subjects", subject, "versions", version, "schema"] => {
                    let subject = self.version(subject, version)?;
                    Ok(Answer::text(subject.schema().text()))
                }
                ["schemas", "ids", id] => {
                    let id = schema_id(id).ok_or_else(not_found)?;
                    let schema = self
                        .subjects
                        .schema(id)
                        .ok_or(Refusal::SchemaIdNotFound { id: id.get() })?;
                    Ok(Answer::found(&json!({
                        "schema": schema.text(),
                        "schemaType": schema_type(schema.format()),
                    })))
                }
                ["schemas", "ids", id, "versions"] => {
                    let id = schema_id(id).ok_or_else(not_found)?;
                    let versions: Vec<_> = self
                        .subjects
                        .with_id(id)
                        .map(|subject| json!({ "subject": subject.name().as_str(), "version": 1 }))
                        .collect();
                    if versions.is_empty() {
                        return Err(Refusal::SchemaIdNotFound { id: id.get() });
                    }
                    Ok(Answer::found(&json!(versions)))
                }
                ["schemas", "types"] => Ok(Answer::found(&json!(SCHEMA_TYPES))),
                ["config"] | ["config", _] => Ok(Answer::found(&json!({ "compatibilityLevel": "NONE" }))),
                ["mode"] => Ok(Answer::found(&json!({ "mode": "READONLY" }))),
                _ => Err(not_found()),
            },
            "POST" => match segments.as_slice() {
                ["subjects", subject] => {
                    let subject = self.subject(subject)?;
                    if has_schema(subject, request.body)? {
                        Ok(Answer::found(&described(subject)))
                    } else {
                        Err(Refusal::SchemaNotFound)
                    }
                }
                ["subjects", subject, "versions"] => match self.subject(subject) {
                    Ok(subject) if has_schema(subject, request.body)? => {
                        Ok(Answer::found(&json!({ "id": subject.id().get() })))
                    }
                    Ok(_) => Err(Refusal::ReadOnly),
                    // A schema that does not read is refused for that first, under any subject.
                    Err(_) => {
                        read(request.body)?;
                        Err(Refusal::ReadOnly)
                    }
                },
                _ => Err(Refusal::ReadOnly),
            },
            "PUT" | "DELETE" | "PATCH" => Err(Refusal::ReadOnly),
            method => Err(Refusal::MethodNotAllowed {
                method: method.to_owned(),
            }),
        }
    }

    /// The subject of that name.
    fn subject(&self, name: &str) -> Result<&Subject, Refusal> {
        let not_found = || Refusal::SubjectNotFound {
            subject: name.to_owned(),
        };
        let name = SubjectName::new(name).map_err(|_| not_found())?;
        self.subjects.get(&name).ok_or_else(not_found)
    }

    /// The subject of that name, when it has the version.
    fn version(&self, name: &str, version: &str) -> Result<&Subject, Refusal> {
        let version = parsed_version(version)?;
        let subject = self.subject(name)?;
        match version {
            Version::One => Ok(subject),
            Version::Missing(version) => Err(Refusal::VersionNotFound { version }),
        }
    }
}

/// A subject as the interface describes one version of it.
fn described(subject: &Subject) -> serde_json::Value {
    json!({
        "subject": subject.name().as_str(),
        "version": 1,
        "id": subject.id().get(),
        "schemaType": schema_type(subject.schema().format()),
        "schema": subject.schema().text(),
    })
}

/// The type of a schema of the format, as the interface names it.
fn schema_type(format: Format) -> &'static str {
    match format {
        Format::Json => "JSON",
        Format::Avro => "AVRO",
        Format::Protobuf => "PROTOBUF",
    }
}

/// Whether the subject has the schema of the body: one that its format reads as the same, with no references.
fn has_schema(subject: &Subject, body: &[u8]) -> Result<bool, Refusal> {
    let (schema, references) = read(body)?;
    Ok(references == 0 && schema == *subject.schema())
}

/// The schema of a body, and how many references it names.
fn read(body: &[u8]) -> Result<(Schema, usize), Refusal> {
    let body: SchemaBody = serde_json::from_slice(body).map_err(|error| Refusal::Unprocessable {
        reason: error.to_string(),
    })?;
    let invalid = |error: SchemaError| Refusal::InvalidSchema {
        reason: error.to_string(),
    };
    let schema = match body.schema_type.as_deref().unwrap_or("AVRO") {
        "AVRO" => Schema::avro(&body.schema).map_err(invalid)?,
        "JSON" => Schema::json(&body.schema).map_err(invalid)?,
        "PROTOBUF" => Schema::protobuf(&body.schema).map_err(invalid)?,
        other => {
            return Err(Refusal::InvalidSchema {
                reason: format!("the schema type {other:?} is none of {SCHEMA_TYPES:?}"),
            });
        }
    };
    Ok((schema, body.references.len()))
}

/// The version that a path names: a number of at least 1, `latest`, or `-1` for the latest.
fn parsed_version(version: &str) -> Result<Version, Refusal> {
    match version {
        "latest" | "-1" => Ok(Version::One),
        number => match number.parse::<i32>() {
            Ok(1) => Ok(Version::One),
            Ok(other) if other > 1 => Ok(Version::Missing(number.to_owned())),
            _ => Err(Refusal::InvalidVersion {
                version: version.to_owned(),
            }),
        },
    }
}

/// The ID in a path, or `None` when it is no number.
fn schema_id(id: &str) -> Option<SchemaId> {
    id.parse::<u32>().ok().map(SchemaId::from)
}

/// A segment of a path with its percent-encoded bytes decoded, or `None` when it is no UTF-8 after that.
fn percent_decoded(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = bytes
            .get(index + 1..index + 3)
            .filter(|hex| bytes[index] == b'%' && hex.iter().all(u8::is_ascii_hexdigit))
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(byte) = escaped {
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}
