//! What the registry answers to a request: a status and a body, and the refusals of the registry's interface.

use std::fmt;

use serde_json::json;

use crate::configuration::RequestSizeLimit;

/// What the registry answers to one request: the HTTP status and the JSON body.
///
/// Every body has the content type [`Answer::CONTENT_TYPE`].
/// A refusal has the body that the clients of a schema registry read, with the error code of the interface:
///
/// ```
/// use gaslightmq_schema::Subjects;
/// use gaslightmq_schema_registry::prelude::*;
///
/// let registry = Registry::new(Subjects::default());
/// let answer = registry.answer(&RegistryRequest::get("/subjects/orders-value/versions"));
///
/// assert_eq!(answer.status(), 404);
/// assert_eq!(answer.body(), r#"{"error_code":40401,"message":"Subject 'orders-value' not found."}"#);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    status: u16,
    body: String,
}

impl Answer {
    /// The content type of every body: the one of the interface of a schema registry.
    pub const CONTENT_TYPE: &'static str = "application/vnd.schemaregistry.v1+json";

    /// The HTTP status: `200`, or the status of a refusal.
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The body, JSON.
    pub fn body(&self) -> &str {
        &self.body
    }

    /// The body, JSON, for the server to send.
    pub fn into_body(self) -> String {
        self.body
    }

    /// The answer to a request whose body was not read, because it is larger than `limit` or its connection broke.
    ///
    /// `reason` is what the server said.
    ///
    /// ```
    /// use gaslightmq_schema_registry::prelude::*;
    ///
    /// let answer = Answer::body_not_read(RequestSizeLimit::DEFAULT, "length limit exceeded");
    /// assert_eq!(answer.status(), 413);
    /// assert_eq!(
    ///     answer.body(),
    ///     r#"{"error_code":413,"message":"the body was not read, and the registry takes at most 1048576 bytes: length limit exceeded"}"#,
    /// );
    /// ```
    pub fn body_not_read(limit: RequestSizeLimit, reason: &str) -> Self {
        Refusal::BodyNotRead {
            limit,
            reason: reason.to_owned(),
        }
        .into()
    }

    /// A `200` with the JSON value.
    pub(crate) fn found(value: &serde_json::Value) -> Self {
        Self {
            status: 200,
            body: value.to_string(),
        }
    }

    /// A `200` with the text as it is: the schema alone, which the interface does not write as a JSON string.
    pub(crate) fn text(text: &str) -> Self {
        Self {
            status: 200,
            body: text.to_owned(),
        }
    }
}

/// Why the registry does not answer a request with what it asks: each with its status and error code of the
/// interface of a schema registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// `404`, `40401`: the registry has no subject of that name.
    SubjectNotFound { subject: String },
    /// `404`, `40402`: the subject has no such version. It has one, 1.
    VersionNotFound { version: String },
    /// `404`, `40403`: the subject does not have the schema of the body.
    SchemaNotFound,
    /// `404`, `40403`: no subject has a schema of that ID.
    SchemaIdNotFound { id: u32 },
    /// `404`, `404`: the interface has no such path.
    PathNotFound { path: String },
    /// `405`, `405`: the interface has no such method.
    MethodNotAllowed { method: String },
    /// `413`, `413`: the body of the request was not read.
    BodyNotRead { limit: RequestSizeLimit, reason: String },
    /// `422`, `422`: the body holds no schema.
    Unprocessable { reason: String },
    /// `422`, `42201`: the schema of the body does not read.
    InvalidSchema { reason: String },
    /// `422`, `42202`: the version is neither a number nor `latest`.
    InvalidVersion { version: String },
    /// `422`, `42205`: the request would change something, and the registry is read-only.
    ReadOnly,
}

impl Refusal {
    /// The HTTP status and the error code of the interface.
    fn codes(&self) -> (u16, u32) {
        match self {
            Self::SubjectNotFound { .. } => (404, 40401),
            Self::VersionNotFound { .. } => (404, 40402),
            Self::SchemaNotFound | Self::SchemaIdNotFound { .. } => (404, 40403),
            Self::PathNotFound { .. } => (404, 404),
            Self::MethodNotAllowed { .. } => (405, 405),
            Self::BodyNotRead { .. } => (413, 413),
            Self::Unprocessable { .. } => (422, 422),
            Self::InvalidSchema { .. } => (422, 42201),
            Self::InvalidVersion { .. } => (422, 42202),
            Self::ReadOnly => (422, 42205),
        }
    }
}

/// The message of the body, as the interface of a schema registry writes the ones that it has.
impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SubjectNotFound { subject } => write!(formatter, "Subject '{subject}' not found."),
            Self::VersionNotFound { version } => write!(formatter, "Version {version} not found."),
            Self::SchemaNotFound => formatter.write_str("Schema not found"),
            Self::SchemaIdNotFound { id } => write!(formatter, "Schema {id} not found"),
            Self::PathNotFound { path } => write!(formatter, "HTTP 404 Not Found: {path}"),
            Self::MethodNotAllowed { method } => write!(formatter, "HTTP 405 Method Not Allowed: {method}"),
            Self::BodyNotRead { limit, reason } => write!(
                formatter,
                "the body was not read, and the registry takes at most {limit}: {reason}"
            ),
            Self::Unprocessable { reason } => write!(formatter, "the body holds no schema: {reason}"),
            Self::InvalidSchema { reason } => write!(formatter, "Invalid schema: {reason}"),
            Self::InvalidVersion { version } => write!(
                formatter,
                "The specified version '{version}' is not a valid version id. \
                 Allowed values are between [1, 2^31-1] and the string \"latest\""
            ),
            Self::ReadOnly => formatter.write_str(
                "The registry is in read-only mode: its schemas are files of the workspace, and no request changes them",
            ),
        }
    }
}

impl From<Refusal> for Answer {
    fn from(refusal: Refusal) -> Self {
        let (status, code) = refusal.codes();
        Self {
            status,
            body: json!({ "error_code": code, "message": refusal.to_string() }).to_string(),
        }
    }
}
