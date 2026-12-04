//! What the registry answers to a request: a status and a body, and the refusals of the registry's interface.

use http::StatusCode;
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
    status: StatusCode,
    body: String,
}

impl Answer {
    /// The content type of every body: the one of the interface of a schema registry.
    pub const CONTENT_TYPE: &'static str = "application/vnd.schemaregistry.v1+json";

    /// The HTTP status: `200 OK`, or the status of a refusal.
    pub fn status(&self) -> StatusCode {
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
            status: StatusCode::OK,
            body: value.to_string(),
        }
    }

    /// A `200` with the text as it is: the schema alone, which the interface does not write as a JSON string.
    pub(crate) fn text(text: &str) -> Self {
        Self {
            status: StatusCode::OK,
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
    fn codes(&self) -> (StatusCode, u32) {
        match self {
            Self::SubjectNotFound { .. } => (StatusCode::NOT_FOUND, 40401),
            Self::VersionNotFound { .. } => (StatusCode::NOT_FOUND, 40402),
            Self::SchemaNotFound | Self::SchemaIdNotFound { .. } => (StatusCode::NOT_FOUND, 40403),
            Self::PathNotFound { .. } => (StatusCode::NOT_FOUND, 404),
            Self::MethodNotAllowed { .. } => (StatusCode::METHOD_NOT_ALLOWED, 405),
            Self::BodyNotRead { .. } => (StatusCode::PAYLOAD_TOO_LARGE, 413),
            Self::Unprocessable { .. } => (StatusCode::UNPROCESSABLE_ENTITY, 422),
            Self::InvalidSchema { .. } => (StatusCode::UNPROCESSABLE_ENTITY, 42201),
            Self::InvalidVersion { .. } => (StatusCode::UNPROCESSABLE_ENTITY, 42202),
            Self::ReadOnly => (StatusCode::UNPROCESSABLE_ENTITY, 42205),
        }
    }

    /// The message of the body, as the interface of a schema registry writes the ones that it has.
    fn message(&self) -> String {
        match self {
            Self::SubjectNotFound { subject } => format!("Subject '{subject}' not found."),
            Self::VersionNotFound { version } => format!("Version {version} not found."),
            Self::SchemaNotFound => "Schema not found".to_owned(),
            Self::SchemaIdNotFound { id } => format!("Schema {id} not found"),
            Self::PathNotFound { path } => format!("HTTP 404 Not Found: {path}"),
            Self::MethodNotAllowed { method } => format!("HTTP 405 Method Not Allowed: {method}"),
            Self::BodyNotRead { limit, reason } => {
                format!("the body was not read, and the registry takes at most {limit}: {reason}")
            }
            Self::Unprocessable { reason } => format!("the body holds no schema: {reason}"),
            Self::InvalidSchema { reason } => format!("Invalid schema: {reason}"),
            Self::InvalidVersion { version } => format!(
                "The specified version '{version}' is not a valid version id. \
                 Allowed values are between [1, 2^31-1] and the string \"latest\""
            ),
            Self::ReadOnly => "The registry is in read-only mode: \
                 its schemas are files of the workspace, and no request changes them"
                .to_owned(),
        }
    }
}

impl From<Refusal> for Answer {
    fn from(refusal: Refusal) -> Self {
        let (status, code) = refusal.codes();
        Self {
            status,
            body: json!({ "error_code": code, "message": refusal.message() }).to_string(),
        }
    }
}
