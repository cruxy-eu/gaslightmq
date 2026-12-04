//! The built-in schema registry: an HTTP server that answers from the subjects of a World, on the address it is
//! handed.
//!
//! An environment with a broker serves the schemas that the topics of its World name, so that a consumer decodes
//! the broker's records as it decodes those of a real cluster. The registry answers truthfully: rules do not apply
//! to it.
//!
//! | Type | Is |
//! |---|---|
//! | [`Registry`] | What the registry answers to each request, from its subjects. It does no IO. |
//! | [`RegistryRequest`] | One request: its method, its path and its body. |
//! | [`Answer`] | What the registry answers: a status and a JSON body. |
//! | [`RegistryServer`] | The server around a [`Registry`], from the moment it listens until someone stops it. |
//! | [`RegistryServerConfiguration`] | Where it listens, the largest request it reads, and how long a stop waits. |
//! | [`RequestSizeLimit`] | The largest body of a request that the server reads. |
//! | [`RegistryServerError`] | Why the server did not start. |
//!
//! The [`prelude`] holds all of them, with the error of the limit.
//!
//! ```
//! use gaslightmq_schema::{Schema, SubjectName, Subjects};
//! use gaslightmq_schema_registry::prelude::*;
//! # use gaslightmq_schema::SchemaError;
//!
//! let order = Schema::json(r#"{"type": "object"}"#)?;
//! let subjects = Subjects::new([(SubjectName::value_of("orders"), order)]).expect("one subject");
//! let registry = Registry::new(subjects);
//!
//! let answer = registry.answer(&RegistryRequest::get("/schemas/ids/1"));
//! assert_eq!(answer.status(), 200);
//! assert_eq!(answer.body(), r#"{"schema":"{\"type\": \"object\"}","schemaType":"JSON"}"#);
//! # Ok::<(), SchemaError>(())
//! ```
//!
//! # The interface
//!
//! The registry speaks the HTTP interface that the clients of a schema registry speak, as far as a client needs it
//! to read and to write records. Every body is JSON, with the content type [`Answer::CONTENT_TYPE`].
//!
//! | Request | Answer |
//! |---|---|
//! | `GET /subjects` | The subjects, in the order of their names. |
//! | `GET /subjects/{subject}/versions` | `[1]`: a subject has one version. |
//! | `GET /subjects/{subject}/versions/{version}` | The subject, its ID, its version, the type of its schema and the schema. `{version}` is `1`, `latest` or `-1`. |
//! | `GET /subjects/{subject}/versions/{version}/schema` | The schema alone, as it was written. |
//! | `GET /schemas/ids/{id}` | The schema of that ID, and its type. |
//! | `GET /schemas/ids/{id}/versions` | Every subject that has the schema, with its version. |
//! | `GET /schemas/types` | `["AVRO", "JSON", "PROTOBUF"]`. |
//! | `POST /subjects/{subject}` | The subject, its ID, its version, the type of its schema and the schema, when the subject has the schema of the body. |
//! | `POST /subjects/{subject}/versions` | `{"id": …}`, when the subject has the schema of the body. |
//! | `GET /config`, `GET /config/{subject}` | `{"compatibilityLevel": "NONE"}`. |
//! | `GET /mode` | `{"mode": "READONLY"}`. |
//!
//! The body of a lookup and of a registration holds `schema`, and may hold `schemaType`, which is `AVRO` when it is
//! missing, and `references`. Two schemas are the same when their format reads them as the same schema: the spacing
//! does not count, and neither does the order of the keys of a JSON document. A schema of the registry names no
//! references, so a body that names some holds another schema.
//!
//! A refusal is `{"error_code": …, "message": …}`, with the status and the error code of the interface:
//!
//! | Status | Code | When |
//! |---|---|---|
//! | `404` | `40401` | The registry has no subject of that name. |
//! | `404` | `40402` | The subject has no such version: it has 1. |
//! | `404` | `40403` | No subject has a schema of that ID, or a lookup's subject does not have the schema of the body. |
//! | `404` | `404` | The interface has no such path. |
//! | `405` | `405` | The interface has no such method. |
//! | `413` | `413` | The body is larger than the [request limit](RegistryServerConfiguration::request_limit). |
//! | `422` | `422` | The body holds no schema. |
//! | `422` | `42201` | The schema of the body does not read. |
//! | `422` | `42202` | The version is neither a number of at least 1, nor `latest`, nor `-1`. |
//! | `422` | `42205` | The request would change something: a registration of a schema that the subject does not have, a registration under a subject that the registry does not have, and every `POST`, `PUT`, `PATCH` and `DELETE` of another path. |
//!
//! # Errors
//!
//! | What fails | Error | What is wrong |
//! |---|---|---|
//! | [`RegistryServer::start`] | [`RegistryServerError`] | The server cannot listen on its address. |
//! | [`RequestSizeLimit::new`] | [`RequestSizeLimitError`] | The limit is zero. |
//!
//! What a request asks for is refused in its [`Answer`], which travels to the client.
//! The message of every error is complete, so no error has a [`source`](std::error::Error::source).
//!
//! # IO
//!
//! This crate is part of the IO edge: it is async, it runs on Tokio, and it opens a socket.
//! The [`Registry`] and its answers, the configuration and the errors are plain values that never wait.

mod answer;
mod configuration;
mod error;
mod registry;
mod server;

pub use answer::Answer;
pub use configuration::{RegistryServerConfiguration, RequestSizeLimit};
pub use error::{RegistryServerError, RequestSizeLimitError};
pub use registry::{Registry, RegistryRequest};
pub use server::RegistryServer;

/// Every item of this crate.
///
/// Import it whole wherever code starts a registry. No name in it is a name of the standard prelude, so the import
/// shadows nothing.
///
/// ```
/// use gaslightmq_schema_registry::prelude::*;
///
/// let configuration = RegistryServerConfiguration::default();
/// assert_eq!(configuration.request_limit, RequestSizeLimit::DEFAULT);
/// ```
pub mod prelude {
    #[doc(no_inline)]
    pub use crate::{
        Answer, Registry, RegistryRequest, RegistryServer, RegistryServerConfiguration, RegistryServerError,
        RequestSizeLimit, RequestSizeLimitError,
    };
}
