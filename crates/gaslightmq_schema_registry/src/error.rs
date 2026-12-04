//! Why the server of a registry did not start, and why a value of its configuration is not one.

use std::net::SocketAddr;

/// Why a [`RegistryServer`](crate::RegistryServer) did not start.
///
/// ```
/// use gaslightmq_schema_registry::prelude::*;
///
/// let error = RegistryServerError::ListenerNotOpened {
///     address: "127.0.0.1:8081".parse().expect("a socket address"),
///     reason: "address in use".to_owned(),
/// };
/// assert_eq!(error.to_string(), "the schema registry cannot listen on 127.0.0.1:8081: address in use");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RegistryServerError {
    /// The server could not listen on the address of its configuration: another process listens there,
    /// or the address is none of this machine. `reason` is what the system said.
    #[error("the schema registry cannot listen on {address}: {reason}")]
    ListenerNotOpened { address: SocketAddr, reason: String },
}

/// Why a number of bytes is no [`RequestSizeLimit`](crate::RequestSizeLimit).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RequestSizeLimitError {
    /// A limit of zero bytes would read no request.
    #[error("a request size limit is at least one byte")]
    Zero,
}
