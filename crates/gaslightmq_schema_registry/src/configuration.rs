//! What the server of a registry is configured with.
//!
//! A property is a public field, and its type only holds values that the property allows.

use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};

use gaslightmq_clock::TimeSpan;

use crate::error::RequestSizeLimitError;

/// What a [`RegistryServer`](crate::RegistryServer) is configured with.
///
/// ```
/// use std::net::SocketAddr;
///
/// use gaslightmq_schema_registry::prelude::*;
///
/// let mut configuration = RegistryServerConfiguration::default();
/// assert_eq!(configuration.listen, "127.0.0.1:8081".parse::<SocketAddr>().expect("a socket address"));
///
/// // A test takes any free port, and asks the server which one it got.
/// configuration.listen = "127.0.0.1:0".parse().expect("a socket address");
/// configuration.request_limit = RequestSizeLimit::new(64 * 1024)?;
/// # Ok::<(), RequestSizeLimitError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RegistryServerConfiguration {
    /// Ours. Default: `127.0.0.1:8081`, the port of a schema registry, on the same machine.
    ///
    /// The address the registry listens on, which `schema_registry.listen` of an environment names.
    /// Port 0 takes any free port, which [`RegistryServer::address`](crate::RegistryServer::address) names.
    pub listen: SocketAddr,
    /// Ours. Default: 1 MiB.
    ///
    /// The largest body of a request that the server reads: the schema of a lookup or a registration.
    /// A larger one gets a `413`.
    pub request_limit: RequestSizeLimit,
    /// Ours. Default: 5 seconds.
    ///
    /// How long [`stop`](crate::RegistryServer::stop) waits for the requests that are being answered.
    /// A request that takes longer ends without an answer.
    pub stop_timeout: TimeSpan,
}

impl Default for RegistryServerConfiguration {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from((Ipv4Addr::LOCALHOST, 8081)),
            request_limit: RequestSizeLimit::DEFAULT,
            stop_timeout: TimeSpan::from_secs(5),
        }
    }
}

/// The largest body of a request that the server of a registry reads, in bytes. It is at least one byte.
///
/// ```
/// use gaslightmq_schema_registry::prelude::*;
///
/// let limit = RequestSizeLimit::new(64 * 1024)?;
/// assert_eq!(limit.bytes(), 65_536);
/// assert_eq!(limit.to_string(), "65536 bytes");
/// assert_eq!(RequestSizeLimit::new(0), Err(RequestSizeLimitError::Zero));
/// # Ok::<(), RequestSizeLimitError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestSizeLimit(usize);

impl RequestSizeLimit {
    /// The default limit: 1 MiB, which holds the largest schema with room to spare.
    pub const DEFAULT: Self = Self(1 << 20);

    /// Check that `bytes` is a size that a request can have, and keep it.
    ///
    /// # Errors
    ///
    /// [`RequestSizeLimitError::Zero`] when `bytes` is zero: no request would be read.
    pub const fn new(bytes: usize) -> Result<Self, RequestSizeLimitError> {
        if bytes == 0 {
            return Err(RequestSizeLimitError::Zero);
        }
        Ok(Self(bytes))
    }

    /// The limit as a plain number of bytes.
    pub const fn bytes(self) -> usize {
        self.0
    }
}

/// Writes the number of bytes: `1048576 bytes`.
impl fmt::Display for RequestSizeLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0)
    }
}
