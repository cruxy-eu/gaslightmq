//! Where clients reach the node of an endpoint.

use std::fmt;

use gaslightmq_field::Endpoint;

/// The address under which clients reach the listener of an endpoint: a host and a port.
///
/// It is the address as clients see it, and not the address that the listener bound:
/// the host of the environment, or the advertised listener of the port.
/// Every answer that names a node names it at this address.
///
/// ```
/// use gaslightmq_broker::{BrokerAddress, BrokerAddressError};
///
/// let address = BrokerAddress::new("localhost", 19092)?;
/// assert_eq!(address.host(), "localhost");
/// assert_eq!(address.port(), 19092);
/// assert_eq!(address.to_string(), "localhost:19092");
///
/// assert_eq!(BrokerAddress::new("", 19092), Err(BrokerAddressError::NoHost));
/// assert_eq!(BrokerAddress::new("localhost", 0), Err(BrokerAddressError::NoPort));
/// # Ok::<(), BrokerAddressError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BrokerAddress {
    host: String,
    port: u16,
}

impl BrokerAddress {
    /// The address of `host` and `port`.
    ///
    /// # Errors
    ///
    /// [`BrokerAddressError`] when the host is empty or holds a space, or when the port is 0,
    /// which a client cannot connect to.
    pub fn new(host: impl Into<String>, port: u16) -> Result<Self, BrokerAddressError> {
        let host = host.into();
        if host.is_empty() {
            return Err(BrokerAddressError::NoHost);
        }
        if host.chars().any(char::is_whitespace) {
            return Err(BrokerAddressError::SpaceInHost { host });
        }
        if port == 0 {
            return Err(BrokerAddressError::NoPort);
        }
        Ok(Self { host, port })
    }

    /// The host, as clients write it.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The port.
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// `host:port`, with an IPv6 host in brackets.
impl fmt::Display for BrokerAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(formatter, "[{}]:{}", self.host, self.port)
        } else {
            write!(formatter, "{}:{}", self.host, self.port)
        }
    }
}

/// Why a host and a port are no [`BrokerAddress`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokerAddressError {
    /// The host is empty.
    #[error("an address has a host")]
    NoHost,
    /// The host holds a space.
    #[error("host {host:?} holds a space")]
    SpaceInHost { host: String },
    /// The port is 0, which a client cannot connect to.
    #[error("an address has a port other than 0")]
    NoPort,
}

/// Why the broker does not send clients to the listener of an endpoint.
///
/// The listener changes nothing: clients learn no address for the endpoint, and whoever opened the listener closes it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("clients cannot be sent to endpoint `{endpoint}` at {address}: {reason}")]
pub struct AddressRejection {
    /// The endpoint of the listener.
    pub endpoint: Endpoint,
    /// The address under which clients would reach it.
    pub address: BrokerAddress,
    /// Why they cannot, such as "broker 2 listens there already".
    pub reason: String,
}
