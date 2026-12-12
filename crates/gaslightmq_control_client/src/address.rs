//! Where a control plane listens.

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use url::Url;

/// Where a control plane listens: an `http` or an `https` URL with a host, and with a port and a path if it needs
/// them.
///
/// The client sends its operations and opens its live stream below that URL,
/// so a control plane behind a path, such as `http://tools.internal/gaslightmq`, works as one at the root.
/// The address names where the control plane is, and nothing else: no user, no query and no fragment.
///
/// An `https` address is [encrypted](Self::is_encrypted), and its live stream is too: a control plane behind a
/// reverse proxy that holds a certificate has one. The client of a browser reaches it, and the browser decides whom
/// it trusts. A client on a native target encrypts itself, and trusts the certificate authorities of its machine or
/// those of [its configuration](crate::ControlClientConfiguration).
///
/// ```
/// use gaslightmq_control_client::ControlPlaneAddress;
///
/// let address: ControlPlaneAddress = "http://localhost:9080".parse()?;
/// assert_eq!(address.to_string(), "http://localhost:9080/");
/// assert!(!address.is_encrypted());
///
/// let behind_a_proxy: ControlPlaneAddress = "https://gaslight.example.com".parse()?;
/// assert_eq!(behind_a_proxy.to_string(), "https://gaslight.example.com/");
/// assert!(behind_a_proxy.is_encrypted());
///
/// let behind_a_path: ControlPlaneAddress = "http://tools.internal/gaslightmq".parse()?;
/// assert_eq!(behind_a_path.to_string(), "http://tools.internal/gaslightmq/");
/// # Ok::<(), gaslightmq_control_client::ControlPlaneAddressError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ControlPlaneAddress {
    /// The URL, with a path that ends in `/`, so that a path below it joins without losing a segment.
    url: Url,
}

impl ControlPlaneAddress {
    /// The scheme of an address that is not encrypted, whose live stream is a `ws` WebSocket.
    const PLAIN: &str = "http";

    /// The scheme of an address that is encrypted, whose live stream is a `wss` WebSocket.
    const ENCRYPTED: &str = "https";

    /// Reads `text` as the address of a control plane.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneAddressError::Malformed`] when `text` is no URL with a host,
    /// [`ControlPlaneAddressError::WrongScheme`] when its scheme is neither `http` nor `https`,
    /// and [`ControlPlaneAddressError::MoreThanAPlace`] when it holds a user, a password, a query or a fragment.
    pub fn new(text: &str) -> Result<Self, ControlPlaneAddressError> {
        // An `http` or `https` URL always has a host: the parser refuses one without.
        let mut url = Url::parse(text).map_err(|error| ControlPlaneAddressError::Malformed {
            input: text.to_owned(),
            reason: error.to_string(),
        })?;
        if url.scheme() != Self::PLAIN && url.scheme() != Self::ENCRYPTED {
            return Err(ControlPlaneAddressError::WrongScheme { input: text.to_owned() });
        }
        let more_than_a_place =
            !url.username().is_empty() || url.password().is_some() || url.query().is_some() || url.fragment().is_some();
        if more_than_a_place {
            return Err(ControlPlaneAddressError::MoreThanAPlace { input: text.to_owned() });
        }
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(Self { url })
    }

    /// Whether the address is an `https` URL: the operations and the live stream of the client are encrypted.
    pub fn is_encrypted(&self) -> bool {
        self.url.scheme() == Self::ENCRYPTED
    }

    /// The URL of `path` below the address. `path` is relative: `operations`, and not `/operations`.
    pub(crate) fn http(&self, path: &str) -> String {
        self.below(path).to_string()
    }

    /// The URL of `path` below the address, for a WebSocket: a `wss` URL below an address that is encrypted, and a
    /// `ws` URL below any other. `path` may end in a query.
    ///
    /// A browser opens no `ws` WebSocket from a page that it loaded over `https`.
    pub(crate) fn websocket(&self, path: &str) -> String {
        let below = self.below(path);
        let scheme = if self.is_encrypted() { "wss" } else { "ws" };
        format!("{scheme}{}", &below.as_str()[below.scheme().len()..])
    }

    fn below(&self, path: &str) -> Url {
        self.url
            .join(path)
            .expect("a relative path joins below an http or https URL")
    }
}

/// The address of a control plane on a socket address: `127.0.0.1:9080` is `http://127.0.0.1:9080/`.
///
/// ```
/// use std::net::{Ipv4Addr, SocketAddr};
///
/// use gaslightmq_control_client::ControlPlaneAddress;
///
/// let address = ControlPlaneAddress::from(SocketAddr::from((Ipv4Addr::LOCALHOST, 9080)));
/// assert_eq!(address.to_string(), "http://127.0.0.1:9080/");
/// ```
impl From<SocketAddr> for ControlPlaneAddress {
    fn from(address: SocketAddr) -> Self {
        Self::new(&format!("{}://{address}", Self::PLAIN)).expect("a socket address is the host and port of a URL")
    }
}

impl FromStr for ControlPlaneAddress {
    type Err = ControlPlaneAddressError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::new(text)
    }
}

impl fmt::Display for ControlPlaneAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.url.as_str())
    }
}

/// Why a text is not the [address of a control plane](ControlPlaneAddress).
///
/// ```
/// use gaslightmq_control_client::{ControlPlaneAddress, ControlPlaneAddressError};
///
/// let error = "ws://localhost:9080".parse::<ControlPlaneAddress>().expect_err("an address is http or https");
/// assert_eq!(error, ControlPlaneAddressError::WrongScheme { input: "ws://localhost:9080".to_owned() });
/// assert_eq!(
///     error.to_string(),
///     "control plane address \"ws://localhost:9080\": the scheme is neither http nor https"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlPlaneAddressError {
    /// The text is no URL with a host. `reason` says what is wrong with it.
    #[error("control plane address {input:?}: {reason}")]
    Malformed { input: String, reason: String },
    /// The URL has a scheme other than `http` and `https`.
    #[error("control plane address {input:?}: the scheme is neither http nor https")]
    WrongScheme { input: String },
    /// The URL holds a user, a password, a query or a fragment, and an address only says where the control plane is.
    #[error("control plane address {input:?}: it holds a user, a password, a query or a fragment")]
    MoreThanAPlace { input: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_below_the_address_keeps_the_path_of_the_address() {
        let address = ControlPlaneAddress::new("http://tools.internal/gaslightmq").expect("an address");

        assert_eq!(
            address.http("operations"),
            "http://tools.internal/gaslightmq/operations"
        );
        assert_eq!(address.websocket("stream"), "ws://tools.internal/gaslightmq/stream");
        assert_eq!(
            address.websocket("stream?presence=9f86"),
            "ws://tools.internal/gaslightmq/stream?presence=9f86"
        );
    }

    #[test]
    fn the_stream_of_an_https_address_is_a_wss_websocket() {
        let address = ControlPlaneAddress::new("https://gaslight.example.com").expect("an address");

        assert!(address.is_encrypted());
        assert_eq!(address.http("operations"), "https://gaslight.example.com/operations");
        assert_eq!(address.websocket("stream"), "wss://gaslight.example.com/stream");
        assert_eq!(
            address.websocket("stream?presence=9f86"),
            "wss://gaslight.example.com/stream?presence=9f86"
        );
    }

    #[test]
    fn an_https_address_keeps_its_port_and_its_path() {
        let address = ControlPlaneAddress::new("https://tools.internal:8443/gaslightmq").expect("an address");

        assert_eq!(address.to_string(), "https://tools.internal:8443/gaslightmq/");
        assert_eq!(
            address.websocket("stream"),
            "wss://tools.internal:8443/gaslightmq/stream"
        );
    }

    #[test]
    fn an_address_from_a_socket_address_is_not_encrypted() {
        let address = ControlPlaneAddress::from(SocketAddr::from(([127, 0, 0, 1], 9080)));

        assert!(!address.is_encrypted());
        assert_eq!(address.websocket("stream"), "ws://127.0.0.1:9080/stream");
    }

    #[test]
    fn an_address_of_another_scheme_has_the_wrong_scheme() {
        for input in ["ws://localhost:9080", "wss://localhost:9080", "ftp://localhost"] {
            let error = ControlPlaneAddress::new(input).expect_err("neither http nor https");

            assert_eq!(
                error,
                ControlPlaneAddressError::WrongScheme {
                    input: input.to_owned()
                }
            );
        }
    }

    #[test]
    fn an_address_without_a_host_is_malformed() {
        let error = ControlPlaneAddress::new("http://:9080").expect_err("no host");

        assert!(matches!(error, ControlPlaneAddressError::Malformed { .. }), "{error}");
    }

    #[test]
    fn an_address_with_a_query_is_more_than_a_place() {
        let error = ControlPlaneAddress::new("http://localhost:9080/?environment=orders-sim").expect_err("a query");

        assert_eq!(
            error,
            ControlPlaneAddressError::MoreThanAPlace {
                input: "http://localhost:9080/?environment=orders-sim".to_owned()
            }
        );
    }
}
