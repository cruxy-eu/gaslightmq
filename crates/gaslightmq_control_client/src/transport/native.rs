//! HTTP and the WebSocket from a native target, on Tokio, plain or encrypted.
//!
//! The client encrypts an `https` address and its `wss` stream itself, with the crypto provider of its build.
//! It trusts the certificate authorities of its configuration, or those of its machine, which it reads once, when it
//! is made. The HTTP client and the WebSocket take the same encryption, so both trust the same.

use std::error::Error;

use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use gaslightmq_control_api::clock::TimeSpan;
use gaslightmq_tls::{ClientEncryption, certificate_refusal};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};

use crate::exchange::{JSON, Reply, closed};
use crate::{ControlClientConfiguration, SendError, StreamError};

type Connection = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Sends requests over HTTP, on connections that it keeps open between them, and opens the live stream.
#[derive(Debug, Clone)]
pub(crate) struct Transport {
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    encryption: ClientEncryption,
    /// Why the client trusts nobody, when it could not read the authorities of its machine. Every call then ends
    /// without a connection.
    distrust: Option<String>,
}

impl Transport {
    /// The transport of a client with `configuration`.
    ///
    /// It reads the certificate authorities of the machine when the address is `https` and the configuration names
    /// no authorities of its own, and reads nothing otherwise.
    pub(crate) fn new(configuration: &ControlClientConfiguration) -> Self {
        let (encryption, distrust) = match (&configuration.authorities, configuration.address.is_encrypted()) {
            (Some(authorities), _) => (ClientEncryption::trusting(authorities.authorities()), None),
            (None, true) => match ClientEncryption::trusting_the_machine() {
                Ok(encryption) => (encryption, None),
                Err(error) => (ClientEncryption::trusting_nobody(), Some(error.to_string())),
            },
            // An `http` address encrypts nothing, so the client needs no authorities.
            (None, false) => (ClientEncryption::trusting_nobody(), None),
        };
        // A request goes out at once, and waits for no more bytes to fill a packet.
        let mut plain = HttpConnector::new();
        plain.set_nodelay(true);
        plain.enforce_http(false);
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config((*encryption.configuration()).clone())
            .https_or_http()
            .enable_http1()
            .wrap_connector(plain);
        Self {
            http: Client::builder(TokioExecutor::new()).build(connector),
            encryption,
            distrust,
        }
    }

    /// Sends `body` to `url`, and reads the whole answer.
    pub(crate) async fn post(&self, url: &str, body: String) -> Result<Reply, SendError> {
        if let Some(reason) = &self.distrust {
            return Err(SendError::NotTrusted { reason: reason.clone() });
        }
        let request = hyper::Request::post(url)
            .header(hyper::header::CONTENT_TYPE, JSON)
            .body(Full::new(Bytes::from(body)))
            .map_err(|error| SendError::Unreachable { reason: said(&error) })?;
        let response = self
            .http
            .request(request)
            .await
            .map_err(|error| match certificate_refusal(&error) {
                Some(reason) => SendError::NotTrusted { reason },
                None => SendError::Unreachable { reason: said(&error) },
            })?;
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|error| SendError::Unreachable { reason: said(&error) })?
            .to_bytes();
        Ok(Reply {
            status,
            body: String::from_utf8_lossy(&body).into_owned(),
        })
    }

    /// Opens the WebSocket at `url`, and returns once the other side took it.
    pub(crate) async fn open(&self, url: &str) -> Result<Socket, StreamError> {
        if let Some(reason) = &self.distrust {
            return Err(StreamError::NotTrusted { reason: reason.clone() });
        }
        let connector = Connector::Rustls(self.encryption.configuration());
        // A subscription goes out at once, and waits for no more bytes to fill a packet.
        let without_delay = true;
        let (connection, _) =
            tokio_tungstenite::connect_async_tls_with_config(url, None, without_delay, Some(connector))
                .await
                .map_err(|error| match error {
                    tungstenite::Error::Http(response) => StreamError::Unreadable {
                        reason: format!("the live stream got the status {}", response.status().as_u16()),
                    },
                    error => match certificate_refusal(&error) {
                        Some(reason) => StreamError::NotTrusted { reason },
                        None => unreachable(&error),
                    },
                })?;
        let (outgoing, incoming) = connection.split();
        Ok(Socket { outgoing, incoming })
    }
}

/// A WebSocket that is open, as text that goes out and text that comes in.
pub(crate) struct Socket {
    outgoing: SplitSink<Connection, Message>,
    incoming: SplitStream<Connection>,
}

impl Socket {
    pub(crate) async fn send(&mut self, text: String) -> Result<(), StreamError> {
        self.outgoing
            .send(Message::text(text))
            .await
            .map_err(|error| unreachable(&error))
    }

    /// The next text that comes in. Waits as long as it takes, and loses nothing when the caller stops waiting.
    pub(crate) async fn receive(&mut self) -> Result<String, StreamError> {
        loop {
            let message = self.incoming.next().await.ok_or_else(ended)?;
            match message.map_err(|error| unreachable(&error))? {
                Message::Text(text) => return Ok(text.as_str().to_owned()),
                Message::Binary(_) => {
                    return Err(StreamError::Unreadable {
                        reason: "the live stream sent bytes, and not text".to_owned(),
                    });
                }
                Message::Close(Some(frame)) => return Err(closed(Some(frame.code.into()), frame.reason.as_str())),
                Message::Close(None) => return Err(closed(None, "")),
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
            }
        }
    }

    /// Tells the other side that the socket closes, and waits until the other side let go of the connection.
    pub(crate) async fn close(mut self) {
        if self.outgoing.send(Message::Close(None)).await.is_err() {
            return;
        }
        // The other side answers, and then closes the connection. What it still sent before goes by.
        while let Some(Ok(_)) = self.incoming.next().await {}
    }
}

/// Waits for `span`.
pub(crate) async fn sleep(span: TimeSpan) {
    tokio::time::sleep(span.duration()).await;
}

/// The live stream ended without a word.
fn ended() -> StreamError {
    StreamError::Unreachable {
        reason: "the live stream ended".to_owned(),
    }
}

/// The stream is unreachable, for what the library said.
fn unreachable<E: Error>(error: &E) -> StreamError {
    StreamError::Unreachable { reason: said(error) }
}

/// What the library said, with every cause it gives.
fn said<E: Error>(error: &E) -> String {
    let mut reason = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        let said = next.to_string();
        if !reason.ends_with(&said) {
            reason.push_str(": ");
            reason.push_str(&said);
        }
        cause = next.source();
    }
    reason
}
