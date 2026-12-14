//! One request to one broker, at one version.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use gaslightmq_wire::protocol::{Message, Request as KafkaRequest};
use gaslightmq_wire::{Api, ApiKey, FrameDecoder, Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::KafkaClusterError;

/// The `client.id` of every request this crate sends, so a broker's log tells them from those of the client under test.
const CLIENT_ID: &str = "gaslightmq-test-kafka";

/// What the broker at the other end did with a request.
///
/// A broker of Kafka answers a request, or closes the connection without an answer: that is what it does with an API
/// or a version that it did not advertise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer<T> {
    /// The broker answered.
    Response(T),
    /// The broker closed the connection without an answer.
    ConnectionClosed,
}

impl<T> Answer<T> {
    /// The response, when the broker answered.
    pub fn response(self) -> Option<T> {
        match self {
            Self::Response(response) => Some(response),
            Self::ConnectionClosed => None,
        }
    }
}

/// Send `body` to `address` at `version`, on a connection of its own, and return the response.
///
/// Nothing is negotiated, nothing is retried and no leader is followed:
/// what sets a cluster up and looks into it shares no decision with the client that a test is about.
pub(crate) async fn send<R: KafkaRequest>(
    address: SocketAddr,
    version: i16,
    body: &R,
    within: Duration,
) -> Result<R::Response, KafkaClusterError> {
    match ask(address, version, body, within).await? {
        Answer::Response(response) => Ok(response),
        Answer::ConnectionClosed => Err(KafkaClusterError::Unanswered {
            request: format!("{} to {address}", Api::of::<R>(version)),
            // A broker does this for a version it does not speak.
            reason: "the broker closed the connection without an answer".to_owned(),
        }),
    }
}

/// Send `body` to `address` at `version`, on a connection of its own, and say what the broker did with it.
pub(crate) async fn ask<R: KafkaRequest>(
    address: SocketAddr,
    version: i16,
    body: &R,
    within: Duration,
) -> Result<Answer<R::Response>, KafkaClusterError> {
    let api = Api::of::<R>(version);
    let unanswered = |reason: String| KafkaClusterError::Unanswered {
        request: format!("{api} to {address}"),
        reason,
    };
    let request = Request::new(version, 0, Some(CLIENT_ID), body).map_err(|error| unanswered(error.to_string()))?;
    let sent = request.frame().to_bytes();
    match tokio::time::timeout(within, exchange::<R>(address, sent, request.api())).await {
        Ok(answered) => answered.map_err(unanswered),
        Err(_) => Err(unanswered(format!("no answer within {} ms", within.as_millis()))),
    }
}

/// Send `body` to `address` as a client that is newer than the codec does: announced at `version`, which the codec
/// may not know, and written as the highest version that it does know.
///
/// A broker answers an `ApiVersions` that it does not know at version 0, so that is the version its answer is read
/// at. It closes the connection of every other request that it does not know; an answer that comes all the same is
/// read at the version that the request was written at.
pub(crate) async fn ask_at_unknown_version<R: KafkaRequest>(
    address: SocketAddr,
    version: i16,
    body: &R,
    within: Duration,
) -> Result<Answer<R::Response>, KafkaClusterError> {
    /// Where the version of a request stands in its frame: after the length of the frame and the key of the API.
    const VERSION_AT: std::ops::Range<usize> = 6..8;

    let unanswered = |reason: String| KafkaClusterError::Unanswered {
        request: format!("{} to {address}", Api::of::<R>(version)),
        reason,
    };
    let written_at = R::VERSIONS.intersect(&<R::Response as Message>::VERSIONS).max;
    let request = Request::new(written_at, 0, Some(CLIENT_ID), body).map_err(|error| unanswered(error.to_string()))?;
    let mut sent = BytesMut::from(request.frame().to_bytes());
    sent[VERSION_AT].copy_from_slice(&version.to_be_bytes());
    let read_at = if R::KEY == ApiKey::ApiVersions as i16 {
        Api::of::<R>(0)
    } else {
        request.api()
    };
    match tokio::time::timeout(within, exchange::<R>(address, sent.freeze(), read_at)).await {
        Ok(answered) => answered.map_err(unanswered),
        Err(_) => Err(unanswered(format!("no answer within {} ms", within.as_millis()))),
    }
}

/// What the broker did with the request of the frame `sent`, whose answer reads as one of `read_at`, or the reason
/// nobody knows.
async fn exchange<R: KafkaRequest>(
    address: SocketAddr,
    sent: Bytes,
    read_at: Api,
) -> Result<Answer<R::Response>, String> {
    let mut stream = TcpStream::connect(address)
        .await
        .map_err(|error| format!("no connection: {error}"))?;
    let broken = |error| format!("the connection broke: {error}");
    stream.write_all(&sent).await.map_err(broken)?;
    let mut frames = FrameDecoder::new();
    let frame = loop {
        if let Some(frame) = frames.next_frame().map_err(|error| error.to_string())? {
            break frame;
        }
        match stream.read_buf(frames.buffer_mut()).await {
            Ok(0) => return Ok(Answer::ConnectionClosed),
            Ok(_) => {}
            // A broker that closes a connection with a request still unread resets it.
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => return Ok(Answer::ConnectionClosed),
            Err(error) => return Err(broken(error)),
        }
    };
    Response::decode(read_at, frame)
        .and_then(|response| response.body())
        .map(Answer::Response)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use gaslightmq_wire::messages::MetadataRequest;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn a_peer_that_hangs_up_is_a_broker_that_closed_the_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                // Take the request, so the hang-up is a clean close and not a reset.
                let _ = stream.read(&mut [0; 1024]).await;
            }
        });

        let error = send(address, 9, &MetadataRequest::default(), Duration::from_secs(5))
            .await
            .unwrap_err();

        assert!(matches!(error, KafkaClusterError::Unanswered { .. }), "{error}");
        assert_eq!(
            error.to_string(),
            format!("Metadata v9 to {address}: the broker closed the connection without an answer")
        );
    }

    #[tokio::test]
    async fn a_peer_that_stays_silent_runs_into_the_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let error = send(address, 9, &MetadataRequest::default(), Duration::from_millis(50))
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            format!("Metadata v9 to {address}: no answer within 50 ms")
        );
    }

    #[tokio::test]
    async fn a_request_names_the_version_it_does_not_encode_at() {
        let address = "127.0.0.1:1".parse().unwrap();

        let error = send(address, 99, &MetadataRequest::default(), Duration::from_secs(5))
            .await
            .unwrap_err();

        assert!(matches!(error, KafkaClusterError::Unanswered { .. }), "{error}");
        assert!(
            error
                .to_string()
                .starts_with("Metadata v99 to 127.0.0.1:1: cannot encode"),
            "{error}"
        );
    }
}
