//! Requests to one broker, each at the version that the test names.

use std::net::SocketAddr;

use gaslightmq_clock::TimeSpan;
use gaslightmq_wire::protocol::Request as KafkaRequest;

use crate::error::KafkaClusterError;
use crate::request::{self, Answer};

/// Requests to one broker, each at the version that the test names, and each on a connection of its own.
///
/// The broker is whatever speaks Kafka at the address: a [broker of a cluster](crate::Broker::address), or what
/// imitates one. A test that holds the two against each other sends both the same request, and compares what they
/// did with it.
///
/// Nothing is negotiated, nothing is retried and no leader is followed, as with every handle of a cluster.
/// A broker of Kafka closes the connection of a request that it does not speak, and that is an [`Answer`] too.
///
/// ```no_run
/// use gaslightmq_test_kafka::{Answer, BrokerRequests, KafkaCluster};
/// use gaslightmq_wire::messages::MetadataRequest;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), gaslightmq_test_kafka::KafkaClusterError> {
/// let cluster = KafkaCluster::plaintext().start().await?;
/// let broker = BrokerRequests::to(cluster.brokers()[0].address());
///
/// let answer = broker.ask(12, &MetadataRequest::default()).await?;
/// assert!(matches!(answer, Answer::Response(metadata) if metadata.brokers.len() == 1));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerRequests {
    address: SocketAddr,
    request_timeout: TimeSpan,
}

impl BrokerRequests {
    /// Requests to the broker at `address`, which wait for their answer as long as Kafka's `request.timeout.ms`
    /// says by default: 30 seconds.
    pub fn to(address: SocketAddr) -> Self {
        Self {
            address,
            request_timeout: TimeSpan::from_secs(30),
        }
    }

    /// Wait for an answer for `request_timeout`: Kafka's `request.timeout.ms`.
    #[must_use]
    pub fn with_request_timeout(mut self, request_timeout: TimeSpan) -> Self {
        self.request_timeout = request_timeout;
        self
    }

    /// The address that the requests go to.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Send `request` at `version`, and say what the broker did with it.
    ///
    /// # Errors
    ///
    /// [`KafkaClusterError::Unanswered`] when nothing listens at the address, the request does not encode at that
    /// version, the answer does not decode, or none came within the request timeout.
    pub async fn ask<R: KafkaRequest>(
        &self,
        version: i16,
        request: &R,
    ) -> Result<Answer<R::Response>, KafkaClusterError> {
        request::ask(self.address, version, request, self.request_timeout.duration()).await
    }

    /// Send `request` as a client that is newer than the broker does: announced at `version`, which no broker of
    /// this Kafka knows, and written as the highest version that the codec has.
    ///
    /// A broker of Kafka answers an `ApiVersions` that it does not know with `UNSUPPORTED_VERSION` and the versions
    /// of `ApiVersions` that it does know, at version 0, and closes the connection of every other request that it
    /// does not know.
    ///
    /// # Errors
    ///
    /// [`KafkaClusterError::Unanswered`], as [`ask`](Self::ask).
    pub async fn ask_at_unknown_version<R: KafkaRequest>(
        &self,
        version: i16,
        request: &R,
    ) -> Result<Answer<R::Response>, KafkaClusterError> {
        request::ask_at_unknown_version(self.address, version, request, self.request_timeout.duration()).await
    }
}
