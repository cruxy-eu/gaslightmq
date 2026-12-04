//! The backend of an environment: its kind, its endpoints and what it can do.

use std::collections::BTreeMap;

use gaslightmq_environment::{EnvironmentName, ListenAddress, ServerAddress};
use gaslightmq_field::Endpoint;
use gaslightmq_incident::IncidentSupport;
use gaslightmq_kernel::BrokerId;
use serde::{Deserialize, Serialize};

use crate::{EnvironmentNotRunning, Operation};

/// What stands behind the proxy of an environment, or answers alone.
///
/// With `serde`, it is the name: `upstream` or `simulated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BackendKind {
    /// A real cluster. Its clock is the wall clock, and nobody edits its state.
    Upstream,
    /// A broker that simulates a cluster from its World, on a virtual clock.
    Simulated,
}

/// The backend of an environment as it is now: its kind, its endpoints, its brokers and the incidents it can do.
///
/// A surface hides what a backend cannot do, and marks what it only emulates.
///
/// With `serde`, a backend that knows no broker yet leaves `brokers` out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendStatus {
    /// The kind of backend.
    pub kind: BackendKind,
    /// Every endpoint that accepts connections, with the address of its listener.
    /// An endpoint without a listener has none yet: its address was taken, and the engine tries again.
    pub endpoints: BTreeMap<Endpoint, Option<ListenAddress>>,
    /// The brokers of the cluster, in the order of their IDs: the nodes of the World of a broker, or the brokers of
    /// the real cluster that its answers named.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub brokers: Vec<BrokerStatus>,
    /// What the backend does with each kind of incident: apply it, emulate it, or neither.
    pub incidents: IncidentSupport,
}

/// A broker of the cluster behind an environment: its ID, its state, and where it is.
///
/// A broker of a real cluster is always live: nothing of GaslightMQ changes its state.
/// A node of a World changes its state with an [incident](crate::ApplyIncident).
///
/// With `serde`, it is a map:
/// `{ "broker": 2, "state": "live", "listener": "127.0.0.1:9094", "address": "kafka-2.staging:9092" }`,
/// which leaves out a listener that the broker does not have yet, and an address in a real cluster that it does not
/// have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerStatus {
    /// The ID of the broker.
    pub broker: BrokerId,
    /// Whether the broker answers.
    pub state: BrokerState,
    /// The address of the listener of the endpoint of the broker, or `None` while the endpoint has no listener:
    /// its address was taken and the engine tries again, or the broker is down and its listener closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listener: Option<ListenAddress>,
    /// The address of the broker in the real cluster, or `None` for a node of a World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<ServerAddress>,
}

/// Whether a broker answers: `live`, `unresponsive` or `down`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BrokerState {
    /// The broker answers every request.
    Live,
    /// The broker takes connections and requests, and answers none.
    Unresponsive,
    /// The broker takes no connection: its listener is closed.
    Down,
}

/// Get the backend of an environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetBackend {
    /// The environment.
    pub environment: EnvironmentName,
}

impl Operation for GetBackend {
    type Answer = BackendStatus;
    type Error = EnvironmentNotRunning;
}
