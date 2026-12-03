//! The clients that an environment has seen: each `client.id` on one host, with its connections and what it called.

use std::collections::BTreeMap;

use gaslightmq_environment::EnvironmentName;
use gaslightmq_field::{ClientHost, ClientSoftware, ConnectionNumber};
use gaslightmq_kernel::{ApiKey, ClientId, GroupId, GroupInstanceId, MemberId, TopicName, TransactionalId};
use serde::{Deserialize, Serialize};

use crate::{EnvironmentNotRunning, Operation};

/// List the clients that an environment has seen.
///
/// A client is one `client.id` on one host, over all its connections.
/// It is in the list from its first session on, until a while after its last session closed, when the environment
/// lets go of what its sessions learned.
///
/// Nothing about a client is a change: the list has no revision, the journal records none of it, and no message of
/// the stream carries it. Whoever shows the list asks again when a session opens, is identified or closes, and with
/// every [`Stats`](crate::Stats).
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let list = ListClients { environment: "orders-sim".parse().expect("an environment name") };
/// let request = serde_json::to_value(AnyOperation::from(list)).expect("a request has a form");
/// assert_eq!(request, serde_json::json!({ "operation": "list-clients", "environment": "orders-sim" }));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListClients {
    /// The environment.
    pub environment: EnvironmentName,
}

impl Operation for ListClients {
    type Answer = Vec<ClientStatus>;
    type Error = EnvironmentNotRunning;
}

/// A client that an environment has seen: who it is, its open connections, and what it called.
///
/// The list holds the clients in the order of their `client.id`s, a client without one first, and then of their
/// hosts. Every key that has nothing to say is left out.
///
/// With `serde`, it is a map:
/// `{ "client": "order-ingest", "host": "10.0.4.27", "connections": [7, 9], "calls": { "Produce": 1204 }, … }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientStatus {
    /// The `client.id` of the client. `None` for the client of a host that sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientId>,
    /// The host that the client connects from.
    pub host: ClientHost,
    /// The library of the client and its version, once one of its sessions named them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub software: Option<ClientSoftware>,
    /// The groups that its sessions named, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group: Vec<GroupId>,
    /// The member IDs that it got when it joined a group, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub member: Vec<MemberId>,
    /// The `group.instance.id`s that it named as a static member, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instance: Vec<GroupInstanceId>,
    /// The `transactional.id`s that it named, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transactional_id: Vec<TransactionalId>,
    /// The connection numbers of its open [sessions](crate::SessionStatus), in order.
    /// Empty once its last session closed, while the environment still holds the client.
    #[serde(default)]
    pub connections: Vec<ConnectionNumber>,
    /// How many calls of each API it made since the environment saw it first: `{ "Produce": 1204, "Metadata": 14 }`.
    #[serde(default)]
    pub calls: BTreeMap<ApiKey, u64>,
    /// The topics that its calls named, in the order of their names.
    /// The environment keeps as many for a client as its configuration says, and lets go of the one seen longest ago.
    #[serde(default)]
    pub topics: Vec<TopicName>,
}
