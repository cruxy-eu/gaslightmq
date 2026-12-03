//! The clients of an environment: each `client.id` on one host, with its connections and what it did.

use std::collections::BTreeMap;
use std::sync::Arc;

use gaslightmq_environment::EnvironmentName;
use gaslightmq_field::ConnectionNumber;
use gaslightmq_session::{ClientInstance, LearnedFields};
use gaslightmq_traffic::ClientTraffic;
use gaslightmq_workspace::WorkspaceContext;

use super::Host;
use crate::NotRunningError;
use crate::calls::lock;

/// A client of an environment: one `client.id` on one host, over all its connections, as long as the engine keeps
/// its [client context](gaslightmq_session::ClientContexts).
///
/// A client is there from its first identified session until a while after its last session closed, when the
/// engine lets go of its context. A client that comes back after that is new, and what it did starts at zero.
///
/// Nothing about a client is a change: whoever shows the clients asks again when a session opens, is identified or
/// closes, and whenever the statistics come.
#[derive(Debug, Clone)]
pub struct EnvironmentClient {
    /// The `client.id` of the client, or none, and the host it connects from.
    pub client: ClientInstance,
    /// What the sessions of the client learned: its groups, member IDs, `group.instance.id`s and `transactional.id`s.
    pub learned: LearnedFields,
    /// The connection numbers of the open sessions of the client, in order. Empty while its context lingers.
    pub connections: Vec<ConnectionNumber>,
    /// What the client did since the environment saw it first: the calls of each API, the software it named and
    /// the topics that its calls named, as many as the [traffic keeps](gaslightmq_traffic::TrafficConfiguration::client_topics).
    ///
    /// The numbers come from the calls that the task watching the environment took so far, a moment behind.
    pub traffic: ClientTraffic,
}

impl<C: WorkspaceContext> Host<C> {
    /// The clients of an environment, in the order of their `client.id`s, a client without one first, and then of
    /// their hosts.
    ///
    /// # Errors
    ///
    /// [`NotRunningError`] when no environment of that name runs.
    pub fn clients(&self, name: &EnvironmentName) -> Result<Vec<EnvironmentClient>, NotRunningError> {
        self.with_running(name, |running| {
            let mut connections: BTreeMap<ClientInstance, Vec<ConnectionNumber>> = BTreeMap::new();
            for session in running.proxy.sessions() {
                if session.is_identified() {
                    let client = ClientInstance::new(session.client().cloned(), session.address().host());
                    connections.entry(client).or_default().push(session.connection());
                }
            }
            let contexts = running.proxy.client_contexts().clients();
            let watched = lock(&running.traffic);
            contexts
                .into_iter()
                .map(|(client, learned)| {
                    let traffic = watched
                        .traffic()
                        .client(client.client_id(), client.host())
                        .cloned()
                        .unwrap_or_default();
                    EnvironmentClient {
                        connections: connections.remove(&client).unwrap_or_default(),
                        learned: Arc::unwrap_or_clone(learned),
                        client,
                        traffic,
                    }
                })
                .collect()
        })
    }
}
