//! What each client did: the calls of each API that it made, the software it named, and the topics that its calls
//! named.

use std::collections::BTreeMap;

use gaslightmq_call::Call;
use gaslightmq_field::{ClientHost, ClientSoftware, Field, FieldSource, FieldValue};
use gaslightmq_kernel::{ApiKey, ClientId, TopicName};

use crate::names::Recent;

/// What one client did, since the traffic saw it first: the calls of each API, the software it named, and the topics
/// that its calls named.
///
/// A client is one `client.id` on one host, over all its connections: the calls of every connection with that pair
/// count together. The clients of a host that send no `client.id` are one client.
/// [`Traffic::client`](crate::Traffic::client) gives what a client did.
///
/// The numbers only grow, until whoever runs the traffic says that the client [left](crate::Traffic::client_left).
/// A client keeps as many topics as the [configuration](crate::TrafficConfiguration::client_topics) says, and a new
/// topic that finds them full pushes out the topic that it named longest ago.
///
/// ```
/// use std::sync::Arc;
///
/// use gaslightmq_call::prelude::*;
/// use gaslightmq_clock::Instant;
/// use gaslightmq_field::prelude::*;
/// use gaslightmq_kernel::prelude::*;
/// use gaslightmq_traffic::prelude::*;
///
/// // `order-ingest` on 10.0.4.27 writes to `orders.eu`, on connection #7.
/// let order_ingest = ClientId::new("order-ingest")?;
/// let host: ClientHost = "10.0.4.27".parse().expect("a client host");
/// let fields = Fields::new()
///     .with(ConnectionNumber::new(7))
///     .with(host)
///     .with(order_ingest.clone())
///     .with(ApiKey::PRODUCE)
///     .with_part("orders.eu/3".parse::<TopicPartition>().expect("a topic partition"))
///     .with(Outcome::Ok);
/// let arrived = CallTiming::arrived(Instant::ZERO);
/// let produce = Call::new(CallId::FIRST, fields, Delivered::Nothing, Explanation::none(), arrived)
///     .expect("a call on a connection");
///
/// let mut traffic = Traffic::new(TrafficConfiguration::new());
/// traffic.record(Arc::new(produce));
///
/// let client = traffic.client(Some(&order_ingest), host).expect("the traffic saw the client");
/// assert_eq!(client.calls_of(ApiKey::PRODUCE), 1);
/// assert_eq!(client.topics().map(TopicName::as_str).collect::<Vec<_>>(), ["orders.eu"]);
/// assert_eq!(client.software(), None);
/// # Ok::<(), ClientIdError>(())
/// ```
#[derive(Debug, Clone, Default)]
pub struct ClientTraffic {
    software: Option<ClientSoftware>,
    apis: BTreeMap<ApiKey, u64>,
    topics: Recent<TopicName>,
}

impl ClientTraffic {
    /// The library of the client and its version, as the last call that named them said.
    pub const fn software(&self) -> Option<&ClientSoftware> {
        self.software.as_ref()
    }

    /// How many calls of `api` the client made.
    pub fn calls_of(&self, api: ApiKey) -> u64 {
        self.apis.get(&api).copied().unwrap_or(0)
    }

    /// Every API that the client called, with the number of its calls, in the order of the API keys.
    ///
    /// A call whose request nobody could read has no API, and counts for none.
    pub fn apis(&self) -> impl Iterator<Item = (ApiKey, u64)> {
        self.apis.iter().map(|(api, calls)| (*api, *calls))
    }

    /// The topics that the calls of the client named, in the order of their names.
    pub fn topics(&self) -> impl Iterator<Item = &TopicName> {
        self.topics.names()
    }

    /// Counts one call of the client, of `api` when it has one, and notes the software and the topics that it names.
    fn count(&mut self, call: &Call, api: Option<ApiKey>, topics: usize) {
        if let Some(api) = api {
            let calls = self.apis.entry(api).or_default();
            *calls = calls.saturating_add(1);
        }
        if let Some(FieldValue::ClientSoftware(software)) = only(call, Field::ClientSoftware) {
            self.software = Some(software);
        }
        if topics == 0 {
            return;
        }
        if let Some(values) = call.read(Field::Topic).present() {
            for value in &values {
                if let FieldValue::Topic(topic) = value {
                    self.topics.see(topic, topics);
                }
            }
        }
    }
}

/// The clients that the traffic saw, each with what it did.
#[derive(Debug, Clone)]
pub(crate) struct Clients {
    /// How many topics each client keeps.
    topics: usize,
    by_client: BTreeMap<(Option<ClientId>, ClientHost), ClientTraffic>,
}

impl Clients {
    /// No client yet, and room for `topics` topics for each.
    pub(crate) const fn new(topics: usize) -> Self {
        Self {
            topics,
            by_client: BTreeMap::new(),
        }
    }

    /// Counts `call`, of `api` when it has one, for the client that made it.
    ///
    /// A call that names no host has no client, and counts for none.
    pub(crate) fn count(&mut self, call: &Call, api: Option<ApiKey>) {
        let Some(FieldValue::Host(host)) = only(call, Field::Host) else {
            return;
        };
        let client_id = match only(call, Field::ClientId) {
            Some(FieldValue::ClientId(client_id)) => Some(client_id),
            _ => None,
        };
        self.by_client
            .entry((client_id, host))
            .or_default()
            .count(call, api, self.topics);
    }

    /// What the client with that `client.id`, or without one, on `host` did.
    pub(crate) fn get(&self, client_id: Option<&ClientId>, host: ClientHost) -> Option<&ClientTraffic> {
        self.by_client.get(&(client_id.cloned(), host))
    }

    /// Forgets what the client with that `client.id`, or without one, on `host` did.
    pub(crate) fn forget(&mut self, client_id: Option<&ClientId>, host: ClientHost) {
        self.by_client.remove(&(client_id.cloned(), host));
    }
}

/// The one value that `call` has of `field`, or `None` when it has none or several.
fn only(call: &Call, field: Field) -> Option<FieldValue> {
    let values = call.read(field).present()?;
    let mut values = values.iter();
    match (values.next(), values.next()) {
        (Some(value), None) => Some(value.clone()),
        _ => None,
    }
}
