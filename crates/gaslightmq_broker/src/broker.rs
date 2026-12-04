//! The broker as a state machine: what happened goes in, and what should happen comes out.

use std::collections::BTreeMap;
use std::time::Duration;

use gaslightmq_backend::{BackendAnswer, BackendFailure, BackendRequest, Endpoints, IncidentRejection, Truth};
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Instant, Speed, UtcInstant, VirtualClock};
use gaslightmq_field::{ConnectionNumber, Endpoint};
use gaslightmq_incident::{ExpandedIncident, Incident, IncidentKind, IncidentSupport};
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::ApiKey;
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{EndpointState, NodeState, World};

use crate::address::{AddressRejection, BrokerAddress};
use crate::answer::Unanswered;
use crate::apis::{self, Part};
use crate::configuration::BrokerConfiguration;
use crate::timers::Timers;

/// What happened. The task that drives the broker reports it.
#[derive(Debug, Clone)]
pub enum Input {
    /// A client asked, through the proxy in front of the broker.
    Request(BackendRequest),
    /// Nobody waits for the call any more: the broker owes it no answer, and forgets what it waited for.
    CallDropped { call: CallId },
    /// A connection ended: the broker forgets what its calls waited for.
    /// It ends no membership of a group: a member leaves when it says so or when its session times out.
    ConnectionClosed { connection: ConnectionNumber },
}

/// What should happen. The task performs it.
#[derive(Debug, Clone)]
pub enum Output {
    /// The answer of a call, in the step in which it came or in a later one.
    Answer { call: CallId, answer: BackendAnswer },
    /// The endpoints changed: a node went down or came back. They are the endpoints after the change.
    EndpointsChanged(Endpoints),
    /// Something changed that a client did not merely read or append:
    /// a topic, the partitions of a topic, a leader, the state of a node, or the groups.
    WorldChanged,
}

/// What should happen after one step of the broker, in the order in which it happened.
#[derive(Debug, Clone, Default)]
pub struct Outputs(Vec<Output>);

impl Outputs {
    /// Nothing should happen.
    pub const fn none() -> Self {
        Self(Vec::new())
    }

    /// Whether nothing should happen.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How many outputs there are.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The outputs, in the order in which they happened.
    pub fn iter(&self) -> std::slice::Iter<'_, Output> {
        self.0.iter()
    }

    /// The outputs, as a slice.
    pub fn as_slice(&self) -> &[Output] {
        &self.0
    }

    fn push(&mut self, output: Output) {
        self.0.push(output);
    }
}

impl IntoIterator for Outputs {
    type Item = Output;
    type IntoIter = std::vec::IntoIter<Output>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Outputs {
    type Item = &'a Output;
    type IntoIter = std::slice::Iter<'a, Output>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// What a call waits for until its answer comes.
///
/// The log and the groups make their calls wait, and they arrive with the routing of their requests.
#[derive(Debug)]
#[expect(
    clippy::empty_enums,
    reason = "the waits of the log and the groups arrive with their routing"
)]
pub(crate) enum Wait {}

/// Who answers a request that arrived on an endpoint.
enum Answering {
    /// This node answers.
    Node(BrokerId),
    /// The node takes the request and never answers: it is unresponsive, or no node is live behind the bootstrap
    /// endpoint.
    Nobody,
}

/// One simulated cluster: its World, the virtual clock it owns, the endpoints of its nodes and the calls that wait.
///
/// It answers what a client asks about the cluster and its topics itself, applies incidents with their consequences
/// to the World, tells the endpoints of its nodes, and owns the virtual clock.
/// It never lies: every answer is the truth of its World.
///
/// The broker reads no time and no randomness of the system, so the same inputs at the same instants give the same
/// outputs, byte for byte.
#[derive(Debug)]
pub struct Broker {
    world: World,
    configuration: BrokerConfiguration,
    clock: VirtualClock,
    endpoints: Endpoints,
    addresses: BTreeMap<Endpoint, BrokerAddress>,
    timers: Timers<Wait>,
    /// Whether the step that runs changed the World beyond what a client reads or appends.
    changed: bool,
}

impl Broker {
    /// A broker that answers from `world`, with its clock at the start of the World.
    ///
    /// Its endpoints are those of the World: the bootstrap endpoint and one endpoint for each node that is not down.
    /// No endpoint has a listener yet, so no answer names a node until [`listens`](Self::listens) says where.
    pub fn start(world: World, configuration: BrokerConfiguration) -> Broker {
        let mut broker = Broker {
            world,
            configuration,
            clock: VirtualClock::new(),
            endpoints: Endpoints::none(),
            addresses: BTreeMap::new(),
            timers: Timers::new(),
            changed: false,
        };
        broker.follow_the_nodes();
        broker
    }

    /// Take what happened, and say what should happen.
    pub fn handle(&mut self, input: Input) -> Outputs {
        match input {
            Input::Request(request) => self.take(&request),
            Input::CallDropped { call } => {
                self.timers.forget_call(call);
                Outputs::none()
            }
            Input::ConnectionClosed { connection } => {
                self.timers.forget_connection(connection);
                Outputs::none()
            }
        }
    }

    /// Clients reach the listener of `endpoint` at `address`, and the answers of the broker name its node there from
    /// now on.
    ///
    /// # Errors
    ///
    /// [`AddressRejection`] when the endpoint does not accept connections, or when another node listens at the same
    /// address, so clients could not tell the two apart. The broker then changes nothing.
    pub fn listens(&mut self, endpoint: Endpoint, address: BrokerAddress) -> Result<(), AddressRejection> {
        let rejection = |reason: String| AddressRejection {
            endpoint,
            address: address.clone(),
            reason,
        };
        if !self.endpoints.contains(endpoint) {
            return Err(rejection(format!("endpoint `{endpoint}` accepts no connections")));
        }
        if let Endpoint::Broker(_) = endpoint {
            let taken = self
                .addresses
                .iter()
                .find(|(other, at)| matches!(other, Endpoint::Broker(_)) && **other != endpoint && **at == address);
            if let Some((other, _)) = taken {
                return Err(rejection(format!("endpoint `{other}` listens there already")));
            }
        }
        self.addresses.insert(endpoint, address);
        Ok(())
    }

    /// The incidents that the broker applies: every one but "producer fenced", which arrives with transactions.
    pub fn incident_support() -> IncidentSupport {
        IncidentSupport::none().applies(
            IncidentKind::ALL
                .into_iter()
                .filter(|kind| *kind != IncidentKind::ProducerFenced),
        )
    }

    /// Apply an incident with its consequences, at the current instant of the clock.
    ///
    /// The broker expands the incident with the topology of its World, and applies it and its consequences in one
    /// step. It returns the incident with its consequences, and what follows from it: the endpoints, when a node went
    /// down or came back, and that the World changed.
    ///
    /// # Errors
    ///
    /// [`IncidentRejection::Impossible`] when the incident cannot happen in the World as it is.
    /// A rejected incident changed nothing.
    pub fn apply(&mut self, incident: Incident) -> Result<(ExpandedIncident, Outputs), IncidentRejection> {
        let expanded =
            self.world
                .apply(incident, self.clock.now())
                .map_err(|impossible| IncidentRejection::Impossible {
                    incident: impossible.incident,
                    reason: impossible.reason,
                })?;
        let mut outputs = Outputs::none();
        if let Some(changed) = self.follow_the_nodes() {
            outputs.push(changed);
        }
        outputs.push(Output::WorldChanged);
        Ok((expanded, outputs))
    }

    /// Move the clock to `at`, through every instant that a call waits for, in the order of those instants, and say
    /// what follows: the answers of the calls whose wait ended.
    ///
    /// The clock never goes back: an instant that it passed already moves nothing.
    #[expect(
        unreachable_code,
        clippy::never_loop,
        reason = "no call waits until the log and the groups make calls wait"
    )]
    pub fn advance_to(&mut self, at: Instant) -> Outputs {
        while let Some((when, timer)) = self.timers.next_until(at) {
            self.clock.advance_to(when);
            // What follows when a wait ends arrives with the waits.
            match timer.into_wait() {}
        }
        self.clock.advance_to(at);
        Outputs::none()
    }

    /// Step the clock forward by `by`, at once, whether it runs or stands still. A step skips nothing:
    /// see [`advance_to`](Self::advance_to).
    pub fn step(&mut self, by: Duration) -> Outputs {
        let at = self.clock.now().checked_add(by).unwrap_or(Instant::MAX);
        self.advance_to(at)
    }

    /// The next instant at which a wait ends, or `None` when no call waits for an instant.
    ///
    /// Whoever drives the broker sleeps until then, for as long in real time as the speed of the clock says.
    pub fn waits_until(&self) -> Option<Instant> {
        self.timers.next_at()
    }

    /// The virtual clock of the broker, and of the whole environment.
    pub fn clock(&self) -> &VirtualClock {
        &self.clock
    }

    /// Let the clock run at `speed` from now on. [`Speed::PAUSED`] stops it.
    pub fn set_speed(&mut self, speed: Speed) {
        self.clock.set_speed(speed);
    }

    /// The instant of the clock, in UTC: the start of the World and the time that passed since.
    pub fn now_utc(&self) -> UtcInstant {
        let millis = self.clock.now().as_nanos() / 1_000_000;
        let at = self.world.started_at().unix_millis().saturating_add(millis);
        UtcInstant::new(at).unwrap_or(UtcInstant::LAST)
    }

    /// The World that the broker answers from.
    pub fn world(&self) -> &World {
        &self.world
    }

    /// The endpoints that accept connections, and how often each one opened.
    pub fn endpoints(&self) -> &Endpoints {
        &self.endpoints
    }

    /// The address under which clients reach the listener of `endpoint`, when it has one.
    pub fn address(&self, endpoint: Endpoint) -> Option<&BrokerAddress> {
        self.addresses.get(&endpoint)
    }

    pub(crate) fn world_mut(&mut self) -> &mut World {
        self.changed = true;
        &mut self.world
    }

    pub(crate) fn configuration(&self) -> &BrokerConfiguration {
        &self.configuration
    }

    /// The address of the listener of the node, when the node is not down and has one.
    pub(crate) fn node_address(&self, broker: BrokerId) -> Option<&BrokerAddress> {
        let node = self.world.node(broker)?;
        if node.endpoint() == EndpointState::Closed {
            return None;
        }
        self.addresses.get(&Endpoint::Broker(broker))
    }

    /// Whether the World changed in a way that others must hear, since the last time it was asked.
    fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    /// Open and close the endpoints as the states of the nodes say, and forget the address of every endpoint that
    /// closed. It returns the endpoints, when they changed.
    fn follow_the_nodes(&mut self) -> Option<Output> {
        let before = self.endpoints.clone();
        let states: Vec<(Endpoint, EndpointState)> = std::iter::once((Endpoint::Bootstrap, self.world.bootstrap()))
            .chain(
                self.world
                    .nodes()
                    .iter()
                    .map(|node| (Endpoint::Broker(node.id()), node.endpoint())),
            )
            .collect();
        for (endpoint, state) in states {
            match state {
                EndpointState::Open => self.endpoints.open(endpoint),
                EndpointState::Closed => {
                    self.endpoints.close(endpoint);
                    self.addresses.remove(&endpoint);
                }
            }
        }
        (self.endpoints != before).then(|| Output::EndpointsChanged(self.endpoints.clone()))
    }

    /// Who answers on `endpoint`, or why nobody can.
    fn answering(&self, endpoint: Endpoint) -> Result<Answering, BackendFailure> {
        let closed = BackendFailure::NoSuchEndpoint { endpoint };
        match endpoint {
            Endpoint::Bootstrap => {
                if self.world.bootstrap() == EndpointState::Closed {
                    return Err(closed);
                }
                Ok(self.world.controller().map_or(Answering::Nobody, Answering::Node))
            }
            Endpoint::Broker(broker) => match self.world.node(broker).map(gaslightmq_world::Node::state) {
                Some(NodeState::Live) => Ok(Answering::Node(broker)),
                Some(NodeState::Unresponsive) => Ok(Answering::Nobody),
                Some(NodeState::Down) | None => Err(closed),
            },
        }
    }

    /// Take a request, and answer it now, later or never.
    fn take(&mut self, request: &BackendRequest) -> Outputs {
        let call = request.call();
        let answer = match self.answering(request.endpoint()) {
            Err(failure) => BackendAnswer::Failed(failure),
            Ok(Answering::Nobody) => return Outputs::none(),
            Ok(Answering::Node(node)) => match self.answer(node, request.request()) {
                Ok(response) => BackendAnswer::Truth(Truth::new(response)),
                Err(unanswered) => BackendAnswer::Failed(unanswered.into_failure()),
            },
        };
        let mut outputs = Outputs::none();
        outputs.push(Output::Answer { call, answer });
        if self.take_changed() {
            outputs.push(Output::WorldChanged);
        }
        outputs
    }

    /// The response of `node` to a request.
    fn answer(&mut self, node: BrokerId, request: &Request) -> Result<Response, Unanswered> {
        let api = request.api();
        if api.known() == Some(ApiKey::ApiVersions) {
            return apis::api_versions(request);
        }
        match apis::part_of(api) {
            Some(Part::Cluster) => self.answer_about_the_cluster(node, request),
            Some(Part::Log | Part::Groups) | None => {
                Err(Unanswered::closed(format_args!("the broker does not speak {api}")))
            }
        }
    }

    fn answer_about_the_cluster(&mut self, node: BrokerId, request: &Request) -> Result<Response, Unanswered> {
        let api = request.api();
        match api.known() {
            Some(ApiKey::Metadata) => self.metadata(request),
            Some(ApiKey::DescribeCluster) => self.describe_cluster(request),
            Some(ApiKey::DescribeTopicPartitions) => self.describe_topic_partitions(request),
            Some(ApiKey::FindCoordinator) => self.find_coordinator(request),
            Some(ApiKey::CreateTopics) => self.create_topics(request),
            Some(ApiKey::DeleteTopics) => self.delete_topics(request),
            Some(ApiKey::CreatePartitions) => self.create_partitions(request),
            Some(ApiKey::DescribeConfigs) => self.describe_configs(node, request),
            _ => Err(Unanswered::closed(format_args!("the broker does not speak {api}"))),
        }
    }
}
