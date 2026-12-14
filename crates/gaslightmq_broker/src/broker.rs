//! The broker as a state machine: what happened goes in, and what should happen comes out.

use std::collections::BTreeMap;
use std::time::Duration;

use gaslightmq_backend::{BackendAnswer, BackendFailure, BackendRequest, Endpoints, IncidentRejection, Truth};
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Instant, Speed, UtcInstant, VirtualClock};
use gaslightmq_field::{ClientHost, ConnectionNumber, Endpoint};
use gaslightmq_incident::{ExpandedIncident, Incident, IncidentKind, IncidentSupport};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_group::GroupCoordinator;
use gaslightmq_sim_log::ClusterLog;
use gaslightmq_virtual_log::VirtualTopic;
use gaslightmq_wire::messages::ApiKey;
use gaslightmq_wire::{Request, Response};
use gaslightmq_world::{EndpointState, NodeState, World};

use crate::address::{AddressRejection, BrokerAddress};
use crate::answer::{Reply, Unanswered};
use crate::apis::{self, Part};
use crate::configuration::BrokerConfiguration;
use crate::groups::GroupCalls;
use crate::log::WaitingFetch;
use crate::timers::{Holder, Timers};

/// What happened. The task that drives the broker reports it.
#[derive(Debug, Clone)]
pub enum Input {
    /// A client connected from `host`: the broker tells the host of a member of a group that the connection
    /// carries. A request of a connection that the broker did not hear open names no host.
    ConnectionOpened {
        connection: ConnectionNumber,
        host: ClientHost,
    },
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

/// What the broker waits for until an instant.
#[derive(Debug)]
pub(crate) enum Waiting {
    /// A Fetch waits for records, until its maximum wait ends.
    Fetch(Box<WaitingFetch>),
    /// The coordinators of the groups wait for their next deadline: a `JoinGroup` or a `SyncGroup` that waits
    /// ends, or the session of a member. One such wait stands for all of them.
    Groups,
}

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
    /// The World. A change through [`world_mut`](Self::world_mut) is one that others must hear; the log and the
    /// groups change it directly, and say so themselves.
    pub(crate) world: World,
    configuration: BrokerConfiguration,
    clock: VirtualClock,
    endpoints: Endpoints,
    addresses: BTreeMap<Endpoint, BrokerAddress>,
    pub(crate) timers: Timers<Waiting>,
    pub(crate) log: ClusterLog,
    pub(crate) groups: GroupCoordinator,
    /// The calls of the members of groups that wait for their answers.
    pub(crate) group_calls: GroupCalls,
    /// The host of the client of each open connection.
    hosts: BTreeMap<ConnectionNumber, ClientHost>,
    /// The answers to calls that waited, which the step that runs settled, in the order in which they ended.
    settled: Vec<Output>,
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
            log: ClusterLog::new(),
            groups: GroupCoordinator::new(),
            group_calls: GroupCalls::default(),
            hosts: BTreeMap::new(),
            settled: Vec::new(),
            changed: false,
        };
        broker.follow_the_nodes();
        broker
    }

    /// The broker makes the virtual records of `topic`, which its World places in the logs of the topic's partitions.
    ///
    /// The start of the World gives the virtual topics, before the broker takes its first request.
    #[must_use]
    pub fn with_virtual_topic(mut self, topic: VirtualTopic) -> Broker {
        self.log = self.log.with_virtual_topic(topic);
        self
    }

    /// Take what happened, and say what should happen.
    pub fn handle(&mut self, input: Input) -> Outputs {
        match input {
            Input::ConnectionOpened { connection, host } => {
                self.hosts.insert(connection, host);
                Outputs::none()
            }
            Input::Request(request) => self.take(&request),
            Input::CallDropped { call } => {
                self.timers.forget_call(call);
                self.forget_group_calls(|holder| holder.call == call);
                self.schedule_groups();
                Outputs::none()
            }
            Input::ConnectionClosed { connection } => {
                self.timers.forget_connection(connection);
                self.forget_group_calls(|holder| holder.connection == connection);
                self.schedule_groups();
                self.hosts.remove(&connection);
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
    /// down or came back, the answers of the calls whose wait it ended, and that the World changed.
    /// A Fetch that waits asks for its records again, and a `JoinGroup` or a `SyncGroup` whose coordinator moved
    /// hears `NOT_COORDINATOR`.
    ///
    /// # Errors
    ///
    /// [`IncidentRejection::Impossible`] when the incident cannot happen in the World as it is.
    /// A rejected incident changed nothing.
    pub fn apply(&mut self, incident: Incident) -> Result<(ExpandedIncident, Outputs), IncidentRejection> {
        let now = self.clock.now();
        // The records that arrived by now lie before what the incident adds.
        self.log.arrive(&mut self.world, now);
        let expanded = self
            .world
            .apply(incident, now)
            .map_err(|impossible| IncidentRejection::Impossible {
                incident: impossible.incident,
                reason: impossible.reason,
            })?;
        let mut outputs = Outputs::none();
        if let Some(changed) = self.follow_the_nodes() {
            outputs.push(changed);
        }
        let settled = self.groups.incident_applied(&mut self.world, now);
        self.settle_groups(settled);
        self.schedule_groups();
        // An incident can end the wait of any Fetch: a leader moved, a log was truncated, records arrived.
        self.wake_fetches(|_| true);
        for answer in std::mem::take(&mut self.settled) {
            outputs.push(answer);
        }
        self.changed = false;
        outputs.push(Output::WorldChanged);
        Ok((expanded, outputs))
    }

    /// Move the clock to `at`, through every instant that a call waits for, in the order of those instants, and say
    /// what follows: the answers of the calls whose wait ended.
    ///
    /// The clock never goes back: an instant that it passed already moves nothing.
    pub fn advance_to(&mut self, at: Instant) -> Outputs {
        while let Some((when, timer)) = self.timers.next_until(at) {
            self.clock.advance_to(when);
            let holder = timer.holder();
            match timer.into_wait() {
                Waiting::Fetch(waiting) => self.wake_fetch(holder, *waiting),
                Waiting::Groups => {
                    let settled = self.groups.advance_to(&mut self.world, when);
                    self.settle_groups(settled);
                    self.schedule_groups();
                }
            }
        }
        self.clock.advance_to(at);
        self.outputs_of_the_step()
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

    /// The instant of the clock.
    pub(crate) fn clock_now(&self) -> Instant {
        self.clock.now()
    }

    /// The host of the client of a connection, when the broker heard it open.
    pub(crate) fn host_of(&self, connection: ConnectionNumber) -> Option<ClientHost> {
        self.hosts.get(&connection).copied()
    }

    /// The World changed in a way that others must hear.
    pub(crate) fn world_changed(&mut self) {
        self.changed = true;
    }

    /// The step that runs answers a call that waited.
    pub(crate) fn settle(&mut self, answer: Output) {
        self.settled.push(answer);
    }

    /// The answer of a call, with the truth of `response`.
    pub(crate) fn truth(response: Response) -> BackendAnswer {
        BackendAnswer::Truth(Truth::new(response))
    }

    /// The answer of a call that ends without a response.
    pub(crate) fn failure(unanswered: Unanswered) -> BackendAnswer {
        BackendAnswer::Failed(unanswered.into_failure())
    }

    /// The answers that the step settled, and whether the World changed, as outputs.
    fn outputs_of_the_step(&mut self) -> Outputs {
        let mut outputs = Outputs::none();
        for answer in std::mem::take(&mut self.settled) {
            outputs.push(answer);
        }
        if self.take_changed() {
            outputs.push(Output::WorldChanged);
        }
        outputs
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
    ///
    /// The answer of the request comes first, then the answers of the calls that it ended the wait of.
    fn take(&mut self, request: &BackendRequest) -> Outputs {
        let call = request.call();
        let answer = match self.answering(request.endpoint()) {
            Err(failure) => Some(BackendAnswer::Failed(failure)),
            Ok(Answering::Nobody) => return Outputs::none(),
            Ok(Answering::Node(node)) => {
                let holder = Holder {
                    call,
                    connection: request.connection(),
                };
                match self.answer(node, holder, request.request()) {
                    Ok(Reply::Now(response)) => Some(Self::truth(response)),
                    Ok(Reply::NoResponse) => Some(BackendAnswer::NoResponse),
                    Ok(Reply::Later) => None,
                    Err(unanswered) => Some(Self::failure(unanswered)),
                }
            }
        };
        let mut outputs = Outputs::none();
        if let Some(answer) = answer {
            outputs.push(Output::Answer { call, answer });
        }
        for output in self.outputs_of_the_step() {
            outputs.push(output);
        }
        outputs
    }

    /// The reply of `node` to a request.
    fn answer(&mut self, node: BrokerId, holder: Holder, request: &Request) -> Result<Reply, Unanswered> {
        let api = request.api();
        if api.known() == Some(ApiKey::ApiVersions) {
            let cluster_id = self.world().cluster_id().to_string();
            return apis::api_versions(request, &cluster_id, node).map(Reply::Now);
        }
        match apis::part_of(api) {
            Some(Part::Cluster) => self.answer_about_the_cluster(node, request).map(Reply::Now),
            Some(Part::Log) => self.answer_about_the_log(node, holder, request),
            Some(Part::Groups) => self.answer_about_the_groups(node, holder, request),
            None => Err(Unanswered::closed(format_args!("the broker does not speak {api}"))),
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
