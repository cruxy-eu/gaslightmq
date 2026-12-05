//! The Simulated backend: a broker in the same process, which a task of its own drives, behind the backend contract.
//!
//! One task owns the [`Broker`] state machine. Every request of every session, every incident and every move of the
//! clock reaches the broker as a message to that task, one after the other, so no lock guards the World and no
//! session waits for the Fetch of another one.
//!
//! | Part | Is |
//! |---|---|
//! | [`SimulatedBackend`] | The handle that the engine of the proxy holds: it keeps the backend contract with messages to the task. |
//! | [`BrokerTask`] | The handle that the host holds: it changes the clock, reads the World, hands the task the events of the proxy, and stops the task. |
//! | [`PacedClock`] | The clock of the environment, which the engine reads and the task moves. |
//!
//! The task hands the broker what happened: a request, a call that nobody waits for any more, a connection that
//! opened, with the host of its client, and one that closed. It performs what the broker says should happen: it hands
//! every answer to the call that waits for it, reports the endpoints to the engine, and tells whoever follows the host
//! that the World changed.
//!
//! # A connection opens before its first request
//!
//! The broker hears that a connection opened, with the host of its client, before it takes a request of that
//! connection. The engine says the one with an event and the other with a call, so the two reach the task on two
//! ways:
//!
//! - **The task takes the events that are there before it takes a message.**
//!   A session hands over the event of its opening before its first call, so the event is there when the task holds
//!   a message of that session.
//! - **The task keeps the calls until it follows the proxy.**
//!   An engine hands out its events once it started, and a client may connect a moment before that.
//!   The host hands the task the events together with the sessions that are open by then, and the broker hears those
//!   sessions open before it takes the calls that the task kept.
//!
//! # An incident that a rule fires on a call
//!
//! A rule of the proxy fires an incident on a call, and the engine says so with an event.
//! The task takes that event before its next message too, so the incident is in force before the broker takes the
//! next request, and the task records what the broker applied in the journal of the environment.
//!
//! # The clock
//!
//! The clock of the environment runs at its speed against real time, so a call is timed as it happens and a delay of
//! a lie ends on its own. The broker reads no clock: before the task hands it anything, it moves the broker to where
//! the clock stands, which ends every wait of the broker that is over by then, in the order of their instants.
//! Between two messages, the task sleeps until the next instant that the broker waits for.
//! A step moves the clock and the broker through every instant that the broker waits for up to its end, in order,
//! and the waits of the proxy end as the clock passes them.
//!
//! # The messages to the task have no bound, and need none
//!
//! A message waits only until the task takes it, and the task never waits while it handles one: the broker does no
//! IO. Whoever sends a call, a listener, an incident, a change of the clock or a question about the World waits for
//! the reply, so each of them has one message on its way at most. A call that the engine drops and a connection that
//! closes send one message more, and wait for nothing. The messages on their way are therefore at most two for every
//! call that the sessions have in flight and one for every connection that closes, and the engine holds each of
//! those calls already.
//!
//! # A failure of the task
//!
//! A broker that panics ends its task. Every call that waits then ends as one that the backend has no answer for,
//! and so does every call after it, so the sessions close; every endpoint closes with them.

mod clock;

use std::collections::HashMap;
use std::net::SocketAddr;

use futures::FutureExt;
use gaslightmq_backend::{
    Backend, BackendAnswer, BackendFailure, BackendRequest, Endpoints, IncidentRejection, ListenerRejection,
};
use gaslightmq_broker::{AddressRejection, Broker, BrokerAddress, Input, Output, Outputs};
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Duration, Instant, Speed};
use gaslightmq_clock_waitable::WaitableClock;
use gaslightmq_engine::{EngineEvent, EveryEvent, Journal, OpenSession, SessionEvent};
use gaslightmq_environment::{AdvertisedListeners, EnvironmentName, HostName, Listeners};
use gaslightmq_field::{ConnectionNumber, Endpoint};
use gaslightmq_incident::{ExpandedIncident, Incident, IncidentSupport, Requirements};
use gaslightmq_journal::{Change, ChangeSurface};
use gaslightmq_kernel::{Offset, TopicPartition};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

pub(crate) use self::clock::PacedClock;
use crate::world::ValueFormats;
use crate::{ClockState, HostChange, PreviewedRecord, PreviewedRecords, WorldState};

/// Why a call has no answer once the task of the broker ended.
const STOPPED: &str = "the broker stopped";

/// The backend of a proxy in front of a broker: a handle to the task that drives the broker.
///
/// | The engine | The backend |
/// |---|---|
/// | [Calls](Backend::call) with a request. | Hands it to the task when the call starts, and ends with the answer of the broker under its call ID. A call that the engine drops tells the task, so the broker forgets what it waited for. |
/// | Says that a connection [ended](Backend::close). | Tells the task, so the broker forgets what the calls of the connection waited for. |
/// | Asks for the [endpoints](Backend::endpoints). | Answers with those of the nodes of the World, and again whenever a node goes down or comes back. |
/// | Says where it [listens](Backend::listens) for an endpoint. | Tells the broker the address under which clients reach that listener: the advertised listener of its port, or the advertised host and its port. |
/// | Hands over an [incident](Backend::apply). | Hands it to the broker, which applies it and its consequences to the World in one step. |
#[derive(Debug)]
pub(crate) struct SimulatedBackend {
    task: mpsc::UnboundedSender<Message>,
    endpoints: watch::Receiver<Endpoints>,
    advertised_host: HostName,
    advertised_listeners: AdvertisedListeners,
}

/// The handle of the host to the task of a broker: the clock, the events of the proxy, and the stop.
#[derive(Debug)]
pub(crate) struct BrokerTask {
    task: mpsc::UnboundedSender<Message>,
    running: JoinHandle<()>,
}

/// What the task of a broker takes, one after the other.
#[derive(Debug)]
enum Message {
    /// A call starts: the broker takes its request, and the answer goes to `answer`.
    Call {
        request: BackendRequest,
        answer: oneshot::Sender<BackendAnswer>,
    },
    /// Nobody waits for the call any more.
    Dropped { call: CallId },
    /// A connection of a client ended.
    Closed { connection: ConnectionNumber },
    /// Clients reach the listener of the endpoint at the address.
    Listens {
        endpoint: Endpoint,
        address: BrokerAddress,
        reply: oneshot::Sender<Result<(), AddressRejection>>,
    },
    /// An incident, from a rule or by hand.
    Apply {
        incident: Incident,
        reply: oneshot::Sender<Result<ExpandedIncident, IncidentRejection>>,
    },
    /// The clock runs at the speed from now on.
    SetSpeed {
        speed: Speed,
        reply: oneshot::Sender<ClockState>,
    },
    /// The clock steps forward by the duration, at once.
    Step {
        by: Duration,
        reply: oneshot::Sender<ClockState>,
    },
    /// Someone reads the state of the World.
    World { reply: oneshot::Sender<WorldState> },
    /// Someone reads the records of a partition from an offset on, `count` of them at most.
    Records {
        partition: TopicPartition,
        offset: Offset,
        count: usize,
        reply: oneshot::Sender<Option<PreviewedRecords>>,
    },
    /// The proxy in front of the broker started: its events from now on, the sessions that are open by now, and the
    /// journal of its environment.
    Follow {
        events: EveryEvent,
        open: Vec<OpenSession>,
        journal: Journal,
    },
    /// The proxy stopped, and the broker stops with it.
    Stop,
}

/// Starts the task that drives `broker` on `clock`, on the runtime of the caller, and returns the backend that the
/// engine of the proxy holds, and the handle of the host.
///
/// The backend sends clients to the advertised host of `listeners`, or to the advertised listener of the port of a
/// listener. The task tells `changes` when the World of `environment` changed, and decodes the values of the records
/// that someone reads with `formats`.
pub(crate) fn start(
    broker: Broker,
    clock: PacedClock,
    listeners: &Listeners,
    environment: EnvironmentName,
    changes: broadcast::Sender<HostChange>,
    formats: ValueFormats,
) -> (SimulatedBackend, BrokerTask) {
    let (task, messages) = mpsc::unbounded_channel();
    let (endpoints, known) = watch::channel(broker.endpoints().clone());
    let driving = Driving {
        broker,
        clock,
        answers: HashMap::new(),
        endpoints,
        environment,
        changes,
        formats,
        journal: None,
    };
    let running = tokio::spawn(driving.run(messages));
    let backend = SimulatedBackend {
        task: task.clone(),
        endpoints: known,
        advertised_host: listeners.advertised_host().clone(),
        advertised_listeners: listeners.advertised_listeners().clone(),
    };
    (backend, BrokerTask { task, running })
}

impl SimulatedBackend {
    /// The address under which clients reach a listener on `address`: the advertised listener of its port, or the
    /// advertised host and its port.
    fn advertised(&self, endpoint: Endpoint, address: SocketAddr) -> Result<BrokerAddress, ListenerRejection> {
        let advertised = match self.advertised_listeners.of_port(address.port()) {
            Some(listener) => BrokerAddress::new(listener.host().as_str(), listener.port()),
            None => BrokerAddress::new(self.advertised_host.as_str(), address.port()),
        };
        advertised.map_err(|error| ListenerRejection::Unadvertisable {
            endpoint,
            address,
            reason: error.to_string(),
        })
    }
}

impl Backend for SimulatedBackend {
    /// Hands the request to the broker, and answers with what the broker answers under its call ID.
    ///
    /// | What happens | The answer |
    /// |---|---|
    /// | The broker answers, now or when a wait ends. | Its answer: the truth, no response for a Produce with `acks=0`, or a failure for a request that the broker does not speak. |
    /// | The node of the endpoint is unresponsive. | None. The call waits until the engine drops it. |
    /// | The task of the broker ended. | [`BackendFailure::ConnectionLost`]. |
    async fn call(&self, request: BackendRequest) -> BackendAnswer {
        let call = request.call();
        let (answer, answered) = oneshot::channel();
        if self.task.send(Message::Call { request, answer }).is_err() {
            return stopped();
        }
        // The engine drops a call that nobody waits for: the broker then forgets what it waited for.
        let mut waiting = Waiting {
            call: Some(call),
            task: &self.task,
        };
        let answer = answered.await;
        waiting.call = None;
        answer.unwrap_or_else(|_| stopped())
    }

    async fn close(&self, connection: ConnectionNumber) {
        // A task that ended holds nothing of the connection.
        let _ = self.task.send(Message::Closed { connection });
    }

    async fn endpoints(&self, known: &Endpoints) -> Endpoints {
        let mut endpoints = self.endpoints.clone();
        let changed = endpoints
            .wait_for(|endpoints| endpoints != known)
            .await
            .map(|now| now.clone());
        if let Ok(endpoints) = changed {
            return endpoints;
        }
        // The task ended: every endpoint closes, once.
        let open: Vec<Endpoint> = known.iter().collect();
        if open.is_empty() {
            std::future::pending::<()>().await;
        }
        let mut closed = known.clone();
        for endpoint in open {
            closed.close(endpoint);
        }
        closed
    }

    /// Tells the broker that clients reach the listener of `endpoint` under the advertised listener of the port of
    /// `address`, or under the advertised host and that port.
    ///
    /// # Errors
    ///
    /// [`ListenerRejection::Unadvertisable`] when that is no address a client connects to, such as port 0, or when
    /// another node of the broker is reached there.
    async fn listens(&self, endpoint: Endpoint, address: SocketAddr) -> Result<(), ListenerRejection> {
        let advertised = self.advertised(endpoint, address)?;
        let (reply, replied) = oneshot::channel();
        let message = Message::Listens {
            endpoint,
            address: advertised,
            reply,
        };
        let unadvertisable = |reason: String| ListenerRejection::Unadvertisable {
            endpoint,
            address,
            reason,
        };
        if self.task.send(message).is_err() {
            return Err(unadvertisable(STOPPED.to_owned()));
        }
        match replied.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(rejection)) => Err(unadvertisable(rejection.reason)),
            Err(_) => Err(unadvertisable(STOPPED.to_owned())),
        }
    }

    /// Every incident but "producer fenced", which arrives with transactions.
    fn incident_support(&self) -> IncidentSupport {
        Broker::incident_support()
    }

    /// Hands the incident to the broker, which expands it with the topology of its World and applies the whole.
    ///
    /// # Errors
    ///
    /// - [`IncidentRejection::Unsupported`] for an incident that the broker cannot apply yet, or one with such a
    ///   consequence.
    /// - [`IncidentRejection::Impossible`] for an incident that cannot happen in the World as it is, and for every
    ///   incident once the task of the broker ended.
    async fn apply(&self, incident: Incident) -> Result<ExpandedIncident, IncidentRejection> {
        let kind = incident.kind();
        let (reply, replied) = oneshot::channel();
        let stopped = || IncidentRejection::Impossible {
            incident: kind,
            reason: STOPPED.to_owned(),
        };
        if self.task.send(Message::Apply { incident, reply }).is_err() {
            return Err(stopped());
        }
        replied.await.unwrap_or_else(|_| Err(stopped()))
    }
}

/// The answer of a call once the task of the broker ended.
fn stopped() -> BackendAnswer {
    BackendAnswer::Failed(BackendFailure::ConnectionLost {
        reason: STOPPED.to_owned(),
    })
}

/// A call that waits for its answer, until it has it. Dropping it before tells the task that nobody waits any more.
struct Waiting<'a> {
    call: Option<CallId>,
    task: &'a mpsc::UnboundedSender<Message>,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(call) = self.call {
            // A task that ended waits for nothing.
            let _ = self.task.send(Message::Dropped { call });
        }
    }
}

impl BrokerTask {
    /// The clock runs `speed` times real time from now on, and this is where it stands then.
    /// `None` when the task ended.
    ///
    /// The task takes the change at once, and the future waits for its answer without the handle.
    pub(crate) fn set_speed(&self, speed: Speed) -> impl Future<Output = Option<ClockState>> + use<> {
        self.ask(move |reply| Message::SetSpeed { speed, reply })
    }

    /// Steps the clock forward by `by`, through every instant that something waits for, and returns where it stands
    /// then. `None` when the task ended.
    ///
    /// The task takes the step at once, and the future waits for its answer without the handle.
    pub(crate) fn step(&self, by: Duration) -> impl Future<Output = Option<ClockState>> + use<> {
        self.ask(move |reply| Message::Step { by, reply })
    }

    /// The state of the World at the instant of the clock, or `None` when the task ended.
    ///
    /// The task takes the question at once, and the future waits for its answer without the handle.
    pub(crate) fn world(&self) -> impl Future<Output = Option<WorldState>> + use<> {
        self.ask(|reply| Message::World { reply })
    }

    /// The records of `partition` from `offset` on, `count` of them at most, with where its log starts and ends.
    /// The inner `None` says that the World has no such partition, and the outer one that the task ended.
    ///
    /// The task takes the question at once, and the future waits for its answer without the handle.
    pub(crate) fn records(
        &self,
        partition: TopicPartition,
        offset: Offset,
        count: usize,
    ) -> impl Future<Output = Option<Option<PreviewedRecords>>> + use<> {
        self.ask(move |reply| Message::Records {
            partition,
            offset,
            count,
            reply,
        })
    }

    /// The task follows the proxy in front of the broker from now on: `events` are its events from here on, and
    /// `open` the sessions that are open at this moment. The broker hears each of those open, and every session
    /// after them, with the host of its client, and then takes the calls that the task kept until now.
    /// The task applies every incident that a rule of the proxy fires on a call, and records it in `journal`.
    ///
    /// Whoever calls this takes `events` first and `open` after it, so no session is in neither.
    pub(crate) fn follow(&self, events: EveryEvent, open: Vec<OpenSession>, journal: Journal) {
        // A task that ended follows nothing.
        let _ = self.task.send(Message::Follow { events, open, journal });
    }

    /// Stops the task, once the proxy in front of it stopped, and waits until it has. The World goes with it.
    pub(crate) async fn stop(self) {
        let _ = self.task.send(Message::Stop);
        // A task that panicked has stopped too.
        let _ = self.running.await;
    }

    /// Sends the task the message that `question` makes around the way back, and returns the wait for its reply:
    /// `None` when the task ended.
    fn ask<T, Q>(&self, question: Q) -> impl Future<Output = Option<T>> + use<T, Q>
    where
        Q: FnOnce(oneshot::Sender<T>) -> Message,
    {
        let (reply, replied) = oneshot::channel();
        let sent = self.task.send(question(reply));
        async move {
            sent.ok()?;
            replied.await.ok()
        }
    }
}

/// The task that drives one broker: the broker, the clock it moves, and the calls that wait for their answers.
struct Driving {
    broker: Broker,
    clock: PacedClock,
    answers: HashMap<CallId, oneshot::Sender<BackendAnswer>>,
    endpoints: watch::Sender<Endpoints>,
    environment: EnvironmentName,
    changes: broadcast::Sender<HostChange>,
    /// How the values of the records of the World decode, for whoever reads them.
    formats: ValueFormats,
    /// The journal of the environment, from the moment the task follows the proxy.
    journal: Option<Journal>,
}

impl Driving {
    /// Takes the messages and the events, and wakes the broker at the instants it waits for, until someone stops it
    /// or every handle is gone.
    async fn run(mut self, mut messages: mpsc::UnboundedReceiver<Message>) {
        let Some((mut events, kept)) = self.take_until_followed(&mut messages).await else {
            return;
        };
        for message in kept {
            self.hear(&mut events);
            self.take(message);
        }
        loop {
            let waits_until = self.broker.waits_until();
            tokio::select! {
                biased;
                event = next_event(&mut events) => match event {
                    Some(event) => self.happened(event),
                    None => events = None,
                },
                message = messages.recv() => match message {
                    Some(Message::Stop) | None => return,
                    Some(message) => {
                        // A session says that it opened before it hands over its first call.
                        self.hear(&mut events);
                        self.take(message);
                    }
                },
                () = wait_until(&self.clock, waits_until) => self.catch_up(),
            }
        }
    }

    /// Takes the messages of a proxy that starts, until the task follows the events of that proxy: it answers where
    /// the proxy listens, and keeps what the first sessions send.
    ///
    /// It returns the events, and the messages that it kept, in their order, once the broker heard every session
    /// open that is open by then. `None` when someone stopped the task before, or every handle is gone.
    async fn take_until_followed(
        &mut self,
        messages: &mut mpsc::UnboundedReceiver<Message>,
    ) -> Option<(Option<EveryEvent>, Vec<Message>)> {
        let mut kept = Vec::new();
        loop {
            match messages.recv().await? {
                Message::Follow { events, open, journal } => {
                    self.journal = Some(journal);
                    for session in &open {
                        self.opened(session);
                    }
                    return Some((Some(events), kept));
                }
                Message::Stop => return None,
                of_a_session @ (Message::Call { .. } | Message::Dropped { .. } | Message::Closed { .. }) => {
                    kept.push(of_a_session);
                }
                message => self.take(message),
            }
        }
    }

    /// Takes every event of the proxy that is there at this moment.
    fn hear(&mut self, events: &mut Option<EveryEvent>) {
        while let Some(following) = events {
            match following.next().now_or_never() {
                Some(Some(event)) => self.happened(event),
                // The proxy stopped, and every event of it is taken.
                Some(None) => *events = None,
                None => return,
            }
        }
    }

    /// Hands the broker the start or the end of a session, and an incident that a rule fired on a call.
    fn happened(&mut self, event: EngineEvent) {
        match event {
            EngineEvent::Session(SessionEvent::Opened(session)) => self.opened(&session),
            // A session that never forwarded a request does not reach the backend when it ends.
            EngineEvent::Session(SessionEvent::Closed { connection, .. }) => {
                self.handle(Input::ConnectionClosed { connection });
            }
            EngineEvent::IncidentFired(incident) => self.fired(incident),
            _ => {}
        }
    }

    /// Applies an incident that a rule fired on a call, before the broker takes the next request.
    ///
    /// The journal records what the broker applied with the surface `step` and without a revision: a rule fired,
    /// and no request asked for the incident. A rejected incident changed nothing, and the log says why.
    fn fired(&mut self, incident: Incident) {
        match self.apply(incident) {
            Ok(applied) => {
                if let Some(journal) = &self.journal {
                    journal.record(Change::IncidentApplied { incident: applied }, ChangeSurface::Step, None);
                }
            }
            Err(rejection) => tracing::warn!(
                "environment {:?}: an incident that a rule fired changed nothing: {rejection}",
                self.environment.as_str()
            ),
        }
    }

    /// Applies an incident with its consequences at the instant of the clock, and does what follows.
    fn apply(&mut self, incident: Incident) -> Result<ExpandedIncident, IncidentRejection> {
        Broker::incident_support().check(&Requirements::from(&incident))?;
        self.catch_up();
        let (applied, outputs) = self.broker.apply(incident)?;
        self.perform(outputs);
        Ok(applied)
    }

    /// The records of a partition from an offset on, each with its value decoded where its topic says how.
    /// `None` when the World has no such partition.
    fn records(&mut self, partition: &TopicPartition, offset: Offset, count: usize) -> Option<PreviewedRecords> {
        self.catch_up();
        let read = self.broker.records(partition, offset, count)?;
        let world = self.broker.world();
        let log = world.partition(partition)?.log();
        let records = read.into_iter().map(|found| PreviewedRecord {
            decoded: found
                .record
                .value
                .as_deref()
                .and_then(|value| self.formats.decode(world, partition.topic(), value)),
            record: found.record,
            made_up: found.made_up,
        });
        Some(PreviewedRecords {
            log_start: log.log_start(),
            end: log.high_watermark(),
            records: records.collect(),
        })
    }

    /// The broker hears that a session opened, with the host of its client.
    fn opened(&mut self, session: &OpenSession) {
        self.handle(Input::ConnectionOpened {
            connection: session.connection(),
            host: session.address().host(),
        });
    }

    /// Hands the broker what happened, at the instant of the clock, and does what follows.
    fn handle(&mut self, input: Input) {
        self.catch_up();
        let outputs = self.broker.handle(input);
        self.perform(outputs);
    }

    fn take(&mut self, message: Message) {
        match message {
            Message::Call { request, answer } => {
                // A call that the engine dropped before the task took it never reaches the broker.
                if !answer.is_closed() {
                    self.answers.insert(request.call(), answer);
                    self.handle(Input::Request(request));
                }
            }
            Message::Dropped { call } => {
                self.answers.remove(&call);
                self.handle(Input::CallDropped { call });
            }
            Message::Closed { connection } => self.handle(Input::ConnectionClosed { connection }),
            Message::Listens {
                endpoint,
                address,
                reply,
            } => {
                let _ = reply.send(self.broker.listens(endpoint, address));
            }
            Message::Apply { incident, reply } => {
                let _ = reply.send(self.apply(incident));
            }
            Message::SetSpeed { speed, reply } => {
                self.clock.set_speed(speed);
                // The clock ran on while it took the change, and the broker stands where the clock stands then.
                self.catch_up();
                self.broker.set_speed(speed);
                let _ = reply.send(self.clock_state());
            }
            Message::Step { by, reply } => {
                self.step(by);
                let _ = reply.send(self.clock_state());
            }
            Message::World { reply } => {
                self.catch_up();
                let state = WorldState {
                    definition: self.formats.definition().cloned(),
                    world: self.broker.world_now().clone(),
                    clock: self.clock_state(),
                };
                let _ = reply.send(state);
            }
            Message::Records {
                partition,
                offset,
                count,
                reply,
            } => {
                let _ = reply.send(self.records(&partition, offset, count));
            }
            // The task follows one proxy, from its start on, and the loop takes the stop itself.
            Message::Follow { .. } | Message::Stop => {}
        }
    }

    /// Moves the clock and the broker forward by `by`, through every instant up to there that the broker waits for,
    /// in the order of those instants. The waits of the proxy end as the clock passes them.
    fn step(&mut self, by: Duration) {
        let to = self.clock.now().checked_add(by).unwrap_or(Instant::MAX);
        while let Some(at) = self.broker.waits_until().filter(|at| *at <= to) {
            self.clock.advance_to(at);
            let outputs = self.broker.advance_to(at);
            self.perform(outputs);
        }
        self.clock.advance_to(to);
        let outputs = self.broker.advance_to(to);
        self.perform(outputs);
    }

    /// Moves the broker to where the clock stands, which ends every wait that is over by then.
    fn catch_up(&mut self) {
        let outputs = self.broker.advance_to(self.clock.now());
        self.perform(outputs);
    }

    /// Does what the broker says should happen.
    fn perform(&mut self, outputs: Outputs) {
        for output in outputs {
            match output {
                Output::Answer { call, answer } => {
                    // A call that nobody waits for any more gets no answer.
                    if let Some(waiting) = self.answers.remove(&call) {
                        let _ = waiting.send(answer);
                    }
                }
                Output::EndpointsChanged(endpoints) => {
                    self.endpoints.send_replace(endpoints);
                }
                Output::WorldChanged => {
                    // A change that nobody follows is gone.
                    let _ = self.changes.send(HostChange::WorldChanged {
                        environment: self.environment.clone(),
                    });
                }
            }
        }
    }

    /// Where the clock of the broker stands, and how fast it runs.
    fn clock_state(&self) -> ClockState {
        ClockState {
            now: self.broker.now_utc(),
            at: self.broker.clock().now(),
            speed: self.clock.speed(),
        }
    }
}

/// The next event of the proxy, or `None` once the proxy stopped. Waits forever once the task follows no proxy.
async fn next_event(events: &mut Option<EveryEvent>) -> Option<EngineEvent> {
    match events {
        Some(events) => events.next().await,
        None => std::future::pending().await,
    }
}

/// Waits until the clock reaches `at`. Waits forever when the broker waits for no instant.
async fn wait_until(clock: &PacedClock, at: Option<Instant>) {
    match at {
        Some(at) => clock.until(at).await,
        None => std::future::pending().await,
    }
}
