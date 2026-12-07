//! What the UI knows and decides of the brokers of the environment shown: the nodes of its World, or the brokers of
//! the real cluster. The last column of the Clients board and the left pane of the World view show them.
//!
//! In front of a broker, the state of a broker is a switch, and a switch is an incident by hand. In front of a real
//! cluster there is no switch: incidents need a broker. Nothing undoes a switch, and the opposite switch is the way
//! back.

use std::collections::BTreeSet;

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::{IncidentDefinition, IncidentKind};
use gaslightmq_control_api::kernel::BrokerId;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Action, ActionRef, Preset, Rule};

use crate::world::has_world;

/// Which backends this tab reads again with [`GetBackend`]: those of the environments whose World changed since the
/// tab held their backend.
///
/// The snapshot and the start of an environment bring its backend, with its brokers. No message of the live stream
/// carries the state of a broker: a [`WorldChanged`](StreamMessage::WorldChanged) says that something changed, such
/// as a broker that went down, and the tab asks for the backend of the environment it shows.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::brokers::Backends;
///
/// let orders: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let mut backends = Backends::default();
/// assert_eq!(backends.to_read(&orders), None, "the snapshot brought the backend");
///
/// backends.apply(&StreamMessage::WorldChanged { environment: orders.clone() });
/// assert_eq!(backends.to_read(&orders), Some(GetBackend { environment: orders.clone() }));
/// assert_eq!(backends.to_read(&orders), None, "once only, until the answer comes");
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Backends {
    /// The environments whose World changed since the tab held their backend.
    changed: BTreeSet<EnvironmentName>,
    /// The environment whose backend the tab asked for, until the answer comes.
    asked: Option<EnvironmentName>,
    /// The environment whose last query failed, and why, until one answers.
    failure: Option<(EnvironmentName, String)>,
}

impl Backends {
    /// The query that reads the backend of `environment`, when the tab needs it: its World changed since the tab
    /// held its backend. The tab sends it, and no other until it [read](Self::read) the answer or
    /// [did not](Self::not_read).
    pub fn to_read(&mut self, environment: &EnvironmentName) -> Option<GetBackend> {
        if !self.wants_reading(environment) {
            return None;
        }
        self.changed.remove(environment);
        self.asked = Some(environment.clone());
        Some(GetBackend {
            environment: environment.clone(),
        })
    }

    /// Whether the tab needs to read the backend of `environment`: [`to_read`](Self::to_read) has a query.
    pub fn wants_reading(&self, environment: &EnvironmentName) -> bool {
        self.asked.is_none() && self.changed.contains(environment)
    }

    /// The control plane answered with the backend of `environment`, and whoever holds the process took it in.
    pub fn read(&mut self, environment: &EnvironmentName) {
        if self.asked.as_ref() == Some(environment) {
            self.asked = None;
        }
        if self.failure.as_ref().is_some_and(|(failed, _)| failed == environment) {
            self.failure = None;
        }
    }

    /// The query of the backend of `environment` failed. `reason` says why. The tab keeps the backend that it held,
    /// and reads again when the World changes again.
    pub fn not_read(&mut self, environment: &EnvironmentName, reason: String) {
        if self.asked.as_ref() == Some(environment) {
            self.asked = None;
        }
        self.failure = Some((environment.clone(), reason));
    }

    /// Why the last query of the backend of `environment` failed, until one answers.
    pub fn read_failure(&self, environment: &EnvironmentName) -> Option<&str> {
        self.failure
            .as_ref()
            .filter(|(failed, _)| failed == environment)
            .map(|(_, reason)| reason.as_str())
    }

    /// Follows one message of the live stream: a [`WorldChanged`](StreamMessage::WorldChanged) makes the backend of
    /// its environment old. A snapshot, and an environment that starts, bring the backend as it is, and one that
    /// stops has none. An answer that is still out may be older than what they brought, so the tab asks once more
    /// after it.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(_) => {
                self.changed.clear();
                self.failure = None;
                self.changed.extend(self.asked.clone());
            }
            StreamMessage::WorldChanged { environment } => {
                self.changed.insert(environment.clone());
            }
            StreamMessage::EnvironmentStarted { environment } => self.fresh(&environment.environment),
            StreamMessage::EnvironmentStopped { environment } => self.fresh(environment),
            _ => {}
        }
    }

    /// The live stream brought the backend of `environment` as it is, or said that it is gone.
    fn fresh(&mut self, environment: &EnvironmentName) {
        self.changed.remove(environment);
        if self.failure.as_ref().is_some_and(|(failed, _)| failed == environment) {
            self.failure = None;
        }
        if self.asked.as_ref() == Some(environment) {
            self.changed.insert(environment.clone());
        }
    }
}

/// The brokers of one environment, as the Clients board and the World view show them, with the rules that fire an
/// incident.
///
/// ```
/// use std::collections::BTreeMap;
///
/// use gaslightmq_control_api::incident::{IncidentKind, IncidentSupport};
/// use gaslightmq_control_api::kernel::BrokerId;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::brokers::BrokerColumn;
///
/// let node = BrokerStatus {
///     broker: BrokerId::from(2_u16),
///     state: BrokerState::Live,
///     listener: Some("127.0.0.1:9094".parse().expect("an address")),
///     address: None,
/// };
/// let backend = BackendStatus {
///     kind: BackendKind::Simulated,
///     endpoints: BTreeMap::new(),
///     brokers: vec![node],
///     incidents: IncidentSupport::none().applies(IncidentKind::ALL),
/// };
///
/// let column = BrokerColumn::new(&backend, &[], None, Vec::new());
/// let broker = &column.brokers()[0];
/// assert!(broker.offers(BrokerState::Down), "in front of a broker, the state is a switch");
/// assert!(!broker.offers(BrokerState::Live), "the broker is live already");
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerColumn {
    brokers: Vec<ShownBroker>,
    /// Whether a broker stands behind the proxy: the brokers are the nodes of its World.
    of_a_world: bool,
    /// The rules of the environment that fire an incident.
    rules: Vec<RuleStatus>,
}

impl BrokerColumn {
    /// The brokers of `backend`, in the order of their IDs, each with the connections of `sessions`, the open
    /// sessions of the environment, that go to it, and with the partitions that it leads in `world`, once the tab
    /// read the World. `incident_rules` are the rules of the environment that fire an incident: those
    /// [of the cluster](BoardRules::of_the_cluster).
    pub fn new(
        backend: &BackendStatus,
        sessions: &[SessionStatus],
        world: Option<&WorldState>,
        incident_rules: Vec<RuleStatus>,
    ) -> Self {
        let of_a_world = has_world(backend);
        let brokers = backend
            .brokers
            .iter()
            .map(|status| {
                let endpoint = Endpoint::Broker(status.broker);
                let switches = if of_a_world {
                    BrokerSwitch::ALL
                        .into_iter()
                        .filter(|switch| backend.incidents.support(switch.incident()).is_supported())
                        .collect()
                } else {
                    Vec::new()
                };
                ShownBroker {
                    status: status.clone(),
                    connections: sessions.iter().filter(|session| session.endpoint == endpoint).count(),
                    leads: world.map(|world| led_by(world, status.broker)),
                    switches,
                }
            })
            .collect();
        Self {
            brokers,
            of_a_world,
            rules: incident_rules,
        }
    }

    /// The brokers, in the order of their IDs.
    pub fn brokers(&self) -> &[ShownBroker] {
        &self.brokers
    }

    /// Whether the brokers are the nodes of a World, whose state is a switch. In front of a real cluster the column
    /// shows the brokers as they are, and offers nothing that would change them.
    pub const fn of_a_world(&self) -> bool {
        self.of_a_world
    }

    /// The rules that fire an incident, which stand in this column: an incident is about the cluster, and about no
    /// client. The column has none in front of a real cluster, where incidents need a broker.
    pub fn rules(&self) -> &[RuleStatus] {
        if self.of_a_world { &self.rules } else { &[] }
    }

    /// How many rules of the environment fire an incident and stand in no column, because the environment has no
    /// broker: the Rules view has them.
    pub fn rules_without_a_broker(&self) -> usize {
        if self.of_a_world { 0 } else { self.rules.len() }
    }
}

/// One broker of an environment: its ID, the address of its listener, its state, how many client connections go to
/// it, and, for a node of a World, how many partitions it leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownBroker {
    status: BrokerStatus,
    connections: usize,
    leads: Option<usize>,
    /// The switches that the backend of the environment applies.
    switches: Vec<BrokerSwitch>,
}

impl ShownBroker {
    /// The broker as the backend says it is: its ID, its state, the address of its listener, and its address in the
    /// real cluster when it has one.
    pub const fn status(&self) -> &BrokerStatus {
        &self.status
    }

    /// How many client connections go to the broker.
    pub const fn connections(&self) -> usize {
        self.connections
    }

    /// How many partitions the broker leads. `None` in front of a real cluster, and until the tab read the World.
    pub const fn leads(&self) -> Option<usize> {
        self.leads
    }

    /// Whether someone can switch the broker to `state`: the broker is a node of a World, the backend applies the
    /// incident of that switch, and the broker is not in that state already.
    pub fn offers(&self, state: BrokerState) -> bool {
        self.status.state != state && self.switches.contains(&BrokerSwitch::to(state))
    }

    /// The incident that switches the broker of `environment` to `state`, by hand: *Down* applies "broker goes
    /// down", *Unresponsive* "broker goes unresponsive", and *Live* "broker comes back". `failover` says whether
    /// going down moves leaders and coordinators. `None` when the broker [offers](Self::offers) no such switch.
    pub fn switch(&self, environment: &EnvironmentName, state: BrokerState, failover: bool) -> Option<ApplyIncident> {
        if !self.offers(state) {
            return None;
        }
        let broker = Some(self.status.broker);
        let incident = match BrokerSwitch::to(state) {
            BrokerSwitch::Down => IncidentDefinition::BrokerGoesDown { broker, failover },
            BrokerSwitch::Unresponsive => IncidentDefinition::BrokerGoesUnresponsive { broker },
            BrokerSwitch::Live => IncidentDefinition::BrokerComesBack { broker },
        };
        Some(ApplyIncident {
            environment: environment.clone(),
            incident,
        })
    }
}

/// A switch of the state of a broker, which is an incident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BrokerSwitch {
    /// To live: "broker comes back".
    Live,
    /// To unresponsive: "broker goes unresponsive".
    Unresponsive,
    /// To down: "broker goes down".
    Down,
}

impl BrokerSwitch {
    /// Every switch.
    const ALL: [BrokerSwitch; 3] = [BrokerSwitch::Live, BrokerSwitch::Unresponsive, BrokerSwitch::Down];

    /// The switch that leaves a broker in `state`.
    const fn to(state: BrokerState) -> Self {
        match state {
            BrokerState::Live => BrokerSwitch::Live,
            BrokerState::Unresponsive => BrokerSwitch::Unresponsive,
            BrokerState::Down => BrokerSwitch::Down,
        }
    }

    /// The incident that the switch applies.
    const fn incident(self) -> IncidentKind {
        match self {
            BrokerSwitch::Live => IncidentKind::BrokerComesBack,
            BrokerSwitch::Unresponsive => IncidentKind::BrokerGoesUnresponsive,
            BrokerSwitch::Down => IncidentKind::BrokerGoesDown,
        }
    }
}

/// How many partitions of `world` the broker `broker` leads.
fn led_by(world: &WorldState, broker: BrokerId) -> usize {
    world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .filter(|partition| partition.leader == Some(broker))
        .count()
}

/// The rules of an environment, as the Clients board places them: the rules that are about clients, which stand in
/// the column of their scope, and the rules that fire an incident, which stand with the brokers.
///
/// A rule fires an incident when its action is one, or names a preset of the workspace that is one. An incident is
/// about the cluster and about no client, so such a rule stands with the brokers whatever its scope.
///
/// ```
/// use gaslightmq_control_api::incident::IncidentDefinition;
/// use gaslightmq_control_api::kernel::BrokerId;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::{Action, Rule, RuleState};
/// use gaslightmq_control_api::selector::SelectorName;
/// use gaslightmq_ui::brokers::BoardRules;
///
/// let goes_down = Action::Incident(IncidentDefinition::BrokerGoesDown {
///     broker: Some(BrokerId::from(2_u16)),
///     failover: false,
/// });
/// let rule = Rule::new(
///     "break-broker-2".parse().expect("a rule name"),
///     "order-producers".parse::<SelectorName>().expect("a selector name"),
///     goes_down,
/// );
/// let status = RuleStatus { rule, live: true, state: RuleState::Armed, revision: Revision::new(7) };
///
/// let rules = BoardRules::new(std::slice::from_ref(&status), &[]);
/// assert_eq!(rules.of_the_cluster(), [status]);
/// assert_eq!(rules.of_clients(), []);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BoardRules {
    of_clients: Vec<RuleStatus>,
    of_the_cluster: Vec<RuleStatus>,
}

impl BoardRules {
    /// `rules`, the rules of an environment, apart, with `presets`, the presets of the workspace, to say what a
    /// rule that names one fires. A rule whose preset the workspace does not have counts as a rule about clients:
    /// nobody knows what it fires.
    pub fn new(rules: &[RuleStatus], presets: &[Preset]) -> Self {
        let (of_the_cluster, of_clients) = rules
            .iter()
            .cloned()
            .partition(|status| fires_incident(&status.rule, presets));
        Self {
            of_clients,
            of_the_cluster,
        }
    }

    /// The rules that are about clients, in the order the environment holds them: the columns of the scopes take
    /// them.
    pub fn of_clients(&self) -> &[RuleStatus] {
        &self.of_clients
    }

    /// The rules that fire an incident, in the order the environment holds them: the column of the brokers takes
    /// them.
    pub fn of_the_cluster(&self) -> &[RuleStatus] {
        &self.of_the_cluster
    }
}

/// Whether `rule` fires an incident: its action is one, or names a preset of `presets` that is one.
fn fires_incident(rule: &Rule, presets: &[Preset]) -> bool {
    let action = match rule.action() {
        ActionRef::Inline(action) => Some(action),
        ActionRef::Preset(name) => presets.iter().find(|preset| preset.name() == name).map(Preset::action),
    };
    matches!(action, Some(Action::Incident(_)))
}
