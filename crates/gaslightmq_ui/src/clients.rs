//! What the Clients view knows and decides: the clients of the environment shown as this tab listed them, the board
//! with one column per scope, and the operation that a drop of a rule on another column sends. It also gives each
//! client the colour it shows in.

use std::collections::{BTreeMap, BTreeSet};

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::{ClientHost, ClientSoftware, ConnectionNumber, Endpoint, Field, FieldValue};
use gaslightmq_control_api::kernel::{ApiKey, ClientId, TopicName};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::RuleName;
use gaslightmq_control_api::selector::{Condition, Scope};

use crate::rules::{RuleOperation, update};

/// The clients of one environment, as this tab listed them last with [`ListClients`].
///
/// Nothing about a client is a change, so no message of the live stream carries one. The list is old when a session
/// of the environment opens, is identified or closes, and with every [`Stats`] of the environment: the tab lists
/// again. A snapshot may follow what the tab missed, and lists again too. The tab lists the clients of the
/// environment it shows: another environment starts from an empty list.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::clients::ClientList;
///
/// let orders: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let mut clients = ClientList::default();
/// assert_eq!(clients.to_list(&orders), Some(ListClients { environment: orders.clone() }));
/// assert_eq!(clients.to_list(&orders), None, "once only, until the answer comes");
///
/// clients.listed(&orders, Vec::new());
/// assert!(!clients.wants_listing(&orders));
/// clients.apply(&StreamMessage::Stats { environment: orders.clone(), stats: Stats::default() });
/// assert!(clients.wants_listing(&orders), "every stats makes the list old");
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ClientList {
    /// The run of the process that the clients belong to, once a snapshot named it.
    run: Option<RunId>,
    /// The environment whose clients the tab lists, once it listed one.
    environment: Option<EnvironmentName>,
    listing: Listing,
    clients: Vec<ClientStatus>,
}

impl ClientList {
    /// The query that lists the clients of `environment`, when the tab needs it: it never listed them, the list is
    /// old, or it held the clients of another environment. The tab sends it, and nothing more until it
    /// [listed](Self::listed) the answer or [did not](Self::not_listed).
    pub fn to_list(&mut self, environment: &EnvironmentName) -> Option<ListClients> {
        self.hold(environment);
        self.listing = match self.listing {
            Listing::Unlisted => Listing::Asked,
            Listing::Behind => Listing::AskedBehind,
            Listing::Asked | Listing::AskedBehind | Listing::Listed | Listing::Failed { .. } => return None,
        };
        Some(ListClients {
            environment: environment.clone(),
        })
    }

    /// Whether the tab needs to list the clients of `environment`: [`to_list`](Self::to_list) has a query.
    pub fn wants_listing(&self, environment: &EnvironmentName) -> bool {
        self.environment.as_ref() != Some(environment) || matches!(self.listing, Listing::Unlisted | Listing::Behind)
    }

    /// The control plane listed `clients` of `environment`. An answer about an environment that the tab no longer
    /// lists changes nothing.
    pub fn listed(&mut self, environment: &EnvironmentName, clients: Vec<ClientStatus>) {
        if self.environment.as_ref() != Some(environment) {
            return;
        }
        self.clients = clients;
        self.listing = match self.listing {
            // A session came or went while the query was out: the answer may miss it.
            Listing::AskedBehind | Listing::Behind => Listing::Behind,
            _ => Listing::Listed,
        };
    }

    /// The list of `environment` failed. `reason` says why. The tab keeps the clients it listed before, and lists
    /// again when the list is old.
    pub fn not_listed(&mut self, environment: &EnvironmentName, reason: String) {
        if self.environment.as_ref() == Some(environment) {
            self.listing = Listing::Failed { reason };
        }
    }

    /// Why the last list of `environment` failed, until the tab lists again.
    pub fn list_failure(&self, environment: &EnvironmentName) -> Option<&str> {
        match &self.listing {
            Listing::Failed { reason } if self.environment.as_ref() == Some(environment) => Some(reason),
            _ => None,
        }
    }

    /// Whether the tab listed the clients of `environment` once at least.
    pub fn is_listed(&self, environment: &EnvironmentName) -> bool {
        self.environment.as_ref() == Some(environment) && !matches!(self.listing, Listing::Unlisted | Listing::Asked)
    }

    /// The clients of `environment`, as the control plane listed them last. Empty for an environment that the tab
    /// does not list.
    pub fn clients(&self, environment: &EnvironmentName) -> &[ClientStatus] {
        if self.environment.as_ref() == Some(environment) {
            &self.clients
        } else {
            &[]
        }
    }

    /// Follows one message of the live stream: a session of the environment that opens, is identified or closes, and
    /// every statistics of it, make the list old. A snapshot makes it old too, and a snapshot of another run, or an
    /// environment that stops, leaves no client.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(state) => {
                if self.run.is_some_and(|run| run != state.run) {
                    self.clients.clear();
                }
                self.run = Some(state.run);
                self.behind();
            }
            StreamMessage::SessionOpened { environment, .. }
            | StreamMessage::SessionIdentified { environment, .. }
            | StreamMessage::SessionClosed { environment, .. }
            | StreamMessage::Stats { environment, .. }
                if self.environment.as_ref() == Some(environment) =>
            {
                self.behind();
            }
            StreamMessage::EnvironmentStopped { environment } if self.environment.as_ref() == Some(environment) => {
                self.clients.clear();
                self.behind();
            }
            _ => {}
        }
    }

    /// The tab lists the clients of `environment` from here on: another environment starts from an empty list.
    fn hold(&mut self, environment: &EnvironmentName) {
        if self.environment.as_ref() != Some(environment) {
            self.environment = Some(environment.clone());
            self.clients.clear();
            self.listing = Listing::Unlisted;
        }
    }

    /// The list is old: the tab lists again.
    fn behind(&mut self) {
        self.listing = match self.listing {
            Listing::Unlisted => Listing::Unlisted,
            Listing::Asked | Listing::AskedBehind => Listing::AskedBehind,
            Listing::Listed | Listing::Behind | Listing::Failed { .. } => Listing::Behind,
        };
    }
}

/// Where the list of the clients stands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Listing {
    /// The tab never listed the clients.
    #[default]
    Unlisted,
    /// The query is out.
    Asked,
    /// The query is out, and the list grew old since it went.
    AskedBehind,
    /// The tab listed the clients, and nothing made the list old since.
    Listed,
    /// The list grew old since the tab listed it.
    Behind,
    /// The list failed. `reason` says why.
    Failed { reason: String },
}

/// The board of the Clients view: one column per scope, and the rules of the environment that stand in each.
///
/// The first column is *All clients*. Every client that the environment has seen with a `client.id` has a column of
/// its own, in the order of the IDs, and so has every `client.id` that a rule is scoped to: a client that left keeps
/// its column while a rule has its scope. A rule with any other scope, such as one connection or one host, stands on
/// no column: the Rules view has it.
///
/// A rule that fires an incident is about the cluster and about no client. The view hands the board the other
/// rules, and that one stands with the brokers, in the [`BrokerColumn`](crate::brokers::BrokerColumn).
///
/// ```
/// use gaslightmq_control_api::kernel::ClientId;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::{PresetName, Rule, RuleState};
/// use gaslightmq_control_api::selector::{Scope, SelectorName};
/// use gaslightmq_ui::clients::ClientBoard;
///
/// let ingest = ClientId::new("order-ingest").expect("a client ID");
/// let rule = Rule::new(
///     "slow-ingest".parse().expect("a rule name"),
///     "order-producers".parse::<SelectorName>().expect("a selector name"),
///     "delay-1s".parse::<PresetName>().expect("a preset name"),
/// )
/// .scoped(Scope::client(ingest.clone()));
/// let rules = [RuleStatus { rule, live: true, state: RuleState::Armed, revision: Revision::new(7) }];
///
/// // Nobody listed a client yet, and the rule keeps the column of its client.
/// let board = ClientBoard::new(&rules, &[]);
/// assert_eq!(board.columns()[0].scope(), &Scope::all());
/// assert_eq!(board.columns()[1].client(), Some(&ingest));
/// assert_eq!(board.columns()[1].rules().len(), 1);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ClientBoard {
    columns: Vec<ScopeColumn>,
    elsewhere: Vec<RuleStatus>,
    anonymous: usize,
}

impl ClientBoard {
    /// The board of `rules`, the rules of an environment, and `clients`, the clients that it listed.
    pub fn new(rules: &[RuleStatus], clients: &[ClientStatus]) -> Self {
        let mut by_client: BTreeMap<ClientId, ScopeColumn> = BTreeMap::new();
        let mut anonymous = 0;
        for client in clients {
            let Some(id) = &client.client else {
                anonymous += 1;
                continue;
            };
            by_client
                .entry(id.clone())
                .or_insert_with(|| ScopeColumn::of_client(id.clone()))
                .seen
                .push(client.clone());
        }
        let mut all = ScopeColumn {
            scope: Scope::all(),
            client: None,
            seen: clients.to_vec(),
            rules: Vec::new(),
        };
        let mut elsewhere = Vec::new();
        for status in rules {
            let scope = status.rule.scope();
            if scope.is_all() {
                all.rules.push(status.clone());
            } else if let Some(id) = client_of(scope) {
                by_client
                    .entry(id.clone())
                    .or_insert_with(|| ScopeColumn::of_client(id.clone()))
                    .rules
                    .push(status.clone());
            } else {
                elsewhere.push(status.clone());
            }
        }
        let mut columns = vec![all];
        columns.extend(by_client.into_values());
        Self {
            columns,
            elsewhere,
            anonymous,
        }
    }

    /// The columns, *All clients* first, then the client of each `client.id` in the order of the IDs.
    pub fn columns(&self) -> &[ScopeColumn] {
        &self.columns
    }

    /// The column of `scope`, when the board has one.
    pub fn column(&self, scope: &Scope) -> Option<&ScopeColumn> {
        self.columns.iter().find(|column| &column.scope == scope)
    }

    /// The rules whose scope has no column, such as one connection or one host, which the Rules view has.
    pub fn elsewhere(&self) -> &[RuleStatus] {
        &self.elsewhere
    }

    /// How many clients the environment has seen without a `client.id`, which have no column of their own.
    pub fn anonymous(&self) -> usize {
        self.anonymous
    }
}

/// One column of the board: a scope, the client it names, and the rules of that scope.
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeColumn {
    scope: Scope,
    client: Option<ClientId>,
    seen: Vec<ClientStatus>,
    rules: Vec<RuleStatus>,
}

impl ScopeColumn {
    /// The column of the client with `id`, before anything stands in it.
    fn of_client(id: ClientId) -> Self {
        Self {
            scope: Scope::client(id.clone()),
            client: Some(id),
            seen: Vec::new(),
            rules: Vec::new(),
        }
    }

    /// Whom the rules of the column apply to.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    /// The `client.id` of the column. `None` for *All clients*.
    pub fn client(&self) -> Option<&ClientId> {
        self.client.as_ref()
    }

    /// The clients that the column stands for, as the environment listed them: one for each host that the
    /// `client.id` connects from, and every client for *All clients*. Empty for a client that the environment no
    /// longer holds.
    pub fn seen(&self) -> &[ClientStatus] {
        &self.seen
    }

    /// The rules of the scope, in the order the environment holds them.
    pub fn rules(&self) -> &[RuleStatus] {
        &self.rules
    }

    /// The client software that the sessions of the column named, each once.
    pub fn software(&self) -> Vec<&ClientSoftware> {
        let named: BTreeSet<&ClientSoftware> = self.seen.iter().filter_map(|client| client.software.as_ref()).collect();
        named.into_iter().collect()
    }

    /// The hosts that the clients of the column connect from, each once.
    pub fn hosts(&self) -> Vec<&ClientHost> {
        let hosts: BTreeSet<&ClientHost> = self.seen.iter().map(|client| &client.host).collect();
        hosts.into_iter().collect()
    }

    /// The connection numbers of the open sessions of the column, in order. Empty for a client that left.
    pub fn connections(&self) -> Vec<ConnectionNumber> {
        let open: BTreeSet<ConnectionNumber> = self
            .seen
            .iter()
            .flat_map(|client| client.connections.iter().copied())
            .collect();
        open.into_iter().collect()
    }

    /// Each open connection of the column with the endpoint that it goes to, as `sessions`, the open sessions of the
    /// environment, say: `bootstrap`, or a broker. `None` for a connection whose session the tab does not hold yet.
    pub fn reaches(&self, sessions: &[SessionStatus]) -> Vec<(ConnectionNumber, Option<Endpoint>)> {
        self.connections()
            .into_iter()
            .map(|connection| {
                let endpoint = sessions
                    .iter()
                    .find(|session| session.connection == connection)
                    .map(|session| session.endpoint);
                (connection, endpoint)
            })
            .collect()
    }

    /// The APIs that the clients of the column called, with how often, the most called first.
    pub fn calls(&self) -> Vec<(ApiKey, u64)> {
        let mut counted: BTreeMap<ApiKey, u64> = BTreeMap::new();
        for (api, count) in self.seen.iter().flat_map(|client| &client.calls) {
            *counted.entry(*api).or_default() += count;
        }
        let mut calls: Vec<(ApiKey, u64)> = counted.into_iter().collect();
        calls.sort_by(|(_, a), (_, b)| b.cmp(a));
        calls
    }

    /// The topics that the calls of the column named, in the order of their names.
    pub fn topics(&self) -> Vec<&TopicName> {
        let named: BTreeSet<&TopicName> = self.seen.iter().flat_map(|client| &client.topics).collect();
        named.into_iter().collect()
    }

    /// Whether `rule` stands in the column.
    pub fn holds(&self, rule: &RuleName) -> bool {
        self.rules.iter().any(|status| status.rule.name() == rule)
    }

    /// The operation that a drop of the rule `status` of `environment` on the column sends: an update of the rule,
    /// whose scope becomes the scope of the column. A live rule changes in its environment, and a rule of the
    /// workspace in the workspace. `None` when the rule has that scope already, and a drop changes nothing.
    ///
    /// It expects nothing until the view says [what it expects](RuleOperation::expecting), as it does for every
    /// change.
    pub fn rescope(&self, environment: &EnvironmentName, status: &RuleStatus) -> Option<RuleOperation> {
        if status.rule.scope() == &self.scope {
            return None;
        }
        let changed = status.rule.clone().scoped(self.scope.clone());
        Some(update(environment, status, changed))
    }
}

/// The `client.id` that `scope` names, when the scope is that one client and nothing more.
fn client_of(scope: &Scope) -> Option<&ClientId> {
    let conditions = scope.conditions();
    match (conditions.len(), conditions.get(Field::ClientId)) {
        (1, Some(Condition::Is(FieldValue::ClientId(id)))) => Some(id),
        _ => None,
    }
}

/// The colour of a client, by its client ID: one of [`ClientColor::COUNT`] colours of the theme.
///
/// The colour follows from the client ID alone, so a client keeps it in every view, in every tab and after a reload,
/// without anyone keeping a list. Two clients can share a colour when there are more clients than colours.
///
/// ```
/// use gaslightmq_ui::clients::ClientColor;
///
/// let order_ingest = ClientColor::of("order-ingest");
/// assert_eq!(order_ingest, ClientColor::of("order-ingest"), "the same client has the same colour");
/// assert!(order_ingest.place() < ClientColor::COUNT);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientColor {
    place: usize,
}

impl ClientColor {
    /// How many colours the theme has for clients.
    pub const COUNT: usize = 8;

    /// The colour of the client with `client_id`.
    pub fn of(client_id: &str) -> Self {
        // FNV-1a: the same text gives the same number on every platform and in every build.
        const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const PRIME: u64 = 0x0100_0000_01b3;
        let hash = client_id
            .bytes()
            .fold(OFFSET, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(PRIME));
        let count = Self::COUNT as u64;
        Self {
            place: usize::try_from(hash % count).unwrap_or_default(),
        }
    }

    /// The place of the colour in the palette of the theme, from 0.
    pub const fn place(self) -> usize {
        self.place
    }
}
