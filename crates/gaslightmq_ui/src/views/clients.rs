//! The board of the clients of the environment shown: one column per scope, and a drop of a rule on another column
//! changes its scope. A last column holds the brokers of the environment, with the rules that fire an incident.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{RuleName, RuleState};
use gaslightmq_control_api::selector::Scope;

use crate::app::{Route, Ui};
use crate::brokers::{BoardRules, BrokerColumn};
use crate::clients::{ClientBoard, ScopeColumn};
use crate::components::{ApiPill, ClientDot, Icon, LieBadge, Shape, StateIcon, Tone};
use crate::process::rule_label;
use crate::rules::{RuleCommand, operation, scope_label, trigger_text};
use crate::style::{CRUMB, EMPTY, HEADER, NOTE, SWITCH_KNOB_OFF, SWITCH_KNOB_ON, SWITCH_OFF, SWITCH_ON, TAG};
use crate::views::BrokerCards;
use crate::views::rules::{action_label, nothing_runs, selector_label, send};

/// A column, while nothing is dragged over it.
const COLUMN: &str = "flex min-h-50 w-74 shrink-0 flex-col gap-2 rounded-lg p-1";

/// A column while a rule is dragged over it.
const COLUMN_OVER: &str =
    "flex min-h-50 w-74 shrink-0 flex-col gap-2 rounded-lg bg-accent/8 p-1 ring-1 ring-accent/45 ring-inset";

/// The head of a column, which says who the client is.
const HEAD: &str = "flex flex-col gap-2 rounded-lg border border-edge bg-inset px-3 py-2.5 text-small";

/// A row of the head: a label, and the values after it.
const HEAD_ROW: &str = "flex flex-wrap items-center gap-1.25";

/// The label of a row of the head.
const HEAD_LABEL: &str = "w-full text-tiny text-subtle";

/// A rule on the board.
const CARD: &str =
    "flex cursor-grab flex-col gap-2 rounded-lg border border-edge-strong bg-raised px-3 py-2.5 hover:border-edge-bold";

/// A rule that stands with the brokers, which nobody drags.
const CARD_FIXED: &str = "flex cursor-pointer flex-col gap-2 rounded-lg border border-edge-strong bg-raised px-3 py-2.5 hover:border-edge-bold";

/// The rule that someone drags.
const CARD_DRAGGED: &str =
    "flex cursor-grabbing flex-col gap-2 rounded-lg border border-edge-strong bg-raised px-3 py-2.5 opacity-35";

/// Every rule of the environment shown, on the column of its scope.
#[component]
pub fn Clients() -> Element {
    let ui = use_context::<Ui>();
    // The rule that someone drags, and the column that it is over.
    let dragged = use_signal(|| None::<RuleName>);
    let over = use_signal(|| None::<Scope>);
    // The view lists the clients of the environment shown whenever the list is old.
    {
        let ui = ui.clone();
        use_effect(move || {
            let live = ui.live.read();
            let environment = live
                .shown_running()
                .map(|running| running.environment.clone())
                .filter(|environment| live.clients().wants_listing(environment));
            drop(live);
            if let Some(environment) = environment {
                list_clients(&ui, &environment);
            }
        });
    }
    let live = ui.live.read();
    let header = rsx! {
        div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Users, size: 15 } } "Clients" }
        span { class: "text-subtle", "·" }
        span { class: "truncate text-small text-muted", "drag a rule to another column to change its scope · a scope gives no priority" }
    };
    let Some(running) = live.shown_running() else {
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "{nothing_runs(&live)}" }
        };
    };
    let environment = running.environment.clone();
    let clients = live.clients();
    // A rule that fires an incident is about the cluster and about no client: it stands with the brokers.
    let presets = live
        .process()
        .map_or(&[][..], |process| process.definitions().presets.as_slice());
    let rules = BoardRules::new(&running.rules, presets);
    let board = ClientBoard::new(rules.of_clients(), clients.clients(&environment));
    // The World view says how many partitions each broker leads. The board says who connects to it.
    let brokers = BrokerColumn::new(
        &running.backend,
        &running.sessions,
        None,
        rules.of_the_cluster().to_vec(),
    );
    let failure = clients.list_failure(&environment).map(ToOwned::to_owned);
    let elsewhere = board.elsewhere().len();
    let anonymous = board.anonymous();
    let without_a_broker = brokers.rules_without_a_broker();
    rsx! {
        div { class: HEADER, {header} }
        if let Some(failure) = failure {
            div { class: "border-b border-edge px-4 py-2 {NOTE}", "The clients were not listed: {failure}" }
        }
        div { class: "flex min-h-0 flex-1 items-start gap-3.5 overflow-auto px-4 py-3.5",
            for column in board.columns().iter().cloned() {
                Column {
                    key: "{column.scope()}",
                    environment: environment.clone(),
                    column,
                    dragged,
                    over,
                }
            }
            // The brokers of the environment take the last column.
            Brokers { environment: environment.clone(), column: brokers, dragged, over }
        }
        if elsewhere > 0 || anonymous > 0 || without_a_broker > 0 {
            div { class: "flex shrink-0 gap-4 border-t border-edge px-4 py-2 {NOTE}",
                if elsewhere > 0 {
                    span { "{rules_elsewhere(elsewhere)}" }
                }
                if without_a_broker > 0 {
                    span { "{rules_without_a_broker(without_a_broker)}" }
                }
                if anonymous > 0 {
                    span { "{clients_without_id(anonymous)}" }
                }
            }
        }
    }
}

/// Lists the clients of `environment`, and keeps the answer.
fn list_clients(ui: &Ui, environment: &EnvironmentName) {
    let mut live = ui.live;
    let Some(list) = live.write().clients_mut().to_list(environment) else {
        return;
    };
    let environment = environment.clone();
    ui.ask(list, move |answer| match answer {
        Ok(clients) => live.write().clients_mut().listed(&environment, clients),
        Err(reason) => live.write().clients_mut().not_listed(&environment, reason),
    });
}

/// What the board says of the rules whose scope has no column.
fn rules_elsewhere(count: usize) -> String {
    match count {
        1 => "1 rule has another scope, such as one connection or one host: the Rules view has it.".to_owned(),
        count => {
            format!("{count} rules have another scope, such as one connection or one host: the Rules view has them.")
        }
    }
}

/// What the board says of the rules that fire an incident, in front of a real cluster.
fn rules_without_a_broker(count: usize) -> String {
    match count {
        1 => "1 rule fires an incident, which needs a broker: the Rules view has it.".to_owned(),
        count => format!("{count} rules fire an incident, which needs a broker: the Rules view has them."),
    }
}

/// What the board says of the clients that sent no `client.id`.
fn clients_without_id(count: usize) -> String {
    match count {
        1 => "1 client sends no client.id, and has no column.".to_owned(),
        count => format!("{count} clients send no client.id, and have no column."),
    }
}

/// One column of the board: who the client is, and the rules of its scope. A rule dropped on it takes its scope.
#[component]
fn Column(
    environment: EnvironmentName,
    column: ScopeColumn,
    dragged: Signal<Option<RuleName>>,
    over: Signal<Option<Scope>>,
) -> Element {
    let ui = use_context::<Ui>();
    let scope = column.scope().clone();
    let is_over = over.read().as_ref() == Some(&scope);
    let enter = {
        let scope = scope.clone();
        move |event: DragEvent| {
            if dragged.peek().is_none() {
                return;
            }
            // The column takes the drop.
            event.prevent_default();
            if over.peek().as_ref() != Some(&scope) {
                over.set(Some(scope.clone()));
            }
        }
    };
    let drop_here = {
        let column = column.clone();
        let environment = environment.clone();
        move |event: DragEvent| {
            event.prevent_default();
            over.set(None);
            let Some(name) = dragged.write().take() else {
                return;
            };
            let status = ui
                .live
                .peek()
                .shown_running()
                .and_then(|running| running.rules.iter().find(|status| status.rule.name() == &name))
                .cloned();
            if let Some(status) = status
                && let Some(rescope) = column.rescope(&environment, &status)
            {
                send(&ui, &status, rescope);
            }
        }
    };
    let rules = column.rules().to_vec();
    let count = rules.len();
    let label = scope_label(&scope);
    let client = column.client().map(ToString::to_string);
    rsx! {
        div { class: if is_over { COLUMN_OVER } else { COLUMN }, ondragover: enter, ondrop: drop_here,
            div { class: "flex h-7.5 items-center gap-2 pr-1 pl-1.5 font-medium text-strong",
                if let Some(client) = client {
                    ClientDot { client }
                } else {
                    span { class: "text-muted", Icon { shape: Shape::Globe, size: 13 } }
                }
                span { class: "truncate", "{label}" }
                span { class: "font-normal text-subtle", "{count}" }
            }
            Head { column: column.clone() }
            for status in rules {
                Card { key: "{status.rule.name()}", environment: environment.clone(), status, dragged, over, moves: true }
            }
        }
    }
}

/// The last column of the board: the brokers of the environment, and the rules that fire an incident. It is no
/// scope, so a rule that someone drops on it stays where it was.
#[component]
fn Brokers(
    environment: EnvironmentName,
    column: BrokerColumn,
    dragged: Signal<Option<RuleName>>,
    over: Signal<Option<Scope>>,
) -> Element {
    let rules = column.rules().to_vec();
    let count = column.brokers().len();
    rsx! {
        div { class: COLUMN,
            div { class: "flex h-7.5 items-center gap-2 pr-1 pl-1.5 font-medium text-strong",
                span { class: "text-muted", Icon { shape: Shape::Server, size: 13 } }
                span { class: "truncate", "Brokers" }
                span { class: "font-normal text-subtle", "{count}" }
            }
            div { class: HEAD,
                span { class: "text-muted",
                    if column.of_a_world() {
                        "The state of a broker is an incident: it changes the truth for every client, and the World applies it."
                    } else {
                        "The brokers of the real cluster, as they are. Incidents need a broker, so nothing here changes them."
                    }
                }
            }
            BrokerCards { environment: environment.clone(), column }
            for status in rules {
                Card { key: "{status.rule.name()}", environment: environment.clone(), status, dragged, over, moves: false }
            }
        }
    }
}

/// Who the client of a column is: its software, its connections with the broker that each goes to, the APIs it called,
/// most called first, and the topics it named. *All clients* says how many there are.
#[component]
fn Head(column: ScopeColumn) -> Element {
    let ui = use_context::<Ui>();
    let connections = column.connections();
    if column.client().is_none() {
        let clients = column.seen().len();
        return rsx! {
            div { class: HEAD,
                span { class: "text-muted", "Applies to every connection through the proxy." }
                div { class: HEAD_ROW,
                    span { class: TAG, "{connections.len()} connections" }
                    span { class: TAG, "{clients} clients" }
                }
            }
        };
    }
    let live = ui.live.read();
    let sessions = live
        .shown_running()
        .map_or(&[][..], |running| running.sessions.as_slice());
    // Each connection with the endpoint that it goes to, as far as the live stream told it.
    let reaches: Vec<String> = column
        .reaches(sessions)
        .into_iter()
        .map(|(connection, endpoint)| match endpoint {
            Some(endpoint) => format!("{connection} → {endpoint}"),
            None => connection.to_string(),
        })
        .collect();
    let software: Vec<String> = column.software().iter().map(ToString::to_string).collect();
    let hosts: Vec<String> = column.hosts().iter().map(ToString::to_string).collect();
    let calls = column.calls();
    let topics: Vec<String> = column.topics().iter().map(ToString::to_string).collect();
    rsx! {
        div { class: HEAD,
            div { class: "flex flex-wrap items-center gap-2 font-mono text-caption text-muted",
                for each in software {
                    span { key: "{each}", "{each}" }
                }
                for host in hosts {
                    span { key: "{host}", class: "text-subtle", "{host}" }
                }
            }
            div { class: HEAD_ROW,
                span { class: HEAD_LABEL, "Connections" }
                if reaches.is_empty() {
                    span { class: NOTE, "No connection. The client left, and a rule still has its scope." }
                }
                for reach in reaches {
                    span { key: "{reach}", class: "{TAG} font-mono", "{reach}" }
                }
            }
            if !calls.is_empty() {
                div { class: HEAD_ROW,
                    span { class: HEAD_LABEL, "APIs called" }
                    for (api, count) in calls {
                        span { key: "{api}", title: "{count} calls", ApiPill { api, version: None } }
                    }
                }
            }
            if !topics.is_empty() {
                div { class: HEAD_ROW,
                    span { class: HEAD_LABEL, "Topics" }
                    for topic in topics {
                        span { key: "{topic}", class: TAG, "{topic}" }
                    }
                }
            }
        }
    }
}

/// One rule on the board: someone drags it to another column, arms or disarms it with its switch, and a click opens it
/// in the Rules view. A rule that fires an incident stands with the brokers whatever its scope, so it does not move:
/// `moves` says whether someone can drag the card.
#[component]
fn Card(
    environment: EnvironmentName,
    status: RuleStatus,
    dragged: Signal<Option<RuleName>>,
    over: Signal<Option<Scope>>,
    moves: bool,
) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let live = ui.live.read();
    let process = live.process();
    let rule = &status.rule;
    let name = rule.name().clone();
    let label = rule_label(rule);
    let targets = process.map_or_else(String::new, |process| selector_label(process, rule.selector()));
    let (tone, action) = process.map_or((Tone::Other, String::new()), |process| {
        action_label(process, rule.action())
    });
    let trigger = trigger_text(&rule.trigger());
    let armed = status.state == RuleState::Armed;
    let is_dragged = dragged.read().as_ref() == Some(&name);
    let start = {
        let name = name.clone();
        move |event: DragEvent| {
            // Some browsers start no drag that carries nothing.
            let _carried = event.data_transfer().set_data("text/plain", name.as_str());
            event.data_transfer().set_effect_allowed("move");
            dragged.set(Some(name.clone()));
        }
    };
    let end = move |_| {
        dragged.set(None);
        over.set(None);
    };
    let open = {
        let name = name.clone();
        let mut picked = ui.rule_picked;
        move |_| {
            picked.set(Some(name.clone()));
            navigator.push(Route::Rules {});
        }
    };
    let toggle = {
        let ui = ui.clone();
        let status = status.clone();
        move |event: MouseEvent| {
            event.stop_propagation();
            let command = if armed { RuleCommand::Disarm } else { RuleCommand::Arm };
            send(&ui, &status, operation(&environment, &status, command));
        }
    };
    rsx! {
        div {
            class: if is_dragged { CARD_DRAGGED } else if moves { CARD } else { CARD_FIXED },
            draggable: if moves { "true" } else { "false" },
            title: if moves { "Drag to another column to change the scope. Click to open it in Rules." } else { "An incident is about the cluster, and about no client. Click to open the rule in Rules." },
            ondragstart: start,
            ondragend: end,
            onclick: open,
            div { class: "flex items-center gap-2",
                StateIcon { state: status.state }
                span { class: if status.live { "font-mono text-micro font-medium text-accent-text" } else { "font-mono text-micro font-medium text-subtle" },
                    if status.live { "live" } else { "workspace" }
                }
                span { class: "flex-1" }
                if status.state != RuleState::Draft {
                    span { class: if armed { SWITCH_ON } else { SWITCH_OFF }, title: if armed { "Disarm" } else { "Arm" }, onclick: toggle,
                        i { class: if armed { SWITCH_KNOB_ON } else { SWITCH_KNOB_OFF } }
                    }
                }
            }
            b { class: if armed { "truncate text-compact font-medium text-strong" } else { "truncate text-compact font-medium text-muted" }, "{label}" }
            div { class: "flex flex-wrap items-center gap-1.25", span { class: TAG, "{targets}" } }
            div { class: "flex items-center gap-2",
                LieBadge { tone, text: action }
                span { class: "truncate font-mono text-tiny text-muted", "{trigger}" }
            }
        }
    }
}
