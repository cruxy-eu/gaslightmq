//! The live traffic of the environment shown: its sessions, its calls, and why a call came out the way it did.

use std::collections::BTreeMap;

use dioxus::prelude::*;
use gaslightmq_control_api::call::{Answer, Call, Delivered, ExplanationStatus, RuleExplanation};
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::{ConnectionNumber, Endpoint, Field, FieldGroup, FieldSource, FieldValue, Part};
use gaslightmq_control_api::journal::RecordingId;
use gaslightmq_control_api::kernel::{ApiKey, ClientId, TopicName};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::Condition;

use crate::app::{Route, Ui};
use crate::call_selector::SelectorFromCall;
use crate::components::{
    ApiPill, ClientDot, ConditionChip, FacetBar, FacetLabel, Icon, InspectorPanel, LieBadge, Shape, StateIcon, Tone,
};
use crate::live::{Link, Live};
use crate::process::{rule_label, rule_status};
use crate::recordings::RecordingQuery;
use crate::style::TAG;
use crate::style::{
    BUTTON, BUTTON_GHOST, BUTTON_PRIMARY, CRUMB, EMPTY, FACET_TITLE, FILTER_VALUE, FILTER_VALUE_ON, HEADER,
    ICON_BUTTON, KEY, LINK, NOTE, PANE_HEADER, PANE_HEADER_INSET, TIME_CELL, TIME_HEADING,
};
use crate::text::{length, since_start, value, values};
use crate::traffic::Traffic;
use crate::views::{SaveSelectorSheet, SelectorFromCallPanel};

/// A row of the traffic.
const ROW: &str =
    "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 px-3.5 text-small hover:bg-hover";

/// The row of the call someone looks at.
const ROW_SELECTED: &str = "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 bg-accent/12 px-3.5 text-small ring-1 ring-accent/40 ring-inset";

/// The live traffic of the environment shown.
#[component]
pub fn Record() -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    if let Some(waiting) = waiting(&live) {
        return waiting;
    }
    let Some(running) = live.shown_running() else {
        return not_running(&ui, &live);
    };
    let environment = running.environment.clone();
    let recording = running.recording.clone();
    let traffic = live.traffic();
    let paused = traffic.is_paused();
    let calls = traffic.received();
    let sessions = match running.sessions.len() {
        1 => "1 connection".to_owned(),
        count => format!("{count} connections"),
    };
    let refusal = live.following().refusal().map(ToOwned::to_owned);
    let waiting_calls = traffic.waiting();
    let selected = live.inspected().map(Call::id);
    let rows: Vec<Call> = traffic.calls().cloned().collect();
    // While someone builds a selector from a call, the rows say which calls it matches.
    let building = ui.selector_from_traffic.read().clone();
    let picked = building.as_ref().map(|building| building.call().id());
    let pause = {
        let ui = ui.clone();
        move |_| {
            let mut live = ui.live;
            live.write().pause(!paused);
        }
    };
    rsx! {
        div { class: HEADER,
            div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Record, size: 15 } } "Live traffic" }
            span { class: "text-subtle", "·" }
            span { class: "truncate text-small text-muted",
                "{calls} calls followed · {sessions} · "
                if recording.is_some() { "recording" } else { "not recording" }
            }
            if let Some(reason) = refusal {
                span { class: "max-w-2/5 truncate text-small text-danger", title: "{reason}", "Not following: {reason}" }
            }
            span { class: "flex-1" }
            button { class: BUTTON_GHOST, onclick: pause,
                if paused {
                    Icon { shape: Shape::Play }
                    "Go on"
                    if waiting_calls > 0 {
                        span { class: KEY, "{waiting_calls} new" }
                    }
                } else {
                    Icon { shape: Shape::Pause }
                    "Pause"
                }
            }
            RecordButton { environment: environment.clone(), recording }
        }
        FilterBar { shown: rows.len() }
        div { class: "flex min-h-0 flex-1",
            div { class: "min-h-0 w-58 shrink-0 overflow-auto border-r border-edge", SessionTree { environment: environment.clone() } }
            div { class: "relative min-h-0 min-w-0 flex-1 overflow-auto",
                div { class: "sticky top-0 z-2 flex h-8 items-center gap-2.5 border-b border-edge bg-panel px-3.5 text-caption text-subtle",
                    span { class: TIME_HEADING, "Time" }
                    span { class: "w-36 shrink-0", "Client · connection" }
                    span { class: "w-9 shrink-0", title: "Endpoint", "To" }
                    span { class: "w-29.5 shrink-0", "API" }
                    span { class: "min-w-25 flex-1", "Topics · details" }
                    span { class: "w-22 shrink-0 text-right", "Latency" }
                    span { class: "w-37.5 shrink-0", "Outcome" }
                }
                if rows.is_empty() {
                    div { class: EMPTY,
                        if live.filter().is_empty() {
                            "No call yet. Calls show here as clients send them."
                        } else {
                            "No call of the filter yet. Calls show here as clients send them."
                        }
                    }
                }
                for call in rows {
                    CallRow {
                        key: "{call.id()}",
                        selected: selected == Some(call.id()) || picked == Some(call.id()),
                        call,
                    }
                }
            }
            if building.is_some() {
                InspectorPanel { width: "w-105", TrafficSelectorPanel {} }
            } else if live.inspected().is_some() {
                InspectorPanel { width: "w-105", Inspector {} }
            } else {
                InspectorPanel { width: "w-73",
                    RecordingNote { environment: environment.clone() }
                    TrafficIndex {}
                }
            }
        }
    }
}

/// Starts a recording of the environment, or stops the one it writes. A `wide` one fills its column, as the sidebar
/// shows it.
#[component]
pub fn RecordButton(
    environment: EnvironmentName,
    recording: Option<RecordingId>,
    #[props(default)] wide: bool,
) -> Element {
    let ui = use_context::<Ui>();
    let toggle = {
        let recording = recording.clone();
        move |_| {
            let ui_then = ui.clone();
            if recording.is_some() {
                ui.send_then(
                    StopRecording {
                        environment: environment.clone(),
                    },
                    move |_: RecordingEnd| ui_then.notify("Stopped the recording".to_owned(), false),
                );
            } else {
                ui.send_then(
                    StartRecording {
                        environment: environment.clone(),
                        mode: None,
                    },
                    move |recording: RecordingId| ui_then.notify(format!("Started {recording}"), false),
                );
            }
        }
    };
    let class = if wide {
        "flex h-7.5 w-full cursor-pointer items-center gap-2 rounded-lg border border-edge-strong bg-raised px-2.5 text-compact font-medium text-body hover:bg-raised-hover"
    } else {
        BUTTON
    };
    rsx! {
        button { class, onclick: toggle,
            if recording.is_some() {
                i { class: "size-2 shrink-0 animate-pulse rounded-full bg-danger ring-3 ring-danger/20" }
                if wide {
                    "Recording"
                    span { class: "ml-auto text-caption font-normal text-subtle", "Stop" }
                } else {
                    "Stop recording"
                }
            } else {
                i { class: "size-2 shrink-0 rounded-full bg-subtle" }
                if wide { "Start recording" } else { "Record" }
            }
        }
    }
}

/// What the view shows while the UI knows nothing yet, or has no environment to show.
fn waiting(live: &Live) -> Option<Element> {
    if live.process().is_some() {
        return None;
    }
    let text = match live.link() {
        Link::Lost { reason } => format!("The control plane is unreachable: {reason}"),
        Link::Opening | Link::Open => "Connecting to the control plane…".to_owned(),
    };
    Some(rsx! {
        div { class: HEADER, div { class: CRUMB, "Live traffic" } }
        div { class: EMPTY, "{text}" }
    })
}

/// What the view shows when the environment it shows does not run.
fn not_running(ui: &Ui, live: &Live) -> Element {
    let ui = ui.clone();
    let Some(shown) = live.shown().cloned() else {
        return rsx! {
            div { class: HEADER, div { class: CRUMB, "Live traffic" } }
            div { class: EMPTY, "No environment runs. Pick one in the switcher at the bottom left to start it." }
        };
    };
    let start = {
        let shown = shown.clone();
        move |_| {
            ui.send(StartEnvironment {
                environment: shown.clone(),
            });
        }
    };
    rsx! {
        div { class: HEADER, div { class: CRUMB, "Live traffic" } }
        div { class: EMPTY,
            p { "Environment {shown} does not run." }
            button { class: BUTTON_PRIMARY, onclick: start, Icon { shape: Shape::Play } "Start {shown}" }
        }
    }
}

/// The conditions of the filter, each with a button that takes it away, how many calls the traffic shows, and what
/// someone can do with the calls of the filter.
#[component]
fn FilterBar(shown: usize) -> Element {
    let ui = use_context::<Ui>();
    let mut quick_inject = ui.quick_inject;
    let mut saving = use_signal(|| false);
    let live = ui.live.read();
    let filtered = live.filter().conditions().clone();
    let conditions: Vec<Condition> = filtered.iter().cloned().collect();
    let conditions_empty = conditions.is_empty();
    let drafting = live.follows_draft();
    rsx! {
        div { class: "flex min-h-10.5 shrink-0 flex-wrap items-center gap-1.5 border-b border-edge py-2 pr-3 pl-4",
            if drafting {
                span { class: "{TAG} text-accent-text", title: "Close the panel of the selector to follow your filter again",
                    Icon { shape: Shape::Hash, size: 11 }
                    "follows the draft of a selector"
                }
            }
            if conditions.is_empty() {
                span { class: "text-small text-subtle", "Every call. Click a client, a connection, an API or a topic to follow only calls like it." }
            }
            for condition in conditions {
                ConditionChip {
                    key: "{condition.field()}",
                    onremove: {
                        let ui = ui.clone();
                        let field = condition.field();
                        move |()| {
                            let mut live = ui.live;
                            live.write().clear_filter(field);
                            ui.changed();
                        }
                    },
                    condition,
                }
            }
            span { class: "flex-1" }
            span { class: "mr-1.5 whitespace-nowrap font-mono text-tiny text-subtle", "{shown} shown" }
            button {
                class: BUTTON,
                disabled: conditions_empty,
                title: if conditions_empty { "Click a client, a connection, an API or a topic first: a selector of every call selects nothing in particular" } else { "Save the conditions of the filter as a selector of the workspace" },
                onclick: move |_| saving.set(true),
                Icon { shape: Shape::Hash }
                "Save as selector"
            }
            button { class: BUTTON_PRIMARY, title: "Inject a lie with ⌘K", onclick: move |_| quick_inject.set(true),
                Icon { shape: Shape::Zap }
                "Inject…"
            }
        }
        if saving() {
            SaveSelectorSheet {
                conditions: filtered,
                onsaved: move |_| saving.set(false),
                onclose: move |()| saving.set(false),
            }
        }
    }
}

/// A value that adds itself to the filter when someone clicks it.
#[component]
fn Value(value: FieldValue, children: Element) -> Element {
    let ui = use_context::<Ui>();
    let on = ui.live.read().filter().holds(&value);
    let toggle = move |event: MouseEvent| {
        event.stop_propagation();
        let mut live = ui.live;
        live.write().toggle(value.clone());
        ui.changed();
    };
    rsx! {
        span { class: if on { FILTER_VALUE_ON } else { FILTER_VALUE }, onclick: toggle, {children} }
    }
}

/// One call of the traffic. While someone builds a selector from a call, a click builds from this call instead.
#[component]
fn CallRow(call: Call, selected: bool) -> Element {
    let ui = use_context::<Ui>();
    let id = call.id();
    let time = since_start(call.timing().arrived_at());
    let client = value(&call, Field::ClientId);
    let endpoint = value(&call, Field::Endpoint).map(|endpoint| {
        let short = short_endpoint(&endpoint);
        (endpoint, short)
    });
    let endpoint_text = endpoint.as_ref().map_or_default(|(endpoint, _)| endpoint.to_string());
    let api = api_of(&call);
    let version = value(&call, Field::ApiVersion).map(|version| version.to_string());
    let topics = topics(&call);
    let group = value(&call, Field::Group);
    let transaction = value(&call, Field::TransactionalId);
    let latency = call.timing().client_waited().map(length);
    // The whole of what a narrow column cuts short, for the pointer to read.
    let details = details(&topics, group.as_ref(), transaction.as_ref());
    let connection = FieldValue::from(call.connection());
    let ticked_first = ui.configuration().selector_ticked_first.clone();
    let separators = ui.configuration().pattern_separators.clone();
    let inspect = {
        let call = call.clone();
        move |_| {
            if ui.selector_from_traffic.peek().is_some() {
                build_from(&ui, SelectorFromCall::new(call.clone(), &ticked_first, &separators));
                return;
            }
            let mut live = ui.live;
            let already = live.peek().inspected().map(Call::id) == Some(id);
            live.write().inspect(if already { None } else { Some(id) });
        }
    };
    rsx! {
        div { class: if selected { ROW_SELECTED } else { ROW }, onclick: inspect,
            span { class: TIME_CELL, "{time}" }
            div { class: "flex w-36 min-w-0 shrink-0 items-center gap-1.75 text-body",
                if let Some(client) = &client {
                    ClientDot { client: client.to_string() }
                }
                span { class: "truncate",
                    if let Some(client) = client {
                        Value { value: client.clone(), "{client}" }
                    } else {
                        span { class: "text-subtle", "anonymous" }
                    }
                }
                span { class: "shrink-0 font-mono text-tiny text-subtle", Value { value: connection.clone(), "{connection}" } }
            }
            span { class: "w-9 shrink-0 truncate whitespace-nowrap font-mono text-tiny text-subtle", title: "{endpoint_text}",
                if let Some((endpoint, short)) = endpoint {
                    Value { value: endpoint, "{short}" }
                }
            }
            div { class: "w-29.5 shrink-0",
                if let Some(api) = api {
                    Value { value: FieldValue::from(api), ApiPill { api, version } }
                }
            }
            div { class: "flex min-w-25 flex-1 items-center gap-1.5 overflow-hidden whitespace-nowrap text-muted", title: "{details}",
                for (topic, partitions) in topics {
                    span { key: "{topic}", class: "text-body", Value { value: FieldValue::from(topic.clone()), "{topic}" } }
                    if !partitions.is_empty() {
                        span { class: "font-mono text-micro text-subtle", "[{partitions}]" }
                    }
                }
                if let Some(group) = group {
                    span { class: "text-faint", "·" }
                    Value { value: group.clone(), "group {group}" }
                }
                if let Some(transaction) = transaction {
                    span { class: "text-faint", "·" }
                    Value { value: transaction.clone(), "{transaction}" }
                }
            }
            div { class: "w-22 shrink-0 text-right font-mono text-tiny text-muted",
                if let Some(latency) = latency { "{latency}" } else { span { class: "text-subtle", "no answer" } }
            }
            Outcome { call: call.clone() }
        }
    }
}

/// What the client received: the lies that applied, or the answer of the backend.
#[component]
pub fn Outcome(call: Call) -> Element {
    let verdict = call.verdict();
    let lies: Vec<(Tone, String)> = verdict
        .lies()
        .iter()
        .map(|lie| (Tone::of(lie.lie()), lie.to_string()))
        .collect();
    let answer = delivered(call.delivered());
    // The whole outcome, for the pointer to read where the column cuts it short.
    let whole = if lies.is_empty() {
        answer.clone()
    } else {
        lies.iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    rsx! {
        div { class: "flex w-37.5 min-w-0 shrink-0 items-center gap-1.5 overflow-hidden whitespace-nowrap text-caption", title: "{whole}",
            if lies.is_empty() {
                span { class: if answer == "ok" { "font-mono text-tiny text-faint" } else { "truncate font-mono text-tiny text-danger" }, "{answer}" }
            }
            for (tone, text) in lies {
                LieBadge { tone, text }
            }
        }
    }
}

/// What the client received, in a few words.
fn delivered(delivered: &Delivered) -> String {
    match delivered {
        Delivered::Response(response) => match response.answer() {
            Answer::Ok if response.is_ok() => "ok".to_owned(),
            Answer::Ok => {
                let failed: Vec<String> = response
                    .parts()
                    .filter_map(|(part, answer)| answer.error().map(|code| format!("{code} on {part}")))
                    .collect();
                failed.join(", ")
            }
            Answer::Error(code) => code.to_string(),
        },
        Delivered::UnreadResponse => "a response nobody could read".to_owned(),
        Delivered::Nothing => "nothing".to_owned(),
        Delivered::ConnectionClosed => "connection closed".to_owned(),
    }
}

/// An endpoint in a column of the traffic: `boot` for the bootstrap endpoint, and `b2` for broker 2.
fn short_endpoint(endpoint: &FieldValue) -> String {
    match endpoint {
        FieldValue::Endpoint(Endpoint::Bootstrap) => "boot".to_owned(),
        FieldValue::Endpoint(Endpoint::Broker(broker)) => format!("b{broker}"),
        other => other.to_string(),
    }
}

/// The topics of a call with their partitions, its group and its transaction, as one line: what the column of
/// details shows, whole, for where the column cuts it short.
pub fn details(topics: &[(TopicName, String)], group: Option<&FieldValue>, transaction: Option<&FieldValue>) -> String {
    topics
        .iter()
        .map(|(topic, partitions)| match partitions.as_str() {
            "" => topic.to_string(),
            partitions => format!("{topic} [{partitions}]"),
        })
        .chain(group.map(|group| format!("group {group}")))
        .chain(transaction.map(ToString::to_string))
        .collect::<Vec<_>>()
        .join(" · ")
}

/// The API of a call.
pub fn api_of(call: &Call) -> Option<ApiKey> {
    match value(call, Field::Api)? {
        FieldValue::Api(api) => Some(api),
        _ => None,
    }
}

/// The topics of a call in the order of the request, each with its partitions: `("orders.eu", "0,3")`.
pub fn topics(call: &Call) -> Vec<(TopicName, String)> {
    let mut topics: Vec<(TopicName, Vec<String>)> = Vec::new();
    for part in call.parts() {
        let part: &Part = part.part();
        let partition = part.partition().map(|partition| partition.to_string());
        match topics.iter_mut().find(|(topic, _)| topic == part.topic()) {
            Some((_, partitions)) => partitions.extend(partition),
            None => topics.push((part.topic().clone(), partition.into_iter().collect())),
        }
    }
    topics
        .into_iter()
        .map(|(topic, partitions)| (topic, partitions.join(",")))
        .collect()
}

/// The sessions of the environment by client, and the endpoints of its backend.
#[component]
fn SessionTree(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(running) = live.shown_running() else {
        return rsx! {};
    };
    let intervals = ui.configuration().activity_intervals;
    let process = live.process();
    let mut clients: BTreeMap<Option<String>, Vec<&SessionStatus>> = BTreeMap::new();
    for session in &running.sessions {
        let client = session
            .identity
            .as_ref()
            .and_then(|identity| identity.client.as_ref())
            .map(ToString::to_string);
        clients.entry(client).or_default().push(session);
    }
    let groups: Vec<(Option<FieldValue>, String, Vec<SessionRow>)> = clients
        .into_iter()
        .map(|(client, sessions)| {
            let value = sessions
                .first()
                .and_then(|session| session.identity.as_ref()?.client.clone())
                .map(FieldValue::from);
            let label = client.unwrap_or_else(|| "anonymous".to_owned());
            let rows = sessions
                .into_iter()
                .map(|session| SessionRow {
                    connection: session.connection,
                    endpoint: session.endpoint.to_string(),
                    to: short_endpoint(&FieldValue::from(session.endpoint)),
                    software: session
                        .identity
                        .as_ref()
                        .and_then(|identity| identity.software.as_ref())
                        .map(ToString::to_string),
                    calls: live.traffic().calls_of(session.connection),
                    activity: process.map_or_default(|process| {
                        process.session_activity(&environment, session.connection, intervals)
                    }),
                })
                .collect();
            (value, label, rows)
        })
        .collect();
    // Each endpoint with its address, and whether it listens there yet.
    let endpoints: Vec<(String, String, bool)> = running
        .backend
        .endpoints
        .iter()
        .map(|(endpoint, address)| {
            let text = address
                .as_ref()
                .map_or_else(|| "waits for its port".to_owned(), ToString::to_string);
            (endpoint.to_string(), text, address.is_some())
        })
        .collect();
    let kind = match running.backend.kind {
        BackendKind::Upstream => "a real cluster",
        BackendKind::Simulated => "a simulated broker",
    };
    rsx! {
        div { class: PANE_HEADER, "Connections" span { class: "ml-auto font-normal text-subtle", "{running.sessions.len()}" } }
        if groups.is_empty() {
            div { class: "px-3.5 py-2.5 {NOTE}", "No client is connected to {environment}." }
        }
        for (value, label, rows) in groups {
            div { key: "{label}", class: "pb-1",
                div { class: "mt-1 flex h-7.5 items-center gap-2 pr-3 pl-3.5 font-medium text-strong",
                    if let Some(value) = value {
                        ClientDot { client: label.clone() }
                        span { class: "min-w-0 truncate", Value { value, "{label}" } }
                    } else {
                        i { class: "inline-block size-2 shrink-0 rounded-full border border-edge-bold" }
                        span { class: "text-subtle", "{label}" }
                    }
                    span { class: "ml-auto font-mono text-tiny font-normal text-subtle", "{rows.iter().map(|row| row.calls).sum::<usize>()}" }
                }
                for row in rows {
                    Session { key: "{row.connection}", row }
                }
            }
        }
        div { class: "mt-2.5 flex h-8.5 items-center gap-2 whitespace-nowrap border-y border-edge px-3.5 text-small font-medium text-muted",
            "Endpoints"
            span { class: "ml-auto font-normal text-subtle", "{kind}" }
        }
        // An address that does not fit beside its endpoint goes on the line under it, whole.
        for (endpoint, address, listens) in endpoints {
            div { key: "{endpoint}", class: "flex min-h-6.5 flex-wrap items-center gap-x-2 px-3.5 py-0.75 font-mono text-tiny text-muted",
                i { class: if listens { "size-1.5 shrink-0 rounded-full bg-armed" } else { "size-1.5 shrink-0 rounded-full bg-subtle" } }
                span { class: "whitespace-nowrap", "{endpoint}" }
                span { class: "ml-auto min-w-0 break-all text-subtle", "{address}" }
            }
        }
    }
}

/// What the tree shows of one session.
#[derive(Debug, Clone, PartialEq)]
struct SessionRow {
    connection: ConnectionNumber,
    endpoint: String,
    /// The endpoint as a column of the traffic writes it: `b2`.
    to: String,
    software: Option<String>,
    calls: usize,
    /// Its calls in each of the last intervals of the statistics, the oldest first.
    activity: Vec<u64>,
}

/// One session in the tree.
#[component]
fn Session(row: SessionRow) -> Element {
    let connection = FieldValue::from(row.connection);
    rsx! {
        div { class: "flex h-6.5 items-center gap-1.5 pr-3 pl-7.5 text-small text-muted hover:bg-hover",
            span { class: "min-w-8.5 shrink-0 whitespace-nowrap font-mono text-tiny", Value { value: connection, "{row.connection}" } }
            span { class: "min-w-0 flex-1 truncate font-mono text-tiny text-subtle", title: "{row.endpoint}", "→ {row.to}" }
            Sparkline { activity: row.activity }
            span { class: "w-8 shrink-0 text-right font-mono text-tiny text-subtle", "{row.calls}" }
        }
        if let Some(software) = row.software {
            div { class: "-mt-0.5 truncate pr-3.5 pb-1 pl-7.5 font-mono text-micro text-subtle", title: "{software}", "{software}" }
        }
    }
}

/// The calls of a session in each of the last intervals, the oldest first, as a bar each against the busiest.
#[component]
fn Sparkline(activity: Vec<u64>) -> Element {
    // The tallest bar, and the least that every bar shows, so an interval without calls still shows.
    const TALLEST: f64 = 12.0;
    const LEAST: f64 = 2.0;
    let busiest = activity.iter().copied().max().unwrap_or(0).max(1);
    let total: u64 = activity.iter().sum();
    let bars: Vec<f64> = activity
        .iter()
        .map(|calls| {
            #[expect(
                clippy::cast_precision_loss,
                reason = "a bar is as tall as a share, and needs no exact count"
            )]
            let share = *calls as f64 / busiest as f64;
            LEAST + share * (TALLEST - LEAST)
        })
        .collect();
    rsx! {
        span { class: "flex h-3 shrink-0 items-end gap-px", title: "{total} calls in the last {activity.len()} intervals",
            for (place, height) in bars.into_iter().enumerate() {
                i { key: "{place}", class: "block w-0.5 rounded-xs bg-edge-bold", style: "height:{height}px" }
            }
        }
    }
}

/// The recording that the environment writes, with a link to query it, or a link that starts one.
///
/// The stream shows calls as they come, whether or not a recording runs. A recording is what the engine keeps, and
/// the Recordings view queries it whole.
#[component]
fn RecordingNote(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let live = ui.live.read();
    let recording = live
        .process()
        .and_then(|process| process.environment(&environment))
        .and_then(|running| running.recording.clone());
    let selector = live.process().and_then(|process| {
        process
            .definitions()
            .selectors
            .first()
            .map(|selector| selector.name().clone())
    });
    let Some(recording) = recording else {
        let sender = ui.clone();
        let starts = environment.clone();
        let start = move |_| {
            let ui_then = sender.clone();
            sender.send_then(
                StartRecording {
                    environment: starts.clone(),
                    mode: None,
                },
                move |recording: RecordingId| ui_then.notify(format!("Started {recording}"), false),
            );
        };
        return rsx! {
            div { class: "border-b border-edge px-3.5 py-2.5 {NOTE}",
                "No recording runs in "
                span { class: "font-mono", "{environment}" }
                ". The stream still shows calls as they come, but only a recording keeps them. "
                span { class: LINK, onclick: start, "Start recording" }
                " · or open a finished one in "
                span { class: LINK, onclick: move |_| { navigator.push(Route::Recordings {}); }, "Recordings" }
                "."
            }
        };
    };
    let open = {
        let recording = recording.clone();
        move |_| {
            let mut query = ui.recording_query;
            query.set(Some(RecordingQuery::new(recording.clone(), selector.clone())));
            navigator.push(Route::Recordings {});
        }
    };
    rsx! {
        div { class: "border-b border-edge px-3.5 py-2.5 {NOTE}",
            span { class: "mr-1.5 inline-block size-1.5 animate-pulse rounded-full bg-danger" }
            "Recording into "
            span { class: "font-mono text-body", "{recording}" }
            ". "
            span { class: LINK, onclick: open, "Query it in Recordings →" }
        }
    }
}

/// The index of the calls the traffic shows: each field as a facet, with its values and how many calls have each.
/// A click on a value adds it to the filter, or takes it away.
#[component]
fn TrafficIndex() -> Element {
    let ui = use_context::<Ui>();
    let mut all = use_signal(Vec::<Field>::new);
    let shown = ui.configuration().index_values_shown.get();
    let live = ui.live.read();
    // While no filter narrows the calls down, the APIs count every call since the start, from the statistics.
    let stats = live
        .shown_running()
        .zip(live.process())
        .and_then(|(running, process)| process.stats(&running.environment));
    let since_start = stats.filter(|_| live.filter().is_empty());
    let index = live.traffic().index(since_start);
    let calls = live.traffic().calls().len();
    let total = stats.map(|stats| stats.calls);
    let missed = stats.map_or(0, |stats| stats.missed_events);
    let apis_since_start = since_start.is_some();
    let facets: Vec<(IndexFacet, Vec<bool>, usize)> = index
        .into_iter()
        .map(|facet| {
            let hidden = if all.read().contains(&facet.field) {
                0
            } else {
                facet.values.len().saturating_sub(shown)
            };
            let on = facet
                .values
                .iter()
                .map(|value| live.filter().holds(&value.value))
                .collect();
            (facet, on, hidden)
        })
        .collect();
    rsx! {
        div { class: PANE_HEADER_INSET, "Index" span { class: "font-normal text-subtle", "of the {calls} shown" }
            if let Some(total) = total {
                span { class: "ml-auto font-normal text-subtle", "{total} since the start" }
            }
        }
        if apis_since_start {
            p { class: "border-b border-edge px-3.5 py-2 {NOTE}", "The APIs count every call since the start, until a filter narrows the calls down." }
        }
        if missed > 0 {
            p { class: "border-b border-edge px-3.5 py-2 {NOTE}", "{missed} events went uncounted: every number since the start is the least it can be." }
        }
        if facets.is_empty() {
            p { class: "px-3.5 py-2.5 {NOTE}", "The index fills as calls arrive." }
        }
        for (facet, on, hidden) in facets {
            div { key: "{facet.field}", class: "border-b border-edge px-3.5 pb-2",
                div { class: FACET_TITLE, "{Traffic::facet_title(facet.field)}" span { class: "font-normal text-faint", "{facet.values.len()}" } }
                for (value, on) in facet.values.iter().take(facet.values.len() - hidden).cloned().zip(on) {
                    FacetBar {
                        key: "{value.value}",
                        on,
                        count: value.calls,
                        most: facet.values.first().map_or(1, |first| first.calls),
                        onpick: {
                            let ui = ui.clone();
                            let picked = value.value.clone();
                            move |()| {
                                let mut live = ui.live;
                                live.write().toggle(picked.clone());
                                ui.changed();
                            }
                        },
                        FacetLabel { value: value.value }
                    }
                }
                if hidden > 0 {
                    div {
                        class: "cursor-pointer py-0.75 text-caption text-subtle hover:text-strong",
                        onclick: {
                            let field = facet.field;
                            move |_| all.write().push(field)
                        },
                        "Show {hidden} more"
                    }
                }
            }
        }
    }
}

/// Why the call someone looks at in the traffic came out the way it did, and every field it has.
#[component]
fn Inspector() -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(call) = live.inspected().cloned() else {
        return rsx! {};
    };
    let running = live.shown_running().cloned();
    let close = move |()| {
        let mut live = ui.live;
        live.write().inspect(None);
    };
    let ticked_first = ui.configuration().selector_ticked_first.clone();
    let separators = ui.configuration().pattern_separators.clone();
    let build = {
        let call = call.clone();
        let ui = ui.clone();
        move |()| build_from(&ui, SelectorFromCall::new(call.clone(), &ticked_first, &separators))
    };
    rsx! {
        CallInspector { call, running, onclose: close, onbuild: build }
    }
}

/// Builds a selector from a call of the traffic: the traffic follows the draft from here on, so the control plane
/// sends the calls it matches.
fn build_from(ui: &Ui, building: SelectorFromCall) {
    let mut live = ui.live;
    live.write().follow_draft(building.conditions());
    let mut held = ui.selector_from_traffic;
    held.set(Some(building));
    ui.changed();
}

/// The selector that someone builds from a call of the traffic. The traffic follows its draft, so the calls that it
/// shows are the calls that the selector matches, from the last tick on.
#[component]
fn TrafficSelectorPanel() -> Element {
    let ui = use_context::<Ui>();
    let mut building = ui.selector_from_traffic;
    let live = ui.live.read();
    let followed = live.traffic().received();
    // The clients of the calls that the draft followed, from the index of the traffic.
    let clients: Vec<(ClientId, u64)> = live
        .traffic()
        .index(None)
        .into_iter()
        .filter(|facet| facet.field == Field::ClientId)
        .flat_map(|facet| facet.values)
        .filter_map(|value| match value.value {
            FieldValue::ClientId(client) => Some((client, value.calls)),
            _ => None,
        })
        .collect();
    drop(live);
    let follow = ui.clone();
    let stop = ui.clone();
    rsx! {
        SelectorFromCallPanel {
            building,
            onchange: move |conditions| {
                let mut live = follow.live;
                live.write().follow_draft(conditions);
                follow.changed();
            },
            onclose: move |()| {
                building.set(None);
                let mut live = stop.live;
                live.write().stop_following_draft();
                stop.changed();
            },
            p { class: "mb-2.5 {NOTE}",
                "Live traffic follows this draft: the control plane sends only the calls it matches. Close the panel to follow your filter again."
            }
            MatchCard { caption: "Matched since the last tick", matched: followed, of: None, clients }
        }
    }
}

/// How many calls a selector matches, of how many when that is known, and from which clients, as a bar each.
#[component]
pub fn MatchCard(caption: &'static str, matched: u64, of: Option<u64>, clients: Vec<(ClientId, u64)>) -> Element {
    let most = clients.first().map_or(1, |(_, count)| (*count).max(1));
    rsx! {
        div { class: "text-small text-muted", "{caption}" }
        div { class: "mt-1 flex items-baseline gap-1.5",
            span { class: "text-title font-semibold tracking-tight text-strong", "{matched}" }
            if let Some(of) = of {
                span { class: "text-small text-subtle", "of {of}" }
            }
        }
        if !clients.is_empty() {
            div { class: "mt-2.5 flex flex-col gap-1",
                for (client, count) in clients {
                    ClientShare { key: "{client}", client: client.to_string(), count, most }
                }
            }
        }
    }
}

/// One client of the matched calls, with its calls as a bar in its colour.
#[component]
fn ClientShare(client: String, count: u64, most: u64) -> Element {
    #[expect(
        clippy::cast_precision_loss,
        reason = "a bar is as wide as a share, and needs no exact count"
    )]
    let width = (count as f64 / most as f64 * 100.0).max(2.0);
    rsx! {
        div { class: "flex h-5.5 items-center gap-2.5 text-small text-body",
            span { class: "flex w-32 min-w-0 shrink-0 items-center gap-1.75",
                ClientDot { client: client.clone() }
                span { class: "truncate", "{client}" }
            }
            span { class: "h-1.25 flex-1 overflow-hidden rounded-full bg-track",
                span { class: "block h-full rounded-full bg-accent", style: "width:{width}%" }
            }
            span { class: "w-10 shrink-0 text-right font-mono text-tiny text-subtle", "{count}" }
        }
    }
}

/// Why a call came out the way it did, and every field it has. `running` is the environment of the call while it
/// runs, whose rules name the rules of the explanation.
#[component]
pub fn CallInspector(
    call: Call,
    running: Option<RunningEnvironment>,
    onclose: EventHandler,
    onbuild: Option<EventHandler>,
) -> Element {
    let verdict = call.verdict();
    let lied = !verdict.is_pass();
    let verdict_text = if lied {
        verdict.to_string()
    } else {
        "no lie applied".to_owned()
    };
    let api = api_of(&call);
    let version = value(&call, Field::ApiVersion).map(|version| version.to_string());
    let time = since_start(call.timing().arrived_at());
    let waited = call
        .timing()
        .client_waited()
        .map_or_else(|| "no answer".to_owned(), length);
    let backend = call.timing().backend_took().map(length);
    let truth = truth(&call);
    let received = delivered(call.delivered());
    let lines: Vec<RuleExplanation> = call.explanation().rules().to_vec();
    let failure = call.explanation().failure().map(ToString::to_string);
    let groups: Vec<(&'static str, Vec<(Field, String)>)> = FieldGroup::ALL
        .into_iter()
        .map(|group| {
            let fields = group
                .fields()
                .iter()
                .filter_map(|field| {
                    let values = values(&call, *field);
                    (!values.is_empty()).then(|| {
                        let text = values.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
                        (*field, text)
                    })
                })
                .collect();
            (group_title(group), fields)
        })
        .collect();
    rsx! {
        div { class: "border-b border-edge px-4 pt-3.5 pb-3",
            div { class: "flex items-center gap-2",
                if let Some(api) = api { ApiPill { api, version } }
                span { class: "font-mono text-caption text-subtle", "call {call.id()}" }
                span { class: "flex-1" }
                button { class: ICON_BUTTON, title: "Close", onclick: move |_| onclose.call(()), Icon { shape: Shape::Close } }
            }
            div { class: "mt-2 font-mono text-tiny text-subtle", "{time} · {call.connection()} · waited {waited}" }
            if let Some(onbuild) = onbuild {
                button { class: "{BUTTON} mt-3", title: "Tick the fields of this call to build a selector, and see what it matches", onclick: move |_| onbuild.call(()),
                    Icon { shape: Shape::Hash, size: 12 }
                    "Selector from this call"
                }
            }
        }
        div { class: "mx-4 mt-3.5 mb-1 flex flex-col gap-2.5 rounded-lg border border-edge-strong bg-raised px-3.5 py-3",
            h5 { class: "flex items-center gap-2 text-compact font-medium text-strong",
                span { class: if lied { "size-2 shrink-0 rounded-full bg-warning" } else { "size-2 shrink-0 rounded-full bg-armed" } }
                if lied { "Lied" } else { "Pass" }
                span { class: "truncate font-normal text-subtle", "{verdict_text}" }
            }
            div { class: "flex flex-col gap-1 text-small text-muted",
                Fact { label: "Truth", text: truth }
                Fact { label: "Delivered", text: received }
                if let Some(backend) = backend {
                    Fact { label: "Backend", text: format!("took {backend}") }
                }
            }
            if lines.is_empty() {
                div { class: "border-t border-edge pt-2.25 {NOTE}", "No armed rule matched this call." }
            }
            for line in lines {
                ExplanationLine { key: "{line.rule()}", line, running: running.clone() }
            }
            if let Some(failure) = failure {
                div { class: "border-t border-edge pt-2.25 text-caption text-danger", "GaslightMQ failed on this call: {failure}" }
            }
        }
        for (title, fields) in groups {
            if !fields.is_empty() {
                div { class: "px-4 pt-3.5 pb-1 text-tiny font-medium text-subtle", "{title}" }
                for (field, text) in fields {
                    div { key: "{field}", class: "flex min-h-6.5 items-center gap-2.5 px-4 py-0.5 font-mono text-caption",
                        span { class: "w-30 shrink-0 text-muted", "{field}" }
                        span { class: "min-w-0 break-all text-body", "{text}" }
                    }
                }
            }
        }
    }
}

/// One rule the call touched: how far it got, and what it did.
#[component]
fn ExplanationLine(line: RuleExplanation, running: Option<RunningEnvironment>) -> Element {
    let status = running.as_ref().and_then(|running| {
        let name = line.rule().as_str().parse().ok()?;
        rule_status(running, &name).cloned()
    });
    let label = status
        .as_ref()
        .map_or_else(|| line.rule().to_string(), |status| rule_label(&status.rule));
    let statuses: Vec<ExplanationStatus> = line.statuses().collect();
    let text = line.to_string();
    let lie = line.lie().and_then(|fate| {
        fate.applied()
            .is_some()
            .then(|| (Tone::of(fate.lie().lie()), fate.lie().to_string()))
    });
    rsx! {
        div { class: "flex flex-col gap-1.5 border-t border-edge pt-2.25",
            div { class: "flex min-w-0 items-center gap-1.75 text-compact font-medium text-strong",
                if let Some(status) = &status {
                    StateIcon { state: status.state, size: 12 }
                }
                span { class: "truncate", "{label}" }
                span { class: "flex-1" }
                if let Some((tone, text)) = lie {
                    LieBadge { tone, text }
                }
            }
            div { class: "flex flex-wrap items-center gap-1.25 text-caption text-muted",
                for status in statuses {
                    span { class: step_class(status), "{status.name()}" }
                }
            }
            div { class: "break-all font-mono text-micro leading-normal text-muted", "{text}" }
        }
    }
}

/// How a step of an explanation looks: an applied lie stands out, a lost one warns.
fn step_class(status: ExplanationStatus) -> &'static str {
    match status {
        ExplanationStatus::Applied => "inline-flex min-h-4.75 items-center rounded bg-armed/12 px-1.5 text-armed",
        ExplanationStatus::Shadowed | ExplanationStatus::PreEmpted => {
            "inline-flex min-h-4.75 items-center rounded bg-warning/12 px-1.5 text-warning"
        }
        ExplanationStatus::Matched | ExplanationStatus::Rolled | ExplanationStatus::Fired => {
            "inline-flex min-h-4.75 items-center rounded bg-selected px-1.5"
        }
    }
}

/// One fact of a call: a label, and its value in a monospace.
#[component]
fn Fact(label: &'static str, text: String) -> Element {
    rsx! {
        div { class: "flex gap-2.5",
            span { class: "w-17 shrink-0", "{label}" }
            span { class: "min-w-0 break-all font-mono text-caption text-body", "{text}" }
        }
    }
}

/// What the backend answered, as the outcome and the errors of the call say.
fn truth(call: &Call) -> String {
    let outcomes: Vec<String> = values(call, Field::Outcome).iter().map(ToString::to_string).collect();
    let errors: Vec<String> = values(call, Field::ErrorCode).iter().map(ToString::to_string).collect();
    match (outcomes.is_empty(), errors.is_empty()) {
        (true, _) => "none: the request did not reach the backend".to_owned(),
        (false, true) => outcomes.join(", "),
        (false, false) => format!("{} · {}", outcomes.join(", "), errors.join(", ")),
    }
}

/// The title of a group of fields.
pub fn group_title(group: FieldGroup) -> &'static str {
    match group {
        FieldGroup::Connection => "Connection",
        FieldGroup::Request => "Request",
        FieldGroup::Learned => "Client context · learned from other connections",
        FieldGroup::Response => "Response · the truth",
    }
}
