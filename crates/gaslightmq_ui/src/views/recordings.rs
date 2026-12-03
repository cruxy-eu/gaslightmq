//! Every recording of the process: starting and stopping the one of the environment shown, opening any, and querying
//! the one that is open with a saved selector, a draft or a filter built on its index.

use dioxus::prelude::*;
use gaslightmq_control_api::call::{Call, CallId};
use gaslightmq_control_api::environment::{EnvironmentName, RecordingMode};
use gaslightmq_control_api::field::{Field, FieldValue};
use gaslightmq_control_api::journal::{RecordedName, RecordingId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::{Condition, Glob, Selector, SelectorName};

use crate::app::{Route, Ui};
use crate::call_selector::SelectorFromCall;
use crate::components::{ApiPill, ClientDot, ConditionChip, FacetBar, FacetLabel, Icon, InspectorPanel, Shape};
use crate::history::Subject;
use crate::live::Live;
use crate::recordings::{Answered, Opened, QueryMode, RecordingInProcess, RecordingQuery, RecordingState};
use crate::style::{
    BUTTON, BUTTON_GHOST, CODE, CRUMB, EMPTY, FACET_TITLE, HEADER, LINK, MENU_BELOW, MENU_ITEM, MENU_SECTION, NOTE,
    PANE_HEADER, PANE_HEADER_INSET, SEGMENT, SEGMENT_ON, SEGMENTS, TAG,
};
use crate::text::{share, since_start, value};
use crate::views::SaveSelectorSheet;
use crate::views::SelectorFromCallPanel;
use crate::views::record::{CallInspector, MatchCard, Outcome, api_of, details, topics};

/// A recording in the list, while it is not open.
const ROW: &str = "flex cursor-pointer flex-col gap-1 border-b border-edge/50 px-3.5 py-2.5 hover:bg-hover";

/// The recording that is open.
const ROW_ON: &str = "flex cursor-pointer flex-col gap-1 border-b border-edge/50 bg-selected px-3.5 py-2.5";

/// A call of the answer, while nobody looks at it.
const CALL: &str =
    "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 px-5 text-small hover:bg-hover";

/// The call someone looks at.
const CALL_ON: &str = "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 bg-accent/12 px-5 text-small ring-1 ring-accent/40 ring-inset";

/// Every recording of the process, and the one that is open.
#[component]
pub fn Recordings() -> Element {
    let ui = use_context::<Ui>();
    let inspected = use_signal(|| None::<CallId>);
    // The open recording stays as it is; the first time, the view opens the one that runs in the environment shown,
    // or its newest, or the newest of the process.
    let (live_signal, query_signal) = (ui.live, ui.recording_query);
    use_effect(move || {
        let live = live_signal.read();
        let query = query_signal.read();
        let ids = live.recordings().ids();
        let open = query.as_ref().is_some_and(|query| ids.contains(query.recording()));
        if open || ids.is_empty() {
            return;
        }
        let shown = live.shown_running();
        let pick = shown
            .and_then(|running| running.recording.clone())
            .filter(|running| ids.contains(running))
            .or_else(|| {
                let groups = live.recordings().by_environment(live.shown());
                groups.first().and_then(|(_, ids)| ids.first().map(|id| (*id).clone()))
            });
        let saved = live.process().and_then(|process| {
            process
                .definitions()
                .selectors
                .first()
                .map(|selector| selector.name().clone())
        });
        drop(query);
        drop(live);
        if let Some(pick) = pick {
            let mut query = query_signal;
            query.set(Some(RecordingQuery::new(pick, saved)));
        }
    });
    // The query of the open recording asks the control plane whenever it asks something else.
    {
        let ui = ui.clone();
        use_effect(move || {
            let wants = ui
                .recording_query
                .read()
                .as_ref()
                .is_some_and(RecordingQuery::wants_sending);
            if wants {
                send_query(&ui);
            }
        });
    }
    let live = ui.live.read();
    let header = rsx! {
        div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Disk, size: 15 } } "Recordings" }
        span { class: "text-subtle", "·" }
        span { class: "truncate text-small text-muted", "what the engine kept of the traffic · a query reads a whole recording, where Live traffic follows the stream" }
    };
    if live.process().is_none() {
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "Connecting to the control plane…" }
        };
    }
    rsx! {
        div { class: HEADER,
            {header}
            span { class: "flex-1" }
            RecordingControl {}
        }
        div { class: "flex min-h-0 flex-1",
            div { class: "min-h-0 w-63 shrink-0 overflow-auto border-r border-edge", RecordingList { inspected } }
            div { class: "min-h-0 min-w-0 flex-1 overflow-auto", OpenRecording { inspected } }
            InspectorPanel { width: "w-80", Side { inspected } }
        }
    }
}

/// Sends what the query of the open recording asks, and hands the answers back to it.
fn send_query(ui: &Ui) {
    let mut query = ui.recording_query;
    let (request, index) = {
        let mut query = query.write();
        let Some(query) = query.as_mut() else {
            return;
        };
        (query.to_send(), query.index_to_send())
    };
    if let Some(request) = request {
        let asked = request.clone();
        ui.ask(request, move |answer| {
            if let Some(query) = query.write().as_mut() {
                query.answered(&asked, answer);
            }
        });
    }
    if let Some(index) = index {
        let asked = index.clone();
        ui.ask(index, move |answer| {
            if let Some(query) = query.write().as_mut() {
                query.indexed(&asked, answer);
            }
        });
    }
}

/// Opens `recording` in the view, with the first selector of the workspace.
fn open(ui: &Ui, recording: RecordingId) {
    let saved = ui.live.peek().process().and_then(|process| {
        process
            .definitions()
            .selectors
            .first()
            .map(|selector| selector.name().clone())
    });
    let mut query = ui.recording_query;
    query.set(Some(RecordingQuery::new(recording, saved)));
}

/// Starts a recording of the environment shown, in a mode of its menu, or stops the one it writes.
#[component]
fn RecordingControl() -> Element {
    let ui = use_context::<Ui>();
    let mut menu = use_signal(|| false);
    let live = ui.live.read();
    let Some(running) = live.shown_running() else {
        return rsx! {};
    };
    let environment = running.environment.clone();
    if let Some(recording) = running.recording.clone() {
        let sender = ui.clone();
        let stop = move |_| {
            let ui_then = sender.clone();
            let recording = recording.clone();
            sender.send_then(
                StopRecording {
                    environment: environment.clone(),
                },
                move |end: RecordingEnd| {
                    ui_then.notify(format!("Stopped {recording} · {} calls", end.calls), false);
                },
            );
        };
        return rsx! {
            button { class: BUTTON, onclick: stop,
                i { class: "size-1.75 shrink-0 animate-pulse rounded-full bg-danger" }
                "Stop recording"
            }
        };
    }
    // The mode of the environment: the one it names, or the one of its kind.
    let own = live.process().and_then(|process| {
        process
            .definitions()
            .environments
            .iter()
            .find(|defined| defined.name() == &environment)
            .map(|defined| {
                defined
                    .recording()
                    .unwrap_or_else(|| defined.instances().default_recording())
            })
    });
    rsx! {
        div { class: "relative",
            button { class: BUTTON, onclick: move |_| menu.toggle(),
                Icon { shape: Shape::Record, size: 12 }
                "Start recording"
                Icon { shape: Shape::Chevron, size: 11 }
            }
            if menu() {
                div { class: MENU_BELOW,
                    div { class: MENU_SECTION, "start-recording · {environment}" }
                    for mode in [RecordingMode::MetadataOnly, RecordingMode::Full] {
                        ModeItem { key: "{mode.name()}", environment: environment.clone(), mode, own: own == Some(mode), onpick: move |()| menu.set(false) }
                    }
                }
            }
        }
    }
}

/// One mode in the menu that starts a recording: the mode of the environment, or one for this recording alone.
#[component]
fn ModeItem(environment: EnvironmentName, mode: RecordingMode, own: bool, onpick: EventHandler) -> Element {
    let ui = use_context::<Ui>();
    let label = match mode {
        RecordingMode::Full => "Full",
        RecordingMode::MetadataOnly => "Metadata-only",
    };
    let start = move |_| {
        let ui_then = ui.clone();
        // The mode of the environment is what a start without a mode records with.
        let start = StartRecording {
            environment: environment.clone(),
            mode: (!own).then_some(mode),
        };
        ui.send_then(start, move |recording: RecordingId| {
            ui_then.notify(format!("Started {recording} · {}", mode.name()), false);
            open(&ui_then, recording);
        });
        onpick.call(());
    };
    rsx! {
        div { class: MENU_ITEM, onclick: start,
            span { class: "text-strong", "{label}" }
            span { class: "flex-1" }
            span { class: "text-caption text-subtle", if own { "the mode of the environment" } else { "for this recording only" } }
        }
    }
}

/// Every recording of the process, by environment.
#[component]
fn RecordingList(inspected: Signal<Option<CallId>>) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let query = ui.recording_query.read();
    let open_id = query.as_ref().map(|query| query.recording().clone());
    let recordings = live.recordings();
    let shown = live.shown();
    let count = recordings.ids().len();
    let failure = recordings.list_failure().map(ToOwned::to_owned);
    let listed = recordings.is_listed();
    let groups: Vec<(RecordedName, bool, Vec<RecordingId>)> = recordings
        .by_environment(shown)
        .into_iter()
        .map(|(environment, ids)| {
            let is_shown = shown.is_some_and(|shown| shown.as_str() == environment.as_str());
            (environment, is_shown, ids.into_iter().cloned().collect())
        })
        .collect();
    let again = move |_| {
        let mut live = ui.live;
        live.write().recordings_mut().list_again();
    };
    rsx! {
        div { class: PANE_HEADER, "Recordings" span { class: "font-normal text-subtle", "{count} in this process" } }
        if let Some(failure) = failure {
            div { class: "flex flex-col items-start gap-2 px-3.5 py-3 text-small text-danger",
                "The recordings were not listed: {failure}"
                button { class: BUTTON, onclick: again, "List again" }
            }
        } else if !listed {
            div { class: "px-3.5 py-3 {NOTE}", "Listing the recordings…" }
        } else if count == 0 {
            div { class: "px-3.5 py-3 {NOTE}", "The process keeps no recording yet. Start one for the environment shown." }
        }
        for (environment, is_shown, ids) in groups {
            div { key: "{environment}", class: "flex items-center gap-1.5 px-3.5 pt-3 pb-1 text-tiny font-medium text-subtle",
                span { class: "font-mono", "{environment}" }
                span { class: "text-faint", "·" }
                if is_shown { "this environment" } else { "another environment" }
            }
            for id in ids {
                RecordingRow { key: "{id}", on: open_id.as_ref() == Some(&id), inspected, id }
            }
        }
        p { class: "px-3.5 py-3 {NOTE}",
            "An environment writes one recording at a time. Start and stop name the environment; any recording of the process opens here, whatever its environment."
        }
    }
}

/// One recording of the list: when it started, its mode, its calls, and where it stands.
#[component]
fn RecordingRow(id: RecordingId, on: bool, inspected: Signal<Option<CallId>>) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let environments = live.process().map_or_default(|process| process.environments().to_vec());
    let started = id.started().to_string();
    let (mode, state, calls) = match live.recordings().status(&id) {
        Some(Opened::Open(status)) => {
            let shown = RecordingInProcess::new(status, &environments);
            (
                Some(status.description.mode.name()),
                Some(shown.state()),
                shown.calls().map(|calls| format!("{calls} calls")),
            )
        }
        _ => (None, None, None),
    };
    let runs = state == Some(RecordingState::Runs);
    let pick = {
        let id = id.clone();
        let ui = ui.clone();
        move |_| {
            let mut inspected = inspected;
            inspected.set(None);
            open(&ui, id.clone());
        }
    };
    rsx! {
        div { class: if on { ROW_ON } else { ROW }, onclick: pick,
            div { class: "flex items-center gap-2",
                i { class: if runs { "size-2 shrink-0 animate-pulse rounded-full bg-danger ring-3 ring-danger/20" } else { "size-2 shrink-0 rounded-full bg-subtle" } }
                span { class: "truncate font-medium text-strong", "{started}" }
                span { class: "flex-1" }
                if let Some(mode) = mode {
                    span { class: TAG, "{mode}" }
                }
            }
            div { class: "flex items-center gap-1.5 pl-4 text-caption",
                if let Some(calls) = calls {
                    span { class: "font-mono text-muted", "{calls}" }
                    span { class: "text-faint", "·" }
                }
                if let Some(state) = state {
                    span { class: if runs { "text-danger" } else if state.went_wrong() { "text-warning" } else { "text-muted" }, "{state.label()}" }
                }
            }
            div { class: "truncate pl-4 font-mono text-micro text-subtle", "{id}" }
        }
    }
}

/// The recording that is open: what it is, and the query of its calls.
#[component]
fn OpenRecording(inspected: Signal<Option<CallId>>) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let live = ui.live.read();
    let query = ui.recording_query.read();
    let Some(query) = query.as_ref() else {
        return rsx! {
            div { class: EMPTY, "Open a recording on the left, or start one." }
        };
    };
    let id = query.recording().clone();
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let status = match live.recordings().status(&id) {
        Some(Opened::Open(status)) => status.clone(),
        Some(Opened::Failed { reason }) => {
            let reason = reason.clone();
            let again = move |_| {
                let mut live = ui.live;
                live.write().recordings_mut().open_again(&id);
            };
            return rsx! {
                div { class: EMPTY,
                    p { class: "text-danger", "The recording did not open: {reason}" }
                    button { class: BUTTON, onclick: again, "Open again" }
                }
            };
        }
        Some(Opened::Asked) | None => {
            return rsx! {
                div { class: EMPTY, "Opening {id}…" }
            };
        }
    };
    let shown_environment = live.shown().cloned();
    let recording = RecordingInProcess::new(&status, process.environments());
    let state = recording.state();
    let runs = state == RecordingState::Runs;
    let description = &status.description;
    let environment = id.environment().clone();
    let is_shown = shown_environment
        .as_ref()
        .is_some_and(|shown| shown.as_str() == environment.as_str());
    let backend = match description.backend {
        BackendKind::Upstream => "upstream",
        BackendKind::Simulated => "simulated",
    };
    let armed: Vec<String> = description.armed.iter().map(ToString::to_string).collect();
    let scenario = description.scenario.as_ref().map(|scenario| {
        scenario.step.as_ref().map_or_else(
            || scenario.scenario.to_string(),
            |step| format!("{} at step {step}", scenario.scenario),
        )
    });
    // The journal of the environment shows the entries of the recording while it holds them.
    let stretch = recording.stretch().filter(|_| {
        is_shown
            && shown_environment.as_ref().is_some_and(|shown| {
                live.journals()
                    .of(shown)
                    .is_some_and(|journal| journal.entries().any(|entry| recording.holds(entry)))
            })
    });
    let journal_after = description.journal_after;
    let started = description.started().to_string();
    let clock = since_start(description.clock);
    let entries = status.entries;
    let end_calls = recording.calls();
    let follow = move |_| {
        navigator.push(Route::Record {});
    };
    let shows_journal_link = stretch.is_some();
    let to_journal = move |_| {
        if let Some(stretch) = stretch.clone() {
            let mut filter = ui.journal_filter;
            filter.write().hold_to(Some(stretch));
            navigator.push(Route::Journal {});
        }
    };
    rsx! {
        div { class: "px-5 pt-4 pb-1",
            div { class: "flex items-center gap-2",
                i { class: if runs { "size-2 shrink-0 animate-pulse rounded-full bg-danger ring-3 ring-danger/20" } else { "size-2 shrink-0 rounded-full bg-subtle" } }
                span { class: "font-mono text-compact text-strong", "{id}" }
                span { class: "flex-1" }
                if runs && is_shown {
                    button { class: BUTTON_GHOST, onclick: follow, Icon { shape: Shape::Record, size: 12 } "Follow the stream in Live traffic" }
                }
            }
            div { class: "mt-3.5 flex flex-col gap-1.75 text-small",
                Described { label: "Environment",
                    span { class: "font-mono text-body", "{environment}" }
                    if !is_shown { span { class: "text-subtle", " · another environment" } }
                }
                Described { label: "Started",
                    span { class: "font-mono text-body", "{started}" }
                    span { class: "text-subtle", " · {clock} on the clock of the environment" }
                }
                Described { label: "Backend", span { class: "text-body", "{backend}" } }
                Described { label: "Mode",
                    span { class: "text-body", "{description.mode.name()}" }
                    if description.mode == RecordingMode::MetadataOnly {
                        span { class: "text-subtle", " · record keys, values and headers dropped" }
                    }
                }
                Described { label: "Armed",
                    if armed.is_empty() {
                        span { class: "text-subtle", "nothing at the start" }
                    } else {
                        span { class: "inline-flex flex-wrap gap-1",
                            for rule in armed {
                                span { key: "{rule}", class: TAG, "{rule}" }
                            }
                        }
                        span { class: "text-subtle", " at the start, highest priority first" }
                    }
                }
                Described { label: "Scenario",
                    if let Some(scenario) = scenario {
                        span { class: "text-body", "{scenario}" }
                    } else {
                        span { class: "text-subtle", "none active at the start" }
                    }
                }
                Described { label: "Journal",
                    if let Some(after) = journal_after {
                        span { class: "text-body", "entries after " span { class: "font-mono", "{after}" } }
                    } else {
                        span { class: "text-body", "its entries begin with the environment" }
                    }
                    if shows_journal_link {
                        span { class: "{LINK} ml-1", onclick: to_journal, "· show them in the Journal" }
                    } else if !is_shown {
                        span { class: "text-subtle", " · in the journal of {environment}" }
                    }
                }
                Described { label: "Entries",
                    span { class: "font-mono text-body", "{entries}" }
                    span { class: "text-subtle", " · sessions, calls and journal entries" }
                }
                Described { label: "End",
                    span { class: if runs { "text-danger" } else if state.went_wrong() { "text-warning" } else { "text-body" },
                        if runs { "none yet · it runs" } else { "{state.label()}" }
                    }
                    if let Some(calls) = end_calls {
                        span { class: "text-subtle", " · {calls} calls" }
                    }
                    if state == RecordingState::CutShort {
                        span { class: "text-subtle", " · opens up to its last commit" }
                    }
                }
            }
        }
        QueryBar {}
        Answer { runs, total: end_calls, inspected }
    }
}

/// A label and what the recording says of it.
#[component]
fn Described(label: &'static str, children: Element) -> Element {
    rsx! {
        div { class: "flex items-baseline gap-3",
            span { class: "w-21 shrink-0 text-muted", "{label}" }
            span { class: "min-w-0 flex-1", {children} }
        }
    }
}

/// How the query asks: a saved selector, a draft, or a filter, with the conditions of each.
#[component]
fn QueryBar() -> Element {
    let ui = use_context::<Ui>();
    let mut picking = use_signal(|| false);
    let mut saving = use_signal(|| false);
    let live = ui.live.read();
    let query = ui.recording_query.read();
    let (Some(query), Some(process)) = (query.as_ref(), live.process()) else {
        return rsx! {};
    };
    let selectors: Vec<Selector> = process.definitions().selectors.clone();
    let mode = query.mode();
    let picked: Option<Selector> = query
        .selector()
        .and_then(|name| selectors.iter().find(|selector| selector.name() == name))
        .cloned();
    let saved_conditions: Vec<Condition> = picked
        .as_ref()
        .map_or_default(|selector| selector.conditions().iter().cloned().collect());
    let filtered = query.conditions().cloned().unwrap_or_default();
    let conditions: Vec<Condition> = filtered.iter().cloned().collect();
    let draft = query.draft().cloned();
    let selector_name = query.selector().map_or_default(ToString::to_string);
    let request = serde_json::to_string(&OperationRequest::new(RequestSurface::Ui, query.request()))
        .unwrap_or_else(|error| error.to_string());
    let switch = move |to: QueryMode| {
        let mut query = ui.recording_query;
        let saved = ui
            .live
            .peek()
            .process()
            .map_or_default(|process| process.definitions().selectors.clone());
        if let Some(query) = query.write().as_mut() {
            match to {
                QueryMode::Saved => match query.mode() {
                    QueryMode::Draft => query.discard(),
                    QueryMode::Filter => {
                        if let Some(first) = saved.first() {
                            query.pick(first.name().clone());
                        }
                    }
                    QueryMode::Saved => {}
                },
                QueryMode::Draft => {
                    let edited = query
                        .selector()
                        .and_then(|name| saved.iter().find(|selector| selector.name() == name))
                        .or_else(|| saved.first())
                        .cloned();
                    if let (Some(edited), true) = (edited, query.mode() != QueryMode::Draft) {
                        query.edit(edited);
                    }
                }
                QueryMode::Filter => query.filter(),
            }
        }
    };
    let save_draft = {
        let ui = ui.clone();
        let draft = draft.clone();
        move |_| {
            let Some(draft) = draft.clone() else {
                return;
            };
            let name = draft.name().clone();
            let expects = ui.expects(&Subject::Definition(DefinitionRef::Selector(name.clone())));
            let ui_then = ui.clone();
            ui.send_then(
                UpdateDefinition {
                    expects,
                    definition: draft,
                },
                move |_: Revised| {
                    ui_then.notify(
                        format!("Saved the selector {name} · every rule that uses it follows"),
                        false,
                    );
                    let mut query = ui_then.recording_query;
                    if let Some(query) = query.write().as_mut() {
                        query.pick(name);
                    }
                },
            );
        }
    };
    let has_selectors = !selectors.is_empty();
    rsx! {
        div { class: "mt-3.5 flex min-h-11 flex-wrap items-center gap-1.5 border-y border-edge bg-band px-5 py-2",
            div { class: SEGMENTS,
                for each in QueryMode::ALL {
                    button {
                        key: "{each.label()}",
                        class: if each == mode { SEGMENT_ON } else { SEGMENT },
                        disabled: !has_selectors && each != QueryMode::Filter,
                        onclick: move |_| switch(each),
                        "{each.label()}"
                    }
                }
            }
            match mode {
                QueryMode::Saved => rsx! {
                    div { class: "relative",
                        button { class: BUTTON, onclick: move |_| picking.toggle(),
                            Icon { shape: Shape::Hash, size: 12 }
                            "{selector_name}"
                            Icon { shape: Shape::Chevron, size: 11 }
                        }
                        if picking() {
                            div { class: "absolute top-full left-0 z-60 mt-1.5 min-w-65 rounded-lg border border-edge-strong bg-popover p-1 shadow-xl shadow-scrim",
                                div { class: MENU_SECTION, "Saved selectors" }
                                for selector in selectors.clone() {
                                    div {
                                        key: "{selector.name()}",
                                        class: MENU_ITEM,
                                        onclick: {
                                            let name = selector.name().clone();
                                            move |_| {
                                                picking.set(false);
                                                let mut query = ui.recording_query;
                                                if let Some(query) = query.write().as_mut() {
                                                    query.pick(name.clone());
                                                }
                                            }
                                        },
                                        Icon { shape: Shape::Hash, size: 12 }
                                        span { class: "text-strong", "{selector.name()}" }
                                        if let Some(title) = selector.title() {
                                            span { class: "truncate text-caption text-subtle", "{title}" }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    for condition in saved_conditions {
                        ConditionChip { key: "{condition}", condition }
                    }
                    span { class: "flex-1" }
                    button { class: BUTTON_GHOST, onclick: move |_| switch(QueryMode::Draft), Icon { shape: Shape::Edit, size: 12 } "Edit as draft" }
                },
                QueryMode::Draft => rsx! {
                    span { class: "{TAG} text-accent-text", Icon { shape: Shape::Edit, size: 11 } "draft of {selector_name} · not saved" }
                    ConditionChips { conditions: conditions.clone(), empty: "No conditions: the draft matches every call" }
                    span { class: "flex-1" }
                    button { class: BUTTON_GHOST, onclick: move |_| switch(QueryMode::Saved), "Discard" }
                    button { class: BUTTON, onclick: save_draft, Icon { shape: Shape::Hash, size: 12 } "Save selector" }
                },
                QueryMode::Filter => rsx! {
                    ConditionChips { conditions: conditions.clone(), empty: "Click values in the index to build a filter" }
                    span { class: "flex-1" }
                    button {
                        class: BUTTON,
                        disabled: conditions.is_empty(),
                        title: if conditions.is_empty() { "Click values in the index first: a selector of every call selects nothing in particular" } else { "Save the conditions of the filter as a selector of the workspace" },
                        onclick: move |_| saving.set(true),
                        Icon { shape: Shape::Hash, size: 12 }
                        "Save as selector"
                    }
                },
            }
        }
        if saving() {
            SaveSelectorSheet {
                conditions: filtered,
                onsaved: move |name: SelectorName| {
                    saving.set(false);
                    let mut query = ui.recording_query;
                    if let Some(query) = query.write().as_mut() {
                        query.pick(name);
                    }
                },
                onclose: move |()| saving.set(false),
            }
        }
        pre { class: "mx-5 mt-3 {CODE}", span { class: "text-faint", "→ " } "{request}" }
    }
}

/// The conditions that someone can take away, each as a chip, or a hint while there is none.
#[component]
fn ConditionChips(conditions: Vec<Condition>, empty: &'static str) -> Element {
    let ui = use_context::<Ui>();
    if conditions.is_empty() {
        return rsx! {
            span { class: "text-small text-subtle", "{empty}" }
        };
    }
    rsx! {
        for condition in conditions {
            ConditionChip {
                key: "{condition}",
                onremove: {
                    let field = condition.field();
                    move |()| {
                        let mut query = ui.recording_query;
                        if let Some(query) = query.write().as_mut() {
                            query.clear(field);
                        }
                    }
                },
                condition,
            }
        }
    }
}

/// What the query answered: how many calls matched, and the page of them.
#[component]
fn Answer(runs: bool, total: Option<u64>, inspected: Signal<Option<CallId>>) -> Element {
    let ui = use_context::<Ui>();
    let query = ui.recording_query.read();
    let Some(query) = query.as_ref() else {
        return rsx! {};
    };
    let skip = query.skip();
    let (previous, next) = (query.has_previous_page(), query.has_next_page());
    let again = move |_| {
        let mut query = ui.recording_query;
        if let Some(query) = query.write().as_mut() {
            query.again();
        }
        let mut live = ui.live;
        let id = query.peek().as_ref().map(|query| query.recording().clone());
        if let Some(id) = id {
            live.write().recordings_mut().open_again(&id);
        }
    };
    let page = |forward: bool| {
        move |_| {
            let mut query = ui.recording_query;
            if let Some(query) = query.write().as_mut() {
                if forward {
                    query.next_page();
                } else {
                    query.previous_page();
                }
            }
        }
    };
    let card = |matched: Option<u64>, note: Element| {
        rsx! {
            div { class: "mx-5 mt-3 rounded-lg border border-edge-strong bg-raised px-3.5 py-3",
                div { class: "flex items-center gap-2",
                    span { class: "text-small text-muted", "Matches in this recording" }
                    span { class: "flex-1" }
                    if runs {
                        button { class: BUTTON_GHOST, onclick: again, "Query again" }
                    }
                }
                if let Some(matched) = matched {
                    div { class: "mt-1 flex items-baseline gap-2",
                        span { class: "text-title font-semibold tracking-tight text-strong", "{matched}" }
                        if let Some(total) = total {
                            span { class: "text-small text-muted", "of {total} calls · {share(matched, total)}" }
                        }
                    }
                }
                div { class: "mt-1.5 {NOTE}", {note} }
            }
        }
    };
    match query.answer() {
        Answered::Waiting => card(None, rsx! { "Asking the control plane…" }),
        Answered::Failed { reason } => card(None, rsx! { span { class: "text-danger", "{reason}" } }),
        Answered::Answer(answer) => {
            let matched = answer.matched;
            let unreadable = answer.unreadable;
            let calls: Vec<Call> = answer.calls.clone();
            let count = calls.len();
            let first = skip + 1;
            let last = skip + u64::try_from(count).unwrap_or(u64::MAX);
            let note = rsx! {
                if runs {
                    "The recording runs: the query read it as far as the environment had handed calls over when it asked."
                } else {
                    "The recording ended, so its pages never move."
                }
                if unreadable > 0 {
                    span { class: "text-warning", " {unreadable} damaged entries are left out." }
                }
            };
            rsx! {
                {card(Some(matched), note)}
                div { class: "sticky top-0 z-2 mt-3 flex h-8 items-center gap-2.5 border-b border-edge bg-panel px-5 text-caption text-subtle",
                    span { class: "w-12 shrink-0", "Call" }
                    span { class: "w-31 shrink-0", "Client · connection" }
                    span { class: "w-37.5 shrink-0", "API" }
                    span { class: "min-w-0 flex-1", "Topics · details" }
                    span { class: "w-37.5 shrink-0", "Verdict" }
                }
                if calls.is_empty() {
                    div { class: "px-5 py-4 text-center {NOTE}", "No call of this recording matches." }
                }
                for call in calls {
                    MatchedCall { key: "{call.id()}", on: inspected() == Some(call.id()), inspected, call }
                }
                if matched > 0 {
                    div { class: "flex items-center gap-2 px-5 pt-3 pb-5 text-small text-subtle",
                        "Calls {first}–{last} of {matched} · in the order of the recording · {count} in this answer"
                        span { class: "flex-1" }
                        if previous {
                            button { class: BUTTON_GHOST, onclick: page(false), "Previous" }
                        }
                        if next {
                            button { class: BUTTON, onclick: page(true), "Next " span { class: "font-mono text-subtle", "skip {last}" } }
                        }
                    }
                }
            }
        }
    }
}

/// One call that the query matched.
#[component]
fn MatchedCall(call: Call, on: bool, inspected: Signal<Option<CallId>>) -> Element {
    let id = call.id();
    let client = value(&call, Field::ClientId);
    let api = api_of(&call);
    let version = value(&call, Field::ApiVersion).map(|version| version.to_string());
    let topics = topics(&call);
    let group = value(&call, Field::Group);
    let connection = call.connection();
    // The whole of what a narrow column cuts short, for the pointer to read.
    let details = details(&topics, group.as_ref(), None);
    let mut inspected = inspected;
    rsx! {
        div { class: if on { CALL_ON } else { CALL }, onclick: move |_| inspected.set(if on { None } else { Some(id) }),
            span { class: "w-12 shrink-0 whitespace-nowrap font-mono text-tiny tabular-nums text-subtle", "{id}" }
            div { class: "flex w-31 min-w-0 shrink-0 items-center gap-1.5 text-body",
                if let Some(client) = &client {
                    ClientDot { client: client.to_string() }
                }
                span { class: "truncate",
                    if let Some(client) = client { "{client}" } else { span { class: "text-subtle", "anonymous" } }
                }
                span { class: "shrink-0 font-mono text-tiny text-subtle", "{connection}" }
            }
            div { class: "w-37.5 shrink-0",
                if let Some(api) = api { ApiPill { api, version } }
            }
            div { class: "flex min-w-0 flex-1 items-center gap-1.5 overflow-hidden whitespace-nowrap text-muted", title: "{details}",
                for (topic, partitions) in topics {
                    span { key: "{topic}", class: "text-body", "{topic}" }
                    if !partitions.is_empty() {
                        span { class: "font-mono text-micro text-subtle", "[{partitions}]" }
                    }
                }
                if let Some(group) = group {
                    span { class: "text-faint", "·" }
                    span { "group {group}" }
                }
            }
            Outcome { call: call.clone() }
        }
    }
}

/// The side of the view: the call someone looks at, or the index of the recording.
#[component]
fn Side(inspected: Signal<Option<CallId>>) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let query = ui.recording_query.read();
    let Some(query) = query.as_ref() else {
        return rsx! {
            div { class: PANE_HEADER_INSET, "Index" }
        };
    };
    if ui.selector_from_recording.read().is_some() {
        return rsx! { RecordingSelectorPanel {} };
    }
    let looked_at = match (inspected(), query.answer()) {
        (Some(id), Answered::Answer(answer)) => answer.calls.iter().find(|call| call.id() == id).cloned(),
        _ => None,
    };
    if let Some(call) = looked_at {
        let running = live.process().and_then(|process| {
            process
                .environments()
                .iter()
                .find(|running| running.environment.as_str() == query.recording().environment().as_str())
                .cloned()
        });
        let metadata_only = matches!(
            live.recordings().status(query.recording()),
            Some(Opened::Open(status)) if status.description.mode == RecordingMode::MetadataOnly
        );
        let ticked_first = ui.configuration().selector_ticked_first.clone();
        let separators = ui.configuration().pattern_separators.clone();
        let mut inspected = inspected;
        return rsx! {
            CallInspector {
                call: call.clone(),
                running,
                onclose: move |()| inspected.set(None),
                onbuild: move |()| {
                    let building = SelectorFromCall::new(
                        call.clone(),
                        &ticked_first,
                        &separators,
                    );
                    let mut query = ui.recording_query;
                    if let Some(query) = query.write().as_mut() {
                        query.filter_with(building.conditions());
                    }
                    let mut held = ui.selector_from_recording;
                    held.set(Some(building));
                },
            }
            if metadata_only {
                p { class: "px-4 py-2 {NOTE}", "Metadata-only: the frames are kept without the keys, values and headers of their records." }
            }
        };
    }
    rsx! { Index {} }
}

/// The selector that someone builds from a call of the recording. Its conditions are the filter of the query, so the
/// answer shows every call of the recording that it matches.
#[component]
fn RecordingSelectorPanel() -> Element {
    let ui = use_context::<Ui>();
    let mut building = ui.selector_from_recording;
    let query = ui.recording_query.read();
    let matched = match query.as_ref().map(RecordingQuery::answer) {
        Some(Answered::Answer(answer)) => Some(answer.matched),
        _ => None,
    };
    rsx! {
        SelectorFromCallPanel {
            building,
            onchange: move |conditions| {
                let mut query = ui.recording_query;
                if let Some(query) = query.write().as_mut() {
                    query.filter_with(conditions);
                }
            },
            onclose: move |()| building.set(None),
            if let Some(matched) = matched {
                MatchCard { caption: "Matches in this recording", matched, of: None, clients: Vec::new() }
            } else {
                p { class: NOTE, "Asking the recording what the selector matches…" }
            }
        }
    }
}

/// The index of the recording under what the query asks: each facet with its values and patterns, which add a
/// condition when someone clicks them.
#[component]
fn Index() -> Element {
    let ui = use_context::<Ui>();
    let query = ui.recording_query.read();
    let Some(query) = query.as_ref() else {
        return rsx! {};
    };
    let under = match query.mode() {
        QueryMode::Saved => "selector",
        QueryMode::Draft => "draft",
        QueryMode::Filter => "filter",
    };
    let becomes_draft = query.mode() == QueryMode::Saved;
    rsx! {
        div { class: PANE_HEADER_INSET, "Index" span { class: "font-normal text-subtle", "of this recording" } }
        match query.index() {
            Answered::Waiting => rsx! { p { class: "px-4 py-3 {NOTE}", "Asking for the index…" } },
            Answered::Failed { reason } => rsx! { p { class: "px-4 py-3 text-small text-danger", "{reason}" } },
            Answered::Answer(index) => rsx! {
                p { class: "border-b border-edge px-4 py-2.5 {NOTE}",
                    "{index.calls} calls left under the {under}. Counts respect the other conditions. Click a value to add a condition"
                    if becomes_draft { ": the selector becomes a draft" }
                    "."
                    if index.unreadable > 0 {
                        span { class: "text-warning", " {index.unreadable} damaged entries are left out." }
                    }
                }
                div { class: "px-4 pb-4",
                    for facet in index.facets.clone() {
                        Facet { key: "{facet.field}", facet }
                    }
                }
            },
        }
    }
}

/// One facet of the index: its patterns, then its values with the most calls first, as many as the configuration
/// shows until someone asks for the rest.
#[component]
fn Facet(facet: IndexFacet) -> Element {
    let ui = use_context::<Ui>();
    let mut all = use_signal(|| false);
    let (live_signal, query_signal) = (ui.live, ui.recording_query);
    let shown = ui.configuration().index_values_shown.get();
    let query = ui.recording_query.read();
    let Some(query) = query.as_ref() else {
        return rsx! {};
    };
    if facet.values.is_empty() {
        return rsx! {};
    }
    let field = facet.field;
    let most = facet
        .values
        .iter()
        .map(|value| value.calls)
        .chain(facet.patterns.iter().map(|pattern| pattern.calls))
        .max()
        .unwrap_or(0)
        .max(1);
    let patterns: Vec<(IndexPattern, bool)> = facet
        .patterns
        .iter()
        .map(|pattern| (pattern.clone(), query.holds_pattern(field, &pattern.pattern)))
        .collect();
    let hidden = if all() {
        0
    } else {
        facet.values.len().saturating_sub(shown)
    };
    let values: Vec<(IndexValue, bool)> = facet
        .values
        .iter()
        .take(facet.values.len() - hidden)
        .map(|value| (value.clone(), query.holds(&value.value)))
        .collect();
    let count = facet.values.len();
    rsx! {
        div { class: FACET_TITLE, "{field}" span { class: "font-normal text-faint", "{count}" } }
        for (pattern, on) in patterns {
            FacetBar {
                key: "{pattern.pattern}",
                on,
                count: pattern.calls,
                most,
                onpick: {
                    let glob = pattern.pattern.clone();
                    move |()| toggle_pattern(live_signal, query_signal, field, glob.clone())
                },
                span { class: "truncate font-mono italic", "{pattern.pattern}" }
                span { class: "text-micro text-faint", "{pattern.values} values" }
            }
        }
        for (value, on) in values {
            FacetBar {
                key: "{value.value}",
                on,
                count: value.calls,
                most,
                onpick: {
                    let value = value.value.clone();
                    move |()| toggle_value(live_signal, query_signal, value.clone())
                },
                FacetLabel { value: value.value.clone() }
            }
        }
        if hidden > 0 {
            div { class: "cursor-pointer py-0.75 text-caption text-subtle hover:text-strong", onclick: move |_| all.set(true), "Show {hidden} more" }
        }
    }
}

/// Adds a value of the index to the query, or takes it away: a saved selector becomes a draft of itself.
fn toggle_value(live: Signal<Live>, mut query: Signal<Option<RecordingQuery>>, value: FieldValue) {
    let selectors = saved_selectors(live);
    if let Some(query) = query.write().as_mut() {
        let saved = query
            .selector()
            .and_then(|name| selectors.iter().find(|selector| selector.name() == name));
        query.toggle(value, saved);
    }
}

/// Adds a pattern of the index to the query, or takes it away: a saved selector becomes a draft of itself.
fn toggle_pattern(live: Signal<Live>, mut query: Signal<Option<RecordingQuery>>, field: Field, pattern: Glob) {
    let selectors = saved_selectors(live);
    if let Some(query) = query.write().as_mut() {
        let saved = query
            .selector()
            .and_then(|name| selectors.iter().find(|selector| selector.name() == name));
        query.toggle_pattern(field, pattern, saved);
    }
}

/// The selectors of the workspace.
fn saved_selectors(live: Signal<Live>) -> Vec<Selector> {
    live.peek()
        .process()
        .map_or_default(|process| process.definitions().selectors.clone())
}
