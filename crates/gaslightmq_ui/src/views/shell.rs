//! The shell around every view: the navigation, the changes that nobody saved, the state of the live stream, the
//! environment switcher and the theme.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::{Environment, EnvironmentName, Instances};
use gaslightmq_control_api::field::FieldValue;
use gaslightmq_control_api::kernel::ClientId;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::RuleState;

use crate::app::{Route, Ui};
use crate::browser;
use crate::components::{ClientDot, Icon, Notices, Shape};
use crate::live::Link as StreamLink;
use crate::style::{
    BUTTON_GHOST, BUTTON_PRIMARY, ICON_BUTTON, MENU, MENU_ITEM, MENU_SECTION, SEGMENT, SEGMENT_ON, SEGMENTS,
};
use crate::theme::ThemeChoice;
use crate::views::world::read_world;
use crate::views::{CaptureSheet, QuickInject, RecordButton};
use crate::world::WorldDetail;

/// The title of a part of the sidebar.
const SECTION: &str = "flex items-center gap-1.5 px-2 pt-4 pb-1.25 text-caption font-medium text-subtle";

/// An entry of the navigation, while its view is not shown.
const NAV: &str =
    "flex h-7 cursor-pointer items-center gap-2.25 whitespace-nowrap rounded-md px-2 text-body hover:bg-hover";

/// The entry of the view that is shown.
const NAV_ON: &str =
    "flex h-7 cursor-pointer items-center gap-2.25 whitespace-nowrap rounded-md bg-selected px-2 text-strong";

/// The sidebar and the view of the path.
#[component]
pub fn Shell() -> Element {
    let ui = use_context::<Ui>();
    let mut open = ui.quick_inject;
    use_future(move || async move {
        let mut script = browser::listen_for_quick_inject();
        while browser::quick_inject_pressed(&mut script).await {
            open.set(true);
        }
    });
    // ⌘Z and ⇧⌘Z go through the undo history of the tab. While ⌘K is open, the keys belong to its text.
    use_future(move || {
        let ui = ui.clone();
        async move {
            let mut script = browser::listen_for_history_keys();
            while let Some(cause) = browser::history_key_pressed(&mut script).await {
                if *ui.quick_inject.peek() {
                    continue;
                }
                match cause {
                    RequestCause::Undo => ui.undo(),
                    RequestCause::Redo => ui.redo(),
                }
            }
        }
    });
    rsx! {
        div { class: "relative flex h-full overflow-hidden rounded-xl border border-edge bg-app",
            Sidebar {}
            main { class: "relative my-2 mr-2 flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden rounded-lg border border-edge bg-panel",
                Outlet::<Route> {}
            }
            QuickInject {}
            CaptureSheet {}
            Notices {}
            Readers {}
        }
    }
}

/// The navigation, the state of the live stream, the environment switcher and the theme.
#[component]
fn Sidebar() -> Element {
    let ui = use_context::<Ui>();
    let mut quick_inject = ui.quick_inject;
    let route = use_route::<Route>();
    let live = ui.live.read();
    let shown = live.shown_running();
    let calls = shown
        .and_then(|running| live.process()?.stats(&running.environment))
        .map(|stats| stats.calls);
    let armed = shown.map(|running| {
        running
            .rules
            .iter()
            .filter(|status| status.state == RuleState::Armed)
            .count()
    });
    let recordings = live
        .recordings()
        .is_listed()
        .then(|| live.recordings().ids().len().to_string());
    let entries = shown
        .and_then(|running| live.journals().of(&running.environment))
        .map(|journal| journal.len().to_string());
    // The clients connected to the environment, by client ID, each with its connections.
    let mut clients: Vec<(ClientId, usize)> = Vec::new();
    for client in shown
        .iter()
        .flat_map(|running| &running.sessions)
        .filter_map(|session| session.identity.as_ref()?.client.clone())
    {
        match clients.iter_mut().find(|(held, _)| held == &client) {
            Some((_, connections)) => *connections += 1,
            None => clients.push((client, 1)),
        }
    }
    clients.sort();
    // The step of the active scenario, or that one is active.
    let scenario = shown
        .and_then(|running| running.scenario.active.as_ref())
        .map(|active| {
            active
                .step
                .as_ref()
                .map_or_else(|| "active".to_owned(), ToString::to_string)
        });
    // The World view is there only for an environment with a broker, and says how many topics its World has.
    let world = live.shown_with_world().map(|running| {
        live.world()
            .state(&running.environment)
            .map(|world| world.topics.len().to_string())
    });
    rsx! {
        aside { class: "flex min-h-0 w-56.5 shrink-0 flex-col px-2 py-2.5",
            div { class: "mb-2.5 flex h-8 items-center gap-2 pr-1 pl-1.5",
                div { class: "size-5 shrink-0 rounded-md bg-linear-135 from-brand-from via-brand-via to-brand-to" }
                b { class: "font-semibold text-strong", "gaslightmq" }
                span { class: "flex-1" }
                button {
                    class: ICON_BUTTON,
                    title: "Quick inject ⌘K",
                    onclick: move |_| quick_inject.set(true),
                    Icon { shape: Shape::Search }
                }
            }
            if let Some(running) = shown {
                div { class: "mb-3 px-0.5",
                    RecordButton { environment: running.environment.clone(), recording: running.recording.clone(), wide: true }
                }
            }
            NavLink { to: Route::Record {}, on: matches!(route, Route::Record {}), shape: Shape::Record, label: "Live traffic", count: calls.map(|calls| calls.to_string()) }
            NavLink { to: Route::Recordings {}, on: matches!(route, Route::Recordings {}), shape: Shape::Disk, label: "Recordings", count: recordings }
            NavLink { to: Route::Rules {}, on: matches!(route, Route::Rules {}), shape: Shape::Zap, label: "Rules", count: armed.map(|armed| format!("{armed} armed")) }
            NavLink { to: Route::Clients {}, on: matches!(route, Route::Clients {}), shape: Shape::Users, label: "Clients", count: None }
            NavLink { to: Route::Pads {}, on: matches!(route, Route::Pads {}), shape: Shape::Grid, label: "Pads", count: None }
            NavLink { to: Route::Scenarios {}, on: matches!(route, Route::Scenarios {}), shape: Shape::Play, label: "Scenarios", count: scenario }
            NavLink { to: Route::Journal {}, on: matches!(route, Route::Journal {}), shape: Shape::Book, label: "Journal", count: entries }
            if let Some(topics) = world {
                NavLink { to: Route::World {}, on: matches!(route, Route::World {}), shape: Shape::Globe, label: "World", count: topics }
            }
            if !clients.is_empty() {
                div { class: SECTION, "Clients" }
                for (client, connections) in clients {
                    ClientLink { key: "{client}", client, connections }
                }
            }
            div { class: "mt-auto flex flex-col gap-2 px-0.5 pt-3.5 pb-0.5",
                ActiveScenario {}
                Unsaved {}
                Theme {}
                StreamState {}
                Switcher {}
            }
        }
    }
}

/// Reads what the views show beside the live stream, whenever the tab needs it: the journal of the environment
/// shown, the list of the recordings, what each recording is, the World of an environment with a broker, whose
/// clock every view shows, and its backend, for the state of its brokers. It draws nothing.
///
/// Each is read once until its answer comes, and again when the live stream says that the tab is behind: a new
/// snapshot, a recording that started or stopped, or a World that changed.
#[component]
fn Readers() -> Element {
    let ui = use_context::<Ui>();
    use_effect(move || {
        let live = ui.live.read();
        if *live.link() != StreamLink::Open || live.process().is_none() {
            return;
        }
        let journal = live
            .shown_running()
            .map(|running| running.environment.clone())
            .filter(|environment| live.journals().wants_reading(environment));
        let list = live.recordings().wants_listing();
        let open = live.recordings().wants_opening();
        let world = live
            .shown_with_world()
            .map(|running| running.environment.clone())
            .filter(|environment| live.world().wants_reading(environment, WorldDetail::Changes));
        let backend = live
            .shown_running()
            .map(|running| running.environment.clone())
            .filter(|environment| live.backends().wants_reading(environment));
        drop(live);
        if let Some(environment) = world {
            read_world(&ui, &environment, WorldDetail::Changes);
        }
        if let Some(environment) = backend {
            read_backend(&ui, &environment);
        }
        if let Some(environment) = journal {
            read_journal(&ui, &environment);
        }
        if list {
            list_recordings(&ui);
        }
        if open {
            open_recordings(&ui);
        }
    });
    rsx! {}
}

/// Reads the backend of `environment`, whose World changed: the state of a broker is in no message of the stream.
fn read_backend(ui: &Ui, environment: &EnvironmentName) {
    let mut live = ui.live;
    let Some(get) = live.write().backends_mut().to_read(environment) else {
        return;
    };
    let environment = environment.clone();
    ui.ask(get, move |answer| match answer {
        Ok(backend) => live.write().backend_read(&environment, backend),
        Err(reason) => live.write().backends_mut().not_read(&environment, reason),
    });
}

/// Reads the journal of `environment`, after the last entry that the tab holds.
fn read_journal(ui: &Ui, environment: &EnvironmentName) {
    let mut live = ui.live;
    let Some(query) = live.write().journals_mut().to_read(environment) else {
        return;
    };
    let environment = environment.clone();
    ui.ask(query, move |answer| match answer {
        Ok(entries) => live.write().journals_mut().read(&environment, entries),
        Err(reason) => live.write().journals_mut().not_read(&environment, reason),
    });
}

/// Lists the recordings of the process.
fn list_recordings(ui: &Ui) {
    let mut live = ui.live;
    let Some(list) = live.write().recordings_mut().to_list() else {
        return;
    };
    ui.ask(list, move |answer| match answer {
        Ok(ids) => live.write().recordings_mut().listed(ids),
        Err(reason) => live.write().recordings_mut().not_listed(reason),
    });
}

/// Opens every listed recording that the tab has not opened.
fn open_recordings(ui: &Ui) {
    let mut live = ui.live;
    let opens = live.write().recordings_mut().to_open();
    for open in opens {
        let recording = open.recording.clone();
        ui.ask(open, move |answer| match answer {
            Ok(status) => live.write().recordings_mut().opened(status),
            Err(reason) => live.write().recordings_mut().not_opened(recording, reason),
        });
    }
}

/// One entry of the navigation.
#[component]
fn NavLink(to: Route, on: bool, shape: Shape, label: &'static str, count: Option<String>) -> Element {
    rsx! {
        Link { to, class: if on { NAV_ON } else { NAV },
            span { class: if on { "text-strong" } else { "text-muted" }, Icon { shape, size: 15 } }
            "{label}"
            if let Some(count) = count {
                span { class: "ml-auto text-caption text-subtle", "{count}" }
            }
        }
    }
}

/// A client connected to the environment shown, in its colour: a click follows only its calls in Live traffic.
#[component]
fn ClientLink(client: ClientId, connections: usize) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let value = FieldValue::from(client.clone());
    let on = ui.live.read().filter().holds(&value);
    let follow = move |_| {
        let mut live = ui.live;
        if !live.peek().filter().holds(&value) {
            live.write().toggle(value.clone());
            ui.changed();
        }
        navigator.push(Route::Record {});
    };
    let count = match connections {
        1 => "1 conn".to_owned(),
        count => format!("{count} conn"),
    };
    rsx! {
        div { class: if on { NAV_ON } else { NAV }, title: "Follow only the calls of {client}", onclick: follow,
            span { class: "grid w-3.75 shrink-0 place-items-center", ClientDot { client: client.to_string() } }
            span { class: "min-w-0 truncate", "{client}" }
            span { class: "ml-auto text-caption text-subtle", "{count}" }
        }
    }
}

/// The scenario active in the environment shown, with its mode and where it stands: a click opens Scenarios.
#[component]
fn ActiveScenario() -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let live = ui.live.read();
    let Some((running, process)) = live.shown_running().zip(live.process()) else {
        return rsx! {};
    };
    let Some(active) = running.scenario.active.as_ref() else {
        return rsx! {};
    };
    let scenario = process
        .definitions()
        .scenarios
        .iter()
        .find(|scenario| scenario.name() == &active.scenario);
    let label = scenario
        .and_then(|scenario| scenario.title())
        .map_or_else(|| active.scenario.to_string(), ToString::to_string);
    let mode = scenario.map_or("", |scenario| scenario.mode().name());
    let step = active
        .step
        .as_ref()
        .map_or_else(String::new, |step| format!(" · {step}"));
    rsx! {
        div {
            class: "flex min-w-0 cursor-pointer flex-col gap-0.5 rounded-lg border border-edge bg-inset px-2.5 py-2 hover:border-edge-strong",
            onclick: move |_| {
                navigator.push(Route::Scenarios {});
            },
            span { class: "text-tiny text-subtle", "Active scenario" }
            span { class: "truncate text-small font-medium text-strong", title: "{label}", "{label}" }
            span { class: "truncate text-tiny text-subtle", "{mode}{step}" }
        }
    }
}

/// The changes that nobody saved yet, and the button that saves them, while the workspace writes on save.
///
/// A workspace that writes each change has nothing to save, and shows nothing here. The save writes every change in
/// one go, or nothing when someone edited one of its files since: the notice of its error says which.
#[component]
fn Unsaved() -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let workspace = process.workspace();
    if workspace.write_back != WriteBack::OnSave || workspace.unsaved.is_empty() {
        return rsx! {};
    }
    let count = workspace.unsaved.len();
    let names: Vec<String> = workspace.unsaved.iter().map(ToString::to_string).collect();
    let label = if count == 1 {
        "1 change not saved".to_owned()
    } else {
        format!("{count} changes not saved")
    };
    let titles = names.join("\n");
    let sender = ui.clone();
    let save = move |_| sender.send(SaveWorkspace {});
    rsx! {
        div { class: "flex items-center gap-2 px-2", title: "{titles}",
            i { class: "size-1.5 shrink-0 rounded-full bg-pending" }
            span { class: "flex-1 truncate text-caption text-subtle", "{label}" }
            button { class: BUTTON_PRIMARY, title: "Write every change to the files of the workspace", onclick: save, "Save" }
        }
    }
}

/// The theme: the system's, light or dark. The browser keeps the choice.
#[component]
fn Theme() -> Element {
    let mut choice = use_signal(ThemeChoice::default);
    use_future(move || async move {
        choice.set(browser::theme(None).await);
    });
    rsx! {
        div { class: SEGMENTS, title: "Theme",
            for each in ThemeChoice::ALL {
                button {
                    key: "{each.name()}",
                    class: if each == choice() { SEGMENT_ON } else { SEGMENT },
                    onclick: move |_| async move {
                        choice.set(browser::theme(Some(each)).await);
                    },
                    "{each.label()}"
                }
            }
        }
    }
}

/// Whether the live stream is open, and why not.
#[component]
fn StreamState() -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let (dot, text) = match live.link() {
        StreamLink::Opening => (
            "size-1.5 shrink-0 rounded-full bg-pending",
            "Connecting to the control plane".to_owned(),
        ),
        StreamLink::Open => ("size-1.5 shrink-0 rounded-full bg-armed", "Live".to_owned()),
        StreamLink::Lost { reason } => (
            "size-1.5 shrink-0 rounded-full bg-danger",
            format!("Reconnecting: {reason}"),
        ),
    };
    rsx! {
        div { class: "flex min-w-0 items-center gap-1.75 px-2 font-mono text-tiny text-subtle", title: "{text}",
            i { class: dot }
            span { class: "truncate", "{text}" }
        }
    }
}

/// The environment the UI shows, and a menu with every environment of the workspace.
#[component]
fn Switcher() -> Element {
    let ui = use_context::<Ui>();
    let mut open = use_signal(|| false);
    let live = ui.live.read();
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let shown = live.shown().cloned();
    let label = shown.as_ref().map_or_else(
        || "No environment".to_owned(),
        |name| {
            process
                .definitions()
                .environments
                .iter()
                .find(|environment| environment.name() == name)
                .map_or_else(|| name.to_string(), title)
        },
    );
    let runs = shown.as_ref().is_some_and(|name| process.runs(name));
    // A clock that does not run at real time says so in every view: the clients still live in real time.
    let pace = shown
        .as_ref()
        .and_then(|name| live.world().clock(name))
        .and_then(|clock| clock.pace());
    let environments = process.definitions().environments.clone();
    let running: Vec<EnvironmentName> = process
        .environments()
        .iter()
        .map(|running| running.environment.clone())
        .collect();
    rsx! {
        div { class: "relative",
            button {
                class: "flex h-8 w-full cursor-pointer items-center gap-2 rounded-lg border border-edge bg-inset px-2.5 text-compact text-body hover:border-edge-strong",
                title: "Environment",
                onclick: move |_| open.toggle(),
                i { class: if runs { "size-1.75 shrink-0 rounded-full bg-armed ring-3 ring-armed/15" } else { "size-1.75 shrink-0 rounded-full bg-subtle" } }
                span { class: "flex-1 truncate text-left", "{label}" }
                if let Some(pace) = pace {
                    span { class: "shrink-0 rounded bg-warning/15 px-1.25 font-mono text-micro font-medium text-warning", title: "The clock of the broker does not run at real time. The clients of the environment still do.",
                        "{pace}"
                    }
                }
                Icon { shape: Shape::Chevron, size: 11 }
            }
            if open() {
                div { class: MENU,
                    div { class: MENU_SECTION, "Environments of the workspace" }
                    if environments.is_empty() {
                        div { class: "px-2.25 py-1 text-compact text-subtle", "The workspace has no environment." }
                    }
                    for environment in environments {
                        EnvironmentEntry {
                            key: "{environment.name()}",
                            runs: running.contains(environment.name()),
                            shown: shown.as_ref() == Some(environment.name()),
                            environment: environment.clone(),
                            onpick: move |()| open.set(false),
                        }
                    }
                }
            }
        }
    }
}

/// One environment in the menu of the switcher: picking it shows it, and starts it when it does not run.
#[component]
fn EnvironmentEntry(environment: Environment, runs: bool, shown: bool, onpick: EventHandler) -> Element {
    let ui = use_context::<Ui>();
    let name = environment.name().clone();
    let label = title(&environment);
    let kind = kind(environment.instances());
    let pick = {
        let ui = ui.clone();
        let name = name.clone();
        move |_| {
            let mut live = ui.live;
            live.write().show(name.clone());
            ui.changed();
            if !runs {
                ui.send(StartEnvironment {
                    environment: name.clone(),
                });
            }
            onpick.call(());
        }
    };
    let stop = move |event: MouseEvent| {
        event.stop_propagation();
        ui.send(StopEnvironment {
            environment: name.clone(),
        });
    };
    rsx! {
        div { class: MENU_ITEM, onclick: pick,
            span { class: "w-3.5 shrink-0 text-strong",
                if shown {
                    Icon { shape: Shape::Check }
                }
            }
            div { class: "flex min-w-0 flex-col",
                span { class: "truncate text-strong", "{label}" }
                span { class: "truncate text-caption text-subtle", "{kind}" }
            }
            span { class: "flex-1" }
            if runs {
                span { class: "text-tiny text-armed", "runs" }
                button { class: BUTTON_GHOST, title: "Stop the environment", onclick: stop, "Stop" }
            } else {
                span { class: "text-caption text-subtle", "Start" }
            }
        }
    }
}

/// The title of an environment where it has one, and its name where it has none.
fn title(environment: &Environment) -> String {
    environment
        .title()
        .map_or_else(|| environment.name().to_string(), ToString::to_string)
}

/// What runs in an environment, in a few words.
fn kind(instances: &Instances) -> String {
    match instances {
        Instances::ProxyInFrontOfCluster { upstream, .. } => format!("Proxy in front of {}", upstream.bootstrap()),
        Instances::ProxyInFrontOfBroker { .. } => "Proxy in front of a broker".to_owned(),
    }
}
