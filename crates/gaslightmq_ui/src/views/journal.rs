//! What changed in the environment shown, when, and from which surface: the journal, with a filter, the changes that
//! several entries make together, and the history of a rule or a definition.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::journal::{
    Change, ChangeCause, ChangeSurface, JournalEntry, JournalEntryId, RecordedDefinition,
};

use crate::app::{Route, Ui};
use crate::components::{Icon, InspectorPanel, Shape};
use crate::journal::{ChangeKind, EntrySubject, InChange, JournalFacet, JournalPage, Reading};
use crate::process::Process;
use crate::recordings::RecordingQuery;
use crate::style::{
    BUTTON, BUTTON_GHOST, BUTTON_PRIMARY, CHIP, CHIP_FIELD, CHIP_OPERATOR, CHIP_REMOVE, CHIP_VALUE, CODE, CRUMB,
    DIVIDER, EMPTY, FACET_TITLE, HEADER, KEY, NOTE, PANE_HEADER, PANE_HEADER_INSET, PROPERTY, PROPERTY_COLUMN,
    PROPERTY_LABEL, TAG, TIME_CELL, TIME_HEADING,
};
use crate::text::since_start;
use crate::views::CaptureButton;

/// Every surface, in the order the facet lists them: the six that a request names, then the three of the engine.
const SURFACES: [ChangeSurface; 9] = [
    ChangeSurface::Pad,
    ChangeSurface::QuickInject,
    ChangeSurface::Ui,
    ChangeSurface::Cli,
    ChangeSurface::Test,
    ChangeSurface::Api,
    ChangeSurface::Step,
    ChangeSurface::Lifetime,
    ChangeSurface::File,
];

/// Both causes, in the order the facet lists them.
const CAUSES: [ChangeCause; 2] = [ChangeCause::Undo, ChangeCause::Redo];

/// The journal of the environment shown.
#[component]
pub fn Journal() -> Element {
    let ui = use_context::<Ui>();
    let picked = use_signal(|| None::<JournalEntryId>);
    let live = ui.live.read();
    let header = rsx! {
        div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Book, size: 15 } } "Journal" }
    };
    if live.process().is_none() {
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "Connecting to the control plane…" }
        };
    }
    let Some(running) = live.shown_running() else {
        let text = match live.shown() {
            Some(shown) => format!(
                "Environment {shown} does not run. Its journal begins when it starts: start it in the switcher at the bottom left."
            ),
            None => "No environment runs. Pick one in the switcher at the bottom left to start it.".to_owned(),
        };
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "{text}" }
        };
    };
    let environment = running.environment.clone();
    let capturing = running.capturing;
    let captured = live.captures().of(&environment).is_some();
    rsx! {
        div { class: HEADER,
            {header}
            span { class: "text-subtle", "·" }
            span { class: "text-small text-muted", "what changed in " span { class: "font-mono text-body", "{environment}" } ", when, and from which surface" }
            span { class: "flex-1" }
            span { class: "flex items-center gap-1.5 text-small text-subtle",
                i { class: "size-1.5 shrink-0 rounded-full bg-armed" }
                "live"
            }
            span { class: "flex items-center gap-1 text-small text-subtle",
                span { class: KEY, "⌘Z" }
                span { class: KEY, "⇧⌘Z" }
                "this tab"
            }
            CaptureButton { environment: environment.clone(), capturing }
            if captured && !capturing {
                SaveLastCapture { environment: environment.clone() }
            }
        }
        JournalBody { environment, picked }
    }
}

/// The button that opens the sheet to save what the last capture of this tab captured.
#[component]
fn SaveLastCapture(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let mut sheet = ui.capture_sheet;
    rsx! {
        button { class: BUTTON, onclick: move |_| sheet.set(Some(environment.clone())), "Save last capture…" }
    }
}

/// The filter bar, the facets, the entries and the inspector of the journal of `environment`.
#[component]
fn JournalBody(environment: EnvironmentName, picked: Signal<Option<JournalEntryId>>) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let filter = ui.journal_filter.read();
    let kept = ui.configuration().journal_kept.get();
    let Some(journal) = live.journals().of(&environment) else {
        return rsx! {
            div { class: EMPTY, "Reading the journal of {environment}…" }
        };
    };
    let failed = match journal.reading() {
        Reading::Failed { reason } => Some(reason.clone()),
        _ => None,
    };
    let page = JournalPage::new(journal, &filter);
    let held = journal.len();
    let passed = page.passed();
    rsx! {
        FilterBar { environment: environment.clone(), passed, held, kept }
        if let Some(reason) = failed {
            ReadFailed { environment: environment.clone(), reason }
        }
        div { class: "flex min-h-0 flex-1",
            div { class: "min-h-0 w-54 shrink-0 overflow-auto border-r border-edge",
                Facets { environment: environment.clone() }
            }
            div { class: "relative min-h-0 min-w-0 flex-1 overflow-auto",
                EntryList { environment: environment.clone(), picked }
            }
            InspectorPanel { width: "w-90",
                EntryInspector { environment, picked }
            }
        }
    }
}

/// Why the tab could not read the journal, and a button that reads it again.
#[component]
fn ReadFailed(environment: EnvironmentName, reason: String) -> Element {
    let ui = use_context::<Ui>();
    let again = move |_| {
        let mut live = ui.live;
        live.write().journals_mut().read_again(&environment);
    };
    rsx! {
        div { class: "flex items-center gap-2.5 border-b border-edge px-4 py-2 text-small text-danger",
            span { class: "min-w-0 flex-1 truncate", title: "{reason}", "The journal was not read: {reason}" }
            button { class: BUTTON, onclick: again, "Read again" }
        }
    }
}

/// The conditions of the filter as chips, and how many entries pass.
#[component]
fn FilterBar(environment: EnvironmentName, passed: usize, held: usize, kept: usize) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let filter = ui.journal_filter.read();
    let process = live.process();
    let surfaces: Vec<String> = filter
        .surfaces()
        .iter()
        .map(|surface| surface.name().to_owned())
        .collect();
    let kinds: Vec<String> = filter.kinds().iter().map(|kind| kind.label().to_owned()).collect();
    let subjects: Vec<String> = filter
        .subjects()
        .iter()
        .map(|subject| {
            process.map_or_else(
                || subject.definition().name().to_string(),
                |process| process.recorded_label(&environment, subject.definition()),
            )
        })
        .collect();
    let causes: Vec<String> = filter.causes().iter().map(|cause| cause.name().to_owned()).collect();
    let stretch = filter.stretch().map(|stretch| {
        let after = stretch
            .after
            .map_or_else(|| "from the start".to_owned(), |after| format!("after entry {after}"));
        let until = stretch
            .until
            .map_or_else(String::new, |until| format!(" until {}", since_start(until)));
        format!("{} · {after}{until}", stretch.recording)
    });
    let empty = filter.is_empty();
    rsx! {
        div { class: "flex min-h-11 shrink-0 flex-wrap items-center gap-1.5 border-b border-edge px-4 py-2",
            if !surfaces.is_empty() {
                FilterChip { facet: JournalFacet::Surface, shape: Shape::Command, field: "Surface", values: surfaces }
            }
            if !kinds.is_empty() {
                FilterChip { facet: JournalFacet::Kind, shape: Shape::Zap, field: "Change", values: kinds }
            }
            if !subjects.is_empty() {
                FilterChip { facet: JournalFacet::Subject, shape: Shape::Hash, field: "About", values: subjects }
            }
            if !causes.is_empty() {
                FilterChip { facet: JournalFacet::Cause, shape: Shape::Undo, field: "Cause", values: causes }
            }
            if let Some(stretch) = stretch {
                FilterChip { facet: JournalFacet::Stretch, shape: Shape::Disk, field: "Recording", values: vec![stretch] }
            }
            if empty {
                span { class: "text-small text-subtle",
                    "Click a surface, a kind of change or a rule on the left to filter. Entries that share a revision are one change."
                }
            }
            span { class: "flex-1" }
            span { class: "font-mono text-small text-subtle", "{passed} / {held}" }
            span { class: "text-small text-subtle", "· this tab keeps the last {kept}" }
        }
    }
}

/// One part of the filter as a chip, with a button that takes it away.
#[component]
fn FilterChip(facet: JournalFacet, shape: Shape, field: &'static str, values: Vec<String>) -> Element {
    let ui = use_context::<Ui>();
    let operator = match (facet, values.len()) {
        (JournalFacet::Stretch, _) => "holds",
        (_, 1) => "is",
        _ => "is any of",
    };
    let text = values.join(", ");
    let clear = move |_| {
        let mut filter = ui.journal_filter;
        filter.write().clear(facet);
    };
    rsx! {
        div { class: CHIP,
            span { class: CHIP_FIELD, span { class: "mr-1.25 text-subtle", Icon { shape, size: 12 } } "{field}" }
            span { class: CHIP_OPERATOR, "{operator}" }
            span { class: CHIP_VALUE, "{text}" }
            span { class: CHIP_REMOVE, title: "Take the condition away", onclick: clear, Icon { shape: Shape::Close, size: 12 } }
        }
    }
}

/// The facets of the journal: each value with the entries that are left once it narrows the filter down.
#[component]
fn Facets(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let filter = ui.journal_filter.read().clone();
    let subjects_shown = ui.configuration().journal_subjects_shown;
    let Some(journal) = live.journals().of(&environment) else {
        return rsx! {};
    };
    let facets = JournalPage::new(journal, &filter).facets(subjects_shown);
    let process = live.process();
    let surfaces: Vec<(ChangeSurface, usize)> = SURFACES
        .into_iter()
        .map(|surface| (surface, facets.surfaces.get(&surface).copied().unwrap_or(0)))
        .collect();
    let kinds: Vec<(ChangeKind, usize)> = ChangeKind::ALL
        .into_iter()
        .map(|kind| (kind, facets.kinds.get(&kind).copied().unwrap_or(0)))
        .collect();
    let subjects: Vec<(EntrySubject, String, usize)> = facets
        .subjects
        .iter()
        .map(|(subject, count)| {
            let label = process.map_or_else(
                || subject.definition().name().to_string(),
                |process| process.recorded_label(&environment, subject.definition()),
            );
            (subject.clone(), label, *count)
        })
        .collect();
    let causes: Vec<(ChangeCause, usize)> = CAUSES
        .into_iter()
        .map(|cause| (cause, facets.causes.get(&cause).copied().unwrap_or(0)))
        .collect();
    // Each facet draws its bars against its own largest count.
    let surface_most = surfaces.iter().map(|(_, count)| *count).max().unwrap_or(0).max(1);
    let kind_most = kinds.iter().map(|(_, count)| *count).max().unwrap_or(0).max(1);
    let subject_most = subjects.iter().map(|(_, _, count)| *count).max().unwrap_or(0).max(1);
    let cause_most = causes.iter().map(|(_, count)| *count).max().unwrap_or(0).max(1);
    rsx! {
        div { class: PANE_HEADER, "Filter" span { class: "font-normal text-subtle", "over the entries this tab holds" } }
        div { class: "px-3.5 pb-4",
            div { class: FACET_TITLE, "Surface" }
            for (surface, count) in surfaces {
                FacetValue {
                    key: "{surface.name()}",
                    on: filter.surfaces().contains(&surface),
                    count,
                    most: surface_most,
                    onpick: move |()| {
                        let mut filter = ui.journal_filter;
                        filter.write().toggle_surface(surface);
                    },
                    span { class: "text-subtle", Icon { shape: surface_shape(surface), size: 12 } }
                    span { class: "truncate", "{surface.name()}" }
                    if engine_names(surface) {
                        span { class: "text-micro text-faint", "engine" }
                    }
                }
            }
            p { class: "pt-1.5 {NOTE}",
                "A request names the first six. The engine names " span { class: "font-mono", "step" } ", " span { class: "font-mono", "lifetime" } " and " span { class: "font-mono", "file" } " itself."
            }
            div { class: FACET_TITLE, "Change" }
            for (kind, count) in kinds {
                FacetValue {
                    key: "{kind.label()}",
                    on: filter.kinds().contains(&kind),
                    count,
                    most: kind_most,
                    onpick: move |()| {
                        let mut filter = ui.journal_filter;
                        filter.write().toggle_kind(kind);
                    },
                    span { class: "truncate", "{kind.label()}" }
                }
            }
            if !subjects.is_empty() {
                div { class: FACET_TITLE, "About" }
            }
            for (subject, label, count) in subjects {
                FacetValue {
                    key: "{subject.definition()}",
                    on: filter.subjects().contains(&subject),
                    count,
                    most: subject_most,
                    onpick: {
                        let subject = subject.clone();
                        move |()| {
                            let mut filter = ui.journal_filter;
                            filter.write().toggle_subject(subject.clone());
                        }
                    },
                    span { class: "w-11 shrink-0 text-micro text-faint", "{subject.definition().kind()}" }
                    span { class: "truncate", title: "{subject.definition().name()}", "{label}" }
                }
            }
            div { class: FACET_TITLE, "Cause" }
            for (cause, count) in causes {
                FacetValue {
                    key: "{cause.name()}",
                    on: filter.causes().contains(&cause),
                    count,
                    most: cause_most,
                    onpick: move |()| {
                        let mut filter = ui.journal_filter;
                        filter.write().toggle_cause(cause);
                    },
                    span { class: "text-subtle", Icon { shape: Shape::Undo, size: 12 } }
                    span { class: "truncate", "{cause.name()}" }
                }
            }
            p { class: "pt-1.5 {NOTE}", "An undo is a change like any other. The journal only grows, so it shows both." }
        }
    }
}

/// One value of a facet, as a bar with its count, which filters the journal when someone clicks it.
#[component]
fn FacetValue(on: bool, count: usize, most: usize, onpick: EventHandler, children: Element) -> Element {
    #[expect(
        clippy::cast_precision_loss,
        reason = "a bar is as wide as a share, and needs no exact count"
    )]
    let width = (count as f64 / most as f64 * 100.0).max(2.0);
    let row = match (on, count) {
        (true, _) => {
            "relative -mx-1.5 flex h-6 cursor-pointer items-center gap-2 rounded px-1.5 text-small text-strong hover:bg-hover"
        }
        (false, 0) => {
            "relative -mx-1.5 flex h-6 cursor-pointer items-center gap-2 rounded px-1.5 text-small text-body opacity-40 hover:bg-hover"
        }
        (false, _) => {
            "relative -mx-1.5 flex h-6 cursor-pointer items-center gap-2 rounded px-1.5 text-small text-body hover:bg-hover"
        }
    };
    rsx! {
        div { class: row, onclick: move |_| onpick.call(()),
            span { class: if on { "absolute inset-y-0.75 left-0 rounded bg-accent/20" } else { "absolute inset-y-0.75 left-0 rounded bg-hover" }, style: "width:{width}%" }
            span { class: if on { "relative grid size-3 shrink-0 place-items-center rounded-sm border border-primary bg-primary text-on-primary" } else { "relative grid size-3 shrink-0 place-items-center rounded-sm border border-edge-bold" },
                if on { Icon { shape: Shape::Check, size: 10 } }
            }
            span { class: "relative flex min-w-0 flex-1 items-center gap-1.5", {children} }
            span { class: "relative font-mono text-tiny text-subtle", "{count}" }
        }
    }
}

/// The entries that the filter lets through, the newest on top, with the entries of one change marked as one.
#[component]
fn EntryList(environment: EnvironmentName, picked: Signal<Option<JournalEntryId>>) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let filter = ui.journal_filter.read();
    let Some(journal) = live.journals().of(&environment) else {
        return rsx! {};
    };
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let page = JournalPage::new(journal, &filter);
    let shown = page.picked(picked()).map(|entry| entry.id);
    let rows: Vec<(JournalEntry, InChange, Vec<TextPart>)> = page
        .rows()
        .into_iter()
        .map(|row| {
            (
                row.entry.clone(),
                row.in_change,
                TextPart::of(process, &environment, row.entry),
            )
        })
        .collect();
    let gaps = journal.gaps();
    let from_the_start = journal.from_the_start();
    let first = journal.entries().next().map(|entry| entry.id);
    let filtered = !filter.is_empty();
    rsx! {
        div { class: "sticky top-0 z-2 flex h-8 items-center gap-2.5 border-b border-edge bg-panel pr-3.5 pl-5 text-caption text-subtle",
            span { class: "w-10 shrink-0", "Entry" }
            span { class: TIME_HEADING, "Time" }
            span { class: "w-29 shrink-0", "Surface" }
            span { class: "min-w-0 flex-1", "Change" }
            span { class: "w-15.5 shrink-0", "Cause" }
            span { class: "w-10 shrink-0 text-right", "Rev" }
        }
        if rows.is_empty() {
            div { class: "px-5 py-4 text-center {NOTE}",
                if filtered { "No entry passes the filter." } else { "No entry yet. Every change of the environment shows here as it happens." }
            }
        }
        for (entry, in_change, text) in rows {
            EntryRow { key: "{entry.id}", on: shown == Some(entry.id), in_change, text, picked, entry }
        }
        if !filtered {
            div { class: "px-5 py-4 text-center {NOTE}",
                for gap in gaps {
                    p { key: "{gap.after}", "The engine let go of the entries between {gap.after} and {gap.before} before this tab read them." }
                }
                if from_the_start {
                    p { "The journal of " span { class: "font-mono", "{environment}" } " begins with it: the start and the stop of an environment are no entries." }
                } else if let Some(first) = first {
                    p { "The entries before {first} are gone from memory." }
                }
                p { "The start and the stop of a recording by request are no entries either: the live stream tells them." }
            }
        }
    }
}

/// One entry of the journal.
#[component]
fn EntryRow(
    entry: JournalEntry,
    in_change: InChange,
    text: Vec<TextPart>,
    on: bool,
    picked: Signal<Option<JournalEntryId>>,
) -> Element {
    let id = entry.id;
    let time = since_start(entry.at);
    let row = if on {
        "relative flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 bg-accent/12 pr-3.5 pl-5 text-small ring-1 ring-accent/40 ring-inset"
    } else {
        match in_change {
            InChange::Alone | InChange::Bottom => {
                "relative flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 pr-3.5 pl-5 text-small hover:bg-hover"
            }
            InChange::Top | InChange::Middle => {
                "relative flex h-8 cursor-pointer items-center gap-2.5 border-b border-transparent pr-3.5 pl-5 text-small hover:bg-hover"
            }
        }
    };
    // The entries of one change share a line on the left, from the top row to the bottom one.
    let line = match in_change {
        InChange::Alone => None,
        InChange::Top => Some("absolute top-2.5 bottom-0 left-2.25 w-0.5 rounded-t-xs bg-accent/45"),
        InChange::Middle => Some("absolute inset-y-0 left-2.25 w-0.5 bg-accent/45"),
        InChange::Bottom => Some("absolute top-0 bottom-2.5 left-2.25 w-0.5 rounded-b-xs bg-accent/45"),
    };
    let revision = match (entry.revision, in_change) {
        (None, _) => Some("—".to_owned()),
        (Some(revision), InChange::Alone | InChange::Top) => Some(revision.to_string()),
        (Some(_), InChange::Middle | InChange::Bottom) => None,
    };
    let mut picked = picked;
    rsx! {
        div { class: row, onclick: move |_| picked.set(Some(id)),
            if let Some(line) = line {
                i { class: line }
            }
            span { class: "w-10 shrink-0 whitespace-nowrap font-mono text-tiny text-subtle", "{id}" }
            span { class: TIME_CELL, "{time}" }
            span { class: "w-29 shrink-0", SurfaceTag { surface: entry.from.surface } }
            div { class: "flex min-w-0 flex-1 items-center gap-1.5 overflow-hidden whitespace-nowrap text-muted",
                EntryText { text }
            }
            span { class: "w-15.5 shrink-0",
                if let Some(cause) = entry.from.cause {
                    CauseTag { cause }
                }
            }
            span { class: "w-10 shrink-0 whitespace-nowrap text-right font-mono text-tiny text-subtle",
                if let Some(revision) = revision { "{revision}" }
            }
        }
    }
}

/// The surface of a change, as a tag: dashed when the engine names it itself.
#[component]
pub fn SurfaceTag(surface: ChangeSurface) -> Element {
    let class = if engine_names(surface) {
        "inline-flex h-4.75 shrink-0 items-center gap-1.25 whitespace-nowrap rounded border border-dashed border-edge-bold px-1.5 font-mono text-micro font-medium text-muted"
    } else {
        "inline-flex h-4.75 shrink-0 items-center gap-1.25 whitespace-nowrap rounded border border-edge-bold bg-hover px-1.5 font-mono text-micro font-medium text-body"
    };
    rsx! {
        span { class, title: "{surface_note(surface)}",
            span { class: "text-subtle", Icon { shape: surface_shape(surface), size: 11 } }
            "{surface.name()}"
        }
    }
}

/// The cause of a change, as a tag: an undo or a redo.
#[component]
fn CauseTag(cause: ChangeCause) -> Element {
    rsx! {
        span { class: "inline-flex h-4.5 shrink-0 items-center gap-1 whitespace-nowrap rounded bg-pending/10 px-1.5 font-mono text-micro font-medium text-pending",
            Icon { shape: Shape::Undo, size: 10 }
            "{cause.name()}"
        }
    }
}

/// The icon of a surface.
fn surface_shape(surface: ChangeSurface) -> Shape {
    match surface {
        ChangeSurface::Pad => Shape::Grid,
        ChangeSurface::QuickInject => Shape::Command,
        ChangeSurface::Ui => Shape::Edit,
        ChangeSurface::Cli => Shape::Terminal,
        ChangeSurface::Test => Shape::Check,
        ChangeSurface::Api => Shape::Link,
        ChangeSurface::Step => Shape::Play,
        ChangeSurface::Lifetime => Shape::Clock,
        ChangeSurface::File => Shape::Document,
    }
}

/// What a change of the surface came from.
fn surface_note(surface: ChangeSurface) -> &'static str {
    match surface {
        ChangeSurface::Pad => "A press or a turn at the pad grid.",
        ChangeSurface::QuickInject => "A ⌘K sentence.",
        ChangeSurface::Ui => "Any other view of the UI.",
        ChangeSurface::Cli => "gmq, the command line.",
        ChangeSurface::Test => "A test library.",
        ChangeSurface::Api => "Any other client of the control plane.",
        ChangeSurface::Step => "A step of the active scenario. The engine names this surface itself.",
        ChangeSurface::Lifetime => {
            "A lifetime that ended, or a firing that spent it. The engine names this surface itself."
        }
        ChangeSurface::File => {
            "A file of the workspace that someone edited, taken in by a reload. The engine names this surface itself."
        }
    }
}

/// Whether the engine names the surface itself, and no request can.
const fn engine_names(surface: ChangeSurface) -> bool {
    matches!(
        surface,
        ChangeSurface::Step | ChangeSurface::Lifetime | ChangeSurface::File
    )
}

/// One part of what an entry says, as the list and the inspector write it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextPart {
    /// Words.
    Words(String),
    /// What the change is about: a rule, a scenario, a definition.
    Subject(String),
    /// A value, in a monospace: a step, an old or a new value.
    Value(String),
    /// The new value of a parameter.
    NewValue(String),
    /// A remark that stays in the background.
    Aside(String),
}

impl TextPart {
    /// What `entry` of the journal of `environment` says, with the titles that `process` has for what it names.
    pub fn of(process: &Process, environment: &EnvironmentName, entry: &JournalEntry) -> Vec<TextPart> {
        let label =
            |definition: RecordedDefinition| TextPart::Subject(process.recorded_label(environment, &definition));
        let words = |text: &str| TextPart::Words(text.to_owned());
        let rule = |rule: &gaslightmq_control_api::journal::RecordedName| label(RecordedDefinition::Rule(rule.clone()));
        let scenario = |scenario: &gaslightmq_control_api::journal::RecordedName| {
            label(RecordedDefinition::Scenario(scenario.clone()))
        };
        match &entry.change {
            Change::RuleArmed { rule: name } => vec![words("Armed"), rule(name)],
            Change::RuleDisarmed { rule: name } => vec![words("Disarmed"), rule(name)],
            Change::RuleFiredByHand { rule: name } => vec![words("Fired"), rule(name), words("by hand")],
            Change::ParameterChanged {
                rule: name,
                parameter,
                old,
                new,
            } => vec![
                rule(name),
                words(parameter.name()),
                TextPart::Value(old.clone()),
                TextPart::Aside("→".to_owned()),
                TextPart::NewValue(new.clone()),
            ],
            Change::LiveRuleMade { rule: name } => vec![words("Made live rule"), rule(name)],
            Change::LiveRuleChanged { rule: name } => vec![words("Changed live rule"), rule(name)],
            Change::LiveRuleKept { rule: name } => vec![words("Kept live rule"), rule(name), words("in the workspace")],
            Change::LiveRuleDeleted { rule: name } => vec![words("Deleted live rule"), rule(name)],
            Change::DefinitionCreated { definition } => {
                vec![
                    words("Created"),
                    TextPart::Aside(definition.kind().to_owned()),
                    label(definition.clone()),
                ]
            }
            Change::DefinitionChanged { definition } => {
                vec![
                    words("Changed"),
                    TextPart::Aside(definition.kind().to_owned()),
                    label(definition.clone()),
                ]
            }
            Change::DefinitionDeleted { definition } => {
                vec![
                    words("Deleted"),
                    TextPart::Aside(definition.kind().to_owned()),
                    label(definition.clone()),
                ]
            }
            Change::ScenarioActivated { scenario: name, step } => {
                let mut parts = vec![words("Activated"), scenario(name)];
                if let Some(step) = step {
                    parts.extend([words("at step"), TextPart::Value(step.to_string())]);
                }
                parts
            }
            Change::ScenarioDeactivated { scenario: name, step } => {
                let mut parts = vec![words("Deactivated"), scenario(name)];
                if let Some(step) = step {
                    parts.extend([words("at step"), TextPart::Value(step.to_string())]);
                }
                parts
            }
            Change::StepAdvanced { scenario: name, step } => match step {
                Some(step) => vec![
                    scenario(name),
                    words("advanced to step"),
                    TextPart::Value(step.to_string()),
                ],
                None => vec![scenario(name), words("ran past its last step")],
            },
            Change::IncidentApplied { incident } => {
                let consequences = incident.consequences().len();
                let mut parts = vec![
                    words("Incident"),
                    TextPart::Subject(incident.incident().kind().to_string()),
                ];
                if consequences > 0 {
                    let plural = if consequences == 1 { "" } else { "s" };
                    parts.push(TextPart::Aside(format!("· {consequences} consequence{plural}")));
                }
                parts
            }
            Change::IncidentEmulated { incident } => vec![
                words("Incident"),
                TextPart::Subject(incident.incident().kind().to_string()),
                TextPart::Aside("emulated".to_owned()),
            ],
            Change::RecordingStopped { why } => vec![
                words("The recording stopped by itself"),
                TextPart::Aside(format!("· {why}")),
            ],
            Change::CaptureStarted => vec![words("Capture started")],
            Change::CaptureStopped => vec![words("Capture stopped")],
        }
    }
}

/// What an entry says, part by part.
#[component]
fn EntryText(text: Vec<TextPart>) -> Element {
    rsx! {
        for (place, part) in text.into_iter().enumerate() {
            match part {
                TextPart::Words(words) => rsx! { span { key: "{place}", class: "shrink-0", "{words}" } },
                TextPart::Subject(subject) => rsx! { b { key: "{place}", class: "truncate font-medium text-strong", "{subject}" } },
                TextPart::Value(value) => rsx! { span { key: "{place}", class: "shrink-0 font-mono text-tiny text-muted", "{value}" } },
                TextPart::NewValue(value) => rsx! { span { key: "{place}", class: "shrink-0 font-mono text-tiny text-strong", "{value}" } },
                TextPart::Aside(aside) => rsx! { span { key: "{place}", class: "shrink-0 text-subtle", "{aside}" } },
            }
        }
    }
}

/// The entry someone picked: when, at which revision, from where, the other entries of its change, the history of
/// what it is about, the recording it falls in, and the entry as the control plane sends it.
#[component]
fn EntryInspector(environment: EnvironmentName, picked: Signal<Option<JournalEntryId>>) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let live = ui.live.read();
    let filter = ui.journal_filter.read();
    let (Some(process), Some(journal)) = (live.process(), live.journals().of(&environment)) else {
        return rsx! {};
    };
    let page = JournalPage::new(journal, &filter);
    let Some(entry) = page.picked(picked()) else {
        return rsx! {
            div { class: PANE_HEADER_INSET, "Entry" }
            div { class: "px-4 py-3 {NOTE}", "No entry yet." }
        };
    };
    let text = TextPart::of(process, &environment, entry);
    let kind = ChangeKind::of(&entry.change);
    let time = since_start(entry.at);
    let change_name = change_name(&entry.change);
    let revision = entry
        .revision
        .map_or_else(|| "none".to_owned(), |revision| revision.to_string());
    let revision_note = match (&entry.revision, &entry.change) {
        (Some(_), _) => "The revision the change left. The answer to the change holds the same one.",
        (None, Change::RuleFiredByHand { .. } | Change::IncidentApplied { .. } | Change::IncidentEmulated { .. }) => {
            "A firing and an incident are what happens, not a change of what someone set."
        }
        (None, Change::CaptureStarted | Change::CaptureStopped) => "A capture changes nothing that someone set.",
        (None, _) => "Nobody asked for the stop.",
    };
    let surface_text = match entry.change {
        Change::RecordingStopped { .. } => "The surface of the start of the recording: nobody asked for the stop.",
        _ => surface_note(entry.from.surface),
    };
    let definition_note = matches!(
        entry.change,
        Change::DefinitionCreated { .. } | Change::DefinitionChanged { .. } | Change::DefinitionDeleted { .. }
    );
    let same: Vec<(JournalEntry, Vec<TextPart>)> = page
        .same_change(entry)
        .into_iter()
        .map(|other| (other.clone(), TextPart::of(process, &environment, other)))
        .collect();
    let history: Vec<(JournalEntry, Vec<TextPart>)> = page
        .history_of(entry)
        .into_iter()
        .map(|other| (other.clone(), TextPart::of(process, &environment, other)))
        .collect();
    let history_from_the_start = history.last().is_some_and(|first| {
        matches!(
            first.0.change,
            Change::LiveRuleMade { .. } | Change::DefinitionCreated { .. }
        )
    });
    let subject =
        EntrySubject::of(&entry.change).map(|subject| process.recorded_label(&environment, subject.definition()));
    let opens_rule = match &entry.change {
        Change::RuleArmed { rule }
        | Change::RuleDisarmed { rule }
        | Change::RuleFiredByHand { rule }
        | Change::ParameterChanged { rule, .. }
        | Change::LiveRuleMade { rule }
        | Change::LiveRuleChanged { rule }
        | Change::LiveRuleKept { rule }
        | Change::LiveRuleDeleted { rule } => process.environment(&environment).is_some_and(|running| {
            running
                .rules
                .iter()
                .any(|status| status.rule.name().as_str() == rule.as_str())
        }),
        _ => false,
    };
    let opens_scenario = match &entry.change {
        Change::ScenarioActivated { scenario, .. }
        | Change::ScenarioDeactivated { scenario, .. }
        | Change::StepAdvanced { scenario, .. } => process
            .definitions()
            .scenarios
            .iter()
            .any(|held| held.name().as_str() == scenario.as_str()),
        _ => false,
    };
    // The last stop of a capture in the journal is the capture that the tab keeps, while no capture runs.
    let last_stop = journal
        .entries()
        .rev()
        .find(|other| other.change == Change::CaptureStopped)
        .map(|other| other.id);
    let capturing = process
        .environment(&environment)
        .is_some_and(|running| running.capturing);
    let saves_capture = last_stop == Some(entry.id) && !capturing && live.captures().of(&environment).is_some();
    let recording = live
        .recordings()
        .holding(&environment, entry, process.environments())
        .cloned();
    let json = serde_json::to_string_pretty(entry).unwrap_or_else(|error| error.to_string());
    let first_selector = process
        .definitions()
        .selectors
        .first()
        .map(|selector| selector.name().clone());
    let open_rule = move |_| {
        navigator.push(Route::Rules {});
    };
    let open_scenario = move |_| {
        navigator.push(Route::Scenarios {});
    };
    let save_capture = {
        let environment = environment.clone();
        move |_| {
            let mut sheet = ui.capture_sheet;
            sheet.set(Some(environment.clone()));
        }
    };
    let open_recording = {
        let recording = recording.clone();
        move |_| {
            if let Some(recording) = recording.clone() {
                let mut query = ui.recording_query;
                query.set(Some(RecordingQuery::new(recording, first_selector.clone())));
                navigator.push(Route::Recordings {});
            }
        }
    };
    rsx! {
        div { class: "px-4 pt-3.5 pb-6",
            div { class: "flex items-center gap-2",
                span { class: "{TAG} font-mono", "{change_name}" }
                span { class: "flex-1" }
                span { class: "font-mono text-caption text-subtle", "entry {entry.id}" }
            }
            h2 { class: "mt-3 flex flex-wrap items-center gap-1.5 text-regular font-medium text-muted",
                EntryText { text }
            }
            p { class: "mt-1 text-small text-muted",
                "{kind.label()} · " span { class: "font-mono", "{environment}" }
                if definition_note {
                    " · a definition belongs to the workspace, so every environment that runs has this entry"
                }
            }
            div { class: "mt-3",
                div { class: PROPERTY,
                    span { class: PROPERTY_LABEL, "Time" }
                    div { class: PROPERTY_COLUMN,
                        span { class: "pt-1.5 font-mono text-small text-strong", "{time}" }
                        span { class: NOTE, "On the clock of the environment, the clock of its calls." }
                    }
                }
                div { class: PROPERTY,
                    span { class: PROPERTY_LABEL, "Revision" }
                    div { class: PROPERTY_COLUMN,
                        span { class: "pt-1.5 font-mono text-small text-strong", "{revision}" }
                        span { class: NOTE, "{revision_note}" }
                    }
                }
                div { class: PROPERTY,
                    span { class: PROPERTY_LABEL, "Surface" }
                    div { class: PROPERTY_COLUMN,
                        span { class: "pt-1.25", SurfaceTag { surface: entry.from.surface } }
                        span { class: NOTE, "{surface_text}" }
                    }
                }
                div { class: PROPERTY,
                    span { class: PROPERTY_LABEL, "Cause" }
                    div { class: PROPERTY_COLUMN,
                        if let Some(cause) = entry.from.cause {
                            span { class: "pt-1.25", CauseTag { cause } }
                            span { class: NOTE,
                                if cause == ChangeCause::Undo { "Takes back an earlier change of the tab that sent it." } else { "Makes again a change that an undo took back." }
                                " Every undo and redo comes from " span { class: "font-mono", "ui" } ", whatever surface made the change."
                            }
                        } else {
                            span { class: "pt-1.5 text-small text-subtle", "none" }
                        }
                    }
                }
            }
            div { class: "mt-3 flex flex-wrap gap-2",
                if opens_rule {
                    button { class: BUTTON, onclick: open_rule, Icon { shape: Shape::Zap, size: 12 } "Open rule" }
                }
                if opens_scenario {
                    button { class: BUTTON, onclick: open_scenario, Icon { shape: Shape::Play, size: 12 } "Open scenario" }
                }
                if saves_capture {
                    button { class: BUTTON_PRIMARY, onclick: save_capture, "Save as scenario…" }
                }
                if let Some(recording) = recording {
                    button { class: BUTTON_GHOST, title: "Open the recording that holds this entry", onclick: open_recording,
                        Icon { shape: Shape::Disk, size: 12 }
                        "In recording {recording.started()}"
                    }
                }
            }
            if same.len() > 1 {
                div { class: DIVIDER }
                h3 { class: "flex items-baseline gap-2 text-compact font-medium text-strong",
                    "One change"
                    span { class: "text-small font-normal text-subtle", "{same.len()} entries share revision {revision}" }
                }
                div { class: "mt-2",
                    for (other, text) in same {
                        MiniEntry { key: "{other.id}", on: other.id == entry.id, picked, text, entry: other }
                    }
                }
            }
            if history.len() > 1 {
                div { class: DIVIDER }
                h3 { class: "flex items-baseline gap-2 text-compact font-medium text-strong",
                    "History of {subject.clone().unwrap_or_default()}"
                    span { class: "text-small font-normal text-subtle",
                        if history_from_the_start { "since it was made" } else { "as far as the journal goes" }
                    }
                }
                div { class: "mt-2",
                    for (other, text) in history {
                        MiniEntry { key: "{other.id}", on: other.id == entry.id, picked, text, entry: other }
                    }
                }
            }
            div { class: DIVIDER }
            h3 { class: "flex items-baseline gap-2 text-compact font-medium text-strong",
                "As the control plane sends it"
                span { class: "text-small font-normal text-subtle", "journal-entry" }
            }
            pre { class: "mt-2.5 {CODE}", "{json}" }
        }
    }
}

/// An entry in a short list of the inspector, which someone can pick.
#[component]
fn MiniEntry(entry: JournalEntry, text: Vec<TextPart>, on: bool, picked: Signal<Option<JournalEntryId>>) -> Element {
    let id = entry.id;
    let mut picked = picked;
    rsx! {
        div {
            class: if on { "-mx-1.5 flex cursor-pointer items-start gap-2 rounded-md bg-selected px-1.5 py-1.25 text-small" } else { "-mx-1.5 flex cursor-pointer items-start gap-2 rounded-md px-1.5 py-1.25 text-small hover:bg-hover" },
            onclick: move |_| picked.set(Some(id)),
            span { class: "w-7 shrink-0 pt-px font-mono text-tiny text-subtle", "{id}" }
            div { class: "flex min-w-0 flex-1 flex-wrap items-center gap-1.5 text-muted", EntryText { text } }
            span { class: "flex shrink-0 items-center gap-1",
                if let Some(cause) = entry.from.cause {
                    CauseTag { cause }
                }
                SurfaceTag { surface: entry.from.surface }
            }
        }
    }
}

/// The name of a change, as the journal writes it: `rule-armed`.
fn change_name(change: &Change) -> &'static str {
    match change {
        Change::RuleArmed { .. } => "rule-armed",
        Change::RuleDisarmed { .. } => "rule-disarmed",
        Change::ParameterChanged { .. } => "parameter-changed",
        Change::RuleFiredByHand { .. } => "rule-fired-by-hand",
        Change::LiveRuleMade { .. } => "live-rule-made",
        Change::LiveRuleChanged { .. } => "live-rule-changed",
        Change::LiveRuleKept { .. } => "live-rule-kept",
        Change::LiveRuleDeleted { .. } => "live-rule-deleted",
        Change::DefinitionCreated { .. } => "definition-created",
        Change::DefinitionChanged { .. } => "definition-changed",
        Change::DefinitionDeleted { .. } => "definition-deleted",
        Change::ScenarioActivated { .. } => "scenario-activated",
        Change::ScenarioDeactivated { .. } => "scenario-deactivated",
        Change::StepAdvanced { .. } => "step-advanced",
        Change::IncidentApplied { .. } => "incident-applied",
        Change::IncidentEmulated { .. } => "incident-emulated",
        Change::RecordingStopped { .. } => "recording-stopped",
        Change::CaptureStarted => "capture-started",
        Change::CaptureStopped => "capture-stopped",
    }
}
