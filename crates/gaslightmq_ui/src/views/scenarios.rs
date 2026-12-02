//! The scenarios of the workspace, the scenario of the environment shown, the rules armed there, and a capture.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Rule, RuleName, RuleState};
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioName, ScenarioRule, Step};

use crate::app::Ui;
use crate::components::{Icon, InspectorPanel, LieBadge, Shape, StateIcon, Tone};
use crate::history::Step as HistoryStep;
use crate::process::{Process, rule_label, rule_status};
use crate::scenarios::{ScenarioCommand, ScenarioInEnvironment, ScenarioOperation, StepInRun, StepState};
use crate::style::{
    BUTTON, BUTTON_GHOST, BUTTON_PRIMARY, CRUMB, EMPTY, HEADER, NOTE, PANE_HEADER, PANE_HEADER_INSET, TAG,
};
use crate::views::rules::action_label;

/// A row of the list, while it is not picked.
const ROW: &str = "flex cursor-pointer flex-col gap-1 border-b border-edge/50 px-3.5 py-2.5 hover:bg-hover";

/// The row that is picked.
const ROW_ON: &str = "flex cursor-pointer flex-col gap-1 border-b border-edge/50 bg-selected px-3.5 py-2.5";

/// The title of a part of the detail, with a note beside it.
const SECTION: &str = "mt-5.5 mb-2 flex items-baseline gap-2 text-compact font-medium text-strong";

/// The note beside the title of a part.
const SECTION_NOTE: &str = "text-small font-normal text-subtle";

/// The scenarios of the workspace, the one someone picked, and the rules armed in the environment shown.
#[component]
pub fn Scenarios() -> Element {
    let ui = use_context::<Ui>();
    let mut picked = use_signal(|| None::<ScenarioName>);
    let mut sheet = ui.capture_sheet;
    let live = ui.live.read();
    let header = rsx! {
        div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Play, size: 15 } } "Scenarios" }
        span { class: "text-subtle", "·" }
        span { class: "text-small text-muted", "one scenario is active, and the rules armed by hand sit on top of it" }
    };
    let Some(process) = live.process() else {
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "Connecting to the control plane…" }
        };
    };
    let Some(running) = live.shown_running() else {
        let text = match live.shown() {
            Some(shown) => format!("Environment {shown} does not run. Start it in the switcher at the bottom left."),
            None => "No environment runs. Pick one in the switcher at the bottom left to start it.".to_owned(),
        };
        return rsx! {
            div { class: HEADER, {header} }
            div { class: EMPTY, "{text}" }
        };
    };
    let environment = running.environment.clone();
    let status = running.scenario.clone();
    let scenarios = process.definitions().scenarios.clone();
    let captured = live.captures().of(&environment).is_some();
    let active = status.active.as_ref().map(|active| active.scenario.clone());
    let shown = match picked() {
        Some(name) if scenarios.iter().any(|scenario| scenario.name() == &name) => Some(name),
        _ => active
            .clone()
            .filter(|name| scenarios.iter().any(|scenario| scenario.name() == name))
            .or_else(|| scenarios.first().map(|scenario| scenario.name().clone())),
    };
    let detail = shown
        .as_ref()
        .and_then(|name| scenarios.iter().find(|scenario| scenario.name() == name).cloned());
    let count = scenarios.len();
    rsx! {
        div { class: HEADER,
            {header}
            span { class: "flex-1" }
            CaptureButton { environment: environment.clone(), capturing: running.capturing }
        }
        div { class: "flex min-h-0 flex-1",
            div { class: "min-h-0 w-72 shrink-0 overflow-auto border-r border-edge",
                div { class: PANE_HEADER, "Scenarios" span { class: "text-subtle", "{count}" } }
                if captured {
                    div {
                        class: ROW,
                        title: "Open the sheet that saves it as a Sequence scenario",
                        onclick: {
                            let environment = environment.clone();
                            move |_| sheet.set(Some(environment.clone()))
                        },
                        b { class: "flex items-center gap-2 font-medium text-strong",
                            i { class: "size-2 shrink-0 rounded-full bg-pending" }
                            "Captured, not saved yet"
                        }
                        span { class: "pl-4 text-caption text-subtle", "Save it as a Sequence scenario" }
                    }
                }
                if scenarios.is_empty() {
                    div { class: "px-3.5 py-3 {NOTE}", "The workspace has no scenario. A capture of what someone plays at the pads makes one." }
                }
                for scenario in scenarios {
                    ScenarioRow {
                        key: "{scenario.name()}",
                        on: shown.as_ref() == Some(scenario.name()),
                        environment: environment.clone(),
                        status: status.clone(),
                        onpick: move |name| picked.set(Some(name)),
                        scenario,
                    }
                }
            }
            div { class: "min-h-0 min-w-0 flex-1 overflow-auto px-6 pt-4.5 pb-8",
                if let Some(scenario) = detail {
                    ScenarioDetail { environment: environment.clone(), status: status.clone(), scenario }
                }
            }
            InspectorPanel { width: "w-80",
                ArmedNow { environment }
            }
        }
    }
}

/// One scenario in the list: whether it is active, its mode, how much it holds, and its seed.
#[component]
fn ScenarioRow(
    scenario: Scenario,
    environment: EnvironmentName,
    status: ScenarioStatus,
    on: bool,
    onpick: EventHandler<ScenarioName>,
) -> Element {
    let shown = ScenarioInEnvironment::new(&environment, &status, &scenario);
    let (label, mode, extent, active) = (shown.label(), shown.mode(), shown.extent(), shown.is_active());
    let seed = scenario.seed();
    let name = scenario.name().clone();
    rsx! {
        div { class: if on { ROW_ON } else { ROW }, onclick: move |_| onpick.call(name.clone()),
            b { class: "flex min-w-0 items-center gap-2 font-medium text-strong",
                StateIcon { state: if active { RuleState::Armed } else { RuleState::Disarmed }, size: 12 }
                span { class: "truncate", "{label}" }
            }
            div { class: "flex flex-wrap items-center gap-1.5 pl-5",
                span { class: TAG, "{mode}" }
                span { class: "text-caption text-subtle", "{extent} · seed {seed}" }
                if active {
                    span { class: "text-caption font-medium text-armed", "active" }
                }
            }
        }
    }
}

/// Sends an operation on the scenario of an environment, expecting the revision that the view shows.
///
/// An activation and a deactivation leave a step in the undo history of the tab. A step by hand has no inverse, and
/// leaves none.
fn send(ui: &Ui, status: &ScenarioStatus, label: String, operation: ScenarioOperation) {
    let subject = operation.subject();
    let operation = operation.expecting(ui.expects(&subject));
    let ui = ui.clone();
    match operation {
        ScenarioOperation::Activate(activate) => ui.clone().send_then(activate.clone(), move |answer| {
            ui.record(HistoryStep::activated(activate, answer));
            ui.notify(format!("Activated {label}"), false);
        }),
        ScenarioOperation::Step(step) => ui.send(step),
        ScenarioOperation::Deactivate(deactivate) => {
            let was = status.active.as_ref().map(|active| active.scenario.clone());
            ui.clone().send_then(deactivate.clone(), move |answer| {
                if let Some(was) = was {
                    ui.record(HistoryStep::deactivated(deactivate, was, answer));
                }
                ui.notify(format!("Deactivated {label}"), false);
            });
        }
    }
}

/// Everything about one scenario, where it stands in the environment, and what someone can do with it.
#[component]
fn ScenarioDetail(environment: EnvironmentName, status: ScenarioStatus, scenario: Scenario) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let Some(running) = process.environment(&environment) else {
        return rsx! {};
    };
    let shown = ScenarioInEnvironment::new(&environment, &status, &scenario);
    let label = shown.label();
    let name = scenario.name().clone();
    let mode = scenario.mode().clone();
    let operations: Vec<(ScenarioCommand, ScenarioOperation)> = shown
        .commands()
        .into_iter()
        .map(|command| (command, shown.operation(command)))
        .collect();
    let active = shown.is_active();
    let another = shown.other_active().cloned();
    let finished = shown.ran_last_step();
    let conflict = shown.conflict();
    let mode_name = shown.mode();
    let rules: Vec<RuleLine> = scenario
        .rules()
        .iter()
        .map(|rule| RuleLine::of(process, running, rule))
        .collect();
    let steps: Vec<(usize, Step, StepState)> = shown
        .steps()
        .into_iter()
        .enumerate()
        .map(|(index, StepInRun { step, state })| (index + 1, step.clone(), state))
        .collect();
    let rules_note = match &mode {
        Mode::Live => "activating arms them in this order, so the last one counts as armed most recently",
        Mode::Chain => "every rule that fires applies, and the order decides between rules that conflict",
        Mode::Sequence(_) => "armed for the whole run, and their counters go on across the steps",
    };
    rsx! {
        div { class: "flex items-center gap-2",
            span { class: TAG, "{mode_name}" }
            span { class: "font-mono text-caption text-subtle", "{name}" }
            span { class: "flex-1" }
            for (command, operation) in operations {
                CommandButton {
                    key: "{command.name()}",
                    status: status.clone(),
                    label: label.clone(),
                    command,
                    operation,
                }
            }
        }
        h2 { class: "mt-3 text-title font-semibold tracking-tight text-strong", "{label}" }
        div { class: "mt-1.5 flex flex-wrap gap-4.5 text-small text-muted",
            span { "seed " b { class: "font-mono font-medium text-strong", "{scenario.seed()}" } }
            span { "a conflict goes to " b { class: "font-medium text-strong", "{conflict}" } }
            if active {
                span { class: "font-medium text-armed", "active in {environment}" }
            }
        }
        if let Some(another) = another {
            p { class: "mt-3 {NOTE}",
                "Scenario {another} is active in {environment}. One scenario is active at a time: deactivate it before you activate this one."
            }
        }
        if finished {
            p { class: "mt-3 {NOTE}",
                "The scenario ran its last step. It stays active, and its own rules stay armed, until someone deactivates it."
            }
        }
        if active {
            p { class: "mt-3 {NOTE}",
                "The scenario runs as it was activated. A change of its definition reaches the run when someone activates it again."
            }
        }
        if !rules.is_empty() || !matches!(mode, Mode::Sequence(_)) {
            h3 { class: SECTION,
                if matches!(mode, Mode::Sequence(_)) { "Scenario rules" } else { "Rules" }
                span { class: SECTION_NOTE, "{rules_note}" }
            }
            if rules.is_empty() {
                p { class: NOTE, "None." }
            }
            for (index, rule) in rules.into_iter().enumerate() {
                RuleRow { key: "{rule.name}", place: index + 1, ordered: matches!(mode, Mode::Chain), rule }
            }
        }
        if !steps.is_empty() {
            h3 { class: SECTION,
                "Steps"
                span { class: SECTION_NOTE, "within a step, the rules of the step come before the rules of the scenario" }
            }
            for (place, step, state) in steps {
                StepRow { key: "{step.name()}", environment: environment.clone(), place, step, state }
            }
        }
    }
}

/// A button that carries out one command on the scenario.
#[component]
fn CommandButton(
    status: ScenarioStatus,
    label: String,
    command: ScenarioCommand,
    operation: ScenarioOperation,
) -> Element {
    let ui = use_context::<Ui>();
    let (class, shape) = match command {
        ScenarioCommand::Activate => (BUTTON_PRIMARY, Shape::Play),
        ScenarioCommand::Step => (BUTTON, Shape::Forward),
        ScenarioCommand::Deactivate => (BUTTON, Shape::Pause),
    };
    let title = match command {
        ScenarioCommand::Activate => "Arm the rules of the scenario, below the rules armed by hand",
        ScenarioCommand::Step => "End the step that runs, whatever its condition says, and start the next one",
        ScenarioCommand::Deactivate => "Disarm every rule that the scenario armed. Rules armed by hand stay.",
    };
    let carry_out = move |_| {
        send(&ui, &status, label.clone(), operation.clone());
    };
    rsx! {
        button { class, title, onclick: carry_out,
            Icon { shape, size: 12 }
            "{command.name()}"
        }
    }
}

/// A rule of a scenario as the detail shows it: its state in the environment, its label and what it does.
#[derive(Debug, Clone, PartialEq)]
struct RuleLine {
    name: RuleName,
    label: String,
    state: RuleState,
    action: Option<(Tone, String)>,
    /// Whether the scenario owns the rule, or names a rule of the workspace.
    owned: bool,
}

impl RuleLine {
    /// The rule of a scenario, with the state it has in `running`: a rule that the environment does not hold is
    /// disarmed there.
    fn of(process: &Process, running: &RunningEnvironment, rule: &ScenarioRule) -> Self {
        let defined: Option<&Rule> = match rule {
            ScenarioRule::Owned(owned) => Some(owned),
            ScenarioRule::Named(name) => process.definitions().rules.iter().find(|held| held.name() == name),
        };
        let name = rule.name().clone();
        Self {
            label: defined.map_or_else(|| name.to_string(), rule_label),
            state: rule_status(running, &name).map_or(RuleState::Disarmed, |status| status.state),
            action: defined.map(|defined| action_label(process, defined.action())),
            owned: rule.owned().is_some(),
            name,
        }
    }
}

/// One rule of a scenario.
#[component]
fn RuleRow(rule: RuleLine, place: usize, ordered: bool) -> Element {
    rsx! {
        div { class: "flex h-9 items-center gap-2.5 border-b border-edge/50 px-1",
            if ordered {
                span { class: "w-4 shrink-0 text-right font-mono text-caption text-subtle", "{place}" }
            }
            StateIcon { state: rule.state, size: 12 }
            b { class: "min-w-0 truncate font-medium text-strong", "{rule.label}" }
            if let Some((tone, text)) = rule.action.clone() {
                LieBadge { tone, text }
            }
            span { class: "flex-1" }
            span { class: "font-mono text-micro font-medium text-subtle",
                if rule.owned { "own" } else { "workspace" }
            }
        }
    }
}

/// One step of a Sequence: where it stands, the rules it arms, and what ends it.
#[component]
fn StepRow(environment: EnvironmentName, place: usize, step: Step, state: StepState) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let process = live.process();
    let arms: Vec<String> = step
        .arm()
        .iter()
        .map(|rule| match rule {
            ScenarioRule::Owned(owned) => rule_label(owned),
            ScenarioRule::Named(name) => process
                .and_then(|process| process.definitions().rules.iter().find(|held| held.name() == name))
                .map_or_else(|| name.to_string(), rule_label),
        })
        .collect();
    let until = StepInRun { step: &step, state }.until();
    let (row, dot) = match state {
        StepState::Running => (
            "flex gap-3 rounded-lg border border-armed/40 bg-armed/7 px-3 py-2.5",
            "mt-1.25 size-2 shrink-0 rounded-full bg-armed ring-3 ring-armed/20",
        ),
        StepState::Done => (
            "flex gap-3 rounded-lg border border-transparent px-3 py-2.5 opacity-60",
            "mt-1.25 size-2 shrink-0 rounded-full bg-muted",
        ),
        StepState::Ahead => (
            "flex gap-3 rounded-lg border border-transparent px-3 py-2.5",
            "mt-1.25 size-2 shrink-0 rounded-full border border-edge-bold",
        ),
    };
    let ran = match state {
        StepState::Running => Some(format!("runs in {environment}")),
        StepState::Done => Some("ran".to_owned()),
        StepState::Ahead => None,
    };
    rsx! {
        div { class: row,
            i { class: dot }
            div { class: "flex min-w-0 flex-1 flex-col gap-1.5",
                div { class: "flex items-baseline gap-2",
                    b { class: "font-medium text-strong", "{place} · {step.name()}" }
                    if let Some(title) = step.title() {
                        span { class: "truncate text-small text-muted", "{title}" }
                    }
                    if let Some(ran) = ran {
                        span { class: if state == StepState::Running { "text-caption font-medium text-armed" } else { "text-caption text-subtle" }, "{ran}" }
                    }
                }
                div { class: "flex flex-wrap gap-1.25",
                    if arms.is_empty() {
                        span { class: "text-caption text-subtle", "arms nothing" }
                    }
                    for arm in arms {
                        span { key: "{arm}", class: TAG, Icon { shape: Shape::Zap, size: 11 } "{arm}" }
                    }
                }
            }
            span { class: "shrink-0 whitespace-nowrap text-small text-muted", "{until}" }
        }
    }
}

/// The rules armed in the environment now: by hand, by the scenario, or both.
#[component]
fn ArmedNow(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(process) = live.process() else {
        return rsx! {};
    };
    let Some(running) = process.environment(&environment) else {
        return rsx! {};
    };
    let active: Option<&Scenario> = running.scenario.active.as_ref().and_then(|active| {
        process
            .definitions()
            .scenarios
            .iter()
            .find(|scenario| scenario.name() == &active.scenario)
    });
    let armed: Vec<(RuleName, String, &'static str)> = running
        .rules
        .iter()
        .filter(|status| status.state == RuleState::Armed)
        .map(|status| {
            let name = status.rule.name();
            let of_the_scenario = active.is_some_and(|scenario| names(scenario, name));
            let source = match (of_the_scenario, status.live) {
                (true, _) => "scenario",
                (false, true) => "live",
                (false, false) => "workspace",
            };
            (name.clone(), rule_label(&status.rule), source)
        })
        .collect();
    let count = armed.len();
    rsx! {
        div { class: PANE_HEADER_INSET, "Armed now" span { class: "text-subtle", "{count}" } }
        div { class: "px-3.5 py-3",
            p { class: NOTE,
                "Rules armed by hand win a conflict with the rules of the scenario. Among themselves, the rule armed most recently wins."
            }
            if armed.is_empty() {
                p { class: "mt-3 {NOTE}", "Nothing is armed. Press a pad, use ⌘K, or activate a scenario." }
            }
            div { class: "mt-2.5 flex flex-col",
                for (name, label, source) in armed {
                    div { key: "{name}", class: "flex h-8 items-center gap-2 border-b border-edge/50",
                        StateIcon { state: RuleState::Armed, size: 12 }
                        b { class: "min-w-0 flex-1 truncate font-medium text-strong", title: "{name}", "{label}" }
                        span { class: if source == "live" { "font-mono text-micro font-medium text-accent-text" } else { "font-mono text-micro font-medium text-subtle" }, "{source}" }
                    }
                }
            }
            if active.is_some() {
                p { class: "mt-3 {NOTE}",
                    "A rule marked scenario is one that the active scenario names, as the workspace defines it now."
                }
            }
        }
    }
}

/// Whether the scenario names the rule: among its own rules, or the rules of a step.
fn names(scenario: &Scenario, rule: &RuleName) -> bool {
    scenario
        .rules()
        .iter()
        .chain(scenario.steps().iter().flat_map(Step::arm))
        .any(|named| named.name() == rule)
}

/// Starts the capture of the environment, or stops it. A stop keeps what it captured, and opens the sheet that saves
/// it as a scenario.
#[component]
pub fn CaptureButton(environment: EnvironmentName, capturing: bool) -> Element {
    let ui = use_context::<Ui>();
    let toggle = move |_| {
        let environment = environment.clone();
        if capturing {
            let ui_then = ui.clone();
            ui.send_then(
                StopCapture {
                    environment: environment.clone(),
                },
                move |captured: CapturedSteps| {
                    let mut live = ui_then.live;
                    live.write().captures_mut().stopped(environment.clone(), captured);
                    let mut sheet = ui_then.capture_sheet;
                    sheet.set(Some(environment));
                },
            );
        } else {
            ui.send(StartCapture { environment });
        }
    };
    rsx! {
        button {
            class: if capturing { BUTTON } else { BUTTON_GHOST },
            title: if capturing { "Stop the capture, and keep what it captured to save as a scenario" } else { "Mark every arm and disarm of the rules armed by hand, with its time, as the steps of a Sequence" },
            onclick: toggle,
            i { class: if capturing { "size-1.75 shrink-0 animate-pulse rounded-full bg-danger" } else { "size-1.75 shrink-0 rounded-full bg-subtle" } }
            if capturing { "Stop capture" } else { "Capture" }
        }
    }
}
