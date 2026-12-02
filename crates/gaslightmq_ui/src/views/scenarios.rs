//! The scenarios of the workspace, the scenario of the environment shown, the rules armed there, and a capture.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Rule, RuleName, RuleState};
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioName, ScenarioRule, ScenarioTitle, Step};

use crate::app::Ui;
use crate::components::{Icon, InspectorPanel, LieBadge, Shape, StateIcon, Tone};
use crate::history::Step as HistoryStep;
use crate::process::{Process, rule_label, rule_status};
use crate::scenarios::{
    ScenarioCommand, ScenarioOperation, StepState, commands, conflict_text, extent, mode_label, operation,
    scenario_label, step_states, until_text,
};
use crate::style::{
    BUTTON, BUTTON_GHOST, BUTTON_PRIMARY, CRUMB, EMPTY, HEADER, INPUT, NOTE, PANE_HEADER, PANE_HEADER_INSET, TAG,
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

/// What the list shows in the detail: a scenario of the workspace, or what a capture of this tab captured.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Picked {
    Scenario(ScenarioName),
    Captured,
}

/// The scenarios of the workspace, the one someone picked, and the rules armed in the environment shown.
#[component]
pub fn Scenarios() -> Element {
    let ui = use_context::<Ui>();
    let mut picked = use_signal(|| None::<Picked>);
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
        Some(Picked::Captured) if captured => Some(Picked::Captured),
        Some(Picked::Scenario(name)) if scenarios.iter().any(|scenario| scenario.name() == &name) => {
            Some(Picked::Scenario(name))
        }
        _ => active
            .clone()
            .filter(|name| scenarios.iter().any(|scenario| scenario.name() == name))
            .or_else(|| scenarios.first().map(|scenario| scenario.name().clone()))
            .map(Picked::Scenario),
    };
    let detail = match &shown {
        Some(Picked::Scenario(name)) => scenarios.iter().find(|scenario| scenario.name() == name).cloned(),
        _ => None,
    };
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
                        class: if shown == Some(Picked::Captured) { ROW_ON } else { ROW },
                        onclick: move |_| picked.set(Some(Picked::Captured)),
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
                        on: shown == Some(Picked::Scenario(scenario.name().clone())),
                        active: active.as_ref() == Some(scenario.name()),
                        onpick: move |name| picked.set(Some(Picked::Scenario(name))),
                        scenario,
                    }
                }
            }
            div { class: "min-h-0 min-w-0 flex-1 overflow-auto px-6 pt-4.5 pb-8",
                match (&shown, detail) {
                    (Some(Picked::Captured), _) => rsx! {
                        CapturedDetail {
                            environment: environment.clone(),
                            onsaved: move |name| picked.set(Some(Picked::Scenario(name))),
                        }
                    },
                    (_, Some(scenario)) => rsx! {
                        ScenarioDetail { environment: environment.clone(), status: status.clone(), scenario }
                    },
                    _ => rsx! {},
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
fn ScenarioRow(scenario: Scenario, on: bool, active: bool, onpick: EventHandler<ScenarioName>) -> Element {
    let label = scenario_label(&scenario);
    let mode = mode_label(scenario.mode());
    let extent = extent(&scenario);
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
    let label = scenario_label(&scenario);
    let name = scenario.name().clone();
    let mode = scenario.mode().clone();
    let offered = commands(&name, &status);
    let this_one = status.active.as_ref().filter(|active| active.scenario == name);
    let another = status
        .active
        .as_ref()
        .filter(|active| active.scenario != name)
        .map(|active| active.scenario.clone());
    let finished = matches!(mode, Mode::Sequence(_)) && this_one.is_some_and(|active| active.step.is_none());
    let states = step_states(&scenario, &status);
    let rules: Vec<RuleLine> = scenario
        .rules()
        .iter()
        .map(|rule| RuleLine::of(process, running, rule))
        .collect();
    let steps: Vec<(usize, Step, StepState)> = scenario
        .steps()
        .iter()
        .cloned()
        .zip(states)
        .enumerate()
        .map(|(index, (step, state))| (index + 1, step, state))
        .collect();
    let rules_note = match &mode {
        Mode::Live => "activating arms them in this order, so the last one counts as armed most recently",
        Mode::Chain => "every rule that fires applies, and the order decides between rules that conflict",
        Mode::Sequence(_) => "armed for the whole run, and their counters go on across the steps",
    };
    rsx! {
        div { class: "flex items-center gap-2",
            span { class: TAG, "{mode_label(&mode)}" }
            span { class: "font-mono text-caption text-subtle", "{name}" }
            span { class: "flex-1" }
            for command in offered {
                CommandButton {
                    key: "{command.name()}",
                    environment: environment.clone(),
                    status: status.clone(),
                    scenario: name.clone(),
                    label: label.clone(),
                    command,
                }
            }
        }
        h2 { class: "mt-3 text-title font-semibold tracking-tight text-strong", "{label}" }
        div { class: "mt-1.5 flex flex-wrap gap-4.5 text-small text-muted",
            span { "seed " b { class: "font-mono font-medium text-strong", "{scenario.seed()}" } }
            span { "a conflict goes to " b { class: "font-medium text-strong", "{conflict_text(&mode)}" } }
            if this_one.is_some() {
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
        if this_one.is_some() {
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
    environment: EnvironmentName,
    status: ScenarioStatus,
    scenario: ScenarioName,
    label: String,
    command: ScenarioCommand,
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
        send(&ui, &status, label.clone(), operation(&environment, &scenario, command));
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
    let until = until_text(step.until());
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

/// Starts the capture of the environment, or stops it. A stop keeps what it captured, to save as a scenario.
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
                    let steps = captured.steps.len();
                    let mut live = ui_then.live;
                    live.write().captures_mut().stopped(environment, captured);
                    let text = if steps == 1 {
                        "Captured 1 step. Save it as a scenario in Scenarios.".to_owned()
                    } else {
                        format!("Captured {steps} steps. Save them as a scenario in Scenarios.")
                    };
                    ui_then.notify(text, false);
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

/// What the last capture of this tab captured in the environment, and the form that saves it as a scenario.
#[component]
fn CapturedDetail(environment: EnvironmentName, onsaved: EventHandler<ScenarioName>) -> Element {
    let ui = use_context::<Ui>();
    let mut name = use_signal(String::new);
    let mut title = use_signal(String::new);
    let live = ui.live.read();
    let Some(captured) = live.captures().of(&environment).cloned() else {
        return rsx! {};
    };
    // The name and the title check themselves as someone types. A title is optional.
    let typed_name = name().trim().to_owned();
    let typed_title = title().trim().to_owned();
    let parsed_title = match typed_title.as_str() {
        "" => Ok(None),
        typed => typed
            .parse::<ScenarioTitle>()
            .map(Some)
            .map_err(|error| error.to_string()),
    };
    let (ready, problem) = match (typed_name.parse::<ScenarioName>(), parsed_title) {
        (Ok(scenario), Ok(title)) => (Some((scenario, title)), None),
        (Err(_), _) if typed_name.is_empty() => (None, None),
        (Err(error), _) => (None, Some(error.to_string())),
        (Ok(_), Err(error)) => (None, Some(error)),
    };
    let save = {
        let ui = ui.clone();
        let environment = environment.clone();
        let ready = ready.clone();
        move |_| {
            let Some((scenario, title)) = ready.clone() else {
                return;
            };
            let ui_then = ui.clone();
            let saved = scenario.clone();
            ui.send_then(
                SaveCapture {
                    environment: environment.clone(),
                    scenario,
                    title,
                },
                move |_: Revised| {
                    ui_then.notify(
                        format!("Saved the capture as scenario {saved}, with the live rules that it arms"),
                        false,
                    );
                    onsaved.call(saved);
                },
            );
        }
    };
    let steps: Vec<(usize, Step)> = captured
        .steps
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, step)| (index + 1, step))
        .collect();
    let rules: Vec<(RuleName, String)> = captured
        .rules
        .iter()
        .map(|rule| (rule.name().clone(), rule_label(rule)))
        .collect();
    rsx! {
        div { class: "flex items-center gap-2",
            span { class: TAG, "Sequence" }
            span { class: "text-caption text-subtle", "captured in {environment}, not saved yet" }
        }
        h2 { class: "mt-3 text-title font-semibold tracking-tight text-strong", "What the capture captured" }
        p { class: "mt-1.5 {NOTE}",
            "One step for each change of the rules armed by hand, each ending on the time until the next change. The process keeps it until a capture of {environment} starts again, so it can be saved more than once."
        }
        div { class: "mt-4 flex flex-wrap items-end gap-2.5",
            label { class: "flex flex-col gap-1 text-small text-muted",
                "Name"
                input {
                    class: INPUT,
                    value: "{name}",
                    placeholder: "slow-then-refused",
                    autocomplete: "off",
                    spellcheck: "false",
                    oninput: move |event| name.set(event.value()),
                }
            }
            label { class: "flex flex-col gap-1 text-small text-muted",
                "Title"
                input {
                    class: INPUT,
                    value: "{title}",
                    placeholder: "Slow, then refused",
                    autocomplete: "off",
                    oninput: move |event| title.set(event.value()),
                }
            }
            button { class: BUTTON_PRIMARY, disabled: ready.is_none(), onclick: save,
                Icon { shape: Shape::Check, size: 12 }
                "Save as scenario"
            }
        }
        if let Some(problem) = problem {
            p { class: "mt-1.5 text-caption text-danger", "{problem}" }
        }
        p { class: "mt-2 {NOTE}",
            "Saving keeps every live rule that a step arms in the workspace, as it was armed."
        }
        if !rules.is_empty() {
            h3 { class: SECTION,
                "Live rules"
                span { class: SECTION_NOTE, "as they were armed" }
            }
            for (rule, label) in rules {
                div { key: "{rule}", class: "flex h-8 items-center gap-2 border-b border-edge/50 px-1",
                    span { class: "text-muted", Icon { shape: Shape::Zap, size: 12 } }
                    b { class: "min-w-0 truncate font-medium text-strong", "{label}" }
                    span { class: "font-mono text-caption text-subtle", "{rule}" }
                }
            }
        }
        h3 { class: SECTION,
            "Steps"
            span { class: SECTION_NOTE, "the most recently armed rule first in each step" }
        }
        for (place, step) in steps {
            StepRow { key: "{step.name()}", environment: environment.clone(), place, step, state: StepState::Ahead }
        }
    }
}
