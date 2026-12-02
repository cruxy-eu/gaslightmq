//! The sheet that saves what the last capture of this tab captured as a Sequence scenario.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::journal::Change;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::RuleName;
use gaslightmq_control_api::scenario::{ScenarioName, ScenarioTitle, Step, Until};

use crate::app::{Route, Ui};
use crate::components::{Icon, Shape};
use crate::scenarios::{CapturedInEnvironment, RuleFate};
use crate::style::{BUTTON_GHOST, BUTTON_PRIMARY, INPUT, NOTE, TAG};
use crate::text::since_start;

/// The sheet over the view, while someone saves the last capture of an environment.
///
/// The process keeps what a capture captured until a capture of the environment starts again, so the sheet can close
/// and open again, and save the capture more than once.
#[component]
pub fn CaptureSheet() -> Element {
    let ui = use_context::<Ui>();
    let mut sheet = ui.capture_sheet;
    let Some(environment) = sheet() else {
        return rsx! {};
    };
    let live = ui.live.read();
    let (Some(captured), Some(process)) = (live.captures().of(&environment).cloned(), live.process()) else {
        return rsx! {};
    };
    let rules = process
        .environment(&environment)
        .map_or_default(|running| running.rules.clone());
    let shown = CapturedInEnvironment::new(&captured, &rules);
    let length = shown.length();
    let steps: Vec<(Step, Vec<String>, Option<String>)> = shown
        .steps()
        .iter()
        .map(|step| {
            let arms = shown.arms(step, &process.definitions().rules);
            let after = match step.until() {
                Some(Until::After(span)) => Some(span.to_string()),
                _ => None,
            };
            (step.clone(), arms, after)
        })
        .collect();
    let fates: Vec<(RuleName, RuleFate)> = shown.rules();
    let count = steps.len();
    // The stop is the last `capture-stopped` of the journal, when the tab holds it.
    let stopped = live
        .journals()
        .of(&environment)
        .and_then(|journal| {
            journal
                .entries()
                .rev()
                .find(|entry| entry.change == Change::CaptureStopped)
        })
        .map(|entry| since_start(entry.at));
    rsx! {
        div {
            class: "absolute inset-0 z-20 flex items-start justify-center bg-scrim pt-20 backdrop-blur-xs",
            onclick: move |_| sheet.set(None),
            div {
                class: "w-165 overflow-hidden rounded-xl border border-edge-strong bg-popover shadow-2xl shadow-scrim",
                onclick: move |event| event.stop_propagation(),
                div { class: "flex items-center gap-1.5 px-4 pt-3",
                    span { class: TAG, Icon { shape: Shape::Record, size: 11 } "Capture" }
                    span { class: "{TAG} font-mono text-muted", "{environment}" }
                    span { class: "flex-1" }
                    span { class: "text-small text-subtle",
                        if let Some(stopped) = stopped { "stopped {stopped} · " }
                        "{count} steps · {length}"
                    }
                }
                div { class: "px-4 pt-3 pb-0.5",
                    div { class: "text-title font-semibold tracking-tight text-strong", "Save what was played as a Sequence scenario" }
                    p { class: "mt-1 {NOTE}",
                        "One step per change, each ending on the time until the next one. The process keeps this capture until a capture of "
                        span { class: "font-mono", "{environment}" }
                        " starts again, so it can be saved now, later, or more than once."
                    }
                }
                div { class: "max-h-62.5 overflow-auto px-4 pt-1 pb-2.5",
                    for (step, arms, after) in steps {
                        div { key: "{step.name()}", class: "mt-1.5 flex items-start gap-2.5 rounded-lg border border-edge bg-inset px-2.5 py-2 text-small",
                            span { class: "w-13 shrink-0 font-mono text-body", "{step.name()}" }
                            div { class: "flex min-w-0 flex-1 flex-col gap-1.25",
                                if let Some(title) = step.title() {
                                    span { class: "text-strong", "{title}" }
                                } else {
                                    span { class: "text-muted", "The live set as the capture found it" }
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
                            if let Some(after) = after {
                                span { class: "shrink-0 whitespace-nowrap font-mono text-muted", "after {after}" }
                            }
                        }
                    }
                }
                if !fates.is_empty() {
                    div { class: "px-4 pb-2",
                        div { class: "mb-1 text-caption text-subtle", "Rules the steps arm" }
                        for (rule, fate) in fates {
                            div { key: "{rule}", class: "flex gap-2 py-0.5 text-small",
                                span { class: "font-mono text-body", "{rule}" }
                                span { class: "text-subtle", "{fate.text()}" }
                            }
                        }
                    }
                }
                SaveForm { environment }
            }
        }
    }
}

/// The name and the title of the scenario, and the button that saves it.
#[component]
fn SaveForm(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let navigator = use_navigator();
    let mut sheet = ui.capture_sheet;
    let mut name = use_signal(String::new);
    let mut title = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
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
    let problem = problem.or_else(&*refused);
    let save = {
        let ready = ready.clone();
        move |_| {
            let Some((scenario, title)) = ready.clone() else {
                return;
            };
            let saved = scenario.clone();
            let label = title.as_ref().map_or_else(|| saved.to_string(), ToString::to_string);
            let ui_then = ui.clone();
            ui.ask(
                SaveCapture {
                    environment: environment.clone(),
                    scenario,
                    title,
                },
                move |answer: Result<Revised, String>| match answer {
                    Ok(_) => {
                        ui_then.notify(format!("Saved the capture as the Sequence scenario {label}"), false);
                        refused.set(None);
                        sheet.set(None);
                        navigator.push(Route::Scenarios {});
                    }
                    Err(reason) => refused.set(Some(reason)),
                },
            );
        }
    };
    rsx! {
        div { class: "grid grid-cols-2 gap-2.5 border-t border-edge px-4 py-2.5",
            label { class: "flex flex-col gap-1 text-caption text-subtle",
                "Name"
                input {
                    class: "{INPUT} w-full font-mono",
                    value: "{name}",
                    placeholder: "slow-then-refused",
                    autocomplete: "off",
                    spellcheck: "false",
                    oninput: move |event| {
                        refused.set(None);
                        name.set(event.value());
                    },
                }
            }
            label { class: "flex flex-col gap-1 text-caption text-subtle",
                span { "Title " span { class: "text-faint", "optional" } }
                input {
                    class: "{INPUT} w-full",
                    value: "{title}",
                    placeholder: "Slow, then refused",
                    autocomplete: "off",
                    oninput: move |event| {
                        refused.set(None);
                        title.set(event.value());
                    },
                }
            }
        }
        if let Some(problem) = problem {
            p { class: "px-4 pb-2 text-small text-danger", "{problem}" }
        }
        div { class: "flex items-center gap-2 border-t border-edge px-4 py-2.25 text-caption text-subtle",
            span { class: "font-mono", "save-capture" }
            span { class: "flex-1" }
            button { class: BUTTON_GHOST, onclick: move |_| sheet.set(None), "Later" }
            button { class: BUTTON_PRIMARY, disabled: ready.is_none(), onclick: save, "Save as scenario" }
        }
    }
}
