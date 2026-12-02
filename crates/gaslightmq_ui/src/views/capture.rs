//! The sheet that saves what the last capture of this tab captured as a Sequence scenario.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::scenario::ScenarioTitle;

use crate::app::{Route, Ui};
use crate::components::{Icon, Shape};
use crate::names::NameCheck;
use crate::scenarios::{CapturedInEnvironment, ScenarioNames};
use crate::style::{BUTTON_GHOST, BUTTON_PRIMARY, INPUT, NOTE, TAG};
use crate::text::lasting;

/// A rule that a step armed, as a chip whose text a long name cuts short rather than wraps.
const ARMED: &str =
    "inline-flex h-5 min-w-0 max-w-full items-center gap-1.25 rounded-md bg-selected px-1.75 text-caption text-body";

/// A rule that a step disarmed, as a chip that stands back.
const DISARMED: &str = "inline-flex h-5 min-w-0 max-w-full items-center gap-1.25 rounded-md border border-edge px-1.75 text-caption text-muted";

/// The sheet over the view, while someone saves the last capture of an environment.
///
/// The process keeps what a capture captured until a capture of the environment starts again, so the sheet can close
/// and open again, and save the capture more than once.
#[component]
pub fn CaptureSheet() -> Element {
    let ui = use_context::<Ui>();
    let mut sheet = ui.capture_sheet;
    let mut rules_open = use_signal(|| false);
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
    let workspace = &process.definitions().rules;
    let shown = CapturedInEnvironment::new(&captured, &rules);
    let changes = shown.changes();
    let extent = match changes.len() {
        1 => format!("1 step · {}", lasting(shown.length())),
        count => format!("{count} steps · {}", lasting(shown.length())),
    };
    let saving = shown.saving();
    let open = rules_open();
    rsx! {
        div {
            class: "absolute inset-0 z-20 flex items-start justify-center bg-scrim px-6 pt-16 pb-10 backdrop-blur-xs",
            onclick: move |_| sheet.set(None),
            div {
                class: "flex max-h-full w-165 max-w-full flex-col overflow-hidden rounded-xl border border-edge-strong bg-popover shadow-2xl shadow-scrim",
                onclick: move |event| event.stop_propagation(),
                div { class: "flex shrink-0 items-center gap-1.5 px-4 pt-3",
                    span { class: TAG, Icon { shape: Shape::Record, size: 11 } "Capture" }
                    span { class: "{TAG} font-mono text-muted", "{environment}" }
                    span { class: "flex-1" }
                    span { class: "whitespace-nowrap text-small text-subtle", "{extent}" }
                }
                // One scroll area for the body: the steps first, then what the save does with their rules.
                div { class: "min-h-0 flex-1 overflow-y-auto px-4 pt-3 pb-3",
                    div { class: "text-title font-semibold tracking-tight text-strong", "Save what was played as a Sequence scenario" }
                    p { class: "mt-1 {NOTE}",
                        "One step per change of the live set, each lasting until the next change. The process keeps this capture until a capture of "
                        span { class: "font-mono", "{environment}" }
                        " starts again, so it can be saved now, later, or more than once."
                    }
                    ol { class: "mt-3 flex flex-col gap-1.5",
                        for change in changes {
                            li {
                                key: "{change.step().name()}",
                                class: "flex items-start gap-3 rounded-lg border border-edge bg-inset px-3 py-2 text-small",
                                span { class: "w-14 shrink-0 whitespace-nowrap pt-0.5 font-mono text-body", "{change.step().name()}" }
                                div { class: "flex min-w-0 flex-1 flex-col gap-1.5",
                                    if change.is_found_live_set() {
                                        span { class: "pt-0.5 text-muted",
                                            if change.step().arm().is_empty() {
                                                "The live set as the capture found it: nothing armed"
                                            } else {
                                                "The live set as the capture found it"
                                            }
                                        }
                                    }
                                    div { class: "flex min-w-0 flex-wrap gap-1.25",
                                        for rule in change.armed() {
                                            span { key: "+{rule.name()}", class: ARMED, title: "{rule.name()}",
                                                if !change.is_found_live_set() {
                                                    span { class: "font-mono text-armed", "+" }
                                                }
                                                span { class: "truncate", "{shown.label(rule, workspace)}" }
                                            }
                                        }
                                        for rule in change.disarmed() {
                                            span { key: "-{rule.name()}", class: DISARMED, title: "{rule.name()}",
                                                span { class: "font-mono", "−" }
                                                span { class: "truncate", "{shown.label(rule, workspace)}" }
                                            }
                                        }
                                    }
                                }
                                if let Some(lasted) = change.lasted() {
                                    span { class: "shrink-0 whitespace-nowrap pt-0.5 font-mono text-muted", "{lasting(lasted)}" }
                                }
                            }
                        }
                    }
                    div { class: "mt-3 rounded-lg border border-edge px-3 py-2",
                        if saving.is_empty() {
                            span { class: "text-small text-muted", "{saving.summary()}" }
                        } else {
                            button {
                                class: "flex w-full cursor-pointer items-center gap-2 text-left text-small text-body hover:text-strong",
                                onclick: move |_| rules_open.set(!open),
                                span { class: if open { "rotate-90 text-subtle transition" } else { "text-subtle transition" },
                                    Icon { shape: Shape::Forward, size: 11 }
                                }
                                span { class: "min-w-0 flex-1", "{saving.summary()}" }
                                span { class: "shrink-0 text-caption text-subtle", if open { "Hide rules" } else { "Show rules" } }
                            }
                            if open {
                                for (fate, names) in saving.groups() {
                                    div { key: "{fate.text()}", class: "mt-2.5 flex flex-col gap-1",
                                        span { class: "text-caption text-subtle", "{fate.text()}" }
                                        div { class: "flex min-w-0 flex-wrap gap-1.25",
                                            for name in names {
                                                span { key: "{name}", class: "{ARMED} font-mono", title: "{name}",
                                                    span { class: "truncate", "{name}" }
                                                }
                                            }
                                        }
                                    }
                                }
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
    // The name starts as the first `capture-N` that no scenario of the workspace has, so a save works as it opens.
    let mut name = use_signal(|| {
        ui.live.peek().process().map_or_default(|process| {
            ScenarioNames::new(&process.definitions().scenarios)
                .free_capture_name()
                .to_string()
        })
    });
    let mut title = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
    // The name and the title check themselves as someone types. A title is optional.
    let check = ui
        .live
        .read()
        .process()
        .map(|process| ScenarioNames::new(&process.definitions().scenarios).check(&name()));
    let name_problem = check.as_ref().and_then(NameCheck::problem);
    let parsed_title = match title().trim() {
        "" => Ok(None),
        typed => typed
            .parse::<ScenarioTitle>()
            .map(Some)
            .map_err(|error| error.to_string()),
    };
    let title_problem = parsed_title.as_ref().err().cloned();
    let ready = match (check.as_ref().and_then(NameCheck::free), parsed_title) {
        (Some(scenario), Ok(title)) => Some((scenario.clone(), title)),
        _ => None,
    };
    // The button says why it saves nothing, as the fields do.
    let hint = name_problem
        .clone()
        .or_else(|| title_problem.clone())
        .unwrap_or_else(|| "Save the capture as this scenario".to_owned());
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
        div { class: "grid shrink-0 grid-cols-2 gap-2.5 border-t border-edge px-4 py-2.5",
            label { class: "flex flex-col gap-1 text-caption text-subtle",
                "Name"
                input {
                    class: "{INPUT} w-full font-mono",
                    value: "{name}",
                    autocomplete: "off",
                    spellcheck: "false",
                    oninput: move |event| {
                        refused.set(None);
                        name.set(event.value());
                    },
                }
                if let Some(problem) = name_problem {
                    span { class: "text-caption text-danger", "{problem}" }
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
                if let Some(problem) = title_problem {
                    span { class: "text-caption text-danger", "{problem}" }
                }
            }
        }
        if let Some(reason) = refused() {
            p { class: "shrink-0 px-4 pb-2 text-small text-danger", "{reason}" }
        }
        div { class: "flex shrink-0 items-center gap-2 border-t border-edge px-4 py-2.25 text-caption text-subtle",
            span { class: "font-mono", "save-capture" }
            span { class: "flex-1" }
            button { class: BUTTON_GHOST, onclick: move |_| sheet.set(None), "Later" }
            button { class: BUTTON_PRIMARY, disabled: ready.is_none(), title: "{hint}", onclick: save, "Save as scenario" }
        }
    }
}
