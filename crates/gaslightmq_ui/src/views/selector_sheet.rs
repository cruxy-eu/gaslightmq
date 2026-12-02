//! The sheet that saves the conditions of a filter as a selector of the workspace.

use dioxus::prelude::*;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::{Conditions, Selector, SelectorName, SelectorTitle};

use crate::app::Ui;
use crate::components::{ConditionChip, Icon, Shape};
use crate::names::NameCheck;
use crate::selectors::SelectorNames;
use crate::style::{BUTTON_GHOST, BUTTON_PRIMARY, INPUT, NOTE, TAG};

/// The sheet over the view, while someone saves `conditions` as a new selector of the workspace.
///
/// The name starts as one made of what the conditions test, which no selector has, so a save works as the sheet
/// opens. `onsaved` hears the name once the control plane created the selector, and `onclose` that the sheet closes.
#[component]
pub fn SaveSelectorSheet(
    conditions: Conditions,
    onsaved: EventHandler<SelectorName>,
    onclose: EventHandler,
) -> Element {
    let ui = use_context::<Ui>();
    let mut name = use_signal(|| {
        ui.live.peek().process().map_or_default(|process| {
            SelectorNames::new(&process.definitions().selectors)
                .name_for(&conditions)
                .to_string()
        })
    });
    let mut title = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
    let check = ui
        .live
        .read()
        .process()
        .map(|process| SelectorNames::new(&process.definitions().selectors).check(&name()));
    let name_problem = check.as_ref().and_then(NameCheck::problem);
    let parsed_title = match title().trim() {
        "" => Ok(None),
        typed => typed
            .parse::<SelectorTitle>()
            .map(Some)
            .map_err(|error| error.to_string()),
    };
    let title_problem = parsed_title.as_ref().err().cloned();
    let ready = match (check.as_ref().and_then(NameCheck::free), parsed_title) {
        (Some(selector), Ok(title)) => Some((selector.clone(), title)),
        _ => None,
    };
    // The button says why it saves nothing, as the fields do.
    let hint = name_problem
        .clone()
        .or_else(|| title_problem.clone())
        .unwrap_or_else(|| "Create the selector in the workspace".to_owned());
    let chips: Vec<_> = conditions.iter().cloned().collect();
    let save = {
        let ready = ready.clone();
        let conditions = conditions.clone();
        move |_| {
            let Some((selector, title)) = ready.clone() else {
                return;
            };
            let created = selector.clone();
            let definition = match title {
                Some(title) => Selector::new(selector, conditions.clone()).with_title(title),
                None => Selector::new(selector, conditions.clone()),
            };
            let ui_then = ui.clone();
            ui.ask(
                CreateDefinition { definition },
                move |answer: Result<Revised, String>| match answer {
                    Ok(_) => {
                        ui_then.notify(format!("Saved the filter as the selector {created}"), false);
                        onsaved.call(created.clone());
                    }
                    Err(reason) => refused.set(Some(reason)),
                },
            );
        }
    };
    rsx! {
        div {
            class: "absolute inset-0 z-20 flex items-start justify-center bg-scrim px-6 pt-16 pb-10 backdrop-blur-xs",
            onclick: move |_| onclose.call(()),
            div {
                class: "flex max-h-full w-140 max-w-full flex-col overflow-hidden rounded-xl border border-edge-strong bg-popover shadow-2xl shadow-scrim",
                onclick: move |event| event.stop_propagation(),
                div { class: "flex shrink-0 items-center gap-1.5 px-4 pt-3",
                    span { class: TAG, Icon { shape: Shape::Hash, size: 11 } "Selector" }
                }
                div { class: "min-h-0 flex-1 overflow-y-auto px-4 pt-3 pb-3",
                    div { class: "text-title font-semibold tracking-tight text-strong", "Save the filter as a selector" }
                    p { class: "mt-1 {NOTE}",
                        "A selector of the workspace selects the calls of these conditions, wherever a rule, a pad or a query names it."
                    }
                    div { class: "mt-3 flex flex-wrap gap-1.5",
                        for condition in chips {
                            ConditionChip { key: "{condition.field()}", condition }
                        }
                    }
                }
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
                            placeholder: "Order producers",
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
                    span { class: "font-mono", "create-definition" }
                    span { class: "flex-1" }
                    button { class: BUTTON_GHOST, onclick: move |_| onclose.call(()), "Later" }
                    button { class: BUTTON_PRIMARY, disabled: ready.is_none(), title: "{hint}", onclick: save, "Save as selector" }
                }
            }
        }
    }
}
