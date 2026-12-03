//! The panel where someone builds a selector from one call: its fields to tick, what the selector matches, and the
//! sheet that saves it.

use dioxus::prelude::*;
use gaslightmq_control_api::field::{Field, FieldGroup, FieldValue};
use gaslightmq_control_api::selector::Conditions;

use crate::call_selector::{CallField, SelectorFromCall};
use crate::components::{ApiPill, ClientDot, ConditionChip, Icon, Shape};
use crate::style::{BUTTON_PRIMARY, ICON_BUTTON, NOTE, PANE_HEADER_INSET};
use crate::text::{since_start, value};
use crate::views::SaveSelectorSheet;
use crate::views::record::{api_of, group_title};

/// A field of the call, while it is no condition of the selector.
const FIELD: &str = "flex min-h-7.5 cursor-pointer items-center gap-2.5 px-4 py-0.5 hover:bg-hover";

/// A pattern that someone can generalise a value into, while the value stands for itself.
const PATTERN: &str = "h-5 shrink-0 cursor-pointer rounded border border-dashed border-edge-bold px-1.5 font-mono text-tiny text-muted hover:text-strong";

/// A pattern that stands for its field.
const PATTERN_ON: &str = "h-5 shrink-0 cursor-pointer rounded border border-accent/60 bg-accent/12 px-1.5 font-mono text-tiny text-accent-text";

/// The fields of the call that `building` starts from, with a box each that makes its value a condition, what the
/// selector matches, which the caller says in `children`, and the button that saves it.
///
/// `onchange` hears the conditions after every tick, and `onclose` that someone closes the panel.
#[component]
pub fn SelectorFromCallPanel(
    building: Signal<Option<SelectorFromCall>>,
    onchange: EventHandler<Conditions>,
    onclose: EventHandler,
    children: Element,
) -> Element {
    let mut saving = use_signal(|| false);
    let Some(shown) = building.read().clone() else {
        return rsx! {};
    };
    let call = shown.call();
    let api = api_of(call);
    let version = value(call, Field::ApiVersion).map(|version| version.to_string());
    let client = value(call, Field::ClientId).map(|client| client.to_string());
    let endpoint = value(call, Field::Endpoint).map(|endpoint| format!(" → {endpoint}"));
    let time = since_start(call.timing().arrived_at());
    let conditions = shown.conditions();
    let chips: Vec<_> = conditions.iter().cloned().collect();
    let groups: Vec<(&'static str, Vec<CallField>)> = FieldGroup::ALL
        .into_iter()
        .map(|group| {
            let fields = shown
                .fields()
                .iter()
                .filter(|field| field.field().group() == group)
                .cloned()
                .collect();
            (group_title(group), fields)
        })
        .filter(|(_, fields): &(_, Vec<CallField>)| !fields.is_empty())
        .collect();
    let empty = conditions.is_empty();
    rsx! {
        div { class: PANE_HEADER_INSET, Icon { shape: Shape::Hash, size: 12 } "Selector from a call"
            span { class: "flex-1" }
            button { class: ICON_BUTTON, title: "Close", onclick: move |_| onclose.call(()), Icon { shape: Shape::Close } }
        }
        div { class: "border-b border-edge px-4 pt-3 pb-3",
            div { class: "flex items-center gap-2",
                if let Some(api) = api { ApiPill { api, version } }
                span { class: "font-mono text-caption text-subtle", "call {call.id()}" }
            }
            div { class: "mt-2 flex flex-wrap items-center gap-x-1.5 font-mono text-tiny text-subtle",
                span { "{time} ·" }
                if let Some(client) = &client {
                    span { class: "flex items-center gap-1.5", ClientDot { client: client.clone() } "{client}" }
                }
                span { "{call.connection()}" }
                if let Some(endpoint) = endpoint { span { "{endpoint}" } }
            }
            p { class: "mt-2.5 {NOTE}", "Tick the fields that make calls like this one. A dashed value turns into a pattern of its kind." }
        }
        for (title, fields) in groups {
            div { key: "{title}", class: "px-4 pt-3 pb-1 text-tiny font-medium text-subtle", "{title}" }
            for field in fields {
                FieldRow {
                    key: "{field.value()}",
                    field: field.clone(),
                    ontick: {
                        let value = field.value().clone();
                        move |()| {
                            let mut held = building.write();
                            if let Some(held) = held.as_mut() {
                                held.tick(&value);
                                onchange.call(held.conditions());
                            }
                        }
                    },
                    ongeneralise: {
                        let value = field.value().clone();
                        move |()| {
                            let mut held = building.write();
                            if let Some(held) = held.as_mut() {
                                held.generalise(&value);
                                onchange.call(held.conditions());
                            }
                        }
                    },
                }
            }
        }
        div { class: "mx-4 mt-3.5 rounded-lg border border-edge-strong bg-raised px-3.5 py-3", {children} }
        div { class: "px-4 pt-3.5 pb-1 text-tiny font-medium text-subtle", "The selector" }
        div { class: "flex flex-wrap gap-1.5 px-4",
            if empty {
                span { class: NOTE, "Nothing ticked: a selector of every call." }
            }
            for condition in chips {
                ConditionChip { key: "{condition.field()}", condition }
            }
        }
        div { class: "flex items-center gap-2 px-4 pt-3.5 pb-5",
            button {
                class: BUTTON_PRIMARY,
                disabled: empty,
                title: if empty { "Tick a field first: a selector of every call selects nothing in particular" } else { "Save the ticked fields as a selector of the workspace" },
                onclick: move |_| saving.set(true),
                Icon { shape: Shape::Hash }
                "Save as selector"
            }
        }
        if saving() {
            SaveSelectorSheet {
                conditions,
                onsaved: move |_| saving.set(false),
                onclose: move |()| saving.set(false),
            }
        }
    }
}

/// One value of a field of the call, with its box, and its pattern when it has one.
#[component]
fn FieldRow(field: CallField, ontick: EventHandler, ongeneralise: EventHandler) -> Element {
    let name = field.field();
    let shown = field.value().to_string();
    let pattern = field.pattern().map(ToString::to_string);
    let ticked = field.is_ticked();
    let generalised = field.is_generalised();
    let client = match field.value() {
        FieldValue::ClientId(client) => Some(client.to_string()),
        _ => None,
    };
    rsx! {
        div { class: FIELD, onclick: move |_| ontick.call(()),
            span { class: if ticked { "grid size-3.5 shrink-0 place-items-center rounded border border-primary bg-primary text-on-primary" } else { "grid size-3.5 shrink-0 place-items-center rounded border border-edge-bold" },
                if ticked { Icon { shape: Shape::Check, size: 10 } }
            }
            span { class: if ticked { "w-28 shrink-0 truncate font-mono text-caption text-strong" } else { "w-28 shrink-0 truncate font-mono text-caption text-muted" }, "{name}" }
            span { class: "flex min-w-0 flex-1 items-center justify-end gap-1.5 font-mono text-caption",
                if let Some(pattern) = pattern {
                    button {
                        class: if generalised { PATTERN_ON } else { PATTERN },
                        title: if generalised { "Back to the value itself" } else { "Generalise into the pattern" },
                        onclick: move |event| {
                            event.stop_propagation();
                            ongeneralise.call(());
                        },
                        "{pattern}"
                    }
                }
                if let Some(client) = client {
                    ClientDot { client }
                }
                span { class: if generalised { "min-w-0 truncate text-subtle line-through" } else { "min-w-0 truncate text-body" }, title: "{shown}", "{shown}" }
            }
        }
    }
}
