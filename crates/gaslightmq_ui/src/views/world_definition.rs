//! The two sheets that write a world definition: *Save world*, from the World of an environment as it is structured
//! now, and *Seed from recording*, from what a recording saw. Both say what they do not keep.
//!
//! Both create a definition under a name that nobody has yet, and neither overwrites one. No operation deletes a
//! world, so nothing undoes a save or a seed.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::{EnvironmentName, WorldName, WorldTitle};
use gaslightmq_control_api::journal::RecordingId;
use gaslightmq_control_api::prelude::*;

use crate::app::Ui;
use crate::components::{Icon, Shape};
use crate::names::NameCheck;
use crate::style::{
    BUTTON_GHOST, BUTTON_PRIMARY, INPUT, MENU_ITEM, NOTE, SWITCH_KNOB_OFF, SWITCH_KNOB_ON, SWITCH_OFF, SWITCH_ON, TAG,
};

/// The scrim over the view, with the sheet at its top.
const SCRIM: &str = "absolute inset-0 z-20 flex items-start justify-center bg-scrim px-6 pt-16 pb-10 backdrop-blur-xs";

/// The sheet itself.
const SHEET: &str = "flex max-h-full w-165 max-w-full flex-col overflow-hidden rounded-xl border border-edge-strong bg-popover shadow-2xl shadow-scrim";

/// The title of a sheet.
const TITLE: &str = "text-title font-semibold tracking-tight text-strong";

/// One column of what a world definition keeps, or does not keep.
const KEPT: &str = "flex flex-1 flex-col gap-1 rounded-lg border border-edge bg-inset px-3 py-2 text-small text-body";

/// The sheet that saves the World of `environment` as a world definition.
#[component]
pub fn SaveWorldSheet(environment: EnvironmentName, onclose: EventHandler) -> Element {
    let ui = use_context::<Ui>();
    let name = use_signal(String::new);
    let title = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
    let named = named(&ui, &name(), &title());
    let ready = named.ready();
    let hint = named.hint("Save the World as this world definition");
    let save = {
        let (ui, environment, ready) = (ui.clone(), environment.clone(), ready.clone());
        move |_| {
            let Some((name, title)) = ready.clone() else {
                return;
            };
            let then = ui.clone();
            let environment = environment.clone();
            let save = SaveWorld {
                environment: environment.clone(),
                name,
                title,
            };
            ui.ask(save, move |answer| match answer {
                Ok(saved) => {
                    then.notify(
                        format!("Saved the World of {environment} as the world {}", saved.world),
                        false,
                    );
                    onclose.call(());
                }
                Err(reason) => refused.set(Some(reason)),
            });
        }
    };
    rsx! {
        div { class: SCRIM, onclick: move |_| onclose.call(()),
            div { class: SHEET, onclick: move |event| event.stop_propagation(),
                div { class: "flex shrink-0 items-center gap-1.5 px-4 pt-3",
                    span { class: TAG, Icon { shape: Shape::Globe, size: 11 } "World" }
                    span { class: "{TAG} font-mono text-muted", "{environment}" }
                }
                div { class: "min-h-0 flex-1 overflow-y-auto px-4 pt-3 pb-3",
                    div { class: TITLE, "Save the World as a world definition" }
                    p { class: "mt-1 {NOTE}",
                        "A saved world is a starting state: the next broker that starts from it has the World as it is structured now, and not what happened in it."
                    }
                    div { class: "mt-3 flex gap-2.5",
                        div { class: KEPT,
                            span { class: "text-caption font-medium text-subtle", "Saved" }
                            span { "The seed, the start, the broker nodes and the properties of the cluster." }
                            span { "The topics that are there, with the partitions that they have now." }
                            span { "The properties of each topic, and where its records come from." }
                            span { "The groups that are there, by their names." }
                        }
                        div { class: KEPT,
                            span { class: "text-caption font-medium text-subtle", "Not saved" }
                            span { "The clock: a saved world starts at its start again." }
                            span { "The records that clients produced." }
                            span { "The state of the nodes, the leaders and their epochs." }
                            span { "The members of a group, and its committed offsets." }
                        }
                    }
                }
                NameFields { name, title, refused, placeholder: "The order cluster, after the first deploy" }
                if let Some(reason) = refused() {
                    p { class: "shrink-0 px-4 pb-2 text-small text-danger", "{reason}" }
                }
                div { class: "flex shrink-0 items-center gap-2 border-t border-edge px-4 py-2.25 text-caption text-subtle",
                    span { class: "font-mono", "save-world" }
                    span { "· nothing undoes a save" }
                    span { class: "flex-1" }
                    button { class: BUTTON_GHOST, onclick: move |_| onclose.call(()), "Cancel" }
                    button { class: BUTTON_PRIMARY, disabled: ready.is_none(), title: "{hint}", onclick: save, "Save world" }
                }
            }
        }
    }
}

/// The sheet that seeds a world definition from a recording of the process.
///
/// A seed needs no environment: it reads a recording, whichever environment wrote it and whether that one still runs.
#[component]
pub fn SeedWorldSheet(onclose: EventHandler) -> Element {
    let ui = use_context::<Ui>();
    let name = use_signal(String::new);
    let title = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
    // Whether the seed takes the records of the recording. A seed takes none until someone asks.
    let mut records = use_signal(|| false);
    let live = ui.live.read();
    let recordings: Vec<RecordingId> = live.recordings().ids().to_vec();
    // The recording starts as the one that the environment shown writes, or as the first of the process.
    let mut picked = use_signal(|| {
        let live = ui.live.peek();
        live.shown_running()
            .and_then(|running| running.recording.clone())
            .or_else(|| live.recordings().ids().first().cloned())
    });
    let recording = picked().filter(|picked| recordings.contains(picked));
    let named = named(&ui, &name(), &title());
    let ready = named.ready().zip(recording.clone());
    let hint = match (&recording, recordings.is_empty()) {
        (_, true) => "The process has no recording to seed from".to_owned(),
        (None, false) => "Pick the recording to seed from".to_owned(),
        (Some(_), false) => named.hint("Seed this world definition from the recording"),
    };
    let takes_records = records();
    let seed = {
        let (ui, ready) = (ui.clone(), ready.clone());
        move |_| {
            let Some(((name, title), recording)) = ready.clone() else {
                return;
            };
            let then = ui.clone();
            let seed = SeedWorld {
                recording: recording.clone(),
                name,
                title,
                records: takes_records,
            };
            ui.ask(seed, move |answer| match answer {
                Ok(seeded) => {
                    then.notify(seeded_text(&seeded, &recording, takes_records), false);
                    onclose.call(());
                }
                Err(reason) => refused.set(Some(reason)),
            });
        }
    };
    rsx! {
        div { class: SCRIM, onclick: move |_| onclose.call(()),
            div { class: SHEET, onclick: move |event| event.stop_propagation(),
                div { class: "flex shrink-0 items-center gap-1.5 px-4 pt-3",
                    span { class: TAG, Icon { shape: Shape::Record, size: 11 } "Recording" }
                }
                div { class: "min-h-0 flex-1 overflow-y-auto px-4 pt-3 pb-3",
                    div { class: TITLE, "Seed a world definition from a recording" }
                    p { class: "mt-1 {NOTE}",
                        "The world gets the brokers, the topics with their partitions, and the groups that the recording saw. A broker that starts from it answers the same clients, and incidents break them the same way every time."
                    }
                    div { class: "mt-3 flex max-h-44 flex-col overflow-auto rounded-lg border border-edge bg-inset p-1",
                        if recordings.is_empty() {
                            span { class: "px-2.25 py-1.5 {NOTE}", "The process has no recording. Start one in Live traffic or in Recordings, and let the clients call through the proxy." }
                        }
                        for id in recordings {
                            div {
                                key: "{id}",
                                class: MENU_ITEM,
                                onclick: {
                                    let id = id.clone();
                                    move |_| {
                                        refused.set(None);
                                        picked.set(Some(id.clone()));
                                    }
                                },
                                span { class: "w-3.5 shrink-0 text-strong",
                                    if recording.as_ref() == Some(&id) {
                                        Icon { shape: Shape::Check }
                                    }
                                }
                                span { class: "truncate font-mono text-small", "{id}" }
                            }
                        }
                    }
                    div { class: "mt-3 flex cursor-pointer items-center gap-2.5", onclick: move |_| records.set(!takes_records),
                        span { class: if takes_records { SWITCH_ON } else { SWITCH_OFF },
                            i { class: if takes_records { SWITCH_KNOB_ON } else { SWITCH_KNOB_OFF } }
                        }
                        span { class: "text-small text-body", "Take the records of the recording as the first contents of the logs" }
                    }
                    div { class: "mt-3 flex flex-col gap-1 {NOTE}",
                        span { "The records stay in the recording: the world names it, and the broker reads its records when the environment starts. A seed copies no record." }
                        span { "A metadata-only recording holds no records, so its seed is the structure alone." }
                        span { "The world makes up its own cluster ID and topic IDs, and keeps no transactional ID." }
                    }
                }
                NameFields { name, title, refused, placeholder: "Staging, as recorded on 21 November" }
                if let Some(reason) = refused() {
                    p { class: "shrink-0 px-4 pb-2 text-small text-danger", "{reason}" }
                }
                div { class: "flex shrink-0 items-center gap-2 border-t border-edge px-4 py-2.25 text-caption text-subtle",
                    span { class: "font-mono", "seed-world" }
                    span { "· nothing undoes a seed" }
                    span { class: "flex-1" }
                    button { class: BUTTON_GHOST, onclick: move |_| onclose.call(()), "Cancel" }
                    button { class: BUTTON_PRIMARY, disabled: ready.is_none(), title: "{hint}", onclick: seed, "Seed world" }
                }
            }
        }
    }
}

/// What a seed says when it worked: the world, the recording, and whether the world got the records.
fn seeded_text(seeded: &SeededWorld, recording: &RecordingId, asked_for_records: bool) -> String {
    let records = match (asked_for_records, seeded.records) {
        (_, true) => ", with its records",
        (true, false) => ", without records: the recording holds none",
        (false, false) => "",
    };
    format!("Seeded the world {} from {recording}{records}", seeded.world)
}

/// The name and the title that someone typed for a new world, each checked.
struct Named {
    name: Option<NameCheck<WorldName>>,
    title: Result<Option<WorldTitle>, String>,
}

impl Named {
    /// The name and the title, when the world can have both.
    fn ready(&self) -> Option<(WorldName, Option<WorldTitle>)> {
        let name = self.name.as_ref().and_then(NameCheck::free)?;
        let title = self.title.as_ref().ok()?;
        Some((name.clone(), title.clone()))
    }

    /// Why the name is none that a new world can have.
    fn name_problem(&self) -> Option<String> {
        self.name.as_ref().and_then(NameCheck::problem)
    }

    /// Why the title is none.
    fn title_problem(&self) -> Option<String> {
        self.title.as_ref().err().cloned()
    }

    /// What the button of the sheet says: why it writes nothing, or `otherwise`.
    fn hint(&self, otherwise: &str) -> String {
        self.name_problem()
            .or_else(|| self.title_problem())
            .unwrap_or_else(|| otherwise.to_owned())
    }
}

/// Checks the name and the title that someone typed for a new world against the worlds of the workspace, which the
/// snapshot and every change of a definition tell by their names. A title is optional.
fn named(ui: &Ui, name: &str, title: &str) -> Named {
    let name = ui.live.read().process().map(|process| {
        let worlds = &process.definitions().worlds;
        NameCheck::of(name, |name: &WorldName| worlds.iter().any(|world| &world.name == name))
    });
    let title = match title.trim() {
        "" => Ok(None),
        typed => typed.parse::<WorldTitle>().map(Some).map_err(|error| error.to_string()),
    };
    Named { name, title }
}

/// The name and the title of the new world, which check themselves as someone types.
#[component]
fn NameFields(
    name: Signal<String>,
    title: Signal<String>,
    refused: Signal<Option<String>>,
    placeholder: &'static str,
) -> Element {
    let ui = use_context::<Ui>();
    let named = named(&ui, &name(), &title());
    // A name that nobody typed yet is not wrong: the button says that it is needed.
    let name_problem = named.name_problem().filter(|_| !name.read().trim().is_empty());
    let title_problem = named.title_problem();
    rsx! {
        div { class: "grid shrink-0 grid-cols-2 gap-2.5 border-t border-edge px-4 py-2.5",
            label { class: "flex flex-col gap-1 text-caption text-subtle",
                "Name"
                input {
                    class: "{INPUT} w-full font-mono",
                    value: "{name}",
                    placeholder: "orders-world",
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
                    placeholder,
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
    }
}
