//! The World of the environment shown: the clock of its broker, its topics with their partitions, its consumer
//! groups, the incidents that someone applies by hand, and the preview of the records of a partition.
//!
//! The view is there only for an environment with a broker. Nothing here is undone with ⌘Z: incidents and the clock
//! are what happened.

use dioxus::prelude::*;
use gaslightmq_control_api::clock::Speed;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::incident::IncidentKind;
use gaslightmq_control_api::kernel::{BrokerId, Offset, TopicName, TopicPartition};
use gaslightmq_control_api::prelude::*;

use crate::app::Ui;
use crate::brokers::BrokerColumn;
use crate::components::{Icon, InspectorPanel, Shape};
use crate::journal::EnvironmentJournal;
use crate::recordings::Answered;
use crate::style::{
    BUTTON, BUTTON_GHOST, BUTTON_PRIMARY, CODE, CRUMB, EMPTY, HEADER, ICON_BUTTON, INPUT, MENU_BELOW, MENU_ITEM,
    MENU_SECTION, NOTE, PANE_HEADER, PANE_HEADER_INSET, SEGMENT, SEGMENT_ON, SEGMENTS, TAG, TIME_CELL,
};
use crate::text::{grouped, lasting, since_start, utc_time};
use crate::views::BrokerCards;
use crate::views::rules::nothing_runs;
use crate::views::world_definition::{SaveWorldSheet, SeedWorldSheet};
use crate::world::{
    AppliedSentence, BrokerClock, ConsequenceSentence, IncidentByHand, IncidentQuestion, IncidentSentence,
    IncidentSubject, OfferedSpeed, RecordPreview, RecordText, RecordsSource, ShownGroup, WorldDetail,
};

/// The headings of the columns of the partitions, which stay on top while the topics scroll.
const COLUMNS: &str =
    "sticky top-0 z-3 flex h-8.5 items-center gap-2.5 border-b border-edge bg-panel pr-3 pl-6 text-caption text-subtle";

/// A topic, above its partitions: it stays under the headings while its partitions scroll.
const TOPIC: &str = "sticky top-8.5 z-2 flex h-8.5 items-center gap-2 border-b border-edge bg-band pr-3 pl-3.5 text-small font-medium text-strong";

/// A partition, while nobody previews its records.
const PARTITION: &str = "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 pr-3 pl-6 text-small text-body hover:bg-hover";

/// The partition whose records the preview shows.
const PARTITION_ON: &str =
    "flex h-8 cursor-pointer items-center gap-2.5 border-b border-edge/50 bg-selected pr-3 pl-6 text-small text-strong";

/// The column of the name of a partition, which takes the room that the others leave.
const NAME_COLUMN: &str = "min-w-30 flex-1 truncate font-mono";

/// The column of the leader of a partition.
const LEADER_COLUMN: &str = "w-20 shrink-0 truncate";

/// The column of the leader epoch of a partition.
const EPOCH_COLUMN: &str = "w-12 shrink-0 font-mono text-muted";

/// The column of the replicas of a partition that are in sync.
const IN_SYNC_COLUMN: &str = "w-22 shrink-0 truncate font-mono text-muted";

/// A column of an offset of a partition: its log start, or its end.
const OFFSET_COLUMN: &str = "w-26 shrink-0 text-right font-mono tabular-nums";

/// The column of the menu of the incidents of a partition.
const MENU_COLUMN: &str = "flex w-6.5 shrink-0 justify-end";

/// The rate at which records arrive in a topic, as a small label in the colour of what runs.
const ARRIVING: &str = "inline-flex h-5 shrink-0 items-center gap-1.25 whitespace-nowrap rounded-md bg-selected px-1.75 text-caption font-normal text-armed";

/// The field that someone types the offset of a jump into.
const JUMP: &str = "h-7 w-32 rounded-md border border-edge-strong bg-inset px-2.25 font-mono text-compact text-strong caret-accent outline-none placeholder:text-faint focus:border-accent";

/// A consumer group, as a card.
const CARD: &str = "flex flex-col gap-2 rounded-lg border border-edge-strong bg-raised px-3 py-2.5";

/// One previewed record, while it is closed.
const RECORD: &str =
    "flex h-7.5 cursor-pointer items-center gap-2.5 border-b border-edge/50 px-3.5 font-mono text-tiny hover:bg-hover";

/// The record that someone opened.
const RECORD_ON: &str =
    "flex h-7.5 cursor-pointer items-center gap-2.5 border-b border-edge/50 bg-selected px-3.5 font-mono text-tiny";

/// The sheet over the view that writes a world definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sheet {
    /// *Save world*: the World as it is structured now.
    Save,
    /// *Seed from recording*: what a recording saw.
    Seed,
}

/// The World of the environment shown.
#[component]
pub fn World() -> Element {
    let ui = use_context::<Ui>();
    let mut sheet = use_signal(|| None::<Sheet>);
    // The subject whose menu of incidents is open.
    let menu = use_signal(|| None::<IncidentSubject>);
    // The view shows the offsets, so it reads the World again with every statistics, and whenever it changed.
    {
        let ui = ui.clone();
        use_effect(move || {
            let live = ui.live.read();
            let environment = live
                .shown_with_world()
                .map(|running| running.environment.clone())
                .filter(|environment| live.world().wants_reading(environment, WorldDetail::Offsets));
            drop(live);
            if let Some(environment) = environment {
                read_world(&ui, &environment, WorldDetail::Offsets);
            }
        });
    }
    // The preview asks the control plane whenever someone opened it, or moved its page.
    {
        let ui = ui.clone();
        use_effect(move || {
            let wants = ui
                .record_preview
                .read()
                .as_ref()
                .is_some_and(RecordPreview::wants_sending);
            if wants {
                send_preview(&ui);
            }
        });
    }
    let live = ui.live.read();
    let crumb = rsx! {
        div { class: CRUMB, span { class: "text-muted", Icon { shape: Shape::Globe, size: 15 } } "World" }
    };
    let Some(running) = live.shown_running() else {
        return rsx! {
            div { class: HEADER, {crumb} }
            div { class: EMPTY, "{nothing_runs(&live)}" }
        };
    };
    let environment = running.environment.clone();
    if live.shown_with_world().is_none() {
        return rsx! {
            div { class: HEADER, {crumb} }
            div { class: EMPTY,
                "Environment {environment} stands in front of a real cluster, which holds its own truth."
                span { class: NOTE, "The World view is there for an environment with a broker. Pick one in the switcher at the bottom left." }
            }
        };
    }
    let failure = live.world().read_failure(&environment).map(ToOwned::to_owned);
    let (Some(world), Some(clock)) = (live.world().state(&environment), live.world().clock(&environment)) else {
        return rsx! {
            div { class: HEADER, {crumb} }
            if let Some(failure) = failure {
                div { class: EMPTY, span { class: "text-danger", "The World was not read: {failure}" } }
            } else {
                div { class: EMPTY, "Reading the World of {environment}…" }
            }
        };
    };
    let started_from = world.world.as_ref().map(ToString::to_string);
    let cluster = world.cluster.to_string();
    // A workspace that is read-only takes no world definition, so it shows neither button.
    let writes = live.process().is_some_and(|process| !process.workspace().read_only);
    // The preview of a partition of this environment, while the World has that partition.
    let previewed = ui
        .record_preview
        .read()
        .as_ref()
        .filter(|preview| {
            preview.environment() == &environment && live.world().partition(&environment, preview.partition()).is_some()
        })
        .map(|preview| preview.partition().clone());
    rsx! {
        div { class: HEADER,
            {crumb}
            span { class: "text-subtle", "·" }
            span { class: "min-w-0 truncate text-small text-muted", title: "Cluster {cluster}",
                if let Some(name) = started_from {
                    "started from " span { class: "font-mono text-body", "{name}" }
                } else {
                    "started empty"
                }
            }
            span { class: "flex-1" }
            Clock { environment: environment.clone(), clock }
            if writes {
                button { class: BUTTON_GHOST, title: "Write a world definition from what a recording saw", onclick: move |_| sheet.set(Some(Sheet::Seed)),
                    Icon { shape: Shape::Record, size: 12 }
                    "Seed from recording"
                }
                button { class: BUTTON, title: "Write the World as it is structured now as a world definition", onclick: move |_| sheet.set(Some(Sheet::Save)),
                    "Save world"
                }
            }
        }
        if let Some(failure) = failure {
            div { class: "border-b border-edge px-4 py-2 text-small text-danger", "The World was not read again: {failure}" }
        }
        div { class: "flex min-h-0 flex-1",
            div { class: "min-h-0 w-70 shrink-0 overflow-auto border-r border-edge",
                Brokers { environment: environment.clone() }
            }
            div { class: "flex min-h-0 min-w-0 flex-1 flex-col",
                div { class: "relative min-h-0 flex-1 overflow-auto",
                    Topics { environment: environment.clone(), previewed: previewed.clone(), menu }
                }
                if previewed.is_some() {
                    Preview {}
                }
            }
            InspectorPanel { width: "w-86",
                Groups { environment: environment.clone() }
                Incidents { environment: environment.clone() }
            }
        }
        match sheet() {
            Some(Sheet::Save) => rsx! {
                SaveWorldSheet { environment: environment.clone(), onclose: move |()| sheet.set(None) }
            },
            Some(Sheet::Seed) => rsx! {
                SeedWorldSheet { onclose: move |()| sheet.set(None) }
            },
            None => rsx! {},
        }
    }
}

/// Reads the World of `environment` for a view that shows `detail` of it, and keeps the answer.
pub(crate) fn read_world(ui: &Ui, environment: &EnvironmentName, detail: WorldDetail) {
    let mut live = ui.live;
    let Some(get) = live.write().world_mut().to_read(environment, detail) else {
        return;
    };
    let environment = environment.clone();
    ui.ask(get, move |answer| match answer {
        Ok(world) => live.write().world_mut().read(&environment, world),
        Err(reason) => live.write().world_mut().not_read(&environment, reason),
    });
}

/// Sends the request of the page that the preview shows, and hands the answer back to it.
fn send_preview(ui: &Ui) {
    let mut preview = ui.record_preview;
    let Some(request) = preview.write().as_mut().and_then(RecordPreview::to_send) else {
        return;
    };
    let asked = request.clone();
    ui.ask(request, move |answer| {
        if let Some(preview) = preview.write().as_mut() {
            preview.answered(&asked, answer);
        }
    });
}

/// Hands an incident by hand to the broker, and says what the broker applied. A broker that rejects it changed
/// nothing, and the notice says why. The live stream then says that the World changed, and the view reads it again.
pub(crate) fn apply_incident(ui: &Ui, incident: ApplyIncident) {
    let then = ui.clone();
    ui.send_then(incident, move |applied| {
        then.notify(AppliedSentence(&applied).to_string(), false);
    });
}

/// The clock of the broker: its time, the control of its speed, and the button that steps it.
#[component]
fn Clock(environment: EnvironmentName, clock: BrokerClock) -> Element {
    let ui = use_context::<Ui>();
    let speeds = ui.configuration().clock_speeds.clone();
    let by = ui.configuration().clock_step;
    let step = clock.step(by);
    let state = *clock.state();
    let since = since_start(state.at);
    // A speed that the control does not offer, such as one that a test set, still shows.
    let unlisted = (!speeds.contains(&state.speed)).then(|| OfferedSpeed(state.speed).to_string());
    let stepped = {
        let environment = environment.clone();
        move |_| {
            let Some(step) = step.clone() else {
                return;
            };
            let (mut live, environment) = (ui.live, environment.clone());
            ui.send_then(step, move |clock| {
                live.write().world_mut().clock_set(&environment, clock);
            });
        }
    };
    rsx! {
        span { class: "text-small text-subtle", "clock" }
        span { class: "whitespace-nowrap font-mono text-small tabular-nums text-strong", title: "The clock of the broker, in UTC. It has run for {since}.",
            "{utc_time(state.now)}"
        }
        if let Some(unlisted) = unlisted {
            span { class: TAG, "{unlisted}" }
        }
        div { class: SEGMENTS, title: "How fast the clock of the broker runs",
            for speed in speeds {
                SpeedButton { key: "{speed}", environment: environment.clone(), clock: clock.clone(), speed }
            }
        }
        if by.as_millis() > 0 {
            button { class: BUTTON_GHOST, title: "Move the clock forward at once, whether it runs or stands still", onclick: stepped,
                "Step +{lasting(by)}"
            }
        }
    }
}

/// One speed of the control of the clock: a click lets the clock run at it.
#[component]
fn SpeedButton(environment: EnvironmentName, clock: BrokerClock, speed: Speed) -> Element {
    let ui = use_context::<Ui>();
    let on = clock.state().speed == speed;
    let set = move |_| {
        let (mut live, environment) = (ui.live, environment.clone());
        ui.send_then(clock.run_at(speed), move |clock| {
            live.write().world_mut().clock_set(&environment, clock);
        });
    };
    rsx! {
        button { class: if on { SEGMENT_ON } else { SEGMENT }, onclick: set,
            if speed.is_paused() {
                Icon { shape: Shape::Pause, size: 11 }
            }
            "{OfferedSpeed(speed)}"
        }
    }
}

/// The brokers of the World, as the Clients board shows them, each with the number of partitions that it leads.
#[component]
fn Brokers(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let Some(running) = live.shown_running() else {
        return rsx! {};
    };
    // The rules that fire an incident stand with the brokers on the Clients board, and not here.
    let column = BrokerColumn::new(
        &running.backend,
        &running.sessions,
        live.world().state(&environment),
        Vec::new(),
    );
    rsx! {
        div { class: PANE_HEADER, "Brokers" span { class: "font-normal text-subtle", "{column.brokers().len()}" } }
        div { class: "flex flex-col gap-2 p-3",
            BrokerCards { environment, column }
        }
    }
}

/// The topics of the World, each with its partitions.
#[component]
fn Topics(
    environment: EnvironmentName,
    previewed: Option<TopicPartition>,
    menu: Signal<Option<IncidentSubject>>,
) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let (Some(world), Some(running)) = (live.world().state(&environment), live.shown_running()) else {
        return rsx! {};
    };
    let backend = &running.backend;
    let topics = world.topics.clone();
    rsx! {
        div { class: COLUMNS,
            span { class: "min-w-30 flex-1", "Partition" }
            span { class: "w-20 shrink-0", "Leader" }
            span { class: "w-12 shrink-0", "Epoch" }
            span { class: "w-22 shrink-0", "In sync" }
            span { class: "w-26 shrink-0 text-right", "Log start" }
            span { class: "w-26 shrink-0 text-right", "End" }
            span { class: "w-6.5 shrink-0" }
        }
        if topics.is_empty() {
            div { class: EMPTY,
                "The World has no topic."
                span { class: NOTE, "A client that names a topic that is not there creates it, as against Kafka with its defaults." }
            }
        }
        for topic in topics {
            div { key: "{topic.id}", class: TOPIC,
                span { class: "text-muted", Icon { shape: Shape::Hash, size: 13 } }
                span { class: "truncate font-mono", title: "Topic ID {topic.id}", "{topic.topic}" }
                span { class: "font-normal text-subtle", "{partitions_text(topic.partitions.len())}" }
                span { class: "{TAG} font-normal", title: "Where the records of the topic come from", "{RecordsSource(&topic.records)}" }
                if let Some(rate) = RecordsSource(&topic.records).arriving() {
                    span { class: ARRIVING, title: "Records arrive while the clock runs", "{rate} arriving" }
                }
                span { class: "flex-1" }
                IncidentMenu {
                    environment: environment.clone(),
                    subject: IncidentSubject::Topic(topic.topic.clone()),
                    offers: IncidentSubject::Topic(topic.topic.clone()).offers(backend),
                    log: None,
                    menu,
                }
            }
            for partition in topic.partitions.clone() {
                PartitionRow {
                    key: "{topic.id}/{partition.partition}",
                    environment: environment.clone(),
                    topic: topic.topic.clone(),
                    offers: IncidentSubject::Partition(TopicPartition::new(topic.topic.clone(), partition.partition)).offers(backend),
                    on: previewed.as_ref().is_some_and(|previewed| previewed.topic() == &topic.topic && previewed.partition() == partition.partition),
                    partition,
                    menu,
                }
            }
        }
    }
}

/// How many partitions a topic has, in words.
fn partitions_text(count: usize) -> String {
    match count {
        1 => "1 partition".to_owned(),
        count => format!("{count} partitions"),
    }
}

/// One partition: its leader, its leader epoch, its in-sync replicas, its log start and its end. A click previews
/// its records.
#[component]
fn PartitionRow(
    environment: EnvironmentName,
    topic: TopicName,
    partition: PartitionState,
    offers: Vec<IncidentKind>,
    on: bool,
    menu: Signal<Option<IncidentSubject>>,
) -> Element {
    let ui = use_context::<Ui>();
    let name = TopicPartition::new(topic, partition.partition);
    let in_sync: Vec<String> = partition.in_sync.iter().map(ToString::to_string).collect();
    let in_sync = if in_sync.is_empty() {
        "—".to_owned()
    } else {
        in_sync.join(" ")
    };
    let log = (partition.log_start, partition.end);
    let open = {
        let (environment, name) = (environment.clone(), name.clone());
        move |_| {
            let mut preview = ui.record_preview;
            let page = ui.configuration().records_previewed;
            preview.set(Some(RecordPreview::newest(
                environment.clone(),
                name.clone(),
                log,
                page,
            )));
        }
    };
    rsx! {
        div { class: if on { PARTITION_ON } else { PARTITION }, title: "Preview the records of {name}", onclick: open,
            span { class: NAME_COLUMN, "{name}" }
            // A partition without a leader shows that in the colour of a failure.
            if let Some(leader) = partition.leader {
                span { class: LEADER_COLUMN, "broker {leader}" }
            } else {
                span { class: "{LEADER_COLUMN} font-medium text-danger", "none" }
            }
            span { class: EPOCH_COLUMN, "{partition.epoch}" }
            span { class: IN_SYNC_COLUMN, "{in_sync}" }
            span { class: "{OFFSET_COLUMN} text-muted", "{grouped(partition.log_start.value())}" }
            span { class: OFFSET_COLUMN, "{grouped(partition.end.value())}" }
            span { class: MENU_COLUMN,
                IncidentMenu { environment, subject: IncidentSubject::Partition(name.clone()), offers, log: Some(log), menu }
            }
        }
    }
}

/// The menu of the incidents that a partition or a topic offers by hand. It shows nothing where the backend applies
/// none of them.
///
/// An incident that needs an offset or a count asks for it in the menu before it applies.
#[component]
fn IncidentMenu(
    environment: EnvironmentName,
    subject: IncidentSubject,
    offers: Vec<IncidentKind>,
    log: Option<(Offset, Offset)>,
    menu: Signal<Option<IncidentSubject>>,
) -> Element {
    let mut asked = use_signal(|| None::<IncidentByHand>);
    if offers.is_empty() {
        return rsx! {};
    }
    let open = menu.read().as_ref() == Some(&subject);
    let label = subject_label(&subject);
    let toggle = {
        let subject = subject.clone();
        move |_| {
            asked.set(None);
            menu.set((!open).then(|| subject.clone()));
        }
    };
    let hint = log.map(|(log_start, end)| format!("The log starts at {log_start} and ends at {end}."));
    rsx! {
        div { class: "relative", onclick: move |event| event.stop_propagation(),
            button { class: ICON_BUTTON, title: "Incidents on {label}", onclick: toggle,
                Icon { shape: Shape::Zap, size: 13 }
            }
            if open {
                div { class: "{MENU_BELOW} cursor-default font-sans font-normal",
                    div { class: MENU_SECTION, "Incident on {label}" }
                    if asked.read().is_some() {
                        div { class: "px-2.25 pt-1 pb-2",
                            IncidentForm { environment: environment.clone(), asked, hint, partitions: Vec::new(), ondone: move |()| menu.set(None) }
                        }
                    } else {
                        for kind in offers {
                            IncidentItem { key: "{kind}", environment: environment.clone(), subject: subject.clone(), kind, asked, ondone: move |()| menu.set(None) }
                        }
                    }
                }
            }
        }
    }
}

/// What an incident is about, as its menu says it.
fn subject_label(subject: &IncidentSubject) -> String {
    match subject {
        IncidentSubject::Partition(partition) => partition.to_string(),
        IncidentSubject::Topic(topic) => topic.to_string(),
        IncidentSubject::Group(group) => group.to_string(),
    }
}

/// What an incident does to its subject, in a few words.
const fn effect(kind: IncidentKind) -> &'static str {
    match kind {
        IncidentKind::LeaderMoves => "another replica leads, at the next epoch",
        IncidentKind::RecordsExpired => "the log starts at a later offset",
        IncidentKind::LogTruncated => "the log ends at an earlier offset",
        IncidentKind::PartitionAdded => "more partitions, each empty",
        IncidentKind::TopicDeleted => "the topic goes, with its logs",
        IncidentKind::Rebalance => "every member joins again",
        IncidentKind::CoordinatorMoves => "another broker coordinates the group",
        IncidentKind::CommittedOffsetReset => "the group reads from another offset",
        IncidentKind::BrokerGoesDown
        | IncidentKind::BrokerGoesUnresponsive
        | IncidentKind::BrokerComesBack
        | IncidentKind::RecordsAppended
        | IncidentKind::ProducerFenced => "",
    }
}

/// One incident of a menu: a click applies it, or asks for what it needs first.
#[component]
fn IncidentItem(
    environment: EnvironmentName,
    subject: IncidentSubject,
    kind: IncidentKind,
    asked: Signal<Option<IncidentByHand>>,
    ondone: EventHandler,
) -> Element {
    let ui = use_context::<Ui>();
    let pick = move |_| {
        let Some(incident) = IncidentByHand::new(subject.clone(), kind) else {
            return;
        };
        if incident.question().is_some() {
            asked.set(Some(incident));
        } else if let Ok(request) = incident.request(&environment) {
            apply_incident(&ui, request);
            ondone.call(());
        }
    };
    rsx! {
        div { class: MENU_ITEM, onclick: pick,
            span { class: "whitespace-nowrap", "{kind.title()}" }
            span { class: "flex-1" }
            span { class: "whitespace-nowrap text-caption text-subtle", "{effect(kind)}" }
        }
    }
}

/// What an incident asks before it applies: an offset or a count that someone types, and for a committed offset the
/// partition that it is on, of `partitions`, each with the offset that the group committed there.
#[component]
fn IncidentForm(
    environment: EnvironmentName,
    asked: Signal<Option<IncidentByHand>>,
    hint: Option<String>,
    partitions: Vec<(TopicPartition, Option<Offset>)>,
    ondone: EventHandler,
) -> Element {
    let ui = use_context::<Ui>();
    let Some(incident) = asked() else {
        return rsx! {};
    };
    let question = incident.question();
    let ready = incident.request(&environment);
    // Nothing is wrong with a field that nobody typed in yet: it says what it needs, and not that it is wrong.
    let untouched = incident.typed().is_empty();
    let problem = ready.as_ref().err().map(ToString::to_string);
    let send = {
        let (ui, environment) = (ui.clone(), environment.clone());
        move || {
            let request = asked
                .peek()
                .as_ref()
                .and_then(|incident| incident.request(&environment).ok());
            if let Some(request) = request {
                apply_incident(&ui, request);
                asked.set(None);
                ondone.call(());
            }
        }
    };
    let (mut on_enter, mut on_click) = (send.clone(), send);
    let (label, placeholder) = match question {
        Some(IncidentQuestion::Count) => ("How many partitions", "1"),
        Some(IncidentQuestion::CommittedOffset) => ("The committed offset afterwards", "0"),
        Some(IncidentQuestion::Offset) | None => ("Offset", "0"),
    };
    let picked = incident.partition().cloned();
    rsx! {
        div { class: "flex flex-col gap-2",
            span { class: "text-compact font-medium text-strong", "{incident.kind().title()}" }
            if question == Some(IncidentQuestion::CommittedOffset) {
                span { class: "text-caption text-subtle", "On the partition" }
                div { class: "flex max-h-32 flex-wrap gap-1.25 overflow-auto",
                    for (partition, committed) in partitions {
                        PartitionChoice { key: "{partition}", on: picked.as_ref() == Some(&partition), partition, committed, asked }
                    }
                }
            }
            label { class: "flex flex-col gap-1 text-caption text-subtle",
                "{label}"
                input {
                    class: "{INPUT} w-full font-mono",
                    value: "{incident.typed()}",
                    placeholder,
                    inputmode: "numeric",
                    autocomplete: "off",
                    oninput: move |event| {
                        if let Some(incident) = asked.write().as_mut() {
                            incident.answer(event.value());
                        }
                    },
                    onkeydown: move |event| {
                        if event.key() == Key::Enter {
                            on_enter();
                        }
                    },
                }
            }
            if let Some(hint) = hint {
                span { class: NOTE, "{hint}" }
            }
            if let Some(problem) = problem {
                span { class: if untouched { NOTE } else { "text-caption text-danger" }, "{problem}" }
            }
            div { class: "flex items-center gap-2",
                span { class: NOTE, "Nothing undoes an incident." }
                span { class: "flex-1" }
                button { class: BUTTON_GHOST, onclick: move |_| asked.set(None), "Cancel" }
                button { class: BUTTON_PRIMARY, disabled: ready.is_err(), onclick: move |_| on_click(), "Apply" }
            }
        }
    }
}

/// One partition that a committed offset can be on, with the offset that the group committed there.
#[component]
fn PartitionChoice(
    partition: TopicPartition,
    committed: Option<Offset>,
    on: bool,
    asked: Signal<Option<IncidentByHand>>,
) -> Element {
    let pick = {
        let partition = partition.clone();
        move |_| {
            if let Some(incident) = asked.write().as_mut() {
                incident.on_partition(partition.clone());
            }
        }
    };
    rsx! {
        button { class: if on { SEGMENT_ON } else { SEGMENT }, onclick: pick,
            span { class: "font-mono", "{partition}" }
            if let Some(committed) = committed {
                span { class: "text-subtle", "at {committed}" }
            }
        }
    }
}

/// The consumer groups of the World.
#[component]
fn Groups(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    let (Some(world), Some(running)) = (live.world().state(&environment), live.shown_running()) else {
        return rsx! {};
    };
    let backend = &running.backend;
    let groups = world.groups.clone();
    // A committed offset can be on any partition of the World.
    let partitions: Vec<TopicPartition> = world
        .topics
        .iter()
        .flat_map(|topic| {
            topic
                .partitions
                .iter()
                .map(|partition| TopicPartition::new(topic.topic.clone(), partition.partition))
        })
        .collect();
    rsx! {
        div { class: PANE_HEADER_INSET, "Consumer groups" span { class: "font-normal text-subtle", "{groups.len()}" } }
        div { class: "flex flex-col gap-2 p-3",
            if groups.is_empty() {
                span { class: NOTE, "The World has no consumer group. A group is there once a member joins it, or the world definition names it." }
            }
            for group in groups {
                GroupCard {
                    key: "{group.group}",
                    environment: environment.clone(),
                    standing: ShownGroup::new(&group, backend).standing(),
                    coordinator: ShownGroup::new(&group, backend).coordinator(),
                    offers: IncidentSubject::Group(group.group.clone()).offers(backend),
                    partitions: partitions.clone(),
                    group,
                }
            }
        }
    }
}

/// One consumer group: its protocol, its generation or its group epoch, its members, its coordinator, the offsets
/// that it committed, and the incidents that it offers.
#[component]
fn GroupCard(
    environment: EnvironmentName,
    group: GroupState,
    standing: String,
    coordinator: Option<BrokerId>,
    offers: Vec<IncidentKind>,
    partitions: Vec<TopicPartition>,
) -> Element {
    let asked = use_signal(|| None::<IncidentByHand>);
    let protocol = match group.protocol {
        Some(GroupProtocol::Classic) => Some("classic protocol"),
        Some(GroupProtocol::Consumer) => Some("consumer protocol"),
        None => None,
    };
    let members = match group.members {
        1 => "1 member".to_owned(),
        members => format!("{members} members"),
    };
    // The partitions that the group committed on stand first, each with its offset.
    let committed = |partition: &TopicPartition| {
        group
            .committed
            .iter()
            .find(|committed| &committed.partition == partition)
            .map(|committed| committed.offset)
    };
    let mut choices: Vec<(TopicPartition, Option<Offset>)> = partitions
        .into_iter()
        .map(|partition| {
            let offset = committed(&partition);
            (partition, offset)
        })
        .collect();
    choices.sort_by_key(|(_, committed)| committed.is_none());
    rsx! {
        div { class: CARD,
            div { class: "flex items-center gap-2",
                span { class: "truncate font-mono text-compact font-medium text-strong", title: "{group.group}", "{group.group}" }
                span { class: "flex-1" }
                if let Some(protocol) = protocol {
                    span { class: TAG, "{protocol}" }
                }
            }
            span { class: "font-mono text-tiny text-muted",
                "{standing} · {members} · "
                // A group has no coordinator while the broker that hosts it is down.
                if let Some(coordinator) = coordinator {
                    "coordinator broker {coordinator}"
                } else {
                    span { class: "font-medium text-danger", title: "Broker {group.coordinator} hosts the coordinator, and it is down", "no coordinator" }
                }
            }
            if !group.committed.is_empty() {
                div { class: "flex flex-col gap-0.5",
                    for committed in group.committed.clone() {
                        div { key: "{committed.partition}", class: "flex items-center gap-2 font-mono text-tiny text-subtle",
                            span { class: "min-w-0 flex-1 truncate", "{committed.partition}" }
                            span { class: "tabular-nums text-muted", title: "The offset that the group committed: the next record that it reads", "{grouped(committed.offset.value())}" }
                        }
                    }
                }
            }
            if asked.read().is_some() {
                IncidentForm { environment, asked, hint: None, partitions: choices, ondone: move |()| {} }
            } else if !offers.is_empty() {
                div { class: "flex flex-wrap gap-1.5",
                    for kind in offers {
                        GroupIncident { key: "{kind}", environment: environment.clone(), subject: IncidentSubject::Group(group.group.clone()), kind, asked }
                    }
                }
            }
        }
    }
}

/// One incident that a group offers, as a button: a click applies it, or asks for what it needs first.
#[component]
fn GroupIncident(
    environment: EnvironmentName,
    subject: IncidentSubject,
    kind: IncidentKind,
    asked: Signal<Option<IncidentByHand>>,
) -> Element {
    let ui = use_context::<Ui>();
    let pick = move |_| {
        let Some(incident) = IncidentByHand::new(subject.clone(), kind) else {
            return;
        };
        if incident.question().is_some() {
            asked.set(Some(incident));
        } else if let Ok(request) = incident.request(&environment) {
            apply_incident(&ui, request);
        }
    };
    rsx! {
        button { class: BUTTON, title: "{effect(kind)}", onclick: pick, "{kind.title()}" }
    }
}

/// The incidents of the environment, the newest first: the entries of its journal that record one.
#[component]
fn Incidents(environment: EnvironmentName) -> Element {
    let ui = use_context::<Ui>();
    let live = ui.live.read();
    // What each incident did, when, from which surface, and what it brought about.
    let incidents: Vec<(u64, String, &'static str, String, Vec<String>)> = live
        .journals()
        .of(&environment)
        .map_or_default(EnvironmentJournal::incidents)
        .into_iter()
        .map(|applied| {
            (
                applied.entry.id.value(),
                since_start(applied.entry.at),
                applied.entry.from.surface.name(),
                IncidentSentence(applied.incident.incident()).to_string(),
                applied
                    .incident
                    .consequences()
                    .iter()
                    .map(|consequence| ConsequenceSentence(consequence).to_string())
                    .collect(),
            )
        })
        .collect();
    rsx! {
        div { class: "{PANE_HEADER_INSET} border-t", "Incidents" span { class: "font-normal text-subtle", "newest first" } }
        div { class: "flex flex-col px-3 py-2",
            if incidents.is_empty() {
                span { class: NOTE, "No incident yet. Apply one here, or let a rule fire one. Incidents are the only way the World changes, apart from the calls of its clients." }
            }
            for (id, at, surface, text, consequences) in incidents {
                div { key: "{id}", class: "flex items-start gap-2 border-b border-edge/50 py-1.5 text-small",
                    span { class: TIME_CELL, title: "On the clock of the environment", "{at}" }
                    div { class: "flex min-w-0 flex-1 flex-col gap-0.5",
                        span { class: "text-body", "{text}" }
                        for (place, consequence) in consequences.into_iter().enumerate() {
                            span { key: "{place}", class: "text-caption text-subtle", "↳ {consequence}" }
                        }
                    }
                    span { class: "shrink-0 font-mono text-micro text-subtle", title: "The surface that the incident came from", "{surface}" }
                }
            }
        }
    }
}

/// The preview of the records of the partition that someone clicked: a page of them from an offset on, decoded, and
/// a jump to any offset between the log start and the end.
#[component]
fn Preview() -> Element {
    let ui = use_context::<Ui>();
    let mut preview = ui.record_preview;
    let mut typed = use_signal(String::new);
    let mut refused = use_signal(|| None::<String>);
    // The record that someone opened, by its offset.
    let mut opened = use_signal(|| None::<Offset>);
    let shown = preview.read();
    let Some(shown) = shown.as_ref() else {
        return rsx! {};
    };
    let partition = shown.partition().to_string();
    let (log_start, end) = shown.log();
    let (earlier, later) = (shown.has_earlier(), shown.has_later());
    let mut jump = move || {
        let jumped = preview.write().as_mut().map(|preview| preview.jump(&typed.peek()));
        if let Some(Err(error)) = jumped {
            refused.set(Some(error.to_string()));
        } else {
            refused.set(None);
            typed.set(String::new());
        }
    };
    let mut on_enter = jump;
    // Each button moves the page, and the effect of the view sends what the preview asks then.
    let mut turn = move |turn: fn(&mut RecordPreview)| {
        refused.set(None);
        opened.set(None);
        if let Some(preview) = preview.write().as_mut() {
            turn(preview);
        }
    };
    rsx! {
        div { class: "flex h-2/5 min-h-0 shrink-0 flex-col border-t border-edge bg-inset",
            div { class: "flex h-9.5 shrink-0 items-center gap-2 border-b border-edge px-3.5 text-small",
                span { class: "font-mono font-medium text-strong", "{partition}" }
                span { class: "whitespace-nowrap text-subtle", title: "Where the log starts, and the offset after its last record",
                    "offsets {grouped(log_start.value())} to {grouped(end.value())}"
                }
                span { class: "flex-1" }
                input {
                    class: JUMP,
                    value: "{typed}",
                    placeholder: "Jump to offset",
                    inputmode: "numeric",
                    autocomplete: "off",
                    oninput: move |event| {
                        refused.set(None);
                        typed.set(event.value());
                    },
                    onkeydown: move |event| {
                        if event.key() == Key::Enter {
                            on_enter();
                        }
                    },
                }
                button { class: BUTTON, disabled: typed.read().trim().is_empty(), onclick: move |_| jump(), "Jump" }
                div { class: SEGMENTS,
                    button { class: SEGMENT, disabled: !earlier, title: "The page that starts where the log does", onclick: move |_| turn(RecordPreview::to_log_start), "Log start" }
                    button { class: SEGMENT, disabled: !earlier, onclick: move |_| turn(RecordPreview::earlier), "Earlier" }
                    button { class: SEGMENT, disabled: !later, onclick: move |_| turn(RecordPreview::later), "Later" }
                    button { class: SEGMENT, title: "The last records before the end of the log", onclick: move |_| turn(RecordPreview::to_newest), "Newest" }
                }
                button { class: BUTTON_GHOST, title: "Ask for the same records again", onclick: move |_| turn(RecordPreview::again), "Read again" }
                button { class: ICON_BUTTON, title: "Close the preview", onclick: move |_| preview.set(None),
                    Icon { shape: Shape::Close, size: 13 }
                }
            }
            if let Some(refused) = refused() {
                div { class: "shrink-0 border-b border-edge px-3.5 py-1.5 text-caption text-danger", "{refused}" }
            }
            div { class: "min-h-0 flex-1 overflow-auto",
                match shown.answer() {
                    Answered::Waiting => rsx! {
                        div { class: "px-3.5 py-3 {NOTE}", "Reading the records of {partition}…" }
                    },
                    Answered::Failed { reason } => rsx! {
                        div { class: "px-3.5 py-3 text-small text-danger", "The records were not read: {reason}" }
                    },
                    Answered::Answer(records) if records.records.is_empty() => rsx! {
                        div { class: "px-3.5 py-3 {NOTE}", "The log holds no record from offset {shown.from()} on." }
                    },
                    Answered::Answer(records) => rsx! {
                        for record in records.records.clone() {
                            PreviewedRow { key: "{record.offset}", on: opened() == Some(record.offset), record, opened }
                        }
                    },
                }
            }
        }
    }
}

/// One record of the preview: its offset, its timestamp, its key and its value, decoded. A click opens it, with its
/// headers.
#[component]
fn PreviewedRow(record: PreviewedRecord, on: bool, opened: Signal<Option<Offset>>) -> Element {
    let offset = record.offset;
    let key = record.key.as_ref().map(|key| RecordText(key).to_string());
    let value = record.value.as_ref().map(|value| RecordText(value).to_string());
    rsx! {
        div { class: if on { RECORD_ON } else { RECORD }, onclick: move |_| opened.set((!on).then_some(offset)),
            span { class: "w-24 shrink-0 text-right tabular-nums text-body", "{grouped(offset.value())}" }
            span { class: "w-44 shrink-0 whitespace-nowrap text-subtle", "{record.timestamp}" }
            span { class: "w-36 shrink-0 truncate text-muted", title: "The key",
                if let Some(key) = key { "{key}" } else { "no key" }
            }
            span { class: "min-w-0 flex-1 truncate text-body", title: "The value",
                if let Some(value) = value { "{value}" } else { "no value" }
            }
            if record.made_up {
                span { class: "{TAG} font-sans", title: "The broker made the record up when the preview asked for it, and holds none", "virtual" }
            }
        }
        if on {
            div { class: "flex flex-col gap-2 border-b border-edge px-3.5 py-2.5",
                if let Some(key) = &record.key {
                    div { class: "flex flex-col gap-1",
                        span { class: "text-caption text-subtle", "Key" }
                        pre { class: CODE, "{RecordText(key):#}" }
                    }
                }
                div { class: "flex flex-col gap-1",
                    span { class: "text-caption text-subtle", "Value" }
                    if let Some(value) = &record.value {
                        pre { class: CODE, "{RecordText(value):#}" }
                    } else {
                        span { class: NOTE, "The record has no value." }
                    }
                }
                if !record.headers.is_empty() {
                    div { class: "flex flex-col gap-1",
                        span { class: "text-caption text-subtle", "Headers" }
                        for (place, header) in record.headers.iter().enumerate() {
                            div { key: "{place}", class: "flex items-baseline gap-2 font-mono text-tiny",
                                span { class: "shrink-0 text-muted", "{header.key}" }
                                span { class: "min-w-0 break-all text-body",
                                    if let Some(value) = &header.value { "{RecordText(value)}" } else { "no value" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
