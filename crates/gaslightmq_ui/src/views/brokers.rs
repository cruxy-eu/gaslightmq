//! The brokers of the environment shown, as cards: the last column of the Clients board and the left pane of the
//! World view show the same ones.
//!
//! In front of a broker, the state of a broker is a switch, and a switch is an incident by hand. In front of a real
//! cluster a card shows the broker as it is, and offers nothing that would change it.

use dioxus::prelude::*;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::prelude::*;

use crate::app::Ui;
use crate::brokers::{BrokerColumn, ShownBroker};
use crate::components::{Icon, Shape};
use crate::style::{NOTE, SEGMENT, SEGMENT_ON, SEGMENTS, TAG};
use crate::views::world::apply_incident;

/// A broker, as a card.
const CARD: &str = "flex flex-col gap-2 rounded-lg border border-edge-strong bg-raised px-3 py-2.5";

/// The state that a broker is in, when it is unresponsive: in the colour of a warning.
const UNRESPONSIVE_ON: &str = "inline-flex h-5.5 cursor-pointer items-center gap-1.5 whitespace-nowrap rounded bg-control px-2.25 text-small text-warning ring-1 ring-edge ring-inset";

/// The state that a broker is in, when it is down: in the colour of a failure.
const DOWN_ON: &str = "inline-flex h-5.5 cursor-pointer items-center gap-1.5 whitespace-nowrap rounded bg-control px-2.25 text-small text-danger ring-1 ring-edge ring-inset";

/// A state that a broker cannot switch to: its backend does not apply that incident.
const STATE_OFF: &str =
    "inline-flex h-5.5 cursor-default items-center gap-1.5 whitespace-nowrap rounded px-2.25 text-small text-faint";

/// The box of the checkbox that says whether going down moves leaders and coordinators, while it is off.
const CHECKBOX: &str = "grid size-3.5 shrink-0 place-items-center rounded border border-edge-bold bg-inset";

/// The box of that checkbox, while it is on.
const CHECKBOX_ON: &str =
    "grid size-3.5 shrink-0 place-items-center rounded border border-primary bg-primary text-on-primary";

/// The three states of a broker, in the order of their switch.
const STATES: [BrokerState; 3] = [BrokerState::Live, BrokerState::Unresponsive, BrokerState::Down];

/// The brokers of `column`, each as a card, with the checkbox of the failover in front of a broker.
#[component]
pub fn BrokerCards(environment: EnvironmentName, column: BrokerColumn) -> Element {
    let ui = use_context::<Ui>();
    let of_a_world = column.of_a_world();
    let failure = ui
        .live
        .read()
        .backends()
        .read_failure(&environment)
        .map(ToOwned::to_owned);
    rsx! {
        if let Some(failure) = failure {
            span { class: "text-caption text-danger", "The brokers were not read again: {failure}" }
        }
        if column.brokers().is_empty() {
            span { class: NOTE,
                if of_a_world {
                    "The World has no broker node."
                } else {
                    "The real cluster named no broker yet."
                }
            }
        }
        for broker in column.brokers().iter().cloned() {
            BrokerCard { key: "{broker.status().broker}", environment: environment.clone(), broker, of_a_world }
        }
        if of_a_world && !column.brokers().is_empty() {
            Failover {}
        }
    }
}

/// One broker: its ID, the address of its listener, its state, how many client connections go to it, and how many
/// partitions it leads. In front of a real cluster it also shows the address of the real broker.
#[component]
fn BrokerCard(environment: EnvironmentName, broker: ShownBroker, of_a_world: bool) -> Element {
    let status = broker.status().clone();
    let listener = status.listener.map(|listener| listener.to_string());
    let address = status.address.as_ref().map(ToString::to_string);
    let connections = match broker.connections() {
        1 => "1 client connection".to_owned(),
        connections => format!("{connections} client connections"),
    };
    let leads = broker.leads().map(|leads| match leads {
        1 => "leads 1 partition".to_owned(),
        leads => format!("leads {leads} partitions"),
    });
    rsx! {
        div { class: CARD,
            div { class: "flex items-center gap-2",
                span { class: "whitespace-nowrap font-medium text-strong", "Broker {status.broker}" }
                if let Some(address) = address {
                    span { class: "min-w-0 truncate font-mono text-tiny text-subtle", title: "The address of the broker in the real cluster", "{address}" }
                }
                span { class: "flex-1" }
                if let Some(listener) = listener {
                    span { class: "whitespace-nowrap font-mono text-tiny text-muted", title: "The address of the listener of the broker", "{listener}" }
                } else {
                    span { class: "whitespace-nowrap text-tiny text-subtle", title: "A broker that is down has no listener: its endpoint is closed", "no listener" }
                }
            }
            if of_a_world {
                div { class: SEGMENTS, title: "The state of the broker. A switch is an incident, and nothing undoes it.",
                    for state in STATES {
                        StateSwitch { key: "{state_label(state)}", environment: environment.clone(), broker: broker.clone(), state }
                    }
                }
            } else {
                // A broker of a real cluster is as it is: nothing here changes it.
                div { class: "flex",
                    span { class: TAG, "{state_label(status.state)}" }
                }
            }
            span { class: "text-caption text-subtle",
                "{connections}"
                if let Some(leads) = leads {
                    " · {leads}"
                }
            }
        }
    }
}

/// A state of a broker, as its switch says it.
const fn state_label(state: BrokerState) -> &'static str {
    match state {
        BrokerState::Live => "Live",
        BrokerState::Unresponsive => "Unresponsive",
        BrokerState::Down => "Down",
    }
}

/// One state of the switch of a broker: a click applies the incident that leaves the broker in it.
#[component]
fn StateSwitch(environment: EnvironmentName, broker: ShownBroker, state: BrokerState) -> Element {
    let ui = use_context::<Ui>();
    let on = broker.status().state == state;
    let offered = broker.offers(state);
    let class = match (on, offered, state) {
        (true, _, BrokerState::Live) => SEGMENT_ON,
        (true, _, BrokerState::Unresponsive) => UNRESPONSIVE_ON,
        (true, _, BrokerState::Down) => DOWN_ON,
        (false, true, _) => SEGMENT,
        (false, false, _) => STATE_OFF,
    };
    let switch = move |_| {
        // Going down moves leaders and coordinators when the checkbox next to the brokers says so.
        let failover = *ui.failover.peek();
        if let Some(incident) = broker.switch(&environment, state, failover) {
            apply_incident(&ui, incident);
        }
    };
    rsx! {
        button { class, disabled: !on && !offered, onclick: switch, "{state_label(state)}" }
    }
}

/// The checkbox next to the brokers that says whether going down moves leaders and coordinators: the `failover` of
/// the incident.
#[component]
fn Failover() -> Element {
    let ui = use_context::<Ui>();
    let mut failover = ui.failover;
    let on = failover();
    rsx! {
        div { class: "flex cursor-pointer items-center gap-2 px-0.5 text-small text-body", onclick: move |_| failover.set(!on),
            span { class: if on { CHECKBOX_ON } else { CHECKBOX },
                if on {
                    Icon { shape: Shape::Check, size: 10 }
                }
            }
            "Going down moves leaders and coordinators"
        }
        span { class: "px-0.5 {NOTE}",
            if on {
                "With failover, each partition that the broker led and each group that it coordinated moves to another broker."
            } else {
                "Without failover, a broker that goes down leaves its partitions without a leader, until a “leader moves” incident gives them one."
            }
            " A broker that comes back is in sync again, and leaders stay where they are. Nothing undoes a switch: the opposite switch is the way back."
        }
    }
}
