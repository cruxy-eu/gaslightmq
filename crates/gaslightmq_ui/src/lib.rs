//! The web UI of GaslightMQ: a Dioxus application that runs in the browser.
//!
//! The UI reaches the engine only through the control plane. It shares the definition types of the engine through
//! `gaslightmq_control_api`, sends operations and follows the live stream with `gaslightmq_control_client`,
//! and turns pad presses into intents with `gaslightmq_surface`. It runs none of the engine's behaviour,
//! and the Kafka codec never reaches the browser.
//! Every request says which surface of the UI sends it: the pads, ⌘K, or any other view.
//! It also says which presence the tab is, so the pads that someone holds end with the tab.
//!
//! The control server serves the UI from the address of the control plane, so the page and `/api/…` share one origin.
//! The UI takes its control plane from that origin, `http` or `https`: behind a reverse proxy that holds a
//! certificate, the page and its live stream are both encrypted.
//!
//! # What the UI knows, and what it draws
//!
//! The crate has two halves.
//!
//! | Half | Holds |
//! |---|---|
//! | What the UI knows | Plain values that apply the messages of the live stream and decide what to ask next. They never wait, and the tests drive them with plain calls. |
//! | What the UI draws | The components, and the connection that feeds the live stream to what the UI knows. They run in the browser. |
//!
//! | Type | Is |
//! |---|---|
//! | [`Live`] | Everything the UI knows from the live stream, the environment it shows, and the subscription it wants. |
//! | [`Process`] | The process as the stream tells it: the snapshot, with every change applied to it. |
//! | [`Traffic`] | The newest calls of the environment shown, as many as the window holds. |
//! | [`TrafficFilter`] | The conditions of the calls that the traffic shows, which the stream follows as a selector. |
//! | [`Following`] | What the UI asked of the stream, and what the control plane follows and refused. |
//! | [`Link`] | Whether the live stream is open. |
//! | [`PageAddressError`] | Why a page has no control plane: its origin is no address of one, which [`control_plane_of`] reads. |
//! | [`ThemeChoice`] | The theme of the system, light or dark, as someone picked it in the shell. |
//! | [`UiConfiguration`] | The window of the traffic, how often the UI draws, and when it opens a new stream. |
//!
//! The module [`pads`] holds the [`Desk`](pads::Desk): the surface someone plays, which turns presses and turns into
//! intents against the rules of the environment shown.
//! The module [`palette`] holds ⌘K: the sentence, the answer of the control plane to it, and the live rule it gives.
//! The module [`history`] holds the undo history of the tab: what takes back each change that the tab made, and what
//! makes it again, read from what the control plane answered.
//! The module [`rules`] holds what the Rules view decides: which rules a tab lists, what someone can do with a rule,
//! and which operation carries it out. The module [`scenarios`] holds the same for the Scenarios view: where each step
//! of a scenario stands, what someone can do with the scenario of an environment, and what a capture of the tab
//! captured until someone saves it as a scenario. The module [`journal`] holds what the Journal view knows of the
//! journal of each environment, and decides which entries a filter lets through, which are one change, and what the
//! history of a rule is. The module [`recordings`] holds the recordings of the process as the tab listed and opened
//! them, and the query of the one someone opened. The module [`clients`] holds what the Clients view decides: the
//! clients of the environment shown as the tab listed them, the board with one column per scope, and the update that
//! a drop of a rule on another column sends; it also gives each client the colour it shows in. The module [`world`]
//! holds what the World view decides, for an environment with a broker: the World as the tab read it last, and when it
//! reads it again, the requests that set and step the clock, the incidents that a partition, a topic and a group offer
//! by hand, and the pages of the preview of a partition. The module [`brokers`] holds the brokers of the environment
//! shown, which the Clients board and the World view show: what each broker says, the switch of its state as an
//! incident by hand, the rules that fire an incident, and when the tab reads the backend again. The module [`text`]
//! writes times, counts and the values of a call.
//!
//! # The live stream
//!
//! The UI opens the live stream when it starts. The snapshot comes first, and every message after it applies to it,
//! so the UI holds what the process holds. The UI follows the calls of the environment it shows,
//! with its filter as the selector of the subscription, so it only receives the calls it shows.
//! A stream that ends leaves what the UI knew on the screen, and the UI opens a new one, which starts with a new
//! snapshot.
//!
//! # The presence of a tab
//!
//! The live stream names the presence of the tab, and the tab keeps it in memory.
//! A stream that opens again comes back as that presence, so the pads that someone holds stay held across a
//! connection that dropped. When the control plane no longer held the presence, it ended its holds,
//! and the [`Desk`](pads::Desk) holds no pad any more.
//! A release that does not arrive goes out again until the control plane answers it.
//! A press in hold that gets no answer may have added a hold that the tab cannot name,
//! so the tab lets go of its presence, and the control plane ends whatever it held.
//! A page that loads again is a new presence: it knows nothing of the pads that the page before it held.
//!
//! # Undo and redo
//!
//! ⌘Z takes back the last change that someone made in this tab, and ⇧⌘Z makes it again. The tab keeps the history in
//! memory, and the engine keeps none: an undo is an ordinary operation, the inverse of the change, with the cause
//! `undo`. Every change of the UI expects the run and the revision that the tab shows, and an undo expects what the
//! tab left. When someone else changed the same thing since, the control plane refuses the undo, the tab drops the
//! step, and says so.
//!
//! Undo reverses what someone set, and never what happened: an incident by hand, a change of the clock of a broker
//! and a world that someone saved or seeded leave no step.

pub mod brokers;
pub mod call_selector;
pub mod clients;
mod configuration;
mod filter;
mod following;
pub mod history;
pub mod journal;
mod live;
pub mod names;
pub mod pads;
mod page;
pub mod palette;
mod process;
pub mod recordings;
pub mod rules;
pub mod scenarios;
pub mod selectors;
pub mod text;
mod theme;
mod traffic;
pub mod world;

mod app;
mod browser;
mod components;
mod connection;
mod style;
mod views;

pub use app::App;
pub use configuration::UiConfiguration;
pub use filter::TrafficFilter;
pub use following::Following;
pub use live::{Link, Live};
pub use page::{PageAddressError, control_plane_of};
pub use process::{Process, WorkspaceDefinitions, rule_label, rule_status};
pub use theme::ThemeChoice;
pub use traffic::Traffic;
