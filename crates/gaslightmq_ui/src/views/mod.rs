//! The views of the UI, and the shell around them.

mod brokers;
mod call_selector;
mod capture;
mod clients;
mod journal;
mod pads;
mod palette;
mod record;
mod recordings;
mod rules;
mod scenarios;
mod selector_sheet;
mod shell;
mod world;
mod world_definition;

pub use brokers::BrokerCards;
pub use call_selector::SelectorFromCallPanel;
pub use capture::CaptureSheet;
pub use clients::Clients;
pub use journal::Journal;
pub use pads::Pads;
pub use palette::QuickInject;
pub use record::{Record, RecordButton};
pub use recordings::Recordings;
pub use rules::Rules;
pub use scenarios::{CaptureButton, Scenarios};
pub use selector_sheet::SaveSelectorSheet;
pub use shell::Shell;
pub use world::World;
