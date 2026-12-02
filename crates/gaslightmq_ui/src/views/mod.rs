//! The views of the UI, and the shell around them.

mod pads;
mod palette;
mod record;
mod rules;
mod scenarios;
mod shell;

pub use pads::Pads;
pub use palette::QuickInject;
pub use record::Record;
pub use rules::Rules;
pub use scenarios::{CaptureButton, Scenarios};
pub use shell::Shell;
