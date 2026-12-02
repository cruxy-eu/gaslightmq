//! The views of the UI, and the shell around them.

mod capture;
mod journal;
mod pads;
mod palette;
mod record;
mod recordings;
mod rules;
mod scenarios;
mod shell;

pub use capture::CaptureSheet;
pub use journal::Journal;
pub use pads::Pads;
pub use palette::QuickInject;
pub use record::{Record, RecordButton};
pub use recordings::Recordings;
pub use rules::Rules;
pub use scenarios::{CaptureButton, Scenarios};
pub use shell::Shell;
