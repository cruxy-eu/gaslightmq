//! What the host says about the World of an environment with a broker.

use gaslightmq_clock::{Instant, Speed, UtcInstant};

/// Where the clock of an environment with a broker stands, and how fast it runs.
///
/// The clock of the broker is the clock of its whole environment: the proxy, its rules, its scenario and its journal
/// read it. It starts at the `start` of the world definition, and at [`Instant::ZERO`] of the environment.
///
/// ```
/// use gaslightmq_clock::{Duration, Instant, Speed};
/// use gaslightmq_host::prelude::*;
///
/// let clock = ClockState {
///     now: "2026-01-01T00:03:20.000Z".parse().expect("an instant in UTC"),
///     at: Instant::ZERO + Duration::from_secs(200),
///     speed: Speed::times(10),
/// };
/// assert!(!clock.speed.is_paused());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockState {
    /// The instant of the clock in UTC: the `start` of the world, and the time that the clock has run.
    pub now: UtcInstant,
    /// The time that the clock has run since the environment started, as the time of a journal entry and the timing
    /// of a call say it.
    pub at: Instant,
    /// How many times real time the clock runs. [`Speed::PAUSED`] is a clock that stands still.
    pub speed: Speed,
}
