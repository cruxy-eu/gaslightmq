//! The clock of an environment with a broker: setting its speed, and stepping it.

use gaslightmq_clock::{Speed, TimeSpan};
use gaslightmq_environment::EnvironmentName;
use serde::{Deserialize, Serialize};

use crate::{ClockState, Operation, WorldError};

/// Set the speed of the clock of an environment with a broker, or step it.
///
/// The clock of a broker is the clock of its whole environment. A step skips nothing: the operation answers once the
/// clock stands at its new time, with the clock as it is then.
///
/// The journal records a change of the speed as `clock-speed-set` and a step as `clock-stepped`, with the surface
/// of the request and no revision. Nothing undoes either: time that passed has passed, and whoever paused the clock
/// lets it run again. Every client hears of it as a [`WorldChanged`](crate::StreamMessage::WorldChanged).
///
/// With `serde`, it is a map with a `speed` or a `step`, and never both:
/// `{ "environment": "orders-sim", "speed": 10 }` or `{ "environment": "orders-sim", "step": "30s" }`.
///
/// ```
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_control_api::prelude::*;
///
/// let step = SetClock {
///     environment: "orders-sim".parse().expect("an environment name"),
///     change: ClockChange::step(TimeSpan::from_secs(30)).expect("a step longer than nothing"),
/// };
/// let request = serde_json::to_value(AnyOperation::from(step)).expect("a request has a form");
/// assert_eq!(
///     request,
///     serde_json::json!({ "operation": "set-clock", "environment": "orders-sim", "step": "30s" }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SetClockForm", into = "SetClockForm")]
pub struct SetClock {
    /// The environment.
    pub environment: EnvironmentName,
    /// What the request does to the clock: set its speed, or step it.
    pub change: ClockChange,
}

impl Operation for SetClock {
    type Answer = ClockState;
    type Error = WorldError;
}

/// What a [`SetClock`] does to a clock: set its speed, or step it forward.
///
/// ```
/// use gaslightmq_control_api::clock::{Speed, TimeSpan};
/// use gaslightmq_control_api::prelude::*;
///
/// assert_eq!(ClockChange::Speed(Speed::PAUSED), ClockChange::Speed(Speed::times(0)));
/// assert_eq!(ClockChange::step(TimeSpan::ZERO), Err(ClockChangeError::NoStep));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClockChange {
    /// The clock runs this many times real time from here on. [`Speed::PAUSED`] stands it still, and
    /// [`Speed::REAL_TIME`] lets it run as real time does.
    Speed(Speed),
    /// The clock moves forward by this time span at once, whether it runs or stands still.
    /// It is longer than nothing: [`step`](ClockChange::step) checks it, and a request with a step of nothing does
    /// not read.
    Step(TimeSpan),
}

impl ClockChange {
    /// A step of the clock by `by`.
    ///
    /// # Errors
    ///
    /// [`ClockChangeError::NoStep`] when `by` is no time at all.
    pub fn step(by: TimeSpan) -> Result<Self, ClockChangeError> {
        if by == TimeSpan::ZERO {
            return Err(ClockChangeError::NoStep);
        }
        Ok(ClockChange::Step(by))
    }
}

/// Why a request is no [`ClockChange`].
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// assert_eq!(ClockChangeError::Both.to_string(), "a change of the clock sets its speed or steps it, and not both");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClockChangeError {
    /// The request sets the speed and steps the clock.
    #[error("a change of the clock sets its speed or steps it, and not both")]
    Both,
    /// The request neither sets the speed nor steps the clock.
    #[error("a change of the clock sets its speed or steps it, and names neither")]
    Neither,
    /// The step is no time at all.
    #[error("a step of the clock is longer than nothing")]
    NoStep,
}

/// The map that a [`SetClock`] travels as.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetClockForm {
    environment: EnvironmentName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    speed: Option<Speed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step: Option<TimeSpan>,
}

impl TryFrom<SetClockForm> for SetClock {
    type Error = ClockChangeError;

    fn try_from(form: SetClockForm) -> Result<Self, Self::Error> {
        let change = match (form.speed, form.step) {
            (Some(speed), None) => ClockChange::Speed(speed),
            (None, Some(step)) => ClockChange::step(step)?,
            (Some(_), Some(_)) => return Err(ClockChangeError::Both),
            (None, None) => return Err(ClockChangeError::Neither),
        };
        Ok(SetClock {
            environment: form.environment,
            change,
        })
    }
}

impl From<SetClock> for SetClockForm {
    fn from(set: SetClock) -> Self {
        let (speed, step) = match set.change {
            ClockChange::Speed(speed) => (Some(speed), None),
            ClockChange::Step(step) => (None, Some(step)),
        };
        SetClockForm {
            environment: set.environment,
            speed,
            step,
        }
    }
}
