//! How fast the clock of a broker runs when its environment starts, as the flag `--clock` names it.

use gaslightmq_control_api::clock::Speed;

/// The speed that `text` names: a whole number of times real time, such as `60`, and `0` for a clock that starts
/// paused.
///
/// # Errors
///
/// [`ClockSpeedError`] when the text is no whole number of times real time.
pub(crate) fn clock_speed(text: &str) -> Result<Speed, ClockSpeedError> {
    text.trim()
        .parse()
        .map(Speed::times)
        .map_err(|_| ClockSpeedError { text: text.to_owned() })
}

/// Why the text of `--clock` names no speed of a clock.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{text:?} is no speed of a clock: a speed is a whole number of times real time, such as 60, and 0 starts the \
     clock paused"
)]
pub(crate) struct ClockSpeedError {
    /// The text of the flag.
    pub(crate) text: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_speed_is_a_whole_number_of_times_real_time() {
        assert_eq!(clock_speed("1"), Ok(Speed::REAL_TIME));
        assert_eq!(clock_speed("60"), Ok(Speed::times(60)));
        assert_eq!(clock_speed("0"), Ok(Speed::PAUSED));
    }

    #[test]
    fn a_text_that_is_no_whole_number_names_no_speed() {
        for text in ["", "fast", "1.5", "-1", "60x"] {
            assert_eq!(
                clock_speed(text),
                Err(ClockSpeedError { text: text.to_owned() }),
                "{text}"
            );
        }
        assert_eq!(
            clock_speed("1.5").unwrap_err().to_string(),
            "\"1.5\" is no speed of a clock: a speed is a whole number of times real time, such as 60, and 0 starts \
             the clock paused"
        );
    }
}
