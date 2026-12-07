//! How the UI writes times, lengths of time, shares and the values of a call.

use gaslightmq_control_api::call::Call;
use gaslightmq_control_api::clock::{Duration, Instant, TimeSpan, UtcInstant};
use gaslightmq_control_api::field::{Field, FieldSource, FieldValue};

/// The time since the clock of the environment started, as a clock writes it: `00:02:11.432`.
///
/// ```
/// use gaslightmq_control_api::clock::{Duration, Instant, TimeSpan, UtcInstant};
/// use gaslightmq_ui::text::since_start;
///
/// let arrived = Instant::ZERO + Duration::from_millis(131_432);
/// assert_eq!(since_start(arrived), "00:02:11.432");
/// ```
pub fn since_start(instant: Instant) -> String {
    let millis = instant.duration_since(Instant::ZERO).as_millis();
    let (hours, minutes) = (millis / 3_600_000, millis / 60_000 % 60);
    let (seconds, rest) = (millis / 1000 % 60, millis % 1000);
    format!("{hours:02}:{minutes:02}:{seconds:02}.{rest:03}")
}

/// An instant in UTC as a clock on the wall shows it, to the second: `2026-01-01 00:03:20`.
///
/// ```
/// use gaslightmq_control_api::clock::UtcInstant;
/// use gaslightmq_ui::text::utc_time;
///
/// let now: UtcInstant = "2026-01-01T00:03:20.000Z".parse().expect("an instant");
/// assert_eq!(utc_time(now), "2026-01-01 00:03:20");
/// ```
pub fn utc_time(instant: UtcInstant) -> String {
    const MILLIS_OF_A_SECOND: u64 = 1000;
    // An instant writes itself to the millisecond: `2026-01-01T00:03:20.000Z`. The one at the start of its second
    // ends in `.000Z`, which a clock on the wall leaves out.
    let millis = instant.unix_millis();
    let text = UtcInstant::new(millis - millis % MILLIS_OF_A_SECOND)
        .map_or_else(|_| instant.to_string(), |second| second.to_string());
    text.trim_end_matches(".000Z").replacen('T', " ", 1)
}

/// A count with its digits in groups of three, as an offset of a long log reads best: `16 666 700`.
/// A narrow space that does not break stands between the groups, so the number stays on one line.
///
/// ```
/// use gaslightmq_ui::text::grouped;
///
/// assert_eq!(grouped(16_666_700), "16\u{202f}666\u{202f}700");
/// assert_eq!(grouped(999), "999");
/// ```
pub fn grouped(count: u64) -> String {
    const GROUP: usize = 3;
    let digits = count.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / GROUP);
    for (place, digit) in digits.chars().enumerate() {
        if place > 0 && (digits.len() - place).is_multiple_of(GROUP) {
            text.push('\u{202f}');
        }
        text.push(digit);
    }
    text
}

/// A length of time in the unit that reads best: `850 µs`, `14 ms`, `1.25 s`.
///
/// ```
/// use gaslightmq_control_api::clock::Duration;
/// use gaslightmq_ui::text::length;
///
/// assert_eq!(length(Duration::from_micros(850)), "850 µs");
/// assert_eq!(length(Duration::from_millis(14)), "14 ms");
/// assert_eq!(length(Duration::from_millis(1250)), "1.25 s");
/// ```
pub fn length(duration: Duration) -> String {
    let micros = duration.as_micros();
    if micros < 1000 {
        format!("{micros} µs")
    } else if micros < 1_000_000 {
        format!("{} ms", micros / 1000)
    } else {
        let seconds = format!("{:.2}", duration.as_secs_f64());
        let seconds = seconds.trim_end_matches('0').trim_end_matches('.');
        format!("{seconds} s")
    }
}

/// How long something lasted, as a person says it: `601 ms`, `8.2 s`, `5 min 0 s`, `1 h 2 min`.
///
/// Each unit shows the next smaller one, rounded down, so the text stays short: tenths of a second under a minute,
/// seconds under an hour, and minutes beyond.
///
/// ```
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_ui::text::lasting;
///
/// assert_eq!(lasting(TimeSpan::from_millis(601)), "601 ms");
/// assert_eq!(lasting(TimeSpan::from_millis(8239)), "8.2 s");
/// assert_eq!(lasting(TimeSpan::from_secs(3)), "3 s");
/// assert_eq!(lasting(TimeSpan::from_millis(300_591)), "5 min 0 s");
/// assert_eq!(lasting(TimeSpan::from_secs(3720)), "1 h 2 min");
/// ```
pub fn lasting(span: TimeSpan) -> String {
    const SECOND: u64 = 1000;
    const MINUTE: u64 = 60 * SECOND;
    const HOUR: u64 = 60 * MINUTE;
    let millis = span.as_millis();
    if millis < SECOND {
        format!("{millis} ms")
    } else if millis < MINUTE {
        match millis % SECOND / 100 {
            0 => format!("{} s", millis / SECOND),
            tenths => format!("{}.{tenths} s", millis / SECOND),
        }
    } else if millis < HOUR {
        format!("{} min {} s", millis / MINUTE, millis % MINUTE / SECOND)
    } else {
        format!("{} h {} min", millis / HOUR, millis % HOUR / MINUTE)
    }
}

/// A count as a share of `total`, to a tenth of a percent, rounded down: `12.5%`. Nothing of nothing is `0%`.
///
/// ```
/// use gaslightmq_ui::text::share;
///
/// assert_eq!(share(1, 8), "12.5%");
/// assert_eq!(share(0, 0), "0%");
/// ```
pub fn share(count: u64, total: u64) -> String {
    if total == 0 {
        return "0%".to_owned();
    }
    let tenths = count.saturating_mul(1000) / total;
    format!("{}.{}%", tenths / 10, tenths % 10)
}

/// Every value the call has of `field`, in the order the call has them, each once.
pub fn values(call: &Call, field: Field) -> Vec<FieldValue> {
    let mut values: Vec<FieldValue> = Vec::new();
    for value in call.read(field).present().iter().flat_map(|present| present.iter()) {
        if !values.contains(value) {
            values.push(value.clone());
        }
    }
    values
}

/// The one value the call has of `field`, when it has one.
pub fn value(call: &Call, field: Field) -> Option<FieldValue> {
    values(call, field).into_iter().next()
}
