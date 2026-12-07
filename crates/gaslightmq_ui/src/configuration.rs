//! What the UI is configured with.

use std::num::{NonZeroU32, NonZeroUsize};

use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::field::Field;

/// What the UI is configured with.
///
/// A property is a public field with a default. The UI is no Kafka client, so each property is ours.
///
/// ```
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_ui::UiConfiguration;
///
/// let configuration = UiConfiguration::default();
/// assert_eq!(configuration.calls_kept.get(), 500);
/// assert_eq!(configuration.reconnect_after, TimeSpan::from_secs(1));
/// assert_eq!(configuration.undo_depth.get(), 100);
/// assert_eq!(configuration.journal_kept.get(), 1000);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UiConfiguration {
    /// Ours. Default: 500 calls.
    ///
    /// How many calls the live traffic keeps, the newest first. An older call leaves the window.
    pub calls_kept: NonZeroUsize,
    /// Ours. Default: 60 statistics.
    ///
    /// How many statistics of each environment the UI keeps, the newest last, for the activity of a rule.
    /// The control plane sends them at an interval, so 60 of them at the default interval are the last minute.
    pub stats_kept: NonZeroUsize,
    /// Ours. Default: 1 second.
    ///
    /// How long the UI waits before it reaches for the control plane again: to open a new live stream, after one
    /// ended or did not open, and to send the release of a pad again that did not arrive.
    pub reconnect_after: TimeSpan,
    /// Ours. Default: 100 milliseconds.
    ///
    /// How often the UI shows what the live stream sent since it showed last.
    /// The messages in between apply together, so a busy environment does not draw every call on its own.
    pub refresh_interval: TimeSpan,
    /// Ours. Default: 150 milliseconds.
    ///
    /// How long ⌘K waits after the last key before it asks the control plane to read the sentence,
    /// so a fast typist sends one question and not one per key.
    pub parse_after: TimeSpan,
    /// Ours. Default: 5 seconds.
    ///
    /// How long a notice stays on the screen, such as the error of an operation that someone started.
    pub notice_for: TimeSpan,
    /// Ours. Default: 100 steps.
    ///
    /// How many steps the [undo history](crate::history::History) of a tab holds.
    /// The oldest step goes when a new one would be one too many.
    pub undo_depth: NonZeroUsize,
    /// Ours. Default: 1000 entries.
    ///
    /// How many entries of the journal of each environment the tab keeps, the newest. An older entry leaves the tab,
    /// as it leaves the memory of the engine, whose `recent_journal` keeps 1000 until someone sets it.
    pub journal_kept: NonZeroUsize,
    /// Ours. Default: 10 subjects.
    ///
    /// How many rules and definitions the Journal view offers to filter by, those with the most entries.
    pub journal_subjects_shown: NonZeroUsize,
    /// Ours. Default: 6 values.
    ///
    /// How many values of a facet of the index of a recording the Recordings view shows before someone asks for the
    /// rest, those with the most calls first.
    pub index_values_shown: NonZeroUsize,
    /// Ours. Default: `api`, `client.id` and `topic`.
    ///
    /// The fields of a call whose first value starts ticked when someone builds a selector from the call, as most
    /// selectors begin with them.
    pub selector_ticked_first: Vec<Field>,
    /// Ours. Default: `.`, `-` and `_`, as the index of a recording cuts values with its `pattern_separators`.
    ///
    /// What separates the part of a value that stays from the part that varies, when someone generalises a value
    /// of a call into a pattern: `orders.eu` into `orders.*`.
    pub pattern_separators: Vec<char>,
    /// Ours. Default: 14 intervals.
    ///
    /// Over how many intervals of the statistics the connections of Live traffic show their calls, as a bar each.
    /// The UI keeps no more than `stats_kept` statistics, so a larger number shows that many at most.
    pub activity_intervals: NonZeroUsize,
    /// Ours. Default: paused, real time, ten times and sixty times.
    ///
    /// The speeds that the World view offers for the clock of a broker, in the order of its control.
    pub clock_speeds: Vec<Speed>,
    /// Ours. Default: 30 seconds.
    ///
    /// How far the step button of the World view moves the clock of a broker.
    /// A step is longer than nothing, so a step of no time leaves the view without the button.
    pub clock_step: TimeSpan,
    /// Ours. Default: 25 records.
    ///
    /// How many records the World view asks for in one page of the preview of a partition.
    /// The process gives at most its `world.preview_records` in one answer, 100 until someone sets it.
    pub records_previewed: NonZeroU32,
}

impl Default for UiConfiguration {
    fn default() -> Self {
        Self {
            calls_kept: NonZeroUsize::new(500).expect("500 is no zero"),
            stats_kept: NonZeroUsize::new(60).expect("60 is no zero"),
            reconnect_after: TimeSpan::from_secs(1),
            refresh_interval: TimeSpan::from_millis(100),
            notice_for: TimeSpan::from_secs(5),
            parse_after: TimeSpan::from_millis(150),
            undo_depth: NonZeroUsize::new(100).expect("100 is no zero"),
            journal_kept: NonZeroUsize::new(1000).expect("1000 is no zero"),
            journal_subjects_shown: NonZeroUsize::new(10).expect("10 is no zero"),
            index_values_shown: NonZeroUsize::new(6).expect("6 is no zero"),
            selector_ticked_first: vec![Field::Api, Field::ClientId, Field::Topic],
            pattern_separators: vec!['.', '-', '_'],
            activity_intervals: NonZeroUsize::new(14).expect("14 is no zero"),
            clock_speeds: vec![Speed::PAUSED, Speed::REAL_TIME, Speed::times(10), Speed::times(60)],
            clock_step: TimeSpan::from_secs(30),
            records_previewed: NonZeroU32::new(25).expect("25 is no zero"),
        }
    }
}
