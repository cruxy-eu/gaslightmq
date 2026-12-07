//! Why a recording gave no seed, and why it gave no records.

use gaslightmq_recording::RecordingId;

/// Why a recording gave no [seed](crate::WorldSeed::read) of a world. Nothing was made.
///
/// ```
/// use gaslightmq_world_seed::SeedError;
///
/// let error = SeedError::NotRead { reason: "the segment 3 could not be opened".to_owned() };
/// assert_eq!(error.to_string(), "the recording was not read: the segment 3 could not be opened");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SeedError {
    /// The storage did not hand out the recording, and the seed can be asked for again. `reason` is what it said.
    #[error("the recording was not read: {reason}")]
    NotRead { reason: String },
    /// The readers of the process hold as much memory as they may, so the storage refused the reading.
    /// Whoever asked asks again later. `reason` names the budget.
    #[error("the recording is not read now: {reason}")]
    Busy { reason: String },
}

/// Why a recording gave no [records](crate::RecordedRecords::read) for the topics of a World.
///
/// ```
/// use gaslightmq_world_seed::RecordedRecordsError;
///
/// let error = RecordedRecordsError::NoRecords {
///     recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("a recording ID"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the recording staging-proxy.2026-11-21T14-02-11.527Z is metadata-only, and holds no records",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordedRecordsError {
    /// The recording is metadata-only: it kept its batches without their keys, values and headers, so it holds no
    /// record that a topic could start with.
    #[error("the recording {recording} is metadata-only, and holds no records")]
    NoRecords { recording: RecordingId },
    /// The storage did not hand out the recording, and the records can be asked for again. `reason` is what it
    /// said.
    #[error("the recording was not read: {reason}")]
    NotRead { reason: String },
    /// The readers of the process hold as much memory as they may, so the storage refused the reading.
    /// Whoever asked asks again later. `reason` names the budget.
    #[error("the recording is not read now: {reason}")]
    Busy { reason: String },
}
