//! Reading a recording through its reader: the one module of the crate that awaits.
//!
//! It awaits the reader that it is handed, and nothing else: it starts nothing, and it names no runtime.
//! Everything that it decides about a call is in the rest of the crate, as plain functions over frames.

use gaslightmq_field::{Field, FieldValue};
use gaslightmq_index::Facets;
use gaslightmq_kernel::ApiKey;
use gaslightmq_recording::{
    Direction, EntryView, Frames, NextBatchError, Place, ReadError, RecordedEntries, RecordingReader, Summary,
    SummaryValues,
};

use crate::seen::{Batches, Seen, Shown};
use crate::{RecordedRecords, RecordedRecordsError, SeedError, SeededWorld, WorldSeed};

/// The APIs whose calls show the structure of a cluster and the records of its topics.
const READ: [ApiKey; 3] = [ApiKey::METADATA, ApiKey::PRODUCE, ApiKey::FETCH];

impl WorldSeed {
    /// Reads `recording` into the world definition that this seed asks for.
    ///
    /// `facets` are the facets of the index of the recording, under no filter: they say which topics and which
    /// groups its calls named. The reading goes through the recording once, with its frames, and reads what the
    /// cluster answered. It skips the stretches that hold no Metadata, no Produce and no Fetch, and keeps no batch.
    ///
    /// | The definition gets | From |
    /// |---|---|
    /// | `start` | The instant at which the recording started. |
    /// | `brokers` | The IDs of the brokers that the answers to Metadata named, as a list. A recording without such an answer gives one broker node. |
    /// | `topics` | Every topic that a call named and the cluster knew, in the order of their names, without the topics of the cluster's own. |
    /// | `partitions` of a topic | As many as the latest answer to Metadata told, and at least one more than the highest partition that the cluster answered a Produce or a Fetch on. |
    /// | `replication` of a topic | The replicas that an answer to Metadata told for a partition, or none when no answer told. |
    /// | `records` of a topic | The recording itself, when the seed asks for the records and the recording is no metadata-only one. |
    /// | `groups` | Every group that a call named, in the order of their IDs. |
    ///
    /// A stretch that the storage lost is left out, and the reading goes on behind it.
    ///
    /// # Errors
    ///
    /// - [`SeedError::NotRead`] when the storage did not hand out the recording.
    /// - [`SeedError::Busy`] when the readers of the process hold as much memory as they may.
    pub async fn read<R: RecordingReader>(&self, recording: &R, facets: &Facets) -> Result<SeededWorld, SeedError> {
        let shown = shown_by(recording, Batches::Skipped)
            .await
            .map_err(|unread| match unread {
                Unread::NotRead { reason } => SeedError::NotRead { reason },
                Unread::Busy { reason } => SeedError::Busy { reason },
            })?;
        Ok(self.definition(recording.description(), &shown, facets))
    }
}

impl RecordedRecords {
    /// Reads the records that `recording` captured, as the logs that the topics of a World start with.
    ///
    /// The reading goes through the recording once, with its frames, and copies every batch out, so the records
    /// keep no buffer of the recording in memory. A stretch that the storage lost is left out, and the reading goes
    /// on behind it.
    ///
    /// # Errors
    ///
    /// - [`RecordedRecordsError::NoRecords`] when the recording is metadata-only.
    /// - [`RecordedRecordsError::NotRead`] when the storage did not hand out the recording.
    /// - [`RecordedRecordsError::Busy`] when the readers of the process hold as much memory as they may.
    pub async fn read<R: RecordingReader>(recording: &R) -> Result<Self, RecordedRecordsError> {
        let description = recording.description();
        if !description.mode.keeps_records() {
            return Err(RecordedRecordsError::NoRecords {
                recording: description.id(),
            });
        }
        let shown = shown_by(recording, Batches::Kept)
            .await
            .map_err(|unread| match unread {
                Unread::NotRead { reason } => RecordedRecordsError::NotRead { reason },
                Unread::Busy { reason } => RecordedRecordsError::Busy { reason },
            })?;
        Ok(Self::of_the_shown(shown))
    }
}

/// Why a reading did not go through its recording, for each reading to say in the words of its own error.
enum Unread {
    NotRead { reason: String },
    Busy { reason: String },
}

/// What the calls of `recording` show of the cluster behind them, from its first entry to the last that a commit
/// covers.
async fn shown_by<R: RecordingReader>(recording: &R, batches: Batches) -> Result<Shown, Unread> {
    let mut entries = recording
        .read(Place::Start, Direction::Forwards, may_hold_a_call_to_read, Frames::With)
        .await
        .map_err(|error| match error {
            ReadError::NotRead { reason } => Unread::NotRead { reason },
            busy @ ReadError::AllReadersBudgetSpent { .. } => Unread::Busy {
                reason: busy.to_string(),
            },
        })?;
    let mut seen = Seen::new(batches);
    loop {
        // The reading holds one batch at a time, and copies out what it keeps, so its own budget is never spent.
        let batch = match entries.next().await {
            Ok(Some(batch)) => batch,
            Ok(None) => break,
            Err(NextBatchError::Damaged { .. }) => continue,
            Err(NextBatchError::NotRead { reason }) => return Err(Unread::NotRead { reason }),
            Err(busy @ NextBatchError::ReaderBudgetSpent { .. }) => {
                return Err(Unread::Busy {
                    reason: busy.to_string(),
                });
            }
        };
        for (_, entry) in batch.entries() {
            if let Ok(EntryView::Call(call)) = entry {
                seen.call(&call);
            }
        }
    }
    Ok(seen.shown())
}

/// Whether a stretch can hold a call that a reading reads: a Metadata, a Produce or a Fetch.
fn may_hold_a_call_to_read(summary: &Summary) -> bool {
    match summary.values(Field::Api) {
        None => false,
        Some(SummaryValues::Any) => true,
        Some(SummaryValues::Listed(apis)) => READ.iter().any(|api| apis.contains(&FieldValue::from(*api))),
    }
}
