//! Seeding a world from a recording: the world definition that a recording gives, and the records of a recording
//! as the source of a topic.
//!
//! A recording of real traffic knows the cluster that it saw. A [seed](WorldSeed) turns that into a world
//! definition: the brokers, the topics with their partitions and their replication, and the groups.
//! A topic of such a world can name the recording as the source of its records, and
//! [`RecordedRecords`] reads them when a broker starts from the world.
//! That is the bridge between the two backends: record real traffic through a proxy, then run the same clients
//! against a broker.
//!
//! | Type | Is |
//! |---|---|
//! | [`WorldSeed`], [`SeedTakes`] | What someone asks of a seed: the name and the title of the new world, and what it takes of the recording, its structure alone or its records too. |
//! | [`SeededWorld`] | The world definition that a seed made, and what it took of the recording. |
//! | [`RecordedRecords`] | The records that a recording captured, as the logs that the topics of a World start with. |
//!
//! | Error | Says |
//! |---|---|
//! | [`SeedError`] | Why a recording gave no seed: it was not read. |
//! | [`RecordedRecordsError`] | Why a recording gave no records: it is metadata-only, or it was not read. |
//!
//! The message of every error is complete, so no error has a [`source`](std::error::Error::source).
//!
//! # A seed
//!
//! ```
//! use futures::executor::block_on;
//! use gaslightmq_clock::Instant;
//! use gaslightmq_environment::RecordingMode;
//! use gaslightmq_index::prelude::*;
//! use gaslightmq_recording::prelude::*;
//! use gaslightmq_recording_conformance::MemoryStorage;
//! use gaslightmq_selector::EffectiveSelector;
//! use gaslightmq_world::Brokers;
//! use gaslightmq_world_seed::{SeedError, SeedTakes, WorldSeed};
//!
//! // A recording that started, and saw no call yet.
//! let description = Description {
//!     environment: "staging-proxy".parse().expect("a name"),
//!     started: "2026-11-21T14:02:11.527Z".parse().expect("an instant"),
//!     clock: Instant::ZERO,
//!     mode: RecordingMode::MetadataOnly,
//!     backend: RecordedBackend::Upstream,
//!     written_by: "0.2.2".to_owned(),
//!     armed: Vec::new(),
//!     scenario: None,
//!     journal_after: None,
//! };
//! let storage = MemoryStorage::new();
//! let seeded = block_on(async {
//!     let mut writer = storage.start(description.clone()).await.expect("a recording");
//!     writer.commit().await.expect("a commit");
//!     let recording = storage.open(&description.id()).await.expect("the recording that started");
//!     // The index of a recording says which topics and groups its calls named: none here.
//!     let facets = CallIndex::new(IndexConfiguration::new()).facets(&EffectiveSelector::new());
//!
//!     let mut seed = WorldSeed::new("staging-copy".parse().expect("a world name"));
//!     seed.takes = SeedTakes::StructureAndRecords;
//!     seed.read(&recording, &facets).await
//! })?;
//!
//! // The world starts when the recording started. Nothing named a broker, so it has the one of every world.
//! assert_eq!(seeded.definition.start(), description.started);
//! assert_eq!(seeded.definition.brokers(), &Brokers::default());
//! // A metadata-only recording holds no records, so the seed got the structure alone.
//! assert_eq!(seeded.took, SeedTakes::Structure);
//! # Ok::<(), SeedError>(())
//! ```
//!
//! # What a reading reads
//!
//! A reading goes through a recording once, with its frames, and reads the truth of three APIs: what the backend
//! answered, and never what a lie made of it.
//!
//! | Call | Shows |
//! |---|---|
//! | Metadata | The brokers of the cluster, and each topic with its ID, its partitions and its replicas. |
//! | Produce | The batches that the cluster accepted, at the offsets that its answer gave them. |
//! | Fetch | The batches that the cluster answered with, and where the log of each partition starts and ends. |
//!
//! A later version of Produce and of Fetch names a topic by its ID alone, and an answer to Metadata says which
//! topic has that ID. A partition whose topic ID no answer named is left out.
//!
//! # No IO
//!
//! The crate is sans-IO: no IO, no clock and no randomness.
//! The one async code is the module `read`, which awaits the reader of a recording that it is handed, and nothing
//! else: it starts nothing, and it names no runtime.

mod batch;
mod error;
mod read;
mod records;
mod seed;
mod seen;

pub use error::{RecordedRecordsError, SeedError};
pub use records::RecordedRecords;
pub use seed::{SeedTakes, SeededWorld, WorldSeed};
