//! Virtual records: records that the broker makes up at the moment a consumer asks for them.
//!
//! A virtual record is a pure function of the world definition, the partition and the offset.
//! Nothing is stored, every offset works straight away, the end of a partition follows from the clock of the World,
//! and timestamps follow from offsets. The crate holds no state: every answer follows from the definition,
//! the partition, the offset and the instant that it is asked at.
//!
//! | Type | Is |
//! |---|---|
//! | [`Records`], [`Source`], [`VirtualRecords`] | Where the records of a topic come from, as a world definition writes it. |
//! | [`Rate`], [`BatchSize`], [`Linger`] | How many records arrive, how many existing records one batch holds, and the time whose arriving records form one batch. |
//! | [`TemplateSource`], [`SchemaSource`], [`FilePath`] | A template or a schema: the path of its file, or itself. |
//! | [`Template`], [`TemplateText`], [`Placeholder`] | A template, read from its text; one string of it; one placeholder. |
//! | [`Lists`], [`List`], [`ListName`] | The named lists of a world definition, which `{{pick}}` takes from. |
//! | [`Seed`], [`RecordNumber`] | The deriving function, from which every value that looks random comes, and the IDs that the World derives with it. |
//! | [`VirtualTopic`] | The virtual records of one topic: where they lie, when they arrive, their batches and their values. |
//! | [`VirtualBatch`], [`VirtualRecord`] | A batch of virtual records, and the bytes a Fetch answers with. |
//!
//! The deriving function is frozen: a change of it changes the data that people keep.
//! The golden vectors of the specification hold the crate to it.
//!
//! The crate reads no file: a world names the files of its templates and schemas, and hands over their texts.

mod batch;
mod deriving;
mod lists;
mod placeholder;
mod records;
mod template;
mod topic;
mod value_serde;

pub use batch::{UnwritableBatch, VirtualBatch, VirtualRecord};
pub use deriving::{RecordNumber, Seed};
pub use lists::{List, ListError, ListName, ListNameError, Lists, ListsError};
pub use placeholder::{Placeholder, PlaceholderError, TemplateText, TemplateTextError};
pub use records::{
    BatchSize, BatchSizeError, FilePath, Linger, LingerError, Rate, RateError, Records, RecordsError, SchemaSource,
    Source, TemplateSource, VirtualRecords,
};
pub use template::{Template, TemplateError};
pub use topic::{ArrivingBatch, RecordError, RecordValues, VirtualTopic, VirtualTopicError, WorldTopic};
