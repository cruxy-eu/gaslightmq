//! The worlds of the workspace: listing them, saving the World of an environment as one, and seeding one from a
//! recording.
//!
//! A world travels by its name. The control plane carries no world definition: no operation creates, updates, reads
//! or deletes one. A person writes a world as a file, and a [reload](crate::ReloadWorkspace) takes it in.

use gaslightmq_environment::{EnvironmentName, WorldName, WorldTitle};
use gaslightmq_journal::RecordingId;
use serde::{Deserialize, Serialize};

use crate::{ListDefinitionsError, Operation, Revision};

/// List the worlds of the workspace, each by its name, with its title and its revision.
///
/// With `serde`, it is `{ "operation": "list-worlds" }`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListWorlds {}

impl Operation for ListWorlds {
    type Answer = Vec<WorldSummary>;
    type Error = ListDefinitionsError;
}

/// A world of the workspace, by its name: what the control plane says of a world, and nothing of its content.
///
/// With `serde`, it is `{ "world": "orders-world", "title": "The order cluster", "revision": 31 }`, which leaves out a
/// title that the world does not have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorldSummary {
    /// The name of the world.
    pub world: WorldName,
    /// The title of the world, or `None` for a world without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<WorldTitle>,
    /// The revision of the world.
    pub revision: Revision,
}

/// A world in a message that speaks about definitions of every kind: its name and its title, and nothing of its
/// content.
///
/// The [definition that changed](crate::StreamMessage::DefinitionChanged) carries it for a world, with its revision
/// beside it. With `serde`, it is `{ "name": "orders-world", "title": "The order cluster" }`, which leaves out a
/// title that the world does not have.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorldHeading {
    /// The name of the world.
    pub name: WorldName,
    /// The title of the world, or `None` for a world without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<WorldTitle>,
}

/// Write the World of an environment that runs as a new world definition of the workspace.
///
/// The definition holds the World as it is structured now: its seed, its start, its broker nodes and its properties,
/// its topics with the partitions they have now and where their records come from, and its groups by their names.
/// It holds no clock, no record that a client produced, no state of a node, no leader, no member and no committed
/// offset.
///
/// The new world is a definition like every other: it has a revision, the journal of every environment that runs
/// records `definition-created`, and the stream tells it. Nothing undoes it: no operation deletes a world.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let save = SaveWorld {
///     environment: "orders-sim".parse().expect("an environment name"),
///     name: "orders-after-the-outage".parse().expect("a world name"),
///     title: None,
/// };
/// let request = serde_json::to_value(AnyOperation::from(save)).expect("a request has a form");
/// assert_eq!(
///     request,
///     serde_json::json!({ "operation": "save-world", "environment": "orders-sim", "name": "orders-after-the-outage" }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveWorld {
    /// The environment whose World the definition holds.
    pub environment: EnvironmentName,
    /// The name of the new world: one that no world of the workspace has.
    pub name: WorldName,
    /// The title of the new world, or `None` for a world without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<WorldTitle>,
}

impl Operation for SaveWorld {
    type Answer = WorldSummary;
    type Error = SaveWorldError;
}

/// Write a new world definition of the workspace from a recording.
///
/// The recording knows the topics, the partition counts and the groups that it saw, and the definition gets them.
/// When the seed asks for the records, every topic takes its records from the recording, which holds them unless it
/// is metadata-only: the seed then writes the structure alone, and its answer says so.
///
/// A seed needs no environment. It reads a recording of the process, whichever environment wrote it, and whether
/// that one still runs.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let seed = SeedWorld {
///     recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("a recording ID"),
///     name: "staging-copy".parse().expect("a world name"),
///     title: None,
///     records: false,
/// };
/// let request = serde_json::to_value(AnyOperation::from(seed)).expect("a request has a form");
/// assert_eq!(
///     request,
///     serde_json::json!({
///         "operation": "seed-world",
///         "recording": "staging-proxy.2026-11-21T14-02-11.527Z",
///         "name": "staging-copy",
///     }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedWorld {
    /// The recording that the world comes from.
    pub recording: RecordingId,
    /// The name of the new world: one that no world of the workspace has.
    pub name: WorldName,
    /// The title of the new world, or `None` for a world without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<WorldTitle>,
    /// Whether the topics of the world take their records from the recording.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub records: bool,
}

impl Operation for SeedWorld {
    type Answer = SeededWorld;
    type Error = SeedWorldError;
}

/// The world that a [seed](SeedWorld) wrote, and whether it got the records of its recording.
///
/// With `serde`, it is
/// `{ "world": "staging-copy", "title": "Staging, as recorded on 21 November", "revision": 31, "records": true }`,
/// which leaves out a title that the world does not have, and `records` when the world got none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededWorld {
    /// The name of the world.
    pub world: WorldName,
    /// The title of the world, or `None` for a world without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<WorldTitle>,
    /// The revision of the world.
    pub revision: Revision,
    /// Whether the topics of the world take their records from the recording. A seed that asked for them gets none
    /// from a recording that is metadata-only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub records: bool,
}

/// Why the control plane did not [save the World](SaveWorld) of an environment. It wrote nothing.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = SaveWorldError::NameTaken { world: "orders-world".parse().expect("a world name") };
/// assert_eq!(error.to_string(), "world \"orders-world\" exists already");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SaveWorldError {
    /// The environment does not run.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment stands in front of a real cluster, which has no World.
    #[error("environment {:?} has no broker: a real cluster holds its own truth", .environment.as_str())]
    NoBroker { environment: EnvironmentName },
    /// The broker of the environment failed, and its World went with it.
    #[error("the broker of environment {:?} stopped", .environment.as_str())]
    BrokerStopped { environment: EnvironmentName },
    /// A world of the workspace has the name already. Saving never overwrites it.
    #[error("world {:?} exists already", .world.as_str())]
    NameTaken { world: WorldName },
    /// The World does not read as a world of the workspace any more, such as one that started with a template
    /// whose file is gone since. `reason` says everything that does not fit.
    #[error("world {:?} does not fit the workspace: {reason}", .world.as_str())]
    DoesNotFit { world: WorldName, reason: String },
    /// The workspace is read-only: it takes no change.
    #[error("world {:?} was not saved, because the workspace is read-only", .world.as_str())]
    ReadOnly { world: WorldName },
    /// A file is where the world would go, and the process did not read it. A [reload](crate::ReloadWorkspace) takes
    /// it in. `reason` says which file.
    #[error("world {:?} was not saved, because {reason}", .world.as_str())]
    ChangedOutside { world: WorldName, reason: String },
    /// The workspace could not write the world. `reason` is what the store said.
    #[error("world {:?} was not saved: {reason}", .world.as_str())]
    StoreFailed { world: WorldName, reason: String },
}

/// Why the control plane did not [seed a world](SeedWorld) from a recording. It wrote nothing.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = SeedWorldError::NoRecording {
///     recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("a recording ID"),
/// };
/// assert_eq!(error.to_string(), "no recording staging-proxy.2026-11-21T14-02-11.527Z is there");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SeedWorldError {
    /// The storage of the process has no recording with that ID.
    #[error("no recording {recording} is there")]
    NoRecording { recording: RecordingId },
    /// A world of the workspace has the name already. Seeding never overwrites it.
    #[error("world {:?} exists already", .world.as_str())]
    NameTaken { world: WorldName },
    /// The workspace is read-only: it takes no change.
    #[error("world {:?} was not seeded, because the workspace is read-only", .world.as_str())]
    ReadOnly { world: WorldName },
    /// A file is where the world would go, and the process did not read it. A [reload](crate::ReloadWorkspace) takes
    /// it in. `reason` says which file.
    #[error("world {:?} was not seeded, because {reason}", .world.as_str())]
    ChangedOutside { world: WorldName, reason: String },
    /// The recording could not be read, or the workspace did not take the world. `reason` is what the storage of
    /// the recordings or the workspace said.
    #[error("world {:?} was not seeded: {reason}", .world.as_str())]
    StoreFailed { world: WorldName, reason: String },
}
