//! Why a host could not do what it was asked to do: one error for each thing that fails in its own way.

use gaslightmq_backend::IncidentRejection;
#[cfg(feature = "upstream")]
use gaslightmq_backend_upstream::UpstreamBackendError;
use gaslightmq_engine::{EngineStartError, QueryRecordingError};
use gaslightmq_environment::{EnvironmentName, ListenAddress, WorldName};
use gaslightmq_field::ConnectionNumber;
use gaslightmq_incident::UnsupportedIncidents;
use gaslightmq_kernel::TopicPartition;
use gaslightmq_recording::RecordingId;
use gaslightmq_rule::{RuleError, RuleName};
use gaslightmq_scenario::ScenarioName;
use gaslightmq_selector::SelectorSetError;
use gaslightmq_surface::LayoutName;
use gaslightmq_workspace::{CreateError, DefinitionName, DeleteError, ReloadError, Revision, UpdateError};

use crate::run::RunId;

/// Why a host did not [start](crate::Host::start) an environment.
///
/// Each variant is a thing that whoever starts the environment does something else about:
///
/// | Variant | What to do about it |
/// |---|---|
/// | [`AlreadyRunning`](Self::AlreadyRunning) | Nothing, or stop the environment first to start it with another configuration. |
/// | [`SharedListener`](Self::SharedListener) | Pick other ports, or stop the environment that listens there. |
/// | [`RegistryAmongListeners`](Self::RegistryAmongListeners) | Pick another port for the built-in schema registry of the environment. |
/// | `BackendNotStarted` | Look at the cluster: its `error` says whether it did not answer, or asks for what a proxy cannot do yet. A host that runs no proxy in front of a real cluster does not have it. |
/// | [`WorldNotFound`](Self::WorldNotFound) | Write the world, or name one that the workspace has. |
/// | [`WorldStoreFailed`](Self::WorldStoreFailed) | Look at what keeps the worlds: it could not hand out the world or one of its files. |
/// | [`WorldDoesNotFit`](Self::WorldDoesNotFit) | Fix the world or its files: its `reason` says everything that does not fit, each with the path of its key. |
/// | [`RecordingNotFound`](Self::RecordingNotFound) | Bring the recording back to the storage of the process, or take its name out of the world. |
/// | [`RecordingNotRead`](Self::RecordingNotRead) | Look at the recording: its `reason` says whether it holds no records, or was not handed out. |
/// | [`RegistryNotStarted`](Self::RegistryNotStarted) | Look at the address of the built-in schema registry: its `reason` says why it did not open. |
/// | [`ProxyNotStarted`](Self::ProxyNotStarted) | Look at the listeners: its `error` says which endpoint did not open, and why. |
///
/// A host that did not start an environment runs nothing of it.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = EnvironmentStartError::WorldNotFound {
///     name: "orders-sim".parse().expect("an environment name"),
///     world: "orders-world".parse().expect("a world name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "environment \"orders-sim\" did not start: the workspace has no world \"orders-world\""
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvironmentStartError {
    /// An environment of this name runs already.
    #[error("environment {:?} runs already", .name.as_str())]
    AlreadyRunning { name: EnvironmentName },
    /// A listener of the environment would listen on the same port of the same address as one of an environment
    /// that runs. The listeners are those of the proxy, and the built-in schema registry.
    #[error(
        "environment {:?} would listen on {address}, where environment {:?} listens",
        .name.as_str(),
        .running.as_str()
    )]
    SharedListener {
        name: EnvironmentName,
        running: EnvironmentName,
        address: ListenAddress,
    },
    /// The built-in schema registry of the environment would listen on the same port of the same address as a
    /// listener of its own proxy.
    #[error(
        "the schema registry of environment {:?} would listen on {address}, where its proxy listens",
        .name.as_str()
    )]
    RegistryAmongListeners {
        name: EnvironmentName,
        address: ListenAddress,
    },
    /// The backend in front of the real cluster did not start. Its error says why.
    #[cfg(feature = "upstream")]
    #[error("environment {:?} did not start: {error}", .name.as_str())]
    BackendNotStarted {
        name: EnvironmentName,
        error: UpstreamBackendError,
    },
    /// The broker names a world that the workspace does not have.
    #[error(
        "environment {:?} did not start: the workspace has no world {:?}",
        .name.as_str(),
        .world.as_str()
    )]
    WorldNotFound { name: EnvironmentName, world: WorldName },
    /// What keeps the worlds of the workspace could not hand out the world that the broker names, or a file that the
    /// world names. `reason` is what it said. The world may be fine.
    #[error(
        "environment {:?} did not start: world {:?} was not handed out: {reason}",
        .name.as_str(),
        .world.as_str()
    )]
    WorldStoreFailed {
        name: EnvironmentName,
        world: WorldName,
        reason: String,
    },
    /// The world that the broker names is no start of a World: it names a file that is not there, or something in
    /// it or in one of its files does not fit. `reason` says everything that does not fit, each with the path of its
    /// key.
    #[error(
        "environment {:?} did not start: world {:?} does not fit: {reason}",
        .name.as_str(),
        .world.as_str()
    )]
    WorldDoesNotFit {
        name: EnvironmentName,
        world: WorldName,
        reason: String,
    },
    /// A topic of the world takes its records from a recording that the storage of the process does not have.
    #[error(
        "environment {:?} did not start: world {:?} names the recording {recording}, which is not there",
        .name.as_str(),
        .world.as_str()
    )]
    RecordingNotFound {
        name: EnvironmentName,
        world: WorldName,
        recording: RecordingId,
    },
    /// A topic of the world takes its records from a recording that gave none: it is metadata-only, this build
    /// cannot read it, or the storage did not hand it out. `reason` says which.
    #[error(
        "environment {:?} did not start: the recording {recording} of world {:?} gave no records: {reason}",
        .name.as_str(),
        .world.as_str()
    )]
    RecordingNotRead {
        name: EnvironmentName,
        world: WorldName,
        recording: RecordingId,
        reason: String,
    },
    /// The built-in schema registry of the environment did not start. `reason` says why, such as an address that
    /// another process listens on.
    #[error("environment {:?} did not start: {reason}", .name.as_str())]
    RegistryNotStarted { name: EnvironmentName, reason: String },
    /// The proxy did not start: an endpoint of the cluster has no listener. Its error says which, and why.
    #[error("environment {:?} did not start: {error}", .name.as_str())]
    ProxyNotStarted {
        name: EnvironmentName,
        error: EngineStartError,
    },
}

/// The environment that a host was asked about does not run.
///
/// It is the one way in which a question about a running environment fails:
/// where it listens, what it hands over, and which rules it has armed.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = NotRunningError {
///     name: "staging-proxy".parse().expect("an environment name"),
/// };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" does not run");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("environment {:?} does not run", .name.as_str())]
pub struct NotRunningError {
    /// The name that no running environment has.
    pub name: EnvironmentName,
}

/// Why a host did not [update](crate::Host::update) a definition of the workspace.
///
/// An update that fails changed nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
/// use gaslightmq_rule::prelude::*;
/// use gaslightmq_workspace::prelude::*;
///
/// let name: PresetName = "blackhole".parse()?;
/// let error = UpdateDefinitionError::NotUpdated { error: UpdateError::NotFound { name: name.into() } };
/// assert_eq!(error.to_string(), "preset \"blackhole\" does not exist");
/// # Ok::<(), PresetNameError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UpdateDefinitionError {
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// The definition is a scenario that owns a rule with the name of a live rule of an environment that runs.
    /// Rule names are unique among all rules, so the scenario cannot own it.
    #[error("rule {:?} of the scenario was not updated: {}", .rule.as_str(), .holder.holds())]
    NameTaken { rule: RuleName, holder: RuleHolder },
    /// A live rule that is armed in the environment would not resolve with the change, so it could not follow it:
    /// the change makes its selector or its preset one that the rule cannot fire with. `reason` says what is wrong.
    #[error(
        "{name} was not updated: rule {:?}, which is armed in environment {:?}, would not resolve: {reason}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unresolved {
        name: DefinitionName,
        environment: EnvironmentName,
        rule: RuleName,
        reason: String,
    },
    /// A rule that is armed in the environment would fire an incident with the change, and the backend of that
    /// environment cannot apply it, as in front of a real cluster: the change makes the rule one that fires an
    /// incident, or gives it such a preset. Its error lists every such incident.
    #[error(
        "{name} was not updated: rule {:?}, which is armed in environment {:?}, would fire an incident there: {error}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        name: DefinitionName,
        environment: EnvironmentName,
        rule: RuleName,
        error: UnsupportedIncidents,
    },
    /// The workspace did not take the update. Its error says why, and names the definition:
    /// no definition has the name, it has another revision than the change expects, it does not fit the workspace,
    /// or a store failed.
    #[error("{error}")]
    NotUpdated { error: UpdateError },
}

/// Why a host did not [delete](crate::Host::delete) a definition of the workspace.
///
/// A delete that fails changed nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let run: RunId = "4be0643f1d98573b97cdca98a65347dd".parse()?;
/// let error = DeleteDefinitionError::OtherRun { run };
/// assert_eq!(
///     error.to_string(),
///     "the change expects a revision of another run than 4be0643f1d98573b97cdca98a65347dd, \
///      which is the run of the process"
/// );
/// # Ok::<(), RunIdError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeleteDefinitionError {
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// A live rule that is armed in the environment uses the definition, and would not resolve without it.
    /// `reason` says what is wrong with the rule then.
    #[error(
        "{name} was not deleted: rule {:?}, which is armed in environment {:?}, would not resolve: {reason}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unresolved {
        name: DefinitionName,
        environment: EnvironmentName,
        rule: RuleName,
        reason: String,
    },
    /// The workspace did not take the delete. Its error says why, and names the definition:
    /// no definition has the name, it has another revision than the change expects, other definitions use it,
    /// or a store failed.
    #[error("{error}")]
    NotDeleted { error: DeleteError },
}

/// Why a host did not [arm](crate::Host::arm) a rule in an environment.
///
/// | Variant | What is wrong |
/// |---|---|
/// | [`NotRunning`](Self::NotRunning) | No environment of that name runs. |
/// | [`StoreFailed`](Self::StoreFailed) | The workspace could not read the selectors or the presets that the rule may name. |
/// | [`WorkspaceInvalid`](Self::WorkspaceInvalid) | The selectors or the presets of the workspace do not hold together, so no rule resolves against them. |
/// | [`Unresolved`](Self::Unresolved) | The rule does not resolve against the workspace: it names a selector or a preset that does not exist, or it could never fire. |
/// | [`Unsupported`](Self::Unsupported) | The rule fires an incident, and the backend of the environment cannot apply it: incidents need a broker. |
/// | [`AlreadyArmed`](Self::AlreadyArmed) | A rule of that name is armed in the environment. |
/// | [`Changed`](Self::Changed) | The rule has another revision in the environment than the change expects. |
/// | [`OtherRun`](Self::OtherRun) | The change expects a revision of another run. |
///
/// An error that leaves a rule disarmed changes nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ArmRuleError::AlreadyArmed {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     rule: "leader-flap".parse().expect("a rule name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "rule \"leader-flap\" is armed already in environment \"staging-proxy\""
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArmRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// A store of the workspace could not be read. `reason` says which store, and what it said.
    #[error("rule {:?} is not armed: {reason}", .rule.as_str())]
    StoreFailed { rule: RuleName, reason: String },
    /// The selectors or the presets of the workspace do not hold together, as after someone edited a file.
    /// `reason` says what does not hold.
    #[error("rule {:?} is not armed, because the workspace is not valid: {reason}", .rule.as_str())]
    WorkspaceInvalid { rule: RuleName, reason: String },
    /// The rule does not resolve against the selectors and the presets of the workspace. Its error names the rule.
    #[error("{error}")]
    Unresolved { error: RuleError },
    /// The backend of the environment cannot apply an incident that the rule fires, as in front of a real cluster.
    /// Its error lists every such incident.
    #[error(
        "rule {:?} does not arm in environment {:?}: {error}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        environment: EnvironmentName,
        rule: RuleName,
        error: UnsupportedIncidents,
    },
    /// A rule of this name is armed in the environment.
    /// Arming it again would reset it, and whoever wants that disarms it first.
    #[error("rule {:?} is armed already in environment {:?}", .rule.as_str(), .environment.as_str())]
    AlreadyArmed {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The rule has another revision in the environment than the change expects: someone changed its definition
    /// or its state there since. `revision` is the one it has now.
    #[error(
        "rule {:?} changed in environment {:?} since: it has revision {revision} now",
        .rule.as_str(),
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        rule: RuleName,
        revision: Revision,
    },
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
}

/// Why a host did not [disarm](crate::Host::disarm) a rule in an environment.
///
/// A rule that was not disarmed is as it was.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = DisarmRuleError::NotArmed {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     rule: "leader-flap".parse().expect("a rule name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "rule \"leader-flap\" is not armed in environment \"staging-proxy\""
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DisarmRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No rule of this name is armed in the environment: nobody armed it, someone disarmed it,
    /// or its lifetime ended.
    #[error("rule {:?} is not armed in environment {:?}", .rule.as_str(), .environment.as_str())]
    NotArmed {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The rule has another revision in the environment than the change expects: someone changed its definition
    /// or its state there since. `revision` is the one it has now.
    #[error(
        "rule {:?} changed in environment {:?} since: it has revision {revision} now",
        .rule.as_str(),
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        rule: RuleName,
        revision: Revision,
    },
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
}

/// Why a host did not [fire a rule by hand](crate::Host::fire).
///
/// | Variant | What is wrong |
/// |---|---|
/// | [`NotRunning`](Self::NotRunning) | No environment of that name runs. |
/// | [`NotArmed`](Self::NotArmed) | No rule of that name is armed in the environment. |
/// | [`NotFired`](Self::NotFired) | The lifetime of the rule has ended, or its budget has no firing free. |
/// | [`NeedsCall`](Self::NeedsCall) | The incident of the rule takes its subject from a call, and a firing by hand has none. |
/// | [`IncidentRejected`](Self::IncidentRejected) | The backend rejected the incident, which changed nothing. |
///
/// A rule that did not fire spent nothing of its budget.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = FireRuleError::NotArmed {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     rule: "leader-flap".parse().expect("a rule name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "rule \"leader-flap\" is not armed in environment \"staging-proxy\""
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FireRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No rule of this name is armed in the environment, so it has nothing to fire.
    #[error("rule {:?} is not armed in environment {:?}", .rule.as_str(), .environment.as_str())]
    NotArmed {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The rule is armed, and fires no more: its lifetime has ended, or its budget has no firing free.
    #[error("rule {:?} fires no more in environment {:?}", .rule.as_str(), .environment.as_str())]
    NotFired {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The incident of the rule takes its subject from the call it fires on, and a firing by hand has no call.
    /// Its error names the rule.
    #[error("{error}")]
    NeedsCall { error: RuleError },
    /// The backend of the environment rejected the incident that the rule fired, which changed nothing.
    /// Its error says why, such as an incident that cannot happen in the World as it is.
    #[error("rule {:?} did not fire: {error}", .rule.as_str())]
    IncidentRejected { rule: RuleName, error: IncidentRejection },
}

/// Why a host did not [apply an incident by hand](crate::Host::apply_incident).
///
/// ```
/// use gaslightmq_backend::prelude::*;
/// use gaslightmq_host::prelude::*;
/// use gaslightmq_incident::prelude::*;
///
/// let error = ApplyIncidentError::Rejected {
///     environment: "orders-sim".parse().expect("an environment name"),
///     error: IncidentRejection::Impossible {
///         incident: IncidentKind::BrokerGoesDown,
///         reason: "the cluster has no broker 9".to_owned(),
///     },
/// };
/// assert_eq!(
///     error.to_string(),
///     "environment \"orders-sim\" did not apply the incident: broker-goes-down cannot happen: the cluster has no broker 9"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApplyIncidentError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The backend of the environment rejected the incident, which changed nothing. Its error says why: the incident
    /// cannot happen in the World as it is, or the backend cannot apply it, as in front of a real cluster.
    #[error("environment {:?} did not apply the incident: {error}", .environment.as_str())]
    Rejected {
        environment: EnvironmentName,
        error: IncidentRejection,
    },
}

/// Why a host did not read the World of an environment, or did not change its clock.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = WorldError::NoBroker { environment: "staging-proxy".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" has no broker: a real cluster holds its own truth");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorldError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment stands in front of a real cluster, which has no World and no clock to change.
    #[error("environment {:?} has no broker: a real cluster holds its own truth", .environment.as_str())]
    NoBroker { environment: EnvironmentName },
    /// The broker of the environment failed, and its World went with it. The environment answers no call any more.
    #[error("the broker of environment {:?} stopped", .environment.as_str())]
    BrokerStopped { environment: EnvironmentName },
}

/// Why a host did not [save the World](crate::Host::save_world) of an environment as a world of the workspace.
/// It wrote nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = WorldSaveError::ReadOnly { world: "orders-after-the-outage".parse().expect("a world name") };
/// assert_eq!(
///     error.to_string(),
///     "world \"orders-after-the-outage\" was not saved, because the workspace is read-only",
/// );
/// ```
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorldSaveError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment stands in front of a real cluster, which has no World.
    #[error("environment {:?} has no broker: a real cluster holds its own truth", .environment.as_str())]
    NoBroker { environment: EnvironmentName },
    /// The broker of the environment failed, and its World went with it.
    #[error("the broker of environment {:?} stopped", .environment.as_str())]
    BrokerStopped { environment: EnvironmentName },
    /// The workspace is read-only: it takes no change.
    #[error("world {:?} was not saved, because the workspace is read-only", .world.as_str())]
    ReadOnly { world: gaslightmq_world::WorldName },
    /// The workspace did not take the world. Its error says why: a world has the name, the world does not read as
    /// the start of a World any more, a file is where it would go, or the store failed.
    #[error("the World was not saved: {error}")]
    NotCreated { error: CreateError },
}

/// Why a host did not [seed a world](crate::Host::seed_world) of the workspace from a recording. It wrote nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = WorldSeedError::NoRecording {
///     recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("a recording ID"),
/// };
/// assert_eq!(error.to_string(), "no recording staging-proxy.2026-11-21T14-02-11.527Z is there");
/// ```
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorldSeedError {
    /// The storage of the process has no recording with that ID.
    #[error("no recording {recording} is there")]
    NoRecording { recording: RecordingId },
    /// The recording gave no seed: this build cannot read it, the storage did not hand it out, or the readers of
    /// the process hold as much memory as they may. `reason` says which.
    #[error("recording {recording} gave no world: {reason}")]
    RecordingNotRead { recording: RecordingId, reason: String },
    /// The workspace is read-only: it takes no change.
    #[error("world {:?} was not seeded, because the workspace is read-only", .world.as_str())]
    ReadOnly { world: gaslightmq_world::WorldName },
    /// The workspace did not take the world. Its error says why: a world has the name, a file is where it would
    /// go, or the store failed.
    #[error("the world was not seeded: {error}")]
    NotCreated { error: CreateError },
}

/// Why a host did not [preview the records](crate::Host::preview_records) of a partition of a World.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = PreviewRecordsError::UnknownPartition {
///     environment: "orders-sim".parse().expect("an environment name"),
///     partition: "orders.eu/9".parse().expect("a topic partition"),
/// };
/// assert_eq!(error.to_string(), "the World of environment \"orders-sim\" has no partition orders.eu/9");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PreviewRecordsError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment stands in front of a real cluster, which has no World.
    #[error("environment {:?} has no broker: a real cluster holds its own truth", .environment.as_str())]
    NoBroker { environment: EnvironmentName },
    /// The broker of the environment failed, and its World went with it. The environment answers no call any more.
    #[error("the broker of environment {:?} stopped", .environment.as_str())]
    BrokerStopped { environment: EnvironmentName },
    /// The World has no such topic, or the topic has no such partition.
    #[error("the World of environment {:?} has no partition {partition}", .environment.as_str())]
    UnknownPartition {
        environment: EnvironmentName,
        partition: TopicPartition,
    },
}

/// Why a host could not [read a sentence](crate::Host::read_sentence).
///
/// A sentence that means nothing is no error: what it could not read is part of the sentence.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ReadSentenceError::StoreFailed {
///     reason: "the preset store could not be read: disk full".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the names of the workspace could not be read: the preset store could not be read: disk full"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadSentenceError {
    /// No environment of this name runs, so no traffic says which names a sentence may use.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// A store of the workspace could not be read, so the host does not know the names a sentence may use.
    /// `reason` says which store, and what it said.
    #[error("the names of the workspace could not be read: {reason}")]
    StoreFailed { reason: String },
}

/// Why a host did not list the [rules of an environment](crate::Host::rules_of).
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = EnvironmentRulesError::StoreFailed {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     reason: "the rule store could not be read: disk full".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the rules of environment \"staging-proxy\" were not read: the rule store could not be read: disk full"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvironmentRulesError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The store of the rules of the workspace could not be read. `reason` says what it said.
    #[error("the rules of environment {:?} were not read: {reason}", .environment.as_str())]
    StoreFailed {
        environment: EnvironmentName,
        reason: String,
    },
}

/// Why a host did not [add a live rule](crate::Host::create_live_rule) to an environment,
/// disarmed or [armed](crate::Host::create_live_rule_armed).
///
/// A rule that was not added changed nothing: it is not armed either.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CreateLiveRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// Another rule has the name, and `holder` says which: a rule of the workspace when it is `None`,
    /// a live rule of the environment or a rule of that name that is armed there, or a rule that a scenario owns.
    /// Rule names are unique among all rules, so the new one cannot have it.
    #[error("{}", live_rule_taken(.environment, .rule, .holder.as_ref()))]
    NameTaken {
        environment: EnvironmentName,
        rule: RuleName,
        holder: Option<RuleHolder>,
    },
    /// A store of the workspace could not be read. `reason` says which store, and what it said.
    #[error("rule {:?} was not added: {reason}", .rule.as_str())]
    StoreFailed { rule: RuleName, reason: String },
    /// The selectors or the presets of the workspace do not hold together, so no rule resolves against them.
    #[error("rule {:?} was not added, because the workspace is not valid: {reason}", .rule.as_str())]
    WorkspaceInvalid { rule: RuleName, reason: String },
    /// The rule does not resolve against the workspace. Its error names the rule.
    #[error("{error}")]
    Unresolved { error: RuleError },
    /// The rule was to be armed, and the backend of the environment cannot apply an incident that it fires, as in
    /// front of a real cluster. Its error lists every such incident. A rule that is added disarmed is added.
    #[error(
        "rule {:?} does not arm in environment {:?}: {error}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        environment: EnvironmentName,
        rule: RuleName,
        error: UnsupportedIncidents,
    },
}

/// Why a host did not [replace a live rule](crate::Host::update_live_rule) of an environment.
///
/// A rule that was not replaced changed nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UpdateLiveRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No live rule of the environment has the name. A rule of the workspace changes in the workspace.
    #[error("environment {:?} has no live rule {:?}", .environment.as_str(), .rule.as_str())]
    NotFound {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// A store of the workspace could not be read. `reason` says which store, and what it said.
    #[error("rule {:?} was not replaced: {reason}", .rule.as_str())]
    StoreFailed { rule: RuleName, reason: String },
    /// The selectors or the presets of the workspace do not hold together, so no rule resolves against them.
    #[error("rule {:?} was not replaced, because the workspace is not valid: {reason}", .rule.as_str())]
    WorkspaceInvalid { rule: RuleName, reason: String },
    /// The rule does not resolve against the workspace. Its error names the rule.
    #[error("{error}")]
    Unresolved { error: RuleError },
    /// The live rule is armed, and the backend of the environment cannot apply an incident that the rule would fire
    /// from now on, as in front of a real cluster. Its error lists every such incident.
    #[error(
        "rule {:?} does not stay armed in environment {:?}: {error}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        environment: EnvironmentName,
        rule: RuleName,
        error: UnsupportedIncidents,
    },
    /// The live rule has another revision than the change expects: someone changed its definition or its state
    /// since. `revision` is the one it has now.
    #[error(
        "rule {:?} changed in environment {:?} since: it has revision {revision} now",
        .rule.as_str(),
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        rule: RuleName,
        revision: Revision,
    },
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
}

/// Why a host did not [remove a live rule](crate::Host::delete_live_rule) from an environment.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeleteLiveRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No live rule of the environment has the name. A rule of the workspace is deleted in the workspace.
    #[error("environment {:?} has no live rule {:?}", .environment.as_str(), .rule.as_str())]
    NotFound {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The live rule has another revision than the change expects: someone changed its definition or its state
    /// since. `revision` is the one it has now.
    #[error(
        "rule {:?} changed in environment {:?} since: it has revision {revision} now",
        .rule.as_str(),
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        rule: RuleName,
        revision: Revision,
    },
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
}

/// Why a host did not [keep a live rule](crate::Host::keep) in the workspace.
///
/// A keep that failed changed nothing: the live rule is still there.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeepRuleError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No live rule of the environment has the name.
    #[error("environment {:?} has no live rule {:?}", .environment.as_str(), .rule.as_str())]
    NotFound {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// Another rule has the name: a live rule of another environment that runs, or a rule that a scenario owns.
    /// A rule of the workspace is in every environment, so it never stands next to a live rule of its name,
    /// and rule names are unique among all rules.
    #[error("rule {:?} was not kept: {}", .rule.as_str(), .holder.holds())]
    NameTaken { rule: RuleName, holder: RuleHolder },
    /// The workspace did not take the rule. Its error says why: a rule of the workspace has the name,
    /// the rule does not fit the workspace, or a store failed.
    #[error("rule {:?} was not kept: {error}", .rule.as_str())]
    NotKept { rule: RuleName, error: CreateError },
    /// The live rule has another revision than the change expects: someone changed its definition or its state
    /// since. `revision` is the one it has now.
    #[error(
        "rule {:?} changed in environment {:?} since: it has revision {revision} now",
        .rule.as_str(),
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        rule: RuleName,
        revision: Revision,
    },
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
}

/// What holds a rule of a name outside the workspace, so that no other rule can have that name.
///
/// Rule names are unique among all rules: those of the workspace, the live rules of every environment that runs,
/// and the rules that scenarios own.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let holder = RuleHolder::Scenario("leader-election".parse().expect("a scenario name"));
/// assert_eq!(holder.holds(), "scenario \"leader-election\" owns a rule of that name");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleHolder {
    /// A live rule of this environment has the name.
    Environment(EnvironmentName),
    /// A rule that this scenario of the workspace owns has the name.
    Scenario(ScenarioName),
}

impl RuleHolder {
    /// What the holder holds, as a sentence: `environment "canary-proxy" has a live rule of that name`.
    pub fn holds(&self) -> String {
        match self {
            RuleHolder::Environment(environment) => {
                format!("environment {:?} has a live rule of that name", environment.as_str())
            }
            RuleHolder::Scenario(scenario) => format!("scenario {:?} owns a rule of that name", scenario.as_str()),
        }
    }
}

/// The message of a live rule whose name is taken: by the workspace, by the environment, or by a scenario.
fn live_rule_taken(environment: &EnvironmentName, rule: &RuleName, holder: Option<&RuleHolder>) -> String {
    let not_added = format!(
        "rule {:?} was not added to environment {:?}",
        rule.as_str(),
        environment.as_str()
    );
    match holder {
        None => format!("{not_added}: the workspace has a rule of that name"),
        Some(RuleHolder::Environment(_)) => {
            format!(
                "environment {:?} has a rule {:?} already",
                environment.as_str(),
                rule.as_str()
            )
        }
        Some(scenario @ RuleHolder::Scenario(_)) => format!("{not_added}: {}", scenario.holds()),
    }
}

/// Why a host did not [create](crate::Host::create) a definition in the workspace.
///
/// A create that failed changed nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = CreateDefinitionError::NameTaken {
///     rule: "slow-order-producers".parse().expect("a rule name"),
///     holder: RuleHolder::Environment("orders-sim".parse().expect("an environment name")),
/// };
/// assert_eq!(
///     error.to_string(),
///     "rule \"slow-order-producers\" was not created: environment \"orders-sim\" has a live rule of that name",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CreateDefinitionError {
    /// Another rule has the name of the rule: a live rule of an environment that runs, or a rule that a scenario
    /// owns. A rule of the workspace is in every environment, so it never stands next to a live rule of its name,
    /// and rule names are unique among all rules.
    #[error("rule {:?} was not created: {}", .rule.as_str(), .holder.holds())]
    NameTaken { rule: RuleName, holder: RuleHolder },
    /// The workspace did not take the definition. Its error says why.
    #[error("{error}")]
    NotCreated { error: CreateError },
}

/// Why a host did not [reload](crate::Host::reload) the workspace.
///
/// A reload that failed changed nothing: the workspace holds what it held, and every armed rule stays as it is.
///
/// | Variant | What to do about it |
/// |---|---|
/// | [`NameTaken`](Self::NameTaken) | Delete or rename the live rule first, or give the rule of the files another name. |
/// | [`Unresolved`](Self::Unresolved) | Disarm or delete the live rule first, or bring back in the files what it refers to. |
/// | [`Unsupported`](Self::Unsupported) | Disarm the rule in that environment first, or take the incident out of the files. |
/// | [`Unsaved`](Self::Unsaved) | Save first, or reload again and let go of what nobody saved. |
/// | [`NotReloaded`](Self::NotReloaded) | Fix the files: its `error` says every one that does not read, or every definition that does not fit. |
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ReloadWorkspaceError::NameTaken {
///     rule: "slow-order-producers".parse().expect("a rule name"),
///     environment: "orders-sim".parse().expect("an environment name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the workspace was not reloaded: the files hold a rule \"slow-order-producers\", \
///      and environment \"orders-sim\" has a live rule of that name",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReloadWorkspaceError {
    /// The files hold a rule, of the workspace or of a scenario, with the name of a live rule of this environment.
    /// A rule of the workspace is in every environment, so it never stands next to a live rule of its name.
    #[error(
        "the workspace was not reloaded: the files hold a rule {:?}, and environment {:?} has a live rule of that name",
        .rule.as_str(),
        .environment.as_str()
    )]
    NameTaken {
        rule: RuleName,
        environment: EnvironmentName,
    },
    /// A rule that is armed in the environment would not resolve against what the files hold,
    /// so it could not follow the reload: a live rule whose selector or preset the files no longer have.
    /// `reason` says what is wrong with it.
    #[error(
        "the workspace was not reloaded: rule {:?}, which is armed in environment {:?}, would not resolve: {reason}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unresolved {
        environment: EnvironmentName,
        rule: RuleName,
        reason: String,
    },
    /// A rule that is armed in the environment would fire an incident with what the files hold, and the backend of
    /// that environment cannot apply it, as in front of a real cluster. Its error lists every such incident.
    #[error(
        "the workspace was not reloaded: rule {:?}, which is armed in environment {:?}, would fire an incident \
         there: {error}",
        .rule.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        environment: EnvironmentName,
        rule: RuleName,
        error: UnsupportedIncidents,
    },
    /// The workspace writes on save, and holds changes of these definitions that nobody saved.
    /// A reload takes what the files hold, so it would let go of them. There is at least one.
    #[error("the workspace was not reloaded: {} changed, and nobody saved it", names(.definitions))]
    Unsaved { definitions: Vec<DefinitionName> },
    /// The workspace did not take the reload. Its error says why: a store could not read again,
    /// or what the files hold does not fit together.
    #[error("{error}")]
    NotReloaded { error: ReloadError },
}

/// The definitions as a sentence lists them: `a`, `a and b`, or `a, b and c`.
fn names(definitions: &[DefinitionName]) -> String {
    let names: Vec<String> = definitions.iter().map(ToString::to_string).collect();
    match names.as_slice() {
        [] => String::new(),
        [only] => only.clone(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

/// Why a host did not act on what someone did at a pad: see [`send_intent`](crate::Host::send_intent).
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = IntentError::UnknownLayout { layout: "order-desk".parse().expect("a layout name") };
/// assert_eq!(error.to_string(), "layout \"order-desk\" does not exist");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IntentError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The pad belongs to a layout that the workspace does not have.
    #[error("layout {:?} does not exist", .layout.as_str())]
    UnknownLayout { layout: LayoutName },
    /// A store of the workspace could not be read. `reason` says which store, and what it said.
    #[error("the intent was not acted on: {reason}")]
    StoreFailed { reason: String },
    /// The host cannot act on the intent: the pad lies outside its layout, its rule cannot be made or armed,
    /// it has no rule to turn, the turn cannot change the rule, or the presence that holds the pad is not open.
    /// `reason` says which.
    #[error("the intent was refused: {reason}")]
    Refused { reason: String },
}

/// Why a host did not [close a session](crate::Host::close_session) of an environment.
///
/// ```
/// use gaslightmq_field::prelude::*;
/// use gaslightmq_host::prelude::*;
///
/// let error = CloseSessionError::NotOpen {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     connection: ConnectionNumber::new(7),
/// };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" has no open session on connection #7");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CloseSessionError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No session of the environment is open on the connection: it closed already, or it never opened.
    #[error("environment {:?} has no open session on connection {connection}", .environment.as_str())]
    NotOpen {
        environment: EnvironmentName,
        connection: ConnectionNumber,
    },
}

/// Why a host did not [start a recording](crate::Host::start_recording) of an environment.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = RecordingStartError::AlreadyRecording {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("a recording ID"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "environment \"staging-proxy\" records already, into staging-proxy.2026-11-21T14-02-11.527Z"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordingStartError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment records already. It writes one recording at a time, so whoever wants another stops it.
    #[error("environment {:?} records already, into {recording}", .environment.as_str())]
    AlreadyRecording {
        environment: EnvironmentName,
        recording: RecordingId,
    },
    /// The storage did not keep the recording, or its recorder did not start. `reason` says what stood in the way.
    #[error("environment {:?} did not start a recording: {reason}", .environment.as_str())]
    StorageFailed {
        environment: EnvironmentName,
        reason: String,
    },
}

/// Why a host did not [stop a recording](crate::Host::stop_recording) of an environment in order.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = RecordingStopError::NotRecording { environment: "staging-proxy".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" records nothing");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordingStopError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment records nothing: nobody started a recording, someone stopped it, or it stopped by itself.
    #[error("environment {:?} records nothing", .environment.as_str())]
    NotRecording { environment: EnvironmentName },
    /// The recording stopped, and its recorder could not write what waited, or its end.
    /// It holds what its last commit covers, and opens as a recording that was cut short.
    #[error("recording {recording} stopped without its end: {reason}")]
    CutShort { recording: RecordingId, reason: String },
}

/// Why a host did not [query a recording](crate::Host::query_recording), or did not give its
/// [index](crate::Host::recording_index).
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = RecordingQueryError::NotFound { recording: "staging-proxy.2026-11-21T14-02-11.527Z".parse().expect("an ID") };
/// assert_eq!(error.to_string(), "no recording staging-proxy.2026-11-21T14-02-11.527Z is there");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordingQueryError {
    /// The storage has no recording with that ID.
    #[error("no recording {recording} is there")]
    NotFound { recording: RecordingId },
    /// What is there is no recording that this build reads: a later version wrote it, or it is no recording.
    /// It will not open, however often someone asks.
    #[error("recording {recording} does not open: {reason}")]
    Unreadable { recording: RecordingId, reason: String },
    /// The storage did not answer, and the recording can be read again.
    #[error("recording {recording} was not read: {reason}")]
    StorageUnavailable { recording: RecordingId, reason: String },
    /// The readers of the process hold as much memory as a budget allows, so the reading was refused, and nothing
    /// waited. Whoever asked asks again a moment later. `reason` names the budget, and the property that sets it.
    #[error("recording {recording} was not read, because the engine is busy reading: {reason}")]
    Busy { recording: RecordingId, reason: String },
    /// The store of the selectors could not be read. `reason` says what it said.
    #[error("the recording was not read: {reason}")]
    StoreFailed { reason: String },
    /// The selector does not resolve against the selectors of the workspace and the draft: it names one that does not
    /// exist, or the selectors include each other in a circle. Its error says which.
    #[error("{error}")]
    Unresolved { error: SelectorSetError },
}

impl RecordingQueryError {
    /// What a reading of the storage said, in the words of the host.
    pub(crate) fn from_reading(error: QueryRecordingError) -> Self {
        match error {
            QueryRecordingError::NotFound { recording } => Self::NotFound { recording },
            QueryRecordingError::Unreadable { recording, reason } => Self::Unreadable { recording, reason },
            QueryRecordingError::StorageUnavailable { recording, reason } => {
                Self::StorageUnavailable { recording, reason }
            }
            QueryRecordingError::Busy { recording, reason } => Self::Busy { recording, reason },
        }
    }
}

/// Why a host did not [follow the calls](crate::Host::follow_calls) of an environment.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = FollowCallsError::NotRunning { environment: "staging-proxy".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" does not run");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FollowCallsError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The store of the selectors could not be read. `reason` says what it said.
    #[error("the calls were not followed: {reason}")]
    StoreFailed { reason: String },
    /// The selector does not resolve against the selectors of the workspace: it names one that does not exist,
    /// or the selectors include each other in a circle. Its error says which.
    #[error("{error}")]
    Unresolved { error: SelectorSetError },
}

/// Why a host did not [activate](crate::Host::activate_scenario) a scenario in an environment.
///
/// | Variant | What is wrong |
/// |---|---|
/// | [`OtherRun`](Self::OtherRun) | The change expects a revision of another run. |
/// | [`NotRunning`](Self::NotRunning) | No environment of that name runs. |
/// | [`NotFound`](Self::NotFound) | The workspace has no scenario of that name. |
/// | [`StoreFailed`](Self::StoreFailed) | A store of the workspace could not be read. |
/// | [`DoesNotFit`](Self::DoesNotFit) | The scenario does not resolve against the workspace. |
/// | [`Changed`](Self::Changed) | The scenario of the environment has another revision than the change expects. |
/// | [`AlreadyActive`](Self::AlreadyActive) | A scenario is active in the environment. |
/// | [`Unsupported`](Self::Unsupported) | The backend of the environment cannot apply an incident that the scenario fires. |
///
/// An activation that fails changed nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ScenarioActivationError::AlreadyActive {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     scenario: "leader-election".parse().expect("a scenario name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "environment \"staging-proxy\" runs scenario \"leader-election\" already"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScenarioActivationError {
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The workspace has no scenario of this name.
    #[error("scenario {:?} does not exist", .scenario.as_str())]
    NotFound { scenario: ScenarioName },
    /// A store of the workspace could not be read. `reason` says which store, and what it said.
    #[error("scenario {:?} is not activated: {reason}", .scenario.as_str())]
    StoreFailed { scenario: ScenarioName, reason: String },
    /// The scenario does not resolve against the workspace: a rule that it names is not there, a rule or the
    /// selector of a step does not resolve, or the selectors and the presets do not hold together.
    /// `reason` says what is wrong.
    #[error("scenario {:?} does not fit the workspace: {reason}", .scenario.as_str())]
    DoesNotFit { scenario: ScenarioName, reason: String },
    /// The scenario of the environment has another revision than the change expects: someone activated,
    /// deactivated or advanced it since. `revision` is the one it has now.
    #[error(
        "the scenario of environment {:?} changed since: it has revision {revision} now",
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        revision: Revision,
    },
    /// A scenario is active in the environment, and at most one is. Whoever wants another deactivates it first.
    #[error(
        "environment {:?} runs scenario {:?} already",
        .environment.as_str(),
        .scenario.as_str()
    )]
    AlreadyActive {
        environment: EnvironmentName,
        scenario: ScenarioName,
    },
    /// The backend of the environment cannot apply an incident that the rules of the scenario fire.
    /// Its error lists every such incident.
    #[error(
        "scenario {:?} does not run in environment {:?}: {error}",
        .scenario.as_str(),
        .environment.as_str()
    )]
    Unsupported {
        environment: EnvironmentName,
        scenario: ScenarioName,
        error: UnsupportedIncidents,
    },
}

/// Why a host did not [deactivate](crate::Host::deactivate_scenario) the scenario of an environment.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ScenarioDeactivationError::NotActive { environment: "staging-proxy".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"staging-proxy\" runs no scenario");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScenarioDeactivationError {
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The scenario of the environment has another revision than the change expects. `revision` is the one it has now.
    #[error(
        "the scenario of environment {:?} changed since: it has revision {revision} now",
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        revision: Revision,
    },
    /// No scenario is active in the environment.
    #[error("environment {:?} runs no scenario", .environment.as_str())]
    NotActive { environment: EnvironmentName },
}

/// Why a host did not [advance](crate::Host::step_scenario) the scenario of an environment to its next step.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = ScenarioStepError::NoStep {
///     environment: "staging-proxy".parse().expect("an environment name"),
///     scenario: "steady-jitter".parse().expect("a scenario name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "scenario \"steady-jitter\" runs no step in environment \"staging-proxy\" that could end"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScenarioStepError {
    /// The change expects a revision of another run than the run of the host, which is `run`.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The scenario of the environment has another revision than the change expects: someone, or the condition of
    /// the step, advanced it since. `revision` is the one it has now.
    #[error(
        "the scenario of environment {:?} changed since: it has revision {revision} now",
        .environment.as_str()
    )]
    Changed {
        environment: EnvironmentName,
        revision: Revision,
    },
    /// No scenario is active in the environment.
    #[error("environment {:?} runs no scenario", .environment.as_str())]
    NotActive { environment: EnvironmentName },
    /// The scenario runs no step: it is no Sequence, or it ran its last step already.
    #[error(
        "scenario {:?} runs no step in environment {:?} that could end",
        .scenario.as_str(),
        .environment.as_str()
    )]
    NoStep {
        environment: EnvironmentName,
        scenario: ScenarioName,
    },
}

/// Why a host did not [start a capture](crate::Host::start_capture) of an environment.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = CaptureStartError::AlreadyCapturing { environment: "orders-sim".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"orders-sim\" captures already");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CaptureStartError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment captures already. It runs one capture at a time, so whoever wants another stops this one.
    #[error("environment {:?} captures already", .environment.as_str())]
    AlreadyCapturing { environment: EnvironmentName },
}

/// Why a host did not [stop a capture](crate::Host::stop_capture) of an environment.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = CaptureStopError::NotCapturing { environment: "orders-sim".parse().expect("an environment name") };
/// assert_eq!(error.to_string(), "environment \"orders-sim\" captures nothing");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CaptureStopError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// The environment captures nothing: nobody started a capture, or someone stopped it.
    #[error("environment {:?} captures nothing", .environment.as_str())]
    NotCapturing { environment: EnvironmentName },
}

/// Why a host did not [save a capture](crate::Host::save_capture) of an environment as a scenario.
///
/// The save checks the name of the scenario before it keeps a rule. A live rule that it kept before it failed in
/// another way stays a rule of the workspace.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = CaptureSaveError::RuleChanged {
///     environment: "orders-sim".parse().expect("an environment name"),
///     rule: "slow-produce".parse().expect("a rule name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "live rule \"slow-produce\" of environment \"orders-sim\" changed since the capture armed it",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CaptureSaveError {
    /// No environment of this name runs.
    #[error("environment {:?} does not run", .environment.as_str())]
    NotRunning { environment: EnvironmentName },
    /// No capture of the environment stopped since it started, or since a capture started again.
    #[error("environment {:?} holds no capture to save", .environment.as_str())]
    NothingCaptured { environment: EnvironmentName },
    /// A live rule that the capture armed changed since, or went: the workspace would not get the rule that the
    /// capture armed. Whoever wants the capture saved turns the rule back, or deletes it, and saves again.
    #[error(
        "live rule {:?} of environment {:?} changed since the capture armed it",
        .rule.as_str(),
        .environment.as_str()
    )]
    RuleChanged {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// Another rule has the name of a rule of the capture: a live rule of another environment that runs, or a rule
    /// that a scenario owns.
    #[error("rule {:?} was not saved: {}", .rule.as_str(), .holder.holds())]
    NameTaken { rule: RuleName, holder: RuleHolder },
    /// The workspace did not take the scenario, or a rule of the capture. Its error says why: the workspace has a
    /// definition of the name, it does not fit, or a store failed.
    #[error("the capture was not saved: {error}")]
    NotCreated { error: CreateError },
}
