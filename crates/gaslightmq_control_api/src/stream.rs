//! The live stream: what the control plane sends while a client is connected, and what the client follows.

use gaslightmq_call::Call;
use gaslightmq_environment::EnvironmentName;
use gaslightmq_field::{ClientSoftware, ConnectionNumber};
use gaslightmq_journal::{JournalEntry, RecordingId, RecordingStopCause};
use gaslightmq_rule::RuleName;
use gaslightmq_selector::SelectorRef;
use gaslightmq_surface::PresenceId;
use serde::{Deserialize, Serialize};

use crate::{
    AnyDefinition, BackendStatus, DefinitionRef, Definitions, Revision, RuleStatus, RunId, ScenarioStatus,
    SessionCloser, SessionIdentity, SessionStatus, Stats, WorkspaceStatus,
};

/// One message of the live stream, from the control plane to a client.
///
/// The first message is [`Present`](Self::Present): the presence of the client.
/// The [`Snapshot`](Self::Snapshot) comes next: the whole state of the process.
/// Every message after it is one change to that state, or one call.
/// A message about something live names its environment.
/// A client that applies every change to the snapshot holds what the process holds.
///
/// Whatever has a [`Revision`] comes with it: a definition, a rule in an environment, and the scenario of an
/// environment.
/// A message is a state, and the later revision is the newer state: a client that already holds a later revision
/// of a thing, from the answer to its own change, drops a message that brings an earlier one.
/// A snapshot that names another [run](ProcessState::run) is another process, and the client drops what it held.
///
/// With `serde`, a message is a map whose `message` key says which one it is:
/// `{ "message": "environment-started", "environment": "orders-sim" }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "message", rename_all = "kebab-case", deny_unknown_fields)]
pub enum StreamMessage {
    /// The presence of the client of this stream, which comes first, and once.
    ///
    /// A client that is there is a presence. A stream that asks for none opens a new one, and a client that comes
    /// back asks for the one it had: the control plane keeps a presence whose stream ended for a grace period.
    /// The stream goes on as that presence when the control plane still holds it, and its holds stay.
    /// A stream that gets another presence than it asked for knows that the one it had ended, with its holds.
    /// A request of the client [names](crate::RequestSource::presence) its presence.
    /// Only the client whose presence it is gets this message.
    Present { presence: PresenceId },
    /// The whole state, sent when a client connects.
    Snapshot(ProcessState),
    /// A call that ended, which the client's [subscription](Subscription) follows.
    /// The engine blanks every credential of the call.
    Call { environment: EnvironmentName, call: Call },
    /// What the environment counted so far, at a fixed interval.
    Stats { environment: EnvironmentName, stats: Stats },
    /// A rule of the environment changed its state, or a live rule changed its definition, or someone made it.
    RuleChanged {
        environment: EnvironmentName,
        rule: RuleStatus,
    },
    /// A live rule left the environment: someone deleted it, or kept it as a rule of the workspace.
    RuleRemoved {
        environment: EnvironmentName,
        rule: RuleName,
    },
    /// The scenario of the environment changed: someone activated or deactivated it, or it advanced a step, by itself
    /// or because someone advanced it. It holds the scenario as it is now, with its revision.
    ScenarioChanged {
        environment: EnvironmentName,
        scenario: ScenarioStatus,
    },
    /// Someone created or updated a definition of the workspace, through the control plane or with a
    /// [reload](crate::ReloadWorkspace). `revision` is the one it has from here on, and `loses-comment` says whether
    /// a write of it would lose a comment of its file: a message that leaves it out loses nothing.
    DefinitionChanged {
        definition: AnyDefinition,
        revision: Revision,
        #[serde(rename = "loses-comment", default, skip_serializing_if = "std::ops::Not::not")]
        loses_comment: bool,
    },
    /// Someone deleted a definition of the workspace, through the control plane or with a
    /// [reload](crate::ReloadWorkspace).
    DefinitionDeleted { name: DefinitionRef },
    /// A client connected.
    SessionOpened {
        environment: EnvironmentName,
        session: SessionStatus,
    },
    /// The first request of a session said who its client is.
    SessionIdentified {
        environment: EnvironmentName,
        connection: ConnectionNumber,
        identity: SessionIdentity,
    },
    /// An `ApiVersions` request after the first request named the client software of a session.
    SessionSoftwareNamed {
        environment: EnvironmentName,
        connection: ConnectionNumber,
        software: ClientSoftware,
    },
    /// A session ended.
    SessionClosed {
        environment: EnvironmentName,
        connection: ConnectionNumber,
        by: SessionCloser,
    },
    /// Something changed in the environment, and this is its entry in the journal of the environment:
    /// what changed, when, the revision that the change left, and the surface and the cause that it came from.
    /// A change of a definition comes once for every environment that runs.
    ///
    /// The entries of one environment come in the order of their IDs. The snapshot holds no journal:
    /// a client reads the entries before with [`QueryJournal`](crate::QueryJournal).
    JournalEntry {
        environment: EnvironmentName,
        entry: JournalEntry,
    },
    /// A recording of the environment began.
    RecordingStarted {
        environment: EnvironmentName,
        recording: RecordingId,
    },
    /// A recording of the environment ended. `why` says why it stopped by itself: the recorder fell behind, or it
    /// could not write. A message that leaves it out says that someone stopped the recording, or its environment.
    RecordingStopped {
        environment: EnvironmentName,
        recording: RecordingId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        why: Option<RecordingStopCause>,
    },
    /// Something changed in the cluster of the environment that is no offset: an incident, a topic, the partitions of
    /// a topic, a leader, the state of a broker, the members of a group, or the clock. It holds no state: a client
    /// that shows the World asks for it with [`GetWorld`](crate::GetWorld), and for the brokers with
    /// [`GetBackend`](crate::GetBackend). Several changes in a row can come as one message.
    WorldChanged { environment: EnvironmentName },
    /// An environment came up, with what is live in it.
    EnvironmentStarted { environment: RunningEnvironment },
    /// An environment went down, and everything live in it with it.
    EnvironmentStopped { environment: EnvironmentName },
    /// The workspace as a whole is what this says now: someone changed a definition of a workspace that writes on
    /// save, saved it, or reloaded it.
    WorkspaceChanged { workspace: WorkspaceStatus },
    /// The definitions of the workspace do not fit each other, or a file did not read.
    /// The workspace keeps the last definitions that did. `reason` says what is wrong.
    WorkspaceInvalid { reason: String },
    /// The last [subscription](Subscription) of this client is in force: from this message on, the client gets every
    /// call that it names, and none before. A subscription to [nothing](Subscription::Nothing) gets one too.
    /// Only the client whose subscription it is gets this message.
    Following { subscription: Subscription },
    /// The last [subscription](Subscription) of this client cannot be followed, and the client follows no calls.
    /// `reason` says what was wrong: the environment does not run, the selector does not exist,
    /// or the client sent no subscription. Only the client whose subscription it was gets this message.
    SubscriptionRefused { reason: String },
}

/// The whole state of a process, which a client gets when it connects.
///
/// It names the run of the process. Every revision in it, and in every message and answer after it, means something
/// in that run, and in no other.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessState {
    /// The run of the process: this life of it, from its start to its stop.
    pub run: RunId,
    /// Every definition of the workspace, which every environment shares, each with its revision.
    pub definitions: Definitions,
    /// The workspace as a whole: when it writes its changes, whether it takes any, and what nobody saved yet.
    pub workspace: WorkspaceStatus,
    /// Every environment that runs, with what is live in it.
    pub environments: Vec<RunningEnvironment>,
}

/// An environment that runs, with what is live in it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunningEnvironment {
    /// The name of the environment. Its definition is one of the [definitions](ProcessState::definitions).
    pub environment: EnvironmentName,
    /// The backend of the environment.
    pub backend: BackendStatus,
    /// The rules of the environment with their state and their revision there: the rules of the workspace,
    /// and the live rules.
    pub rules: Vec<RuleStatus>,
    /// The sessions that are open.
    pub sessions: Vec<SessionStatus>,
    /// The scenario of the environment: the active one, and its revision.
    pub scenario: ScenarioStatus,
    /// The recording that the environment writes, when it writes one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recording: Option<RecordingId>,
    /// Whether a [capture](crate::StartCapture) of the environment runs. A client learns of its start and its stop
    /// from the entries `capture-started` and `capture-stopped` of the journal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub capturing: bool,
}

/// Which calls a client of the live stream follows, from a client to the control plane.
///
/// A client follows the calls of one environment that one selector matches, or no calls.
/// It follows none until it says otherwise, and each subscription replaces the one before it.
/// Every other message reaches every client.
///
/// With `serde`, a subscription is a map whose `follow` key says which one it is:
/// `{ "follow": "calls", "environment": "orders-sim", "selector": "order-producers" }` or `{ "follow": "nothing" }`.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::selector::{Conditions, SelectorRef};
///
/// // Every call of the environment: a selector without conditions matches every call.
/// let every_call = Subscription::Calls {
///     environment: "orders-sim".parse().expect("an environment name"),
///     selector: SelectorRef::Inline(Conditions::new()),
/// };
/// assert_ne!(every_call, Subscription::Nothing);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "follow", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Subscription {
    /// The calls of the environment that the selector matches: a selector of the workspace by its name,
    /// or conditions of the client's own.
    Calls {
        environment: EnvironmentName,
        selector: SelectorRef,
    },
    /// No calls.
    Nothing,
}
