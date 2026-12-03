//! What a client asks of the control plane, one operation at a time, and the one type that carries any of them.

use std::fmt::Debug;

use gaslightmq_rule::{Preset, Rule};
use gaslightmq_scenario::Scenario;
use gaslightmq_selector::Selector;
use gaslightmq_surface::PadLayout;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::{
    ActivateScenario, ApplyIncident, ArmRule, CheckHealth, CloseSession, CreateDefinition, CreateLiveRule,
    DeactivateScenario, DeleteDefinition, DeleteLiveRule, DisarmRule, FireRule, GetBackend, GetDefinition,
    GetEnvironment, GetRecordingIndex, GetWorld, KeepRule, ListClients, ListDefinitions, ListEnvironmentRules,
    ListEnvironments, ListRecordings, ListSessions, ListWorlds, OpenRecording, ParseSentence, PreviewRecords,
    QueryJournal, QueryRecording, ReloadWorkspace, SaveCapture, SaveWorkspace, SaveWorld, SeedWorld, SendIntent,
    SetClock, StartCapture, StartEnvironment, StartRecording, StepScenario, StopCapture, StopEnvironment,
    StopRecording, UpdateDefinition, UpdateLiveRule,
};

/// One thing that a client asks of the control plane, with what it gets back.
///
/// Each operation is a type of its own. It says what it answers with, and why it can fail:
/// the error holds only what can go wrong with that operation, so a client decides on every variant of it.
/// Operations that fail in the same ways share an error.
///
/// An operation travels as an [`AnyOperation`], in an [`OperationRequest`](crate::OperationRequest) that says where
/// it comes from. Its answer travels as the `serde` form of [`Answer`](Self::Answer),
/// and its failure as the form of [`Error`](Self::Error).
/// How they travel is up to the client and the server: this crate holds what is asked and answered.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::Rule;
///
/// /// What a client sends for an operation, whichever it is.
/// fn ask<O: Operation>(operation: O) -> AnyOperation {
///     operation.into()
/// }
///
/// let request = ask(GetDefinition::<Rule> { name: "slow-order-producers".parse().expect("a rule name") });
/// let json = serde_json::to_value(&request).expect("a request has a form");
/// assert_eq!(json, serde_json::json!({ "operation": "get-rule", "name": "slow-order-producers" }));
/// ```
pub trait Operation: Into<AnyOperation> {
    /// What the control plane answers with when the operation succeeds.
    type Answer: Debug + Serialize + DeserializeOwned;
    /// Why the operation failed. Each variant is a case that a client decides on.
    type Error: std::error::Error + Serialize + DeserializeOwned;
}

/// Any operation, as one value: what a client sends, and what a server reads before it knows which operation came.
///
/// Each variant holds the type of its operation, and converts from it.
/// The definitions of the workspace have the five operations of [`EditableDefinition`](crate::EditableDefinition)
/// for each kind.
///
/// With `serde`, it is the map of its operation with an `operation` key that names it:
/// `{ "operation": "arm-rule", "environment": "orders-sim", "rule": "slow-order-producers" }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "kebab-case", deny_unknown_fields)]
pub enum AnyOperation {
    /// [List the selectors](ListDefinitions).
    ListSelectors(ListDefinitions<Selector>),
    /// [Get a selector](GetDefinition).
    GetSelector(GetDefinition<Selector>),
    /// [Create a selector](CreateDefinition).
    CreateSelector(CreateDefinition<Selector>),
    /// [Update a selector](UpdateDefinition).
    UpdateSelector(UpdateDefinition<Selector>),
    /// [Delete a selector](DeleteDefinition).
    DeleteSelector(DeleteDefinition<Selector>),
    /// [List the presets](ListDefinitions).
    ListPresets(ListDefinitions<Preset>),
    /// [Get a preset](GetDefinition).
    GetPreset(GetDefinition<Preset>),
    /// [Create a preset](CreateDefinition).
    CreatePreset(CreateDefinition<Preset>),
    /// [Update a preset](UpdateDefinition).
    UpdatePreset(UpdateDefinition<Preset>),
    /// [Delete a preset](DeleteDefinition).
    DeletePreset(DeleteDefinition<Preset>),
    /// [List the rules of the workspace](ListDefinitions).
    ListRules(ListDefinitions<Rule>),
    /// [Get a rule of the workspace](GetDefinition).
    GetRule(GetDefinition<Rule>),
    /// [Create a rule in the workspace](CreateDefinition).
    CreateRule(CreateDefinition<Rule>),
    /// [Update a rule of the workspace](UpdateDefinition).
    UpdateRule(UpdateDefinition<Rule>),
    /// [Delete a rule of the workspace](DeleteDefinition).
    DeleteRule(DeleteDefinition<Rule>),
    /// [List the scenarios](ListDefinitions).
    ListScenarios(ListDefinitions<Scenario>),
    /// [Get a scenario](GetDefinition).
    GetScenario(GetDefinition<Scenario>),
    /// [Create a scenario](CreateDefinition).
    CreateScenario(CreateDefinition<Scenario>),
    /// [Update a scenario](UpdateDefinition).
    UpdateScenario(UpdateDefinition<Scenario>),
    /// [Delete a scenario](DeleteDefinition).
    DeleteScenario(DeleteDefinition<Scenario>),
    /// [List the pad layouts](ListDefinitions).
    ListLayouts(ListDefinitions<PadLayout>),
    /// [Get a pad layout](GetDefinition).
    GetLayout(GetDefinition<PadLayout>),
    /// [Create a pad layout](CreateDefinition).
    CreateLayout(CreateDefinition<PadLayout>),
    /// [Update a pad layout](UpdateDefinition).
    UpdateLayout(UpdateDefinition<PadLayout>),
    /// [Delete a pad layout](DeleteDefinition).
    DeleteLayout(DeleteDefinition<PadLayout>),
    /// [List the environments](ListEnvironments).
    ListEnvironments(ListEnvironments),
    /// [Get an environment](GetEnvironment).
    GetEnvironment(GetEnvironment),
    /// [Start an environment](StartEnvironment).
    StartEnvironment(StartEnvironment),
    /// [Stop an environment](StopEnvironment).
    StopEnvironment(StopEnvironment),
    /// [Say whether every environment of the start runs](CheckHealth).
    CheckHealth(CheckHealth),
    /// [List the rules of an environment, with their state](ListEnvironmentRules).
    ListEnvironmentRules(ListEnvironmentRules),
    /// [Add a live rule](CreateLiveRule).
    CreateLiveRule(CreateLiveRule),
    /// [Replace a live rule](UpdateLiveRule).
    UpdateLiveRule(UpdateLiveRule),
    /// [Remove a live rule](DeleteLiveRule).
    DeleteLiveRule(DeleteLiveRule),
    /// [Keep a live rule](KeepRule).
    KeepRule(KeepRule),
    /// [Arm a rule](ArmRule).
    ArmRule(ArmRule),
    /// [Disarm a rule](DisarmRule).
    DisarmRule(DisarmRule),
    /// [Fire a rule by hand](FireRule).
    FireRule(FireRule),
    /// [Activate a scenario in an environment](ActivateScenario).
    ActivateScenario(ActivateScenario),
    /// [Deactivate the scenario of an environment](DeactivateScenario).
    DeactivateScenario(DeactivateScenario),
    /// [Advance the scenario of an environment to its next step](StepScenario).
    StepScenario(StepScenario),
    /// [Send what someone did at a pad](SendIntent).
    SendIntent(SendIntent),
    /// [List the open sessions](ListSessions).
    ListSessions(ListSessions),
    /// [Close a session](CloseSession).
    CloseSession(CloseSession),
    /// [List the clients that an environment has seen](ListClients).
    ListClients(ListClients),
    /// [Get the backend](GetBackend).
    GetBackend(GetBackend),
    /// [Read a ⌘K sentence](ParseSentence).
    ParseSentence(ParseSentence),
    /// [Query the journal of an environment](QueryJournal).
    QueryJournal(QueryJournal),
    /// [Read the files of the workspace again](ReloadWorkspace).
    ReloadWorkspace(ReloadWorkspace),
    /// [Write every change that nobody saved yet](SaveWorkspace).
    SaveWorkspace(SaveWorkspace),
    /// [Start a recording of an environment](StartRecording).
    StartRecording(StartRecording),
    /// [Stop the recording of an environment](StopRecording).
    StopRecording(StopRecording),
    /// [List the recordings](ListRecordings).
    ListRecordings(ListRecordings),
    /// [Open a recording](OpenRecording).
    OpenRecording(OpenRecording),
    /// [Query the calls of a recording with a selector](QueryRecording).
    QueryRecording(QueryRecording),
    /// [Get the index of a recording](GetRecordingIndex).
    GetRecordingIndex(GetRecordingIndex),
    /// [Start a capture of an environment](StartCapture).
    StartCapture(StartCapture),
    /// [Stop the capture of an environment](StopCapture).
    StopCapture(StopCapture),
    /// [Save the last capture of an environment as a scenario](SaveCapture).
    SaveCapture(SaveCapture),
    /// [Get the state of the World of an environment](GetWorld).
    GetWorld(GetWorld),
    /// [Hand an incident to the broker of an environment](ApplyIncident).
    ApplyIncident(ApplyIncident),
    /// [Set the speed of the clock of an environment, or step it](SetClock).
    SetClock(SetClock),
    /// [Read the records of a partition of the World](PreviewRecords).
    PreviewRecords(PreviewRecords),
    /// [List the worlds of the workspace](ListWorlds).
    ListWorlds(ListWorlds),
    /// [Save the World of an environment as a world](SaveWorld).
    SaveWorld(SaveWorld),
    /// [Seed a world from a recording](SeedWorld).
    SeedWorld(SeedWorld),
}

impl AnyOperation {
    /// The name of the operation, as the `operation` key of its `serde` form says it: `arm-rule`, `create-selector`.
    ///
    /// ```
    /// use gaslightmq_control_api::prelude::*;
    ///
    /// let stop = StopEnvironment { environment: "orders-sim".parse().expect("an environment name") };
    /// assert_eq!(AnyOperation::from(stop).name(), "stop-environment");
    /// ```
    pub const fn name(&self) -> &'static str {
        match self {
            AnyOperation::ListSelectors(_) => "list-selectors",
            AnyOperation::GetSelector(_) => "get-selector",
            AnyOperation::CreateSelector(_) => "create-selector",
            AnyOperation::UpdateSelector(_) => "update-selector",
            AnyOperation::DeleteSelector(_) => "delete-selector",
            AnyOperation::ListPresets(_) => "list-presets",
            AnyOperation::GetPreset(_) => "get-preset",
            AnyOperation::CreatePreset(_) => "create-preset",
            AnyOperation::UpdatePreset(_) => "update-preset",
            AnyOperation::DeletePreset(_) => "delete-preset",
            AnyOperation::ListRules(_) => "list-rules",
            AnyOperation::GetRule(_) => "get-rule",
            AnyOperation::CreateRule(_) => "create-rule",
            AnyOperation::UpdateRule(_) => "update-rule",
            AnyOperation::DeleteRule(_) => "delete-rule",
            AnyOperation::ListScenarios(_) => "list-scenarios",
            AnyOperation::GetScenario(_) => "get-scenario",
            AnyOperation::CreateScenario(_) => "create-scenario",
            AnyOperation::UpdateScenario(_) => "update-scenario",
            AnyOperation::DeleteScenario(_) => "delete-scenario",
            AnyOperation::ListLayouts(_) => "list-layouts",
            AnyOperation::GetLayout(_) => "get-layout",
            AnyOperation::CreateLayout(_) => "create-layout",
            AnyOperation::UpdateLayout(_) => "update-layout",
            AnyOperation::DeleteLayout(_) => "delete-layout",
            AnyOperation::ListEnvironments(_) => "list-environments",
            AnyOperation::GetEnvironment(_) => "get-environment",
            AnyOperation::StartEnvironment(_) => "start-environment",
            AnyOperation::StopEnvironment(_) => "stop-environment",
            AnyOperation::CheckHealth(_) => "check-health",
            AnyOperation::ListEnvironmentRules(_) => "list-environment-rules",
            AnyOperation::CreateLiveRule(_) => "create-live-rule",
            AnyOperation::UpdateLiveRule(_) => "update-live-rule",
            AnyOperation::DeleteLiveRule(_) => "delete-live-rule",
            AnyOperation::KeepRule(_) => "keep-rule",
            AnyOperation::ArmRule(_) => "arm-rule",
            AnyOperation::DisarmRule(_) => "disarm-rule",
            AnyOperation::FireRule(_) => "fire-rule",
            AnyOperation::ActivateScenario(_) => "activate-scenario",
            AnyOperation::DeactivateScenario(_) => "deactivate-scenario",
            AnyOperation::StepScenario(_) => "step-scenario",
            AnyOperation::SendIntent(_) => "send-intent",
            AnyOperation::ListSessions(_) => "list-sessions",
            AnyOperation::CloseSession(_) => "close-session",
            AnyOperation::ListClients(_) => "list-clients",
            AnyOperation::GetBackend(_) => "get-backend",
            AnyOperation::ParseSentence(_) => "parse-sentence",
            AnyOperation::QueryJournal(_) => "query-journal",
            AnyOperation::ReloadWorkspace(_) => "reload-workspace",
            AnyOperation::SaveWorkspace(_) => "save-workspace",
            AnyOperation::StartRecording(_) => "start-recording",
            AnyOperation::StopRecording(_) => "stop-recording",
            AnyOperation::ListRecordings(_) => "list-recordings",
            AnyOperation::OpenRecording(_) => "open-recording",
            AnyOperation::QueryRecording(_) => "query-recording",
            AnyOperation::GetRecordingIndex(_) => "get-recording-index",
            AnyOperation::StartCapture(_) => "start-capture",
            AnyOperation::StopCapture(_) => "stop-capture",
            AnyOperation::SaveCapture(_) => "save-capture",
            AnyOperation::GetWorld(_) => "get-world",
            AnyOperation::ApplyIncident(_) => "apply-incident",
            AnyOperation::SetClock(_) => "set-clock",
            AnyOperation::PreviewRecords(_) => "preview-records",
            AnyOperation::ListWorlds(_) => "list-worlds",
            AnyOperation::SaveWorld(_) => "save-world",
            AnyOperation::SeedWorld(_) => "seed-world",
        }
    }
}

/// Why the control plane answered a request with neither the answer nor the error of its operation.
///
/// It is the same for every operation: whatever the request asks, the server may not serve it yet,
/// read no operation in it, or not read where it comes from.
///
/// With `serde`, it is a map with an `error` key that names the variant:
/// `{ "error": "not-served", "operation": "keep-rule" }`.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = RequestError::NotServed { operation: "keep-rule".to_owned() };
/// assert_eq!(error.to_string(), "the process does not serve the operation `keep-rule` yet");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum RequestError {
    /// The process knows the operation, and does not serve it yet. `operation` is its [name](AnyOperation::name).
    #[error("the process does not serve the operation `{operation}` yet")]
    NotServed { operation: String },
    /// The request holds no operation that the process knows, it does not say
    /// [where it comes from](crate::OperationRequest), it claims a surface that only the process names,
    /// or it is larger than the process takes.
    /// `reason` says what was wrong with it.
    #[error("the request was not read: {reason}")]
    Unreadable { reason: String },
}

/// Converts each operation into the variant of [`AnyOperation`] that holds it.
macro_rules! requests {
    ($($operation:ty => $variant:ident;)*) => {
        $(
            impl From<$operation> for AnyOperation {
                fn from(operation: $operation) -> Self {
                    AnyOperation::$variant(operation)
                }
            }
        )*
    };
}

requests! {
    ListDefinitions<Selector> => ListSelectors;
    GetDefinition<Selector> => GetSelector;
    CreateDefinition<Selector> => CreateSelector;
    UpdateDefinition<Selector> => UpdateSelector;
    DeleteDefinition<Selector> => DeleteSelector;
    ListDefinitions<Preset> => ListPresets;
    GetDefinition<Preset> => GetPreset;
    CreateDefinition<Preset> => CreatePreset;
    UpdateDefinition<Preset> => UpdatePreset;
    DeleteDefinition<Preset> => DeletePreset;
    ListDefinitions<Rule> => ListRules;
    GetDefinition<Rule> => GetRule;
    CreateDefinition<Rule> => CreateRule;
    UpdateDefinition<Rule> => UpdateRule;
    DeleteDefinition<Rule> => DeleteRule;
    ListDefinitions<Scenario> => ListScenarios;
    GetDefinition<Scenario> => GetScenario;
    CreateDefinition<Scenario> => CreateScenario;
    UpdateDefinition<Scenario> => UpdateScenario;
    DeleteDefinition<Scenario> => DeleteScenario;
    ListDefinitions<PadLayout> => ListLayouts;
    GetDefinition<PadLayout> => GetLayout;
    CreateDefinition<PadLayout> => CreateLayout;
    UpdateDefinition<PadLayout> => UpdateLayout;
    DeleteDefinition<PadLayout> => DeleteLayout;
    ListEnvironments => ListEnvironments;
    GetEnvironment => GetEnvironment;
    StartEnvironment => StartEnvironment;
    StopEnvironment => StopEnvironment;
    CheckHealth => CheckHealth;
    ListEnvironmentRules => ListEnvironmentRules;
    CreateLiveRule => CreateLiveRule;
    UpdateLiveRule => UpdateLiveRule;
    DeleteLiveRule => DeleteLiveRule;
    KeepRule => KeepRule;
    ArmRule => ArmRule;
    DisarmRule => DisarmRule;
    FireRule => FireRule;
    ActivateScenario => ActivateScenario;
    DeactivateScenario => DeactivateScenario;
    StepScenario => StepScenario;
    SendIntent => SendIntent;
    ListSessions => ListSessions;
    CloseSession => CloseSession;
    ListClients => ListClients;
    GetBackend => GetBackend;
    ParseSentence => ParseSentence;
    QueryJournal => QueryJournal;
    ReloadWorkspace => ReloadWorkspace;
    SaveWorkspace => SaveWorkspace;
    StartRecording => StartRecording;
    StopRecording => StopRecording;
    ListRecordings => ListRecordings;
    OpenRecording => OpenRecording;
    QueryRecording => QueryRecording;
    GetRecordingIndex => GetRecordingIndex;
    StartCapture => StartCapture;
    StopCapture => StopCapture;
    SaveCapture => SaveCapture;
    GetWorld => GetWorld;
    ApplyIncident => ApplyIncident;
    SetClock => SetClock;
    PreviewRecords => PreviewRecords;
    ListWorlds => ListWorlds;
    SaveWorld => SaveWorld;
    SeedWorld => SeedWorld;
}
