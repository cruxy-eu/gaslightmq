//! The prelude holds every type, and its names clash with none of `std`
//! or of the preludes of the domains that this crate re-exports.

/// Imports the prelude next to the standard prelude, the modules of `std` that code imports most, the clock,
/// and the prelude of every domain whose types the control plane carries.
///
/// All of them are glob imports, so they rank the same.
/// A name that two of them hold is ambiguous, and using it does not compile.
/// The tests of this module name every item of the prelude, so they only compile while no name clashes.
mod next_to_std_and_every_domain {
    #![expect(unused_imports, reason = "the imports only have to compile next to each other")]

    use std::borrow::*;
    use std::collections::*;
    use std::convert::*;
    use std::error::*;
    use std::fmt::*;
    use std::hash::*;
    use std::io::*;
    use std::net::*;
    use std::num::*;
    use std::ops::*;
    use std::path::*;
    use std::prelude::rust_2024::*;
    use std::str::*;
    use std::string::*;
    use std::sync::*;
    use std::time::*;

    use gaslightmq_control_api::call::prelude::*;
    use gaslightmq_control_api::clock::*;
    use gaslightmq_control_api::environment::prelude::*;
    use gaslightmq_control_api::field::prelude::*;
    use gaslightmq_control_api::incident::prelude::*;
    use gaslightmq_control_api::journal::prelude::*;
    use gaslightmq_control_api::kernel::prelude::*;
    use gaslightmq_control_api::lie::prelude::*;
    use gaslightmq_control_api::prelude::*;
    use gaslightmq_control_api::rule::prelude::*;
    use gaslightmq_control_api::selector::prelude::*;
    use gaslightmq_control_api::surface::prelude::*;
    use gaslightmq_control_api::trigger::prelude::*;

    /// Every operation answers with what the table of the crate says, and fails with the error it names.
    /// A line only compiles when the type is right.
    #[test]
    fn every_operation_answers_and_fails_as_the_crate_says() {
        let _: Option<<ListDefinitions<Selector> as Operation>::Answer> = None::<Vec<DefinitionStatus<Selector>>>;
        let _: Option<<ListDefinitions<Selector> as Operation>::Error> = None::<ListDefinitionsError>;
        let _: Option<<GetDefinition<Preset> as Operation>::Answer> = None::<DefinitionStatus<Preset>>;
        let _: Option<<GetDefinition<Preset> as Operation>::Error> = None::<GetDefinitionError>;
        let _: Option<<CreateDefinition<Rule> as Operation>::Answer> = None::<Revised>;
        let _: Option<<CreateDefinition<Rule> as Operation>::Error> = None::<CreateDefinitionError>;
        let _: Option<<UpdateDefinition<PadLayout> as Operation>::Answer> = None::<Revised>;
        let _: Option<<UpdateDefinition<PadLayout> as Operation>::Error> = None::<UpdateDefinitionError>;
        let _: Option<<DeleteDefinition<Selector> as Operation>::Answer> = None::<Revised>;
        let _: Option<<DeleteDefinition<Selector> as Operation>::Error> = None::<DeleteDefinitionError>;
        let _: Option<<ListEnvironments as Operation>::Answer> = None::<Vec<EnvironmentStatus>>;
        let _: Option<<ListEnvironments as Operation>::Error> = None::<ListDefinitionsError>;
        let _: Option<<GetEnvironment as Operation>::Answer> = None::<EnvironmentStatus>;
        let _: Option<<GetEnvironment as Operation>::Error> = None::<GetDefinitionError>;
        let _: Option<<StartEnvironment as Operation>::Answer> = None::<()>;
        let _: Option<<StartEnvironment as Operation>::Error> = None::<StartEnvironmentError>;
        let _: Option<<StopEnvironment as Operation>::Answer> = None::<()>;
        let _: Option<<StopEnvironment as Operation>::Error> = None::<EnvironmentNotRunning>;
        let _: Option<<ListEnvironmentRules as Operation>::Answer> = None::<Vec<RuleStatus>>;
        let _: Option<<ListEnvironmentRules as Operation>::Error> = None::<EnvironmentReadError>;
        let _: Option<<CreateLiveRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<CreateLiveRule as Operation>::Error> = None::<CreateLiveRuleError>;
        let _: Option<<UpdateLiveRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<UpdateLiveRule as Operation>::Error> = None::<UpdateLiveRuleError>;
        let _: Option<<DeleteLiveRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<DeleteLiveRule as Operation>::Error> = None::<DeleteLiveRuleError>;
        let _: Option<<KeepRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<KeepRule as Operation>::Error> = None::<KeepRuleError>;
        let _: Option<<ArmRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<ArmRule as Operation>::Error> = None::<RuleCommandError>;
        let _: Option<<DisarmRule as Operation>::Answer> = None::<Revised>;
        let _: Option<<DisarmRule as Operation>::Error> = None::<RuleCommandError>;
        let _: Option<<FireRule as Operation>::Answer> = None::<()>;
        let _: Option<<FireRule as Operation>::Error> = None::<FireRuleError>;
        let _: Option<<SendIntent as Operation>::Answer> = None::<IntentEffect>;
        let _: Option<<SendIntent as Operation>::Error> = None::<IntentError>;
        let _: Option<<ListSessions as Operation>::Answer> = None::<Vec<SessionStatus>>;
        let _: Option<<ListSessions as Operation>::Error> = None::<EnvironmentNotRunning>;
        let _: Option<<CloseSession as Operation>::Answer> = None::<()>;
        let _: Option<<CloseSession as Operation>::Error> = None::<CloseSessionError>;
        let _: Option<<ListClients as Operation>::Answer> = None::<Vec<ClientStatus>>;
        let _: Option<<ListClients as Operation>::Error> = None::<EnvironmentNotRunning>;
        let _: Option<<GetBackend as Operation>::Answer> = None::<BackendStatus>;
        let _: Option<<GetBackend as Operation>::Error> = None::<EnvironmentNotRunning>;
        let _: Option<<ParseSentence as Operation>::Answer> = None::<ParsedSentence>;
        let _: Option<<ParseSentence as Operation>::Error> = None::<EnvironmentReadError>;
        let _: Option<<QueryJournal as Operation>::Answer> = None::<Vec<JournalEntry>>;
        let _: Option<<QueryJournal as Operation>::Error> = None::<EnvironmentNotRunning>;
        let _: Option<<ReloadWorkspace as Operation>::Answer> = None::<Reloaded>;
        let _: Option<<ReloadWorkspace as Operation>::Error> = None::<ReloadWorkspaceError>;
        let _: Option<<SaveWorkspace as Operation>::Answer> = None::<Saved>;
        let _: Option<<SaveWorkspace as Operation>::Error> = None::<SaveWorkspaceError>;
        let _: Option<<CheckHealth as Operation>::Answer> = None::<Health>;
        let _: Option<<CheckHealth as Operation>::Error> = None::<Unhealthy>;
        let _: Option<<StartRecording as Operation>::Answer> = None::<RecordingId>;
        let _: Option<<StartRecording as Operation>::Error> = None::<StartRecordingError>;
        let _: Option<<StopRecording as Operation>::Answer> = None::<RecordingEnd>;
        let _: Option<<StopRecording as Operation>::Error> = None::<StopRecordingError>;
        let _: Option<<ListRecordings as Operation>::Answer> = None::<Vec<RecordingId>>;
        let _: Option<<ListRecordings as Operation>::Error> = None::<ListRecordingsError>;
        let _: Option<<OpenRecording as Operation>::Answer> = None::<RecordingStatus>;
        let _: Option<<OpenRecording as Operation>::Error> = None::<OpenRecordingError>;
        let _: Option<<ActivateScenario as Operation>::Answer> = None::<Revised>;
        let _: Option<<ActivateScenario as Operation>::Error> = None::<ActivateScenarioError>;
        let _: Option<<DeactivateScenario as Operation>::Answer> = None::<Revised>;
        let _: Option<<DeactivateScenario as Operation>::Error> = None::<DeactivateScenarioError>;
        let _: Option<<StepScenario as Operation>::Answer> = None::<Revised>;
        let _: Option<<StepScenario as Operation>::Error> = None::<StepScenarioError>;
        let _: Option<<StartCapture as Operation>::Answer> = None::<()>;
        let _: Option<<StartCapture as Operation>::Error> = None::<StartCaptureError>;
        let _: Option<<StopCapture as Operation>::Answer> = None::<CapturedSteps>;
        let _: Option<<StopCapture as Operation>::Error> = None::<StopCaptureError>;
        let _: Option<<SaveCapture as Operation>::Answer> = None::<Revised>;
        let _: Option<<SaveCapture as Operation>::Error> = None::<SaveCaptureError>;
        let _: Option<<GetWorld as Operation>::Answer> = None::<WorldState>;
        let _: Option<<GetWorld as Operation>::Error> = None::<WorldError>;
        let _: Option<<ApplyIncident as Operation>::Answer> = None::<ExpandedIncident>;
        let _: Option<<ApplyIncident as Operation>::Error> = None::<ApplyIncidentError>;
        let _: Option<<SetClock as Operation>::Answer> = None::<ClockState>;
        let _: Option<<SetClock as Operation>::Error> = None::<WorldError>;
        let _: Option<<PreviewRecords as Operation>::Answer> = None::<PreviewedRecords>;
        let _: Option<<PreviewRecords as Operation>::Error> = None::<PreviewRecordsError>;
        let _: Option<<ListWorlds as Operation>::Answer> = None::<Vec<WorldSummary>>;
        let _: Option<<ListWorlds as Operation>::Error> = None::<ListDefinitionsError>;
        let _: Option<<SaveWorld as Operation>::Answer> = None::<WorldSummary>;
        let _: Option<<SaveWorld as Operation>::Error> = None::<SaveWorldError>;
        let _: Option<<SeedWorld as Operation>::Answer> = None::<SeededWorld>;
        let _: Option<<SeedWorld as Operation>::Error> = None::<SeedWorldError>;
    }

    /// Every other type of the prelude, named without a path.
    #[test]
    fn every_other_type_is_named_without_a_path() {
        let _: Option<<Selector as EditableDefinition>::Name> = None::<SelectorName>;
        let _: Option<AnyOperation> = None;
        let _: Option<OperationRequest> = None;
        let _: Option<RequestSource> = None;
        let _: Option<RequestSurface> = None;
        let _: Option<RequestCause> = None;
        let _: Option<RequestError> = None;
        let _: Option<AnyDefinition> = None;
        let _: Option<DefinitionRef> = None;
        let _: Option<DefinitionChange> = None;
        let _: Option<WorkspaceStatus> = None;
        let _: Option<WriteBack> = None;
        let _: Option<Definitions> = None;
        let _: Option<Revision> = None;
        let _: Option<RunId> = None;
        let _: Option<RunIdError> = None;
        let _: Option<Expects> = None;
        let _: Option<SessionIdentity> = None;
        let _: Option<SessionCloser> = None;
        let _: Option<BackendKind> = None;
        let _: Option<WordCompletion> = None;
        let _: Option<WordKind> = None;
        let _: Option<UnreadWord> = None;
        let _: Option<StreamMessage> = None;
        let _: Option<ProcessState> = None;
        let _: Option<RunningEnvironment> = None;
        let _: Option<EnvironmentHealth> = None;
        let _: Option<Stats> = None;
        let _: Option<RuleStats> = None;
        let _: Option<Subscription> = None;
        let _: Option<RecordingDescription> = None;
        let _: Option<RecordedScenario> = None;
        let _: Option<RecordingEnding> = None;
        let _: Option<ScenarioStatus> = None;
        let _: Option<BrokerStatus> = None;
        let _: Option<BrokerState> = None;
        let _: Option<TopicState> = None;
        let _: Option<TopicRecords> = None;
        let _: Option<RecordFormat> = None;
        let _: Option<ArrivalRate> = None;
        let _: Option<ArrivalRateError> = None;
        let _: Option<RatePeriod> = None;
        let _: Option<PartitionState> = None;
        let _: Option<GroupState> = None;
        let _: Option<GroupProtocol> = None;
        let _: Option<CommittedOffset> = None;
        let _: Option<ClockChange> = None;
        let _: Option<ClockChangeError> = None;
        let _: Option<PreviewedRecord> = None;
        let _: Option<RecordData> = None;
        let _: Option<RecordHeader> = None;
    }
}
