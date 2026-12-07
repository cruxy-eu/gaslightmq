//! The control plane over one host: the answer to every operation, and the state of the process.

use std::collections::BTreeMap;
use std::sync::Arc;

use gaslightmq_backend::IncidentRejection;
use gaslightmq_control_api::environment::{Environment, EnvironmentName, ListenAddress, RecordingMode};
use gaslightmq_control_api::field::{ConnectionNumber, Endpoint};
use gaslightmq_control_api::incident::{ExpandedIncident, Incident, Requirement};
use gaslightmq_control_api::journal::{ChangeSource, JournalEntry, JournalEntryId, RecordingId};
use gaslightmq_control_api::kernel::TopicPartition;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Preset, Rule, RuleName};
use gaslightmq_control_api::scenario::Scenario;
use gaslightmq_control_api::selector::{Selector, SelectorRef};
use gaslightmq_control_api::surface::{Intent, PadLayout, PresenceId};
use gaslightmq_definition_api::WriteBack as StoreWriteBack;
use gaslightmq_engine::{OpenSession, StoredRecording};
use gaslightmq_host::{
    ArmRuleError, CallSubscription, DisarmRuleError, EnvironmentClient, EnvironmentConfiguration, EnvironmentRule,
    EnvironmentRulesError, EnvironmentStartError, Host, ReadSentenceError, RecordingQueryError, Unsaved,
};
use gaslightmq_quick_inject::{CompletionKind, Sentence};
use gaslightmq_workspace::{CreateError, DefinitionChange as Changed, ReloadError, SaveError, WorkspaceContext};
use gaslightmq_world_seed::{SeedTakes, WorldSeed};
use serde::Serialize;
use tokio::sync::broadcast;

use crate::StreamBacklog;
use crate::definitions::{self, DefinitionOperations, Editable, each, reference, rule_holder, unsupported};
use crate::revisions::{expected, revised, revision, run};
use crate::world;

/// What the server answers a request with, before it travels.
#[derive(Debug)]
pub(crate) enum Reply {
    /// The operation succeeded, and this is the form of its answer.
    Answered(String),
    /// The operation failed, and this is the form of its error.
    Failed(String),
    /// The request got neither: the server read no operation in it.
    Refused(RequestError),
}

impl Reply {
    /// The reply of an operation of the type `O`, which only takes the answer and the error of that operation.
    fn of<O: Operation>(result: Result<O::Answer, O::Error>) -> Self {
        match result {
            Ok(answer) => Reply::Answered(form(&answer)),
            Err(error) => Reply::Failed(form(&error)),
        }
    }
}

/// The JSON of a value of the control plane.
///
/// Every type of the control plane has a JSON form: every key of a map is text, and no number is out of range.
/// A value that had none would be a bug of `gaslightmq_control_api`, and the server answers `null` for it.
pub(crate) fn form(value: &impl Serialize) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_owned())
}

/// What reaches every client of the live stream.
#[derive(Debug, Clone)]
pub(crate) enum Change {
    /// A message of the live stream, which every client sends as it is.
    Message(Arc<StreamMessage>),
    /// The server missed changes of the host, so no client holds what the process holds:
    /// each one gets the whole state again.
    Resync,
}

/// The control plane of one host: it answers every operation and makes the state of the process.
/// The changes of the host reach the clients of the live stream through it.
pub(crate) struct ControlPlane<C: WorkspaceContext> {
    host: Arc<Host<C>>,
    changes: broadcast::Sender<Change>,
}

impl<C: WorkspaceContext + 'static> ControlPlane<C> {
    /// The control plane of `host`, which keeps `backlog` changes for a client that falls behind.
    pub(crate) fn new(host: Arc<Host<C>>, backlog: StreamBacklog) -> Self {
        let (changes, _) = broadcast::channel(backlog.messages());
        Self { host, changes }
    }

    /// The changes from now on, for one client of the live stream.
    pub(crate) fn changes(&self) -> broadcast::Receiver<Change> {
        self.changes.subscribe()
    }

    /// Hands a change to every client of the live stream. A change that no client listens to is gone.
    pub(crate) fn publish(&self, change: Change) {
        let _ = self.changes.send(change);
    }

    /// The host behind the control plane.
    pub(crate) fn host(&self) -> &Host<C> {
        &self.host
    }

    /// Answers one request.
    ///
    /// The request says where it comes from. Its surface and its cause go to the host with every change,
    /// which records them in the journal of the environment. The presence of its sender goes to the host with an
    /// intent, so a hold ends with the presence.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each operation of the control plane, each a line or three"
    )]
    pub(crate) async fn answer(&self, request: OperationRequest) -> Reply {
        let OperationRequest { from, operation } = request;
        let presence = from.presence;
        let from = ChangeSource::from(from);
        match operation {
            AnyOperation::ListSelectors(_) => Reply::of::<ListDefinitions<Selector>>(self.list().await),
            AnyOperation::GetSelector(get) => Reply::of::<GetDefinition<Selector>>(self.get(get.name).await),
            AnyOperation::CreateSelector(create) => {
                Reply::of::<CreateDefinition<Selector>>(self.create(create.definition, from).await)
            }
            AnyOperation::UpdateSelector(update) => {
                Reply::of::<UpdateDefinition<Selector>>(self.update(update, from).await)
            }
            AnyOperation::DeleteSelector(delete) => {
                Reply::of::<DeleteDefinition<Selector>>(self.delete(delete, from).await)
            }
            AnyOperation::ListPresets(_) => Reply::of::<ListDefinitions<Preset>>(self.list().await),
            AnyOperation::GetPreset(get) => Reply::of::<GetDefinition<Preset>>(self.get(get.name).await),
            AnyOperation::CreatePreset(create) => {
                Reply::of::<CreateDefinition<Preset>>(self.create(create.definition, from).await)
            }
            AnyOperation::UpdatePreset(update) => {
                Reply::of::<UpdateDefinition<Preset>>(self.update(update, from).await)
            }
            AnyOperation::DeletePreset(delete) => {
                Reply::of::<DeleteDefinition<Preset>>(self.delete(delete, from).await)
            }
            AnyOperation::ListRules(_) => Reply::of::<ListDefinitions<Rule>>(self.list().await),
            AnyOperation::GetRule(get) => Reply::of::<GetDefinition<Rule>>(self.get(get.name).await),
            AnyOperation::CreateRule(create) => {
                Reply::of::<CreateDefinition<Rule>>(self.create(create.definition, from).await)
            }
            AnyOperation::UpdateRule(update) => Reply::of::<UpdateDefinition<Rule>>(self.update(update, from).await),
            AnyOperation::DeleteRule(delete) => Reply::of::<DeleteDefinition<Rule>>(self.delete(delete, from).await),
            AnyOperation::ListScenarios(_) => Reply::of::<ListDefinitions<Scenario>>(self.list().await),
            AnyOperation::GetScenario(get) => Reply::of::<GetDefinition<Scenario>>(self.get(get.name).await),
            AnyOperation::CreateScenario(create) => {
                Reply::of::<CreateDefinition<Scenario>>(self.create(create.definition, from).await)
            }
            AnyOperation::UpdateScenario(update) => {
                Reply::of::<UpdateDefinition<Scenario>>(self.update(update, from).await)
            }
            AnyOperation::DeleteScenario(delete) => {
                Reply::of::<DeleteDefinition<Scenario>>(self.delete(delete, from).await)
            }
            AnyOperation::ListLayouts(_) => Reply::of::<ListDefinitions<PadLayout>>(self.list().await),
            AnyOperation::GetLayout(get) => Reply::of::<GetDefinition<PadLayout>>(self.get(get.name).await),
            AnyOperation::CreateLayout(create) => {
                Reply::of::<CreateDefinition<PadLayout>>(self.create(create.definition, from).await)
            }
            AnyOperation::UpdateLayout(update) => {
                Reply::of::<UpdateDefinition<PadLayout>>(self.update(update, from).await)
            }
            AnyOperation::DeleteLayout(delete) => {
                Reply::of::<DeleteDefinition<PadLayout>>(self.delete(delete, from).await)
            }
            AnyOperation::ListEnvironments(_) => Reply::of::<ListEnvironments>(self.list_environments().await),
            AnyOperation::GetEnvironment(get) => {
                Reply::of::<GetEnvironment>(self.get_environment(get.environment).await)
            }
            AnyOperation::StartEnvironment(start) => Reply::of::<StartEnvironment>(self.start(start.environment).await),
            AnyOperation::StopEnvironment(stop) => Reply::of::<StopEnvironment>(self.stop(stop.environment).await),
            AnyOperation::CheckHealth(_) => Reply::of::<CheckHealth>(self.health()),
            AnyOperation::ListEnvironmentRules(list) => {
                Reply::of::<ListEnvironmentRules>(self.environment_rules(list.environment).await)
            }
            AnyOperation::CreateLiveRule(create) => {
                Reply::of::<CreateLiveRule>(self.create_live_rule(create, from).await)
            }
            AnyOperation::UpdateLiveRule(update) => {
                Reply::of::<UpdateLiveRule>(self.update_live_rule(update, from).await)
            }
            AnyOperation::DeleteLiveRule(delete) => Reply::of::<DeleteLiveRule>(self.delete_live_rule(delete, from)),
            AnyOperation::KeepRule(keep) => Reply::of::<KeepRule>(self.keep(keep, from).await),
            AnyOperation::ArmRule(arm) => Reply::of::<ArmRule>(self.arm(arm, from).await),
            AnyOperation::DisarmRule(disarm) => Reply::of::<DisarmRule>(self.disarm(disarm, from).await),
            AnyOperation::FireRule(fire) => Reply::of::<FireRule>(self.fire(fire.environment, fire.rule, from).await),
            AnyOperation::ActivateScenario(activate) => {
                Reply::of::<ActivateScenario>(self.activate_scenario(activate, from).await)
            }
            AnyOperation::DeactivateScenario(deactivate) => {
                Reply::of::<DeactivateScenario>(self.deactivate_scenario(deactivate, from))
            }
            AnyOperation::StepScenario(step) => Reply::of::<StepScenario>(self.step_scenario(step, from)),
            AnyOperation::SendIntent(send) => {
                Reply::of::<SendIntent>(self.intent(presence, send.environment, &send.intent, from).await)
            }
            AnyOperation::ListSessions(list) => Reply::of::<ListSessions>(self.sessions(list.environment)),
            AnyOperation::CloseSession(close) => {
                Reply::of::<CloseSession>(self.close_session(&close.environment, close.connection))
            }
            AnyOperation::ListClients(list) => Reply::of::<ListClients>(self.clients(list.environment)),
            AnyOperation::GetBackend(get) => Reply::of::<GetBackend>(self.backend(&get.environment).await),
            AnyOperation::ParseSentence(parse) => {
                Reply::of::<ParseSentence>(self.parse(parse.environment, &parse.text).await)
            }
            AnyOperation::QueryJournal(query) => {
                Reply::of::<QueryJournal>(self.journal(query.environment, query.after))
            }
            AnyOperation::ReloadWorkspace(reload) => {
                Reply::of::<ReloadWorkspace>(self.reload(reload.discard_unsaved).await)
            }
            AnyOperation::SaveWorkspace(_) => Reply::of::<SaveWorkspace>(self.save().await),
            AnyOperation::StartRecording(start) => {
                Reply::of::<StartRecording>(self.start_recording(start.environment, start.mode, from).await)
            }
            AnyOperation::StopRecording(stop) => {
                Reply::of::<StopRecording>(self.stop_recording(stop.environment).await)
            }
            AnyOperation::ListRecordings(_) => Reply::of::<ListRecordings>(self.list_recordings().await),
            AnyOperation::OpenRecording(open) => Reply::of::<OpenRecording>(self.open_recording(&open.recording).await),
            AnyOperation::QueryRecording(query) => Reply::of::<QueryRecording>(self.query_recording(query).await),
            AnyOperation::GetRecordingIndex(get) => {
                Reply::of::<GetRecordingIndex>(self.recording_index(&get.recording, &get.filter).await)
            }
            AnyOperation::StartCapture(start) => {
                Reply::of::<StartCapture>(self.start_capture(&start.environment, from))
            }
            AnyOperation::StopCapture(stop) => Reply::of::<StopCapture>(self.stop_capture(&stop.environment, from)),
            AnyOperation::SaveCapture(save) => Reply::of::<SaveCapture>(self.save_capture(save, from).await),
            AnyOperation::GetWorld(get) => Reply::of::<GetWorld>(self.world(&get.environment).await),
            AnyOperation::ApplyIncident(apply) => Reply::of::<ApplyIncident>(self.apply_incident(apply, from).await),
            AnyOperation::SetClock(set) => Reply::of::<SetClock>(self.set_clock(set, from).await),
            AnyOperation::PreviewRecords(preview) => Reply::of::<PreviewRecords>(self.preview_records(preview).await),
            AnyOperation::ListWorlds(_) => Reply::of::<ListWorlds>(self.list_worlds().await),
            AnyOperation::SaveWorld(save) => Reply::of::<SaveWorld>(self.save_world(save, from).await),
            AnyOperation::SeedWorld(seed) => Reply::of::<SeedWorld>(self.seed_world(seed, from).await),
        }
    }

    // The definitions of the workspace

    async fn list<D: Editable>(&self) -> Result<Vec<DefinitionStatus<D>>, ListDefinitionsError> {
        DefinitionOperations::list(&*self.host.workspace().await).await
    }

    async fn get<D: Editable>(
        &self,
        name: <D as EditableDefinition>::Name,
    ) -> Result<DefinitionStatus<D>, GetDefinitionError> {
        DefinitionOperations::get(&*self.host.workspace().await, name).await
    }

    async fn create<D: Editable>(&self, definition: D, from: ChangeSource) -> Result<Revised, CreateDefinitionError> {
        DefinitionOperations::create(&self.host, definition, from).await
    }

    async fn update<D: Editable>(
        &self,
        update: UpdateDefinition<D>,
        from: ChangeSource,
    ) -> Result<Revised, UpdateDefinitionError> {
        DefinitionOperations::update(&self.host, update, from).await
    }

    async fn delete<D: Editable>(
        &self,
        delete: DeleteDefinition<D>,
        from: ChangeSource,
    ) -> Result<Revised, DeleteDefinitionError> {
        DefinitionOperations::delete(&self.host, delete, from).await
    }

    /// Reads the files of the workspace again, through the host, which records what changed and tells whoever
    /// follows it. Whoever asks, the changes come from the files.
    /// It lets go of what nobody saved when `discard_unsaved` says so, and refuses while there is any otherwise.
    async fn reload(&self, discard_unsaved: bool) -> Result<Reloaded, ReloadWorkspaceError> {
        use gaslightmq_host::ReloadWorkspaceError as Host;
        let unsaved = if discard_unsaved {
            Unsaved::Discard
        } else {
            Unsaved::Refuse
        };
        match self.host.reload(unsaved).await {
            Ok(reloaded) => Ok(Reloaded {
                revision: revision(reloaded.revision),
                changes: reloaded.changes.into_iter().map(definition_change).collect(),
            }),
            Err(Host::NameTaken { rule, environment }) => Err(ReloadWorkspaceError::NameTaken {
                rule,
                holder: RuleHolder::Environment(environment),
            }),
            Err(Host::Unresolved {
                environment,
                rule,
                reason,
            }) => Err(ReloadWorkspaceError::LiveRuleDoesNotFit {
                environment,
                rule,
                reason,
            }),
            Err(Host::Unsupported {
                environment,
                rule,
                error,
            }) => Err(ReloadWorkspaceError::Unsupported {
                environment,
                rule,
                incidents: unsupported(&error),
            }),
            Err(Host::Unsaved { definitions }) => Err(ReloadWorkspaceError::Unsaved {
                definitions: definitions.into_iter().map(reference).collect(),
            }),
            Err(Host::NotReloaded {
                error: ReloadError::Invalid { errors },
            }) => Err(ReloadWorkspaceError::DoesNotFit { reason: each(&errors) }),
            Err(Host::NotReloaded {
                error: ReloadError::StoreFailed { reason },
            }) => Err(ReloadWorkspaceError::StoreFailed { reason }),
        }
    }

    /// Writes every change that nobody saved yet, through the host, which tells whoever follows it.
    async fn save(&self) -> Result<Saved, SaveWorkspaceError> {
        match self.host.save().await {
            Ok(saved) => Ok(Saved {
                saved: saved.into_iter().map(reference).collect(),
            }),
            Err(SaveError::ChangedOutside { reason }) => Err(SaveWorkspaceError::ChangedOutside { reason }),
            Err(SaveError::StoreFailed { reason }) => Err(SaveWorkspaceError::StoreFailed { reason }),
            Err(SaveError::PartlySaved { saved, reason }) => Err(SaveWorkspaceError::PartlySaved {
                saved: saved.into_iter().map(reference).collect(),
                reason,
            }),
        }
    }

    /// The workspace as a whole: when it writes its changes, whether it takes any, and what nobody saved yet.
    pub(crate) async fn workspace_status(&self) -> WorkspaceStatus {
        let workspace = self.host.workspace().await;
        WorkspaceStatus {
            write_back: match workspace.write_back() {
                StoreWriteBack::EachChange => WriteBack::EachChange,
                StoreWriteBack::OnSave => WriteBack::OnSave,
            },
            read_only: workspace.read_only(),
            unsaved: workspace.unsaved().await.into_iter().map(reference).collect(),
        }
    }

    // The environments

    /// Every environment that the process started with, and whether it runs: healthy when each of them does.
    pub(crate) fn health(&self) -> Result<Health, Unhealthy> {
        let running = self.host.running();
        let health = Health {
            environments: self
                .host
                .started_with()
                .into_iter()
                .map(|environment| EnvironmentHealth {
                    running: running.contains(&environment),
                    environment,
                })
                .collect(),
        };
        if health.is_healthy() {
            Ok(health)
        } else {
            Err(Unhealthy { health })
        }
    }

    async fn list_environments(&self) -> Result<Vec<EnvironmentStatus>, ListDefinitionsError> {
        let environments = definitions::list_with_revisions::<Environment, C>(&*self.host.workspace().await).await;
        let environments = environments.map_err(|reason| ListDefinitionsError::StoreFailed { reason })?;
        let running = self.host.running();
        Ok(environments
            .into_iter()
            .map(
                |DefinitionStatus {
                     definition,
                     revision,
                     loses_comment,
                 }| EnvironmentStatus {
                    running: running.contains(definition.name()),
                    environment: definition,
                    revision,
                    loses_comment,
                },
            )
            .collect())
    }

    async fn get_environment(&self, name: EnvironmentName) -> Result<EnvironmentStatus, GetDefinitionError> {
        let found = {
            let workspace = self.host.workspace().await;
            match definitions::get::<Environment, C>(&*workspace, &name).await {
                Ok(Some(environment)) => definitions::with_revision(&*workspace, environment).await.map(Some),
                Ok(None) => Ok(None),
                Err(reason) => Err(reason),
            }
        };
        match found {
            Ok(Some(DefinitionStatus {
                definition,
                revision,
                loses_comment,
            })) => Ok(EnvironmentStatus {
                running: self.host.running().contains(&name),
                environment: definition,
                revision,
                loses_comment,
            }),
            Ok(None) => Err(GetDefinitionError::NotFound { name: name.into() }),
            Err(reason) => Err(GetDefinitionError::StoreFailed {
                name: name.into(),
                reason,
            }),
        }
    }

    /// Starts the environment of the workspace with that name, as it describes itself.
    async fn start(&self, name: EnvironmentName) -> Result<(), StartEnvironmentError> {
        let failed = |reason: String| StartEnvironmentError::Failed {
            environment: name.clone(),
            reason,
        };
        let environment = match self.environment(&name).await {
            Ok(Some(environment)) => environment,
            Ok(None) => return Err(StartEnvironmentError::NotFound { environment: name }),
            Err(reason) => return Err(failed(reason)),
        };
        let configuration = EnvironmentConfiguration::new(&environment).map_err(|error| failed(error.to_string()))?;
        match self.host.start(configuration).await {
            Ok(()) => Ok(()),
            Err(EnvironmentStartError::AlreadyRunning { .. }) => {
                Err(StartEnvironmentError::Running { environment: name })
            }
            Err(EnvironmentStartError::SharedListener { running, address, .. }) => Err(failed(format!(
                "{address} is taken by environment {:?}",
                running.as_str()
            ))),
            Err(EnvironmentStartError::RegistryAmongListeners { address, .. }) => Err(failed(format!(
                "its schema registry would listen on {address}, where its proxy listens"
            ))),
            Err(EnvironmentStartError::BackendNotStarted { error, .. }) => Err(failed(error.to_string())),
            Err(EnvironmentStartError::WorldNotFound { world, .. }) => {
                Err(failed(format!("the workspace has no world {:?}", world.as_str())))
            }
            Err(EnvironmentStartError::WorldStoreFailed { world, reason, .. }) => Err(failed(format!(
                "world {:?} was not handed out: {reason}",
                world.as_str()
            ))),
            Err(EnvironmentStartError::WorldDoesNotFit { world, reason, .. }) => {
                Err(failed(format!("world {:?} does not fit: {reason}", world.as_str())))
            }
            Err(EnvironmentStartError::RecordingNotFound { world, recording, .. }) => Err(failed(format!(
                "world {:?} names the recording {recording}, which is not there",
                world.as_str()
            ))),
            Err(EnvironmentStartError::RecordingNotRead {
                world,
                recording,
                reason,
                ..
            }) => Err(failed(format!(
                "the recording {recording} of world {:?} gave no records: {reason}",
                world.as_str()
            ))),
            Err(EnvironmentStartError::RegistryNotStarted { reason, .. }) => Err(failed(reason)),
            Err(EnvironmentStartError::ProxyNotStarted { error, .. }) => Err(failed(error.to_string())),
        }
    }

    async fn stop(&self, name: EnvironmentName) -> Result<(), EnvironmentNotRunning> {
        self.host
            .stop(&name)
            .await
            .map_err(|_| EnvironmentNotRunning { environment: name })
    }

    /// The environment of the workspace with that name.
    async fn environment(&self, name: &EnvironmentName) -> Result<Option<Environment>, String> {
        definitions::get::<Environment, C>(&*self.host.workspace().await, name).await
    }

    // The rules of an environment

    async fn environment_rules(&self, environment: EnvironmentName) -> Result<Vec<RuleStatus>, EnvironmentReadError> {
        match self.host.rules_of(&environment).await {
            Ok(rules) => Ok(rules.into_iter().map(status).collect()),
            Err(EnvironmentRulesError::NotRunning { environment }) => {
                Err(EnvironmentReadError::NotRunning { environment })
            }
            Err(EnvironmentRulesError::StoreFailed { environment, reason }) => {
                Err(EnvironmentReadError::StoreFailed { environment, reason })
            }
        }
    }

    /// Adds the live rule, armed when the operation says so: the host arms and adds it as one step.
    async fn create_live_rule(
        &self,
        create: CreateLiveRule,
        from: ChangeSource,
    ) -> Result<Revised, CreateLiveRuleError> {
        use gaslightmq_host::CreateLiveRuleError as Host;
        let CreateLiveRule {
            environment,
            rule,
            armed,
        } = create;
        let name = rule.name().clone();
        let created = if armed {
            self.host.create_live_rule_armed(&environment, rule, from).await
        } else {
            self.host.create_live_rule(&environment, rule, from).await
        };
        match created {
            Ok(created) => Ok(revised(created)),
            Err(Host::NotRunning { environment }) => Err(CreateLiveRuleError::NotRunning { environment }),
            Err(Host::NameTaken {
                environment,
                rule,
                holder,
            }) => Err(CreateLiveRuleError::NameTaken {
                environment,
                rule,
                holder: holder.map(rule_holder),
            }),
            Err(Host::StoreFailed { rule, reason }) => Err(CreateLiveRuleError::StoreFailed { rule, reason }),
            Err(Host::WorkspaceInvalid { rule, reason }) => Err(CreateLiveRuleError::DoesNotFit {
                rule,
                reason: format!("the workspace is not valid: {reason}"),
            }),
            Err(Host::Unresolved { error }) => Err(CreateLiveRuleError::DoesNotFit {
                rule: name,
                reason: error.to_string(),
            }),
            Err(Host::Unsupported {
                environment,
                rule,
                error,
            }) => Err(CreateLiveRuleError::Unsupported {
                environment,
                rule,
                incidents: unsupported(&error),
            }),
        }
    }

    async fn update_live_rule(
        &self,
        update: UpdateLiveRule,
        from: ChangeSource,
    ) -> Result<Revised, UpdateLiveRuleError> {
        use gaslightmq_host::UpdateLiveRuleError as Host;
        let UpdateLiveRule {
            environment,
            rule,
            expects,
        } = update;
        let name = rule.name().clone();
        let updated = self.host.update_live_rule(&environment, rule, expected(expects), from);
        match updated.await {
            Ok(updated) => Ok(revised(updated)),
            Err(Host::OtherRun { run: of_the_host }) => Err(UpdateLiveRuleError::OtherRun { run: run(of_the_host) }),
            Err(Host::NotRunning { environment }) => Err(UpdateLiveRuleError::NotRunning { environment }),
            Err(Host::NotFound { environment, rule }) => Err(UpdateLiveRuleError::NotFound { environment, rule }),
            Err(Host::Changed {
                environment,
                rule,
                revision: now,
            }) => Err(UpdateLiveRuleError::Changed {
                environment,
                rule,
                revision: revision(now),
            }),
            Err(Host::StoreFailed { rule, reason }) => Err(UpdateLiveRuleError::StoreFailed { rule, reason }),
            Err(Host::WorkspaceInvalid { rule, reason }) => Err(UpdateLiveRuleError::DoesNotFit {
                rule,
                reason: format!("the workspace is not valid: {reason}"),
            }),
            Err(Host::Unresolved { error }) => Err(UpdateLiveRuleError::DoesNotFit {
                rule: name,
                reason: error.to_string(),
            }),
            Err(Host::Unsupported {
                environment,
                rule,
                error,
            }) => Err(UpdateLiveRuleError::Unsupported {
                environment,
                rule,
                incidents: unsupported(&error),
            }),
        }
    }

    fn delete_live_rule(&self, delete: DeleteLiveRule, from: ChangeSource) -> Result<Revised, DeleteLiveRuleError> {
        use gaslightmq_host::DeleteLiveRuleError as Host;
        let DeleteLiveRule {
            environment,
            rule,
            expects,
        } = delete;
        match self.host.delete_live_rule(&environment, &rule, expected(expects), from) {
            Ok(deleted) => Ok(revised(deleted)),
            Err(Host::OtherRun { run: of_the_host }) => Err(DeleteLiveRuleError::OtherRun { run: run(of_the_host) }),
            Err(Host::NotRunning { environment }) => Err(DeleteLiveRuleError::NotRunning { environment }),
            Err(Host::NotFound { environment, rule }) => Err(DeleteLiveRuleError::NotFound { environment, rule }),
            Err(Host::Changed {
                environment,
                rule,
                revision: now,
            }) => Err(DeleteLiveRuleError::Changed {
                environment,
                rule,
                revision: revision(now),
            }),
        }
    }

    async fn keep(&self, keep: KeepRule, from: ChangeSource) -> Result<Revised, KeepRuleError> {
        use gaslightmq_host::KeepRuleError as Host;
        let KeepRule {
            environment,
            rule,
            expects,
        } = keep;
        match self.host.keep(&environment, &rule, expected(expects), from).await {
            Ok(kept) => Ok(revised(kept)),
            Err(Host::OtherRun { run: of_the_host }) => Err(KeepRuleError::OtherRun { run: run(of_the_host) }),
            Err(Host::NotRunning { environment }) => Err(KeepRuleError::NotRunning { environment }),
            Err(Host::NotFound { environment, rule }) => Err(KeepRuleError::NotFound { environment, rule }),
            Err(Host::Changed {
                environment,
                rule,
                revision: now,
            }) => Err(KeepRuleError::Changed {
                environment,
                rule,
                revision: revision(now),
            }),
            Err(Host::NameTaken { rule, holder }) => Err(KeepRuleError::NameTaken {
                rule,
                holder: Some(rule_holder(holder)),
            }),
            Err(Host::NotKept { rule, error }) => Err(match error {
                CreateError::NameTaken { .. } => KeepRuleError::NameTaken { rule, holder: None },
                CreateError::DoesNotFit { errors, .. } => KeepRuleError::DoesNotFit {
                    rule,
                    reason: each(&errors),
                },
                CreateError::ChangedOutside { reason, .. } => KeepRuleError::ChangedOutside { rule, reason },
                CreateError::StoreFailed { reason, .. } => KeepRuleError::StoreFailed { rule, reason },
            }),
        }
    }

    /// The rule of the environment that a command names: a rule of the workspace, or a live rule.
    async fn commanded_rule(&self, environment: &EnvironmentName, name: &RuleName) -> Result<EnvironmentRule, NoRule> {
        match self.host.rule_of(environment, name).await {
            Ok(Some(rule)) => Ok(rule),
            Ok(None) => Err(NoRule::NotFound),
            Err(EnvironmentRulesError::NotRunning { .. }) => Err(NoRule::NotRunning),
            Err(EnvironmentRulesError::StoreFailed { reason, .. }) => Err(NoRule::StoreFailed { reason }),
        }
    }

    /// The run of the process, when a change expects a revision of another run.
    ///
    /// A client that read from an earlier run learns that first, whatever else is wrong with its change:
    /// nothing that it holds is certain any more.
    fn other_run(&self, expects: Option<Expects>) -> Option<RunId> {
        let of_the_process = run(self.host.run());
        expects
            .is_some_and(|expects| expects.run != of_the_process)
            .then_some(of_the_process)
    }

    // The scenario of an environment

    async fn activate_scenario(
        &self,
        activate: ActivateScenario,
        from: ChangeSource,
    ) -> Result<Revised, ActivateScenarioError> {
        use gaslightmq_host::ScenarioActivationError as Host;
        let ActivateScenario {
            environment,
            scenario,
            expects,
        } = activate;
        if let Some(run) = self.other_run(expects) {
            return Err(ActivateScenarioError::OtherRun { run });
        }
        let activated = self
            .host
            .activate_scenario(&environment, &scenario, expected(expects), from)
            .await;
        activated.map(revised).map_err(|error| match error {
            Host::OtherRun { run: of_the_host } => ActivateScenarioError::OtherRun { run: run(of_the_host) },
            Host::NotRunning { environment } => ActivateScenarioError::NotRunning { environment },
            Host::NotFound { scenario } => ActivateScenarioError::NotFound { scenario },
            Host::StoreFailed { scenario, reason } => ActivateScenarioError::StoreFailed { scenario, reason },
            Host::DoesNotFit { scenario, reason } => ActivateScenarioError::DoesNotFit { scenario, reason },
            Host::Changed {
                environment,
                revision: now,
            } => ActivateScenarioError::Changed {
                environment,
                revision: revision(now),
            },
            Host::AlreadyActive { environment, scenario } => {
                ActivateScenarioError::AlreadyActive { environment, scenario }
            }
            Host::Unsupported {
                environment,
                scenario,
                error,
            } => ActivateScenarioError::Unsupported {
                environment,
                scenario,
                incidents: unsupported(&error),
            },
        })
    }

    fn deactivate_scenario(
        &self,
        deactivate: DeactivateScenario,
        from: ChangeSource,
    ) -> Result<Revised, DeactivateScenarioError> {
        use gaslightmq_host::ScenarioDeactivationError as Host;
        let DeactivateScenario { environment, expects } = deactivate;
        if let Some(run) = self.other_run(expects) {
            return Err(DeactivateScenarioError::OtherRun { run });
        }
        let deactivated = self.host.deactivate_scenario(&environment, expected(expects), from);
        deactivated.map(revised).map_err(|error| match error {
            Host::OtherRun { run: of_the_host } => DeactivateScenarioError::OtherRun { run: run(of_the_host) },
            Host::NotRunning { environment } => DeactivateScenarioError::NotRunning { environment },
            Host::Changed {
                environment,
                revision: now,
            } => DeactivateScenarioError::Changed {
                environment,
                revision: revision(now),
            },
            Host::NotActive { environment } => DeactivateScenarioError::NotActive { environment },
        })
    }

    fn step_scenario(&self, step: StepScenario, from: ChangeSource) -> Result<Revised, StepScenarioError> {
        use gaslightmq_host::ScenarioStepError as Host;
        let StepScenario { environment, expects } = step;
        if let Some(run) = self.other_run(expects) {
            return Err(StepScenarioError::OtherRun { run });
        }
        let stepped = self.host.step_scenario(&environment, expected(expects), from);
        stepped.map(revised).map_err(|error| match error {
            Host::OtherRun { run: of_the_host } => StepScenarioError::OtherRun { run: run(of_the_host) },
            Host::NotRunning { environment } => StepScenarioError::NotRunning { environment },
            Host::Changed {
                environment,
                revision: now,
            } => StepScenarioError::Changed {
                environment,
                revision: revision(now),
            },
            Host::NotActive { environment } => StepScenarioError::NotActive { environment },
            Host::NoStep { environment, scenario } => StepScenarioError::NoStep { environment, scenario },
        })
    }

    /// The scenario of an environment as the live stream tells it, or `None` once the environment stopped.
    pub(crate) fn scenario_status(&self, environment: &EnvironmentName) -> Option<ScenarioStatus> {
        let scenario = self.host.scenario_of(environment).ok()?;
        Some(ScenarioStatus {
            active: scenario.active,
            revision: revision(scenario.revision),
        })
    }

    async fn arm(&self, arm: ArmRule, from: ChangeSource) -> Result<Revised, RuleCommandError> {
        let ArmRule {
            environment,
            rule: name,
            expects,
        } = arm;
        if let Some(run) = self.other_run(expects) {
            return Err(RuleCommandError::OtherRun { run });
        }
        let found = self.commanded_rule(&environment, &name).await;
        let rule = found.map_err(|missing| missing.of_a_command(&environment, &name))?;
        let refused = |reason: String| RuleCommandError::Refused {
            environment: environment.clone(),
            rule: name.clone(),
            reason,
        };
        match self.host.arm(&environment, &rule.rule, expected(expects), from).await {
            Ok(armed) => Ok(revised(armed)),
            Err(ArmRuleError::OtherRun { run: of_the_host }) => {
                Err(RuleCommandError::OtherRun { run: run(of_the_host) })
            }
            Err(ArmRuleError::NotRunning { .. }) => Err(RuleCommandError::NotRunning {
                environment: environment.clone(),
            }),
            Err(ArmRuleError::Changed {
                environment,
                rule,
                revision: now,
            }) => Err(RuleCommandError::Changed {
                environment,
                rule,
                revision: revision(now),
            }),
            Err(ArmRuleError::StoreFailed { reason, .. }) => Err(RuleCommandError::StoreFailed { rule: name, reason }),
            Err(ArmRuleError::WorkspaceInvalid { reason, .. }) => {
                Err(refused(format!("the workspace is not valid: {reason}")))
            }
            Err(ArmRuleError::Unresolved { error }) => Err(refused(error.to_string())),
            Err(ArmRuleError::Unsupported {
                environment,
                rule,
                error,
            }) => Err(RuleCommandError::Unsupported {
                environment,
                rule,
                incidents: unsupported(&error),
            }),
            Err(ArmRuleError::AlreadyArmed { .. }) => Err(refused("it is armed already".to_owned())),
        }
    }

    async fn disarm(&self, disarm: DisarmRule, from: ChangeSource) -> Result<Revised, RuleCommandError> {
        let DisarmRule {
            environment,
            rule: name,
            expects,
        } = disarm;
        if let Some(run) = self.other_run(expects) {
            return Err(RuleCommandError::OtherRun { run });
        }
        let found = self.commanded_rule(&environment, &name).await;
        found.map_err(|missing| missing.of_a_command(&environment, &name))?;
        match self.host.disarm(&environment, &name, expected(expects), from).await {
            Ok(disarmed) => Ok(revised(disarmed)),
            Err(DisarmRuleError::OtherRun { run: of_the_host }) => {
                Err(RuleCommandError::OtherRun { run: run(of_the_host) })
            }
            Err(DisarmRuleError::NotRunning { environment }) => Err(RuleCommandError::NotRunning { environment }),
            Err(DisarmRuleError::Changed {
                environment,
                rule,
                revision: now,
            }) => Err(RuleCommandError::Changed {
                environment,
                rule,
                revision: revision(now),
            }),
            Err(DisarmRuleError::NotArmed { environment, rule }) => Err(RuleCommandError::Refused {
                environment,
                rule,
                reason: "it is not armed".to_owned(),
            }),
        }
    }

    async fn fire(
        &self,
        environment: EnvironmentName,
        name: RuleName,
        from: ChangeSource,
    ) -> Result<(), FireRuleError> {
        use gaslightmq_host::FireRuleError as Host;
        let found = self.commanded_rule(&environment, &name).await;
        found.map_err(|missing| missing.of_a_firing(&environment, &name))?;
        let refused = |reason: String| FireRuleError::Refused {
            environment: environment.clone(),
            rule: name.clone(),
            reason,
        };
        match self.host.fire(&environment, &name, from).await {
            Ok(()) => Ok(()),
            Err(Host::NotRunning { .. }) => Err(FireRuleError::NotRunning {
                environment: environment.clone(),
            }),
            Err(Host::NotArmed { .. }) => Err(refused("it is not armed".to_owned())),
            Err(Host::NotFired { .. }) => Err(refused(
                "it fires no more: its lifetime has ended, or its budget has no firing free".to_owned(),
            )),
            Err(Host::NeedsCall { error }) => Err(refused(error.to_string())),
            Err(Host::IncidentRejected { error, .. }) => Err(refused(error.to_string())),
        }
    }

    // Pads

    /// Hands an intent to the host, as one of `presence` when the request names the presence of its sender.
    async fn intent(
        &self,
        presence: Option<PresenceId>,
        environment: EnvironmentName,
        intent: &Intent,
        from: ChangeSource,
    ) -> Result<IntentEffect, IntentError> {
        use gaslightmq_host::IntentError as Host;
        let acted = match presence {
            Some(presence) => {
                let acted = self.host.send_intent_from(presence, &environment, intent, from);
                acted.await
            }
            None => self.host.send_intent(&environment, intent, from).await,
        };
        match acted {
            Ok(effect) => Ok(IntentEffect {
                rule: effect.rule.map(status),
                found: effect.found.map(revision),
                made: effect.made,
                changed: effect.changed,
                hold: effect.hold,
            }),
            Err(Host::NotRunning { environment }) => Err(IntentError::NotRunning { environment }),
            Err(Host::UnknownLayout { layout }) => Err(IntentError::UnknownLayout { layout }),
            Err(Host::StoreFailed { reason }) => Err(IntentError::StoreFailed { reason }),
            Err(Host::Refused { reason }) => Err(IntentError::Refused { reason }),
        }
    }

    // Sessions

    fn sessions(&self, environment: EnvironmentName) -> Result<Vec<SessionStatus>, EnvironmentNotRunning> {
        match self.host.sessions(&environment) {
            Ok(sessions) => Ok(sessions.iter().map(session_status).collect()),
            Err(_) => Err(EnvironmentNotRunning { environment }),
        }
    }

    fn close_session(
        &self,
        environment: &EnvironmentName,
        connection: ConnectionNumber,
    ) -> Result<(), CloseSessionError> {
        use gaslightmq_host::CloseSessionError as Host;
        match self.host.close_session(environment, connection) {
            Ok(()) => Ok(()),
            Err(Host::NotRunning { environment }) => Err(CloseSessionError::NotRunning { environment }),
            Err(Host::NotOpen {
                environment,
                connection,
            }) => Err(CloseSessionError::NotFound {
                environment,
                connection,
            }),
        }
    }

    // Clients

    fn clients(&self, environment: EnvironmentName) -> Result<Vec<ClientStatus>, EnvironmentNotRunning> {
        match self.host.clients(&environment) {
            Ok(clients) => Ok(clients.iter().map(client_status).collect()),
            Err(_) => Err(EnvironmentNotRunning { environment }),
        }
    }

    // The journal

    /// The entries that the journal of the environment keeps, or those after the entry that the client read last.
    fn journal(
        &self,
        environment: EnvironmentName,
        after: Option<JournalEntryId>,
    ) -> Result<Vec<JournalEntry>, EnvironmentNotRunning> {
        self.host
            .journal(&environment, after)
            .map_err(|_| EnvironmentNotRunning { environment })
    }

    // Recordings

    // The capture of an environment

    fn start_capture(&self, environment: &EnvironmentName, from: ChangeSource) -> Result<(), StartCaptureError> {
        use gaslightmq_host::CaptureStartError as Host;
        self.host.start_capture(environment, from).map_err(|error| match error {
            Host::NotRunning { environment } => StartCaptureError::NotRunning { environment },
            Host::AlreadyCapturing { environment } => StartCaptureError::AlreadyCapturing { environment },
        })
    }

    fn stop_capture(
        &self,
        environment: &EnvironmentName,
        from: ChangeSource,
    ) -> Result<CapturedSteps, StopCaptureError> {
        use gaslightmq_host::CaptureStopError as Host;
        match self.host.stop_capture(environment, from) {
            Ok(captured) => Ok(CapturedSteps {
                steps: captured.steps().to_vec(),
                rules: captured.rules().to_vec(),
            }),
            Err(Host::NotRunning { environment }) => Err(StopCaptureError::NotRunning { environment }),
            Err(Host::NotCapturing { environment }) => Err(StopCaptureError::NotCapturing { environment }),
        }
    }

    async fn save_capture(&self, save: SaveCapture, from: ChangeSource) -> Result<Revised, SaveCaptureError> {
        use gaslightmq_host::CaptureSaveError as Host;
        let SaveCapture {
            environment,
            scenario,
            title,
        } = save;
        let saved = self.host.save_capture(&environment, scenario, title, from).await;
        saved.map(revised).map_err(|error| match error {
            Host::NotRunning { environment } => SaveCaptureError::NotRunning { environment },
            Host::NothingCaptured { environment } => SaveCaptureError::NothingCaptured { environment },
            Host::RuleChanged { environment, rule } => SaveCaptureError::RuleChanged { environment, rule },
            Host::NameTaken { rule, holder } => SaveCaptureError::NameTaken {
                name: rule.into(),
                holder: Some(rule_holder(holder)),
            },
            Host::NotCreated { error } => match error {
                CreateError::NameTaken { name } => SaveCaptureError::NameTaken {
                    name: reference(name),
                    holder: None,
                },
                CreateError::DoesNotFit { name, errors } => SaveCaptureError::DoesNotFit {
                    name: reference(name),
                    reason: each(&errors),
                },
                CreateError::ChangedOutside { name, reason } => SaveCaptureError::ChangedOutside {
                    name: reference(name),
                    reason,
                },
                CreateError::StoreFailed { name, reason } => SaveCaptureError::StoreFailed {
                    name: reference(name),
                    reason,
                },
            },
        })
    }

    // The recordings

    async fn start_recording(
        &self,
        environment: EnvironmentName,
        mode: Option<RecordingMode>,
        from: ChangeSource,
    ) -> Result<RecordingId, StartRecordingError> {
        use gaslightmq_host::RecordingStartError as Host;
        self.host
            .start_recording(&environment, mode, from)
            .await
            .map_err(|error| match error {
                Host::NotRunning { environment } => StartRecordingError::NotRunning { environment },
                Host::AlreadyRecording { environment, recording } => {
                    StartRecordingError::AlreadyRecording { environment, recording }
                }
                Host::StorageFailed { environment, reason } => {
                    StartRecordingError::StorageFailed { environment, reason }
                }
            })
    }

    async fn stop_recording(&self, environment: EnvironmentName) -> Result<RecordingEnd, StopRecordingError> {
        use gaslightmq_host::RecordingStopError as Host;
        match self.host.stop_recording(&environment).await {
            Ok(end) => Ok(recording_end(end)),
            Err(Host::NotRunning { environment }) => Err(StopRecordingError::NotRunning { environment }),
            Err(Host::NotRecording { environment }) => Err(StopRecordingError::NotRecording { environment }),
            Err(Host::CutShort { recording, reason }) => Err(StopRecordingError::CutShort { recording, reason }),
        }
    }

    async fn list_recordings(&self) -> Result<Vec<RecordingId>, ListRecordingsError> {
        use gaslightmq_engine::ListRecordingsError as Engine;
        self.host.recordings().await.map_err(|error| match error {
            Engine::StorageUnavailable { reason } => ListRecordingsError::StorageUnavailable { reason },
        })
    }

    async fn open_recording(&self, recording: &RecordingId) -> Result<RecordingStatus, OpenRecordingError> {
        use gaslightmq_engine::OpenRecordingError as Engine;
        let stored = self.host.open_recording(recording).await.map_err(|error| match error {
            Engine::NotFound { recording } => OpenRecordingError::NotFound { recording },
            Engine::Unreadable { recording, reason } => OpenRecordingError::Unreadable { recording, reason },
            Engine::StorageUnavailable { recording, reason } => {
                OpenRecordingError::StorageUnavailable { recording, reason }
            }
        })?;
        Ok(recording_status(stored))
    }

    async fn query_recording(&self, query: QueryRecording) -> Result<RecordedCalls, QueryRecordingError> {
        let queried = self
            .host
            .query_recording(&query.recording, &query.selector, query.draft.as_ref(), query.skip)
            .await
            .map_err(query_error)?;
        Ok(RecordedCalls {
            matched: queried.matched,
            calls: queried.calls,
            unreadable: queried.unreadable,
        })
    }

    async fn recording_index(
        &self,
        recording: &RecordingId,
        filter: &SelectorRef,
    ) -> Result<RecordingIndex, QueryRecordingError> {
        let indexed = self
            .host
            .recording_index(recording, filter)
            .await
            .map_err(query_error)?;
        let facets = indexed
            .facets
            .iter()
            .map(|facet| IndexFacet {
                field: facet.field(),
                values: facet
                    .values()
                    .iter()
                    .map(|value| IndexValue {
                        value: value.value().clone(),
                        calls: value.calls(),
                    })
                    .collect(),
                patterns: facet
                    .patterns()
                    .iter()
                    .map(|pattern| IndexPattern {
                        pattern: pattern.pattern().clone(),
                        values: u64::try_from(pattern.values()).unwrap_or(u64::MAX),
                        calls: pattern.calls(),
                    })
                    .collect(),
            })
            .collect();
        Ok(RecordingIndex {
            calls: indexed.facets.calls(),
            facets,
            unreadable: indexed.unreadable,
        })
    }

    // What runs in an environment

    /// The backend of an environment: its kind, its endpoints, its brokers and the incidents it can do.
    ///
    /// The brokers of an environment with a broker are the nodes of its World, each with the listener of its endpoint.
    /// The host does not tell the brokers of a real cluster yet, so a backend in front of one lists none.
    async fn backend(&self, environment: &EnvironmentName) -> Result<BackendStatus, EnvironmentNotRunning> {
        use gaslightmq_host::WorldError as Host;
        let not_running = |_| EnvironmentNotRunning {
            environment: environment.clone(),
        };
        let endpoints = self.host.endpoints(environment).map_err(not_running)?;
        let incidents = self.host.incident_support(environment).map_err(not_running)?;
        let mut addresses = BTreeMap::new();
        for endpoint in endpoints {
            let address = self.host.address_of(environment, endpoint).map_err(not_running)?;
            addresses.insert(endpoint, address.map(ListenAddress::from));
        }
        let (kind, brokers) = match self.host.world(environment).await {
            Ok(state) => {
                let listener = |broker| addresses.get(&Endpoint::Broker(broker)).copied().flatten();
                (BackendKind::Simulated, world::brokers(&state.world, listener))
            }
            Err(Host::NoBroker { .. }) => (BackendKind::Upstream, Vec::new()),
            // The World went with the broker that stopped, and its nodes with it.
            Err(Host::BrokerStopped { .. }) => (BackendKind::Simulated, Vec::new()),
            Err(Host::NotRunning { environment }) => return Err(EnvironmentNotRunning { environment }),
        };
        Ok(BackendStatus {
            kind,
            endpoints: addresses,
            brokers,
            incidents,
        })
    }

    // The World of an environment with a broker

    /// The state of the World of an environment, as the control plane shows it.
    async fn world(&self, environment: &EnvironmentName) -> Result<WorldState, WorldError> {
        match self.host.world(environment).await {
            Ok(state) => Ok(world::world_state(&state)),
            Err(error) => Err(world_error(error)),
        }
    }

    /// Sets the speed of the clock of an environment, or steps it, through the host, which records the change in
    /// the journal of the environment and tells whoever follows it that the World changed.
    async fn set_clock(&self, set: SetClock, from: ChangeSource) -> Result<ClockState, WorldError> {
        let SetClock { environment, change } = set;
        let changed = match change {
            ClockChange::Speed(speed) => self.host.set_clock_speed(&environment, speed, from).await,
            ClockChange::Step(by) => self.host.step_clock(&environment, by, from).await,
        };
        changed.map(world::clock_state).map_err(world_error)
    }

    /// The records of a partition of the World of an environment from an offset on, as the control plane shows them.
    /// The host gives as many as the request asks for, and no more than its configuration says.
    async fn preview_records(&self, preview: PreviewRecords) -> Result<PreviewedRecords, PreviewRecordsError> {
        use gaslightmq_host::PreviewRecordsError as Host;
        let PreviewRecords {
            environment,
            topic,
            partition,
            offset,
            count,
        } = preview;
        let partition = TopicPartition::new(topic, partition);
        let previewed = self.host.preview_records(&environment, &partition, offset, count);
        match previewed.await {
            Ok(previewed) => Ok(world::previewed_records(previewed)),
            Err(Host::NotRunning { environment }) => Err(PreviewRecordsError::NotRunning { environment }),
            Err(Host::NoBroker { environment }) => Err(PreviewRecordsError::NoBroker { environment }),
            Err(Host::BrokerStopped { environment }) => Err(PreviewRecordsError::BrokerStopped { environment }),
            Err(Host::UnknownPartition { environment, partition }) => {
                Err(PreviewRecordsError::UnknownPartition { environment, partition })
            }
        }
    }

    /// Hands one incident to the backend of an environment, through the host, which records what the backend applied
    /// in the journal of the environment.
    ///
    /// An incident by hand has no call that could name what it is about, so one that leaves something out is
    /// incomplete. An environment that does not run says so first, as for every command on something live.
    async fn apply_incident(
        &self,
        apply: ApplyIncident,
        from: ChangeSource,
    ) -> Result<ExpandedIncident, ApplyIncidentError> {
        use gaslightmq_host::ApplyIncidentError as Host;
        let ApplyIncident { environment, incident } = apply;
        if !self.host.running().contains(&environment) {
            return Err(ApplyIncidentError::NotRunning { environment });
        }
        let asked = incident.kind();
        let incident = match Incident::try_from(incident) {
            Ok(incident) => incident,
            Err(error) => {
                return Err(ApplyIncidentError::Incomplete {
                    environment,
                    reason: error.to_string(),
                });
            }
        };
        match self.host.apply_incident(&environment, incident, from).await {
            Ok(applied) => Ok(applied),
            Err(Host::NotRunning { environment }) => Err(ApplyIncidentError::NotRunning { environment }),
            Err(Host::Rejected {
                environment,
                error: IncidentRejection::Impossible { incident, reason },
            }) => Err(ApplyIncidentError::Impossible {
                environment,
                // The incident that cannot happen is the one that the request asked for, or one that follows from it.
                reason: if incident == asked {
                    reason
                } else {
                    format!("{incident} cannot happen: {reason}")
                },
            }),
            Err(Host::Rejected {
                environment,
                error: IncidentRejection::Unsupported { incidents },
            }) => Err(ApplyIncidentError::Unsupported {
                environment,
                incidents: incidents.iter().map(Requirement::kind).collect(),
            }),
        }
    }

    /// The worlds of the workspace, each by its name, with its title and its revision.
    async fn list_worlds(&self) -> Result<Vec<WorldSummary>, ListDefinitionsError> {
        definitions::worlds(&*self.host.workspace().await)
            .await
            .map_err(|reason| ListDefinitionsError::StoreFailed { reason })
    }

    /// Saves the World of an environment as a new world of the workspace, and answers with the world that the
    /// workspace has now.
    async fn save_world(&self, save: SaveWorld, from: ChangeSource) -> Result<WorldSummary, SaveWorldError> {
        use gaslightmq_host::WorldSaveError as Host;
        let SaveWorld {
            environment,
            name,
            title,
        } = save;
        let as_a_world = world::world_of_the_workspace(&name);
        let with_the_title = title.as_ref().map(world::title_of_the_workspace);
        let saved = self
            .host
            .save_world(&environment, as_a_world, with_the_title, from)
            .await;
        match saved {
            Ok(left) => Ok(WorldSummary {
                world: name,
                title,
                revision: revision(left),
            }),
            Err(Host::NotRunning { environment }) => Err(SaveWorldError::NotRunning { environment }),
            Err(Host::NoBroker { environment }) => Err(SaveWorldError::NoBroker { environment }),
            Err(Host::BrokerStopped { environment }) => Err(SaveWorldError::BrokerStopped { environment }),
            Err(Host::ReadOnly { .. }) => Err(SaveWorldError::ReadOnly { world: name }),
            Err(Host::NotCreated { error }) => Err(match error {
                CreateError::NameTaken { .. } => SaveWorldError::NameTaken { world: name },
                CreateError::DoesNotFit { errors, .. } => SaveWorldError::DoesNotFit {
                    world: name,
                    reason: each(&errors),
                },
                CreateError::ChangedOutside { reason, .. } => SaveWorldError::ChangedOutside { world: name, reason },
                CreateError::StoreFailed { reason, .. } => SaveWorldError::StoreFailed { world: name, reason },
            }),
        }
    }

    /// Seeds a new world of the workspace from a recording of the process, and answers with the world that the
    /// workspace has now, and whether it got the records.
    async fn seed_world(&self, seed: SeedWorld, from: ChangeSource) -> Result<SeededWorld, SeedWorldError> {
        use gaslightmq_host::WorldSeedError as Host;
        let SeedWorld {
            recording,
            name,
            title,
            records,
        } = seed;
        let asked = WorldSeed {
            name: world::world_of_the_workspace(&name),
            title: title.as_ref().map(world::title_of_the_workspace),
            takes: if records {
                SeedTakes::StructureAndRecords
            } else {
                SeedTakes::Structure
            },
        };
        match self.host.seed_world(&recording, asked, from).await {
            Ok(seeded) => Ok(SeededWorld {
                world: name,
                title,
                revision: revision(seeded.revision),
                records: seeded.took == SeedTakes::StructureAndRecords,
            }),
            Err(Host::NoRecording { recording }) => Err(SeedWorldError::NoRecording { recording }),
            Err(unread @ Host::RecordingNotRead { .. }) => Err(SeedWorldError::StoreFailed {
                world: name,
                reason: unread.to_string(),
            }),
            Err(Host::ReadOnly { .. }) => Err(SeedWorldError::ReadOnly { world: name }),
            Err(Host::NotCreated { error }) => Err(match error {
                CreateError::NameTaken { .. } => SeedWorldError::NameTaken { world: name },
                // What a recording shows of a cluster reads as the start of a World, so the workspace has no
                // reason to say this of a seed. It is no failure of its own on the control plane.
                CreateError::DoesNotFit { errors, .. } => SeedWorldError::StoreFailed {
                    world: name,
                    reason: each(&errors),
                },
                CreateError::ChangedOutside { reason, .. } => SeedWorldError::ChangedOutside { world: name, reason },
                CreateError::StoreFailed { reason, .. } => SeedWorldError::StoreFailed { world: name, reason },
            }),
        }
    }

    async fn parse(&self, environment: EnvironmentName, text: &str) -> Result<ParsedSentence, EnvironmentReadError> {
        match self.host.read_sentence(&environment, text).await {
            Ok(sentence) => Ok(parsed(&sentence)),
            Err(ReadSentenceError::NotRunning { environment }) => Err(EnvironmentReadError::NotRunning { environment }),
            Err(ReadSentenceError::StoreFailed { reason }) => {
                Err(EnvironmentReadError::StoreFailed { environment, reason })
            }
        }
    }

    // The state of the process

    /// An environment that runs, with what is live in it, or `None` when it does not run.
    pub(crate) async fn running_environment(
        &self,
        name: &EnvironmentName,
    ) -> Result<Option<RunningEnvironment>, String> {
        let rules = match self.host.rules_of(name).await {
            Ok(rules) => rules,
            Err(EnvironmentRulesError::NotRunning { .. }) => return Ok(None),
            Err(EnvironmentRulesError::StoreFailed { reason, .. }) => return Err(reason),
        };
        let (Ok(backend), Ok(sessions), Ok(recording), Some(scenario), Ok(capturing)) = (
            self.backend(name).await,
            self.host.sessions(name),
            self.host.recording(name),
            self.scenario_status(name),
            self.host.capturing(name),
        ) else {
            return Ok(None);
        };
        Ok(Some(RunningEnvironment {
            environment: name.clone(),
            backend,
            rules: rules.into_iter().map(status).collect(),
            sessions: sessions.iter().map(session_status).collect(),
            scenario,
            recording,
            capturing,
        }))
    }

    /// The whole state of the process: its run, every definition, and every environment that runs.
    ///
    /// # Errors
    ///
    /// What a store of the workspace said when it could not read.
    pub(crate) async fn state(&self) -> Result<ProcessState, String> {
        let definitions = definitions::every(&*self.host.workspace().await).await?;
        let mut environments = Vec::new();
        for name in self.host.running() {
            // An environment that stopped since the host named it is not part of the state.
            if let Some(environment) = self.running_environment(&name).await? {
                environments.push(environment);
            }
        }
        let workspace = self.workspace_status().await;
        Ok(ProcessState {
            run: run(self.host.run()),
            definitions,
            workspace,
            environments,
        })
    }

    /// The calls that a subscription follows, or `None` for a subscription to nothing.
    ///
    /// # Errors
    ///
    /// Why the subscription cannot be followed: the environment does not run, the selectors could not be read,
    /// or the selector does not resolve.
    pub(crate) async fn follow(
        &self,
        subscription: Subscription,
    ) -> Result<Option<(EnvironmentName, CallSubscription)>, String> {
        let Subscription::Calls { environment, selector } = subscription else {
            return Ok(None);
        };
        match self.host.follow_calls(&environment, &selector).await {
            Ok(calls) => Ok(Some((environment, calls))),
            Err(error) => Err(error.to_string()),
        }
    }
}

/// Why the World of an environment was not read, or its clock not changed, in the words of the control plane.
fn world_error(error: gaslightmq_host::WorldError) -> WorldError {
    use gaslightmq_host::WorldError as Host;
    match error {
        Host::NotRunning { environment } => WorldError::NotRunning { environment },
        Host::NoBroker { environment } => WorldError::NoBroker { environment },
        Host::BrokerStopped { environment } => WorldError::BrokerStopped { environment },
    }
}

/// A rule of an environment as the control plane hands it out.
pub(crate) fn status(rule: EnvironmentRule) -> RuleStatus {
    RuleStatus {
        rule: rule.rule,
        live: rule.live,
        state: rule.state,
        revision: revision(rule.revision),
    }
}

/// What a reload changed in one definition, as the control plane writes it.
fn definition_change(change: Changed) -> DefinitionChange {
    match change {
        Changed::Created(name) => DefinitionChange::Created(reference(name)),
        Changed::Updated(name) => DefinitionChange::Updated(reference(name)),
        Changed::Deleted(name) => DefinitionChange::Deleted(reference(name)),
    }
}

/// Why a command on a rule of an environment found no rule to act on.
enum NoRule {
    /// The environment does not run.
    NotRunning,
    /// Neither the workspace nor the environment has a rule of that name.
    NotFound,
    /// The store of the rules could not be read. `reason` says what it said.
    StoreFailed { reason: String },
}

impl NoRule {
    /// The error of an arm or a disarm that found no rule.
    fn of_a_command(self, environment: &EnvironmentName, rule: &RuleName) -> RuleCommandError {
        let (environment, rule) = (environment.clone(), rule.clone());
        match self {
            NoRule::NotRunning => RuleCommandError::NotRunning { environment },
            NoRule::NotFound => RuleCommandError::NotFound { environment, rule },
            NoRule::StoreFailed { reason } => RuleCommandError::StoreFailed { rule, reason },
        }
    }

    /// The error of a firing that found no rule.
    fn of_a_firing(self, environment: &EnvironmentName, rule: &RuleName) -> FireRuleError {
        let (environment, rule) = (environment.clone(), rule.clone());
        match self {
            NoRule::NotRunning => FireRuleError::NotRunning { environment },
            NoRule::NotFound => FireRuleError::NotFound { environment, rule },
            NoRule::StoreFailed { reason } => FireRuleError::StoreFailed { rule, reason },
        }
    }
}

/// An open session as the control plane hands it out.
pub(crate) fn session_status(session: &OpenSession) -> SessionStatus {
    SessionStatus {
        connection: session.connection(),
        address: session.address(),
        endpoint: session.endpoint(),
        opened: session.opened(),
        identity: session.is_identified().then(|| SessionIdentity {
            client: session.client().cloned(),
            software: session.software().cloned(),
        }),
    }
}

/// A client of an environment as the control plane hands it out.
fn client_status(client: &EnvironmentClient) -> ClientStatus {
    let learned = &client.learned;
    ClientStatus {
        client: client.client.client_id().cloned(),
        host: client.client.host(),
        software: client.traffic.software().cloned(),
        group: learned.groups().cloned().collect(),
        member: learned.member_ids().cloned().collect(),
        instance: learned.group_instance_ids().cloned().collect(),
        transactional_id: learned.transactional_ids().cloned().collect(),
        connections: client.connections.clone(),
        calls: client.traffic.apis().collect(),
        topics: client.traffic.topics().cloned().collect(),
    }
}

/// The sentence as the control plane hands it out.
fn parsed(sentence: &Sentence) -> ParsedSentence {
    ParsedSentence {
        rule: sentence.rule().cloned(),
        completions: sentence
            .completions()
            .iter()
            .map(|completion| WordCompletion {
                kind: word_kind(completion.kind()),
                word: completion.word().to_owned(),
                title: completion.title().map(ToOwned::to_owned),
                sentence: completion.sentence().to_owned(),
            })
            .collect(),
        unread: sentence
            .unread()
            .iter()
            .map(|unread| UnreadWord {
                word: unread.word().to_owned(),
                start: unread.span().start(),
                reason: unread.to_string(),
            })
            .collect(),
    }
}

/// What a completion is, as the control plane says it.
const fn word_kind(kind: CompletionKind) -> WordKind {
    match kind {
        CompletionKind::Lie => WordKind::Lie,
        CompletionKind::Preset => WordKind::Preset,
        CompletionKind::Api => WordKind::Api,
        CompletionKind::Selector => WordKind::Selector,
        CompletionKind::Topic => WordKind::Topic,
        CompletionKind::Group => WordKind::Group,
        CompletionKind::Client => WordKind::Client,
        CompletionKind::ErrorCode => WordKind::ErrorCode,
    }
}

/// The end of a recording, as the control plane says it.
const fn recording_end(end: gaslightmq_recording::End) -> RecordingEnd {
    use gaslightmq_recording::Ending;
    let ending = match end.ending {
        Ending::Stopped => RecordingEnding::Stopped,
        Ending::EnvironmentStopped => RecordingEnding::EnvironmentStopped,
        Ending::FellBehind => RecordingEnding::FellBehind,
    };
    RecordingEnd {
        ending,
        at: end.at,
        entries: end.entries,
        calls: end.calls,
    }
}

/// Why a recording was not queried, in the words of the control plane.
fn query_error(error: RecordingQueryError) -> QueryRecordingError {
    match error {
        RecordingQueryError::NotFound { recording } => QueryRecordingError::NotFound { recording },
        RecordingQueryError::Unreadable { recording, reason } => QueryRecordingError::Unreadable { recording, reason },
        RecordingQueryError::StorageUnavailable { recording, reason } => {
            QueryRecordingError::StorageUnavailable { recording, reason }
        }
        RecordingQueryError::Busy { recording, reason } => QueryRecordingError::Busy { recording, reason },
        RecordingQueryError::StoreFailed { reason } => QueryRecordingError::StoreFailed { reason },
        RecordingQueryError::Unresolved { error } => QueryRecordingError::DoesNotFit {
            reason: error.to_string(),
        },
    }
}

/// A recording as its storage holds it, as the control plane says it.
fn recording_status(stored: StoredRecording) -> RecordingStatus {
    use gaslightmq_recording::RecordedBackend;
    let StoredRecording { description, extent } = stored;
    let recording = description.id();
    let backend = match description.backend {
        RecordedBackend::Upstream => BackendKind::Upstream,
        RecordedBackend::Simulated => BackendKind::Simulated,
    };
    let scenario = description.scenario.map(|active| RecordedScenario {
        scenario: active.scenario,
        step: active.step,
    });
    RecordingStatus {
        description: RecordingDescription {
            recording,
            clock: description.clock,
            mode: description.mode,
            backend,
            written_by: description.written_by,
            armed: description.armed,
            scenario,
            journal_after: description.journal_after,
        },
        entries: extent.entries,
        end: extent.end.map(recording_end),
    }
}
