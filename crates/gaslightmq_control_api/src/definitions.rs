//! The definitions of the workspace: what the control plane lists, gets, creates, updates and deletes.

use std::fmt::{self, Debug};
use std::marker::PhantomData;

use gaslightmq_environment::{Environment, EnvironmentName, WorldName};
use gaslightmq_incident::IncidentKind;
use gaslightmq_rule::{Preset, PresetName, Rule, RuleName};
use gaslightmq_scenario::{Scenario, ScenarioName};
use gaslightmq_selector::{Selector, SelectorName};
use gaslightmq_surface::{LayoutName, PadLayout};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::scenarios::listed;
use crate::{AnyOperation, Expects, Operation, Revised, Revision, RuleHolder, RunId, WorldHeading, WorldSummary};

/// A kind of definition that the control plane lists, gets, creates, updates and deletes:
/// a [`Selector`], a [`Preset`], a [`Rule`], a [`Scenario`] or a [`PadLayout`].
///
/// The operations on definitions are generic over the kind, so each one answers with the type of its kind:
/// [`GetDefinition<Rule>`] answers with a [`Rule`].
/// An environment is a definition too, and the control plane only lists and gets it, with whether it runs.
/// See [`ListEnvironments`](crate::ListEnvironments).
///
/// Nothing outside this crate implements the trait.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::Rule;
/// use gaslightmq_control_api::selector::Selector;
///
/// fn edited_through_the_control_plane<D: EditableDefinition>() {}
///
/// edited_through_the_control_plane::<Selector>();
/// edited_through_the_control_plane::<Rule>();
/// ```
pub trait EditableDefinition: Clone + Debug + PartialEq + Serialize + DeserializeOwned {
    /// The name of a definition of this kind, which every operation names it by.
    type Name: Clone + Debug + PartialEq + Serialize + DeserializeOwned + Into<DefinitionRef>;

    /// The name of the definition.
    fn name(&self) -> &Self::Name;

    /// The definition, as one of any kind.
    fn into_any(self) -> AnyDefinition;
}

/// Makes a definition type editable: the type of its name, and its variant of [`AnyDefinition`].
macro_rules! editable {
    ($($definition:ident, $name:ident => $variant:ident;)*) => {
        $(
            impl EditableDefinition for $definition {
                type Name = $name;

                fn name(&self) -> &$name {
                    $definition::name(self)
                }

                fn into_any(self) -> AnyDefinition {
                    AnyDefinition::$variant(self)
                }
            }
        )*
    };
}

editable! {
    Selector, SelectorName => Selector;
    Preset, PresetName => Preset;
    Rule, RuleName => Rule;
    Scenario, ScenarioName => Scenario;
    PadLayout, LayoutName => Layout;
}

/// One definition of the workspace, of any kind.
///
/// A message that speaks about definitions of every kind carries one of these:
/// the [definition that changed](crate::StreamMessage::DefinitionChanged).
///
/// With `serde`, it is a map with one entry: the kind, and the form of the definition.
/// `{ "rule": { "name": "slow-order-producers", … } }`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AnyDefinition {
    /// A selector.
    Selector(Selector),
    /// A preset.
    Preset(Preset),
    /// A rule of the workspace.
    Rule(Rule),
    /// A scenario.
    Scenario(Scenario),
    /// A pad layout.
    Layout(PadLayout),
    /// An environment.
    Environment(Environment),
    /// A world, by its name and its title: the control plane carries no world definition.
    World(WorldHeading),
}

impl AnyDefinition {
    /// The name of the definition, with its kind.
    pub fn name(&self) -> DefinitionRef {
        match self {
            AnyDefinition::Selector(selector) => selector.name().clone().into(),
            AnyDefinition::Preset(preset) => preset.name().clone().into(),
            AnyDefinition::Rule(rule) => rule.name().clone().into(),
            AnyDefinition::Scenario(scenario) => scenario.name().clone().into(),
            AnyDefinition::Layout(layout) => layout.name().clone().into(),
            AnyDefinition::Environment(environment) => environment.name().clone().into(),
            AnyDefinition::World(world) => world.name.clone().into(),
        }
    }
}

/// The name of one definition of the workspace, with its kind: `rule "slow-order-producers"`.
///
/// A name is unique within its kind, so a selector and a rule can share one.
/// An answer that speaks about definitions of several kinds, such as the users of a selector, names each with its kind.
///
/// With `serde`, it is a map with one entry: the kind, and the name. `{ "rule": "slow-order-producers" }`
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::RuleName;
/// use gaslightmq_control_api::selector::SelectorName;
///
/// let selector = DefinitionRef::from("order-producers".parse::<SelectorName>().expect("a selector name"));
/// let rule = DefinitionRef::from("order-producers".parse::<RuleName>().expect("a rule name"));
///
/// assert_ne!(selector, rule);
/// assert_eq!(rule.to_string(), "rule \"order-producers\"");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DefinitionRef {
    /// The name of a selector.
    Selector(SelectorName),
    /// The name of a preset.
    Preset(PresetName),
    /// The name of a rule.
    Rule(RuleName),
    /// The name of a scenario.
    Scenario(ScenarioName),
    /// The name of a pad layout.
    Layout(LayoutName),
    /// The name of an environment.
    Environment(EnvironmentName),
    /// The name of a world.
    World(WorldName),
}

/// Writes the kind and the name in quotes: `rule "slow-order-producers"`.
impl fmt::Display for DefinitionRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, name) = match self {
            DefinitionRef::Selector(name) => ("selector", name.as_str()),
            DefinitionRef::Preset(name) => ("preset", name.as_str()),
            DefinitionRef::Rule(name) => ("rule", name.as_str()),
            DefinitionRef::Scenario(name) => ("scenario", name.as_str()),
            DefinitionRef::Layout(name) => ("layout", name.as_str()),
            DefinitionRef::Environment(name) => ("environment", name.as_str()),
            DefinitionRef::World(name) => ("world", name.as_str()),
        };
        write!(f, "{kind} {name:?}")
    }
}

impl From<SelectorName> for DefinitionRef {
    fn from(name: SelectorName) -> Self {
        DefinitionRef::Selector(name)
    }
}

impl From<PresetName> for DefinitionRef {
    fn from(name: PresetName) -> Self {
        DefinitionRef::Preset(name)
    }
}

impl From<RuleName> for DefinitionRef {
    fn from(name: RuleName) -> Self {
        DefinitionRef::Rule(name)
    }
}

impl From<ScenarioName> for DefinitionRef {
    fn from(name: ScenarioName) -> Self {
        DefinitionRef::Scenario(name)
    }
}

impl From<LayoutName> for DefinitionRef {
    fn from(name: LayoutName) -> Self {
        DefinitionRef::Layout(name)
    }
}

impl From<EnvironmentName> for DefinitionRef {
    fn from(name: EnvironmentName) -> Self {
        DefinitionRef::Environment(name)
    }
}

impl From<WorldName> for DefinitionRef {
    fn from(name: WorldName) -> Self {
        DefinitionRef::World(name)
    }
}

/// A definition of the workspace, with what the process keeps beside it: its revision, and whether a write of it
/// would lose a comment.
///
/// A definition holds what a person writes, and nothing else.
/// Live state travels beside it, never inside it: the definition is one key, and its [`Revision`] is a key next to
/// it, as is whether a write would lose a comment that someone wrote in its file.
///
/// With `serde`, it is a map of its fields:
/// `{ "definition": { "name": "slow-order-producers", … }, "revision": 7, "loses-comment": true }`.
/// A definition whose write loses nothing leaves `loses-comment` out.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::{PresetName, Rule};
/// use gaslightmq_control_api::selector::SelectorName;
///
/// let definition = Rule::new(
///     "slow-order-producers".parse().expect("a rule name"),
///     "order-producers".parse::<SelectorName>().expect("a selector name"),
///     "delay-1s".parse::<PresetName>().expect("a preset name"),
/// );
/// let held = DefinitionStatus { definition, revision: Revision::new(7), loses_comment: false };
/// assert_eq!(
///     serde_json::to_value(&held).expect("an answer has a form"),
///     serde_json::json!({
///         "definition": { "name": "slow-order-producers", "selector": "order-producers", "action": "delay-1s" },
///         "revision": 7,
///     }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefinitionStatus<D> {
    /// The definition, as its file holds it.
    pub definition: D,
    /// The revision of the definition: the number of the change that last created or updated it.
    pub revision: Revision,
    /// Whether a write of the definition would lose a comment that someone wrote inside it, in its file.
    /// A write puts the definition in its own written form, so the UI asks before it saves an edit of it.
    #[serde(rename = "loses-comment", default, skip_serializing_if = "std::ops::Not::not")]
    pub loses_comment: bool,
}

/// Every definition of the workspace, by kind, each with its revision.
///
/// The [state of a process](crate::ProcessState) carries them, so a client that connects knows the workspace at once.
/// A definition travels as its file holds it, with its revision beside it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Definitions {
    /// Every selector.
    pub selectors: Vec<DefinitionStatus<Selector>>,
    /// Every preset.
    pub presets: Vec<DefinitionStatus<Preset>>,
    /// Every rule of the workspace. Live rules belong to an environment, and are not here.
    pub rules: Vec<DefinitionStatus<Rule>>,
    /// Every scenario.
    pub scenarios: Vec<DefinitionStatus<Scenario>>,
    /// Every pad layout.
    pub layouts: Vec<DefinitionStatus<PadLayout>>,
    /// Every environment, whether it runs or not.
    pub environments: Vec<DefinitionStatus<Environment>>,
    /// Every world, by its name, with its title and its revision, and nothing of its content.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worlds: Vec<WorldSummary>,
}

/// List every definition of a kind in the workspace.
///
/// The answer holds each definition as its file holds it, with its revision beside it.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::Rule;
///
/// let request = AnyOperation::from(ListDefinitions::<Rule>::new());
/// assert_eq!(request, AnyOperation::ListRules(ListDefinitions::new()));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct ListDefinitions<D> {
    #[serde(skip)]
    kind: PhantomData<D>,
}

impl<D> ListDefinitions<D> {
    /// Ask for the definitions of the kind `D`.
    pub const fn new() -> Self {
        Self { kind: PhantomData }
    }
}

impl<D> Default for ListDefinitions<D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<D: EditableDefinition> Operation for ListDefinitions<D>
where
    Self: Into<AnyOperation>,
{
    type Answer = Vec<DefinitionStatus<D>>;
    type Error = ListDefinitionsError;
}

/// Get the definition of a kind that has a name.
///
/// The answer is the definition as its file holds it, with its revision beside it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct GetDefinition<D: EditableDefinition> {
    /// The name of the definition.
    pub name: D::Name,
}

impl<D: EditableDefinition> Operation for GetDefinition<D>
where
    Self: Into<AnyOperation>,
{
    type Answer = DefinitionStatus<D>;
    type Error = GetDefinitionError;
}

/// Create a definition in the workspace, under a name that no definition of its kind has.
///
/// A create expects nothing: it refuses a name that is taken, so it never overwrites.
/// It answers with the revision of the new definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct CreateDefinition<D: EditableDefinition> {
    /// The definition, with its name.
    pub definition: D,
}

impl<D: EditableDefinition> Operation for CreateDefinition<D>
where
    Self: Into<AnyOperation>,
{
    type Answer = Revised;
    type Error = CreateDefinitionError;
}

/// Replace the definition that has the name of this one: everything but the name changes, the title included.
///
/// Nothing renames a definition.
/// The update answers with the revision that the definition has from then on.
///
/// With `serde`, an update that expects nothing leaves `expects` out.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::{PresetName, Rule};
/// use gaslightmq_control_api::selector::SelectorName;
///
/// let definition = Rule::new(
///     "slow-order-producers".parse().expect("a rule name"),
///     "order-producers".parse::<SelectorName>().expect("a selector name"),
///     "delay-1s".parse::<PresetName>().expect("a preset name"),
/// );
/// // The UI says what it saw: the run of its snapshot, and the revision beside the rule.
/// let run: RunId = "4be0643f1d98573b97cdca98a65347dd".parse().expect("a run ID");
/// let expects = Some(Expects { run, revision: Revision::new(7) });
/// let request = OperationRequest::new(RequestSurface::Ui, UpdateDefinition { expects, definition });
/// assert_eq!(
///     serde_json::to_value(request).expect("a request has a form"),
///     serde_json::json!({
///         "from": { "surface": "ui" },
///         "operation": "update-rule",
///         "expects": { "run": "4be0643f1d98573b97cdca98a65347dd", "revision": 7 },
///         "definition": { "name": "slow-order-producers", "selector": "order-producers", "action": "delay-1s" },
///     }),
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct UpdateDefinition<D: EditableDefinition> {
    /// What the update [expects](Expects) of the definition it replaces, or `None` when the last change wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expects: Option<Expects>,
    /// The definition as it is to be, with the name of the one it replaces.
    pub definition: D,
}

impl<D: EditableDefinition> Operation for UpdateDefinition<D>
where
    Self: Into<AnyOperation>,
{
    type Answer = Revised;
    type Error = UpdateDefinitionError;
}

/// Delete the definition of a kind that has a name, when no other definition uses it.
///
/// The delete answers with the revision of the delete, which nothing has afterwards:
/// a definition that someone makes again under the name is another definition, with a higher revision.
///
/// With `serde`, a delete that expects nothing leaves `expects` out.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub struct DeleteDefinition<D: EditableDefinition> {
    /// The name of the definition.
    pub name: D::Name,
    /// What the delete [expects](Expects) of the definition it removes, or `None` when the last change wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expects: Option<Expects>,
}

impl<D: EditableDefinition> Operation for DeleteDefinition<D>
where
    Self: Into<AnyOperation>,
{
    type Answer = Revised;
    type Error = DeleteDefinitionError;
}

/// Why the control plane did not [list](ListDefinitions) the definitions of a kind.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
///
/// let error = ListDefinitionsError::StoreFailed { reason: "permission denied".to_owned() };
/// assert_eq!(error.to_string(), "the definitions were not listed: permission denied");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ListDefinitionsError {
    /// The store of the kind could not read its definitions. `reason` is what the store said.
    #[error("the definitions were not listed: {reason}")]
    StoreFailed { reason: String },
}

/// Why the control plane did not [get](GetDefinition) a definition.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::RuleName;
///
/// let name: RuleName = "slow-order-producers".parse().expect("a rule name");
/// let error = GetDefinitionError::NotFound { name: name.into() };
/// assert_eq!(error.to_string(), "rule \"slow-order-producers\" does not exist");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum GetDefinitionError {
    /// No definition of the kind has the name.
    #[error("{name} does not exist")]
    NotFound { name: DefinitionRef },
    /// The store of the kind could not read its definitions. `reason` is what the store said.
    #[error("{name} was not read: {reason}")]
    StoreFailed { name: DefinitionRef, reason: String },
}

/// Why the control plane did not [create](CreateDefinition) a definition.
///
/// A create that fails changed nothing.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::RuleName;
///
/// let name: RuleName = "slow-order-producers".parse().expect("a rule name");
/// let error = CreateDefinitionError::DoesNotFit {
///     name: name.into(),
///     reason: "rule \"slow-order-producers\" refers to selector \"order-producers\", which does not exist".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "rule \"slow-order-producers\" does not fit the workspace: \
///      rule \"slow-order-producers\" refers to selector \"order-producers\", which does not exist",
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum CreateDefinitionError {
    /// A definition of the kind has the name already, or for a rule, a live rule of an environment or a rule that a
    /// scenario owns. Creating never overwrites it. A rule of the workspace is in every environment, so it never
    /// stands next to a live rule of its name, and rule names are unique among all rules.
    #[error("{name} {}", exists(.holder.as_ref()))]
    NameTaken {
        name: DefinitionRef,
        /// What holds a rule of the name outside the workspace, or `None` when the workspace has the name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<RuleHolder>,
    },
    /// The definitions of the workspace would not fit each other with this one.
    /// `reason` says everything that would be wrong.
    #[error("{name} does not fit the workspace: {reason}")]
    DoesNotFit { name: DefinitionRef, reason: String },
    /// Someone changed the file where the definition would go since the process read it, and the process wrote
    /// nothing. A [reload](crate::ReloadWorkspace) takes the edit in, and the create can come again on top of it.
    /// `reason` says which file changed, and how: its bytes changed, it is gone, or it exists now.
    #[error("{name} was not created, because {reason}")]
    ChangedOutside { name: DefinitionRef, reason: String },
    /// A store could not read its definitions, or could not keep this one. `reason` is what the store said.
    #[error("{name} was not created: {reason}")]
    StoreFailed { name: DefinitionRef, reason: String },
}

/// Why the control plane did not [update](UpdateDefinition) a definition.
///
/// An update that fails changed nothing.
/// With `serde`, the update of a definition that changed since is
/// `{ "error": "changed", "name": { "rule": "slow-order-producers" }, "revision": 9 }`.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::PresetName;
///
/// let name: PresetName = "blackhole".parse().expect("a preset name");
/// let error = UpdateDefinitionError::NotFound { name: name.into() };
/// assert_eq!(error.to_string(), "preset \"blackhole\" does not exist");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum UpdateDefinitionError {
    /// No definition of the kind has the name. Updating never creates one.
    #[error("{name} does not exist")]
    NotFound { name: DefinitionRef },
    /// The change expects another revision than the definition has: someone changed the definition since.
    /// `revision` is the one it has now.
    #[error("{name} changed since: it has revision {revision} now")]
    Changed { name: DefinitionRef, revision: Revision },
    /// The change expects a revision of another run than the run of the process, which is `run`:
    /// the process started again since the sender read.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// The definitions of the workspace would not fit each other with the change:
    /// the definition itself, or the definitions that use it. `reason` says everything that would be wrong.
    #[error("{name} does not fit the workspace: {reason}")]
    DoesNotFit { name: DefinitionRef, reason: String },
    /// The definition is a scenario that would own a rule of the name `name`, which a live rule of an environment
    /// has. Rule names are unique among all rules.
    #[error("{name} {}", exists(Some(.holder)))]
    NameTaken { name: DefinitionRef, holder: RuleHolder },
    /// A live rule that is armed in the environment would not fit the workspace with the change, so it could not
    /// follow it: the rule could not fire with the selector or the preset as the change leaves it.
    /// Disarm or delete the live rule first. `reason` says what is wrong with it.
    #[error(
        "{name} was not updated: rule {:?}, which is armed in environment {:?}, would not fit it: {reason}",
        .rule.as_str(),
        .environment.as_str()
    )]
    LiveRuleDoesNotFit {
        name: DefinitionRef,
        environment: EnvironmentName,
        rule: RuleName,
        reason: String,
    },
    /// A rule that is armed in the environment would fire an incident with the change, and the backend of that
    /// environment cannot apply it: the change makes the rule one that fires an incident, or gives it such a preset.
    /// `incidents` lists every incident that the backend cannot apply, in the order of their kinds.
    /// Incidents need a broker, so no such rule is armed in front of a real cluster: disarm the rule there first.
    #[error(
        "{name} was not updated: rule {:?}, which is armed in environment {:?}, would fire what its backend cannot \
         apply: {}",
        .rule.as_str(),
        .environment.as_str(),
        listed(.incidents)
    )]
    Unsupported {
        name: DefinitionRef,
        environment: EnvironmentName,
        rule: RuleName,
        incidents: Vec<IncidentKind>,
    },
    /// Someone changed the file of the definition since the process read it, and the process wrote nothing.
    /// A [reload](crate::ReloadWorkspace) takes the edit in, and the update can come again on top of it.
    /// `reason` says which file changed, and how: its bytes changed, it is gone, or it exists now.
    #[error("{name} was not updated, because {reason}")]
    ChangedOutside { name: DefinitionRef, reason: String },
    /// A store could not read its definitions, or could not keep the change. `reason` is what the store said.
    #[error("{name} was not updated: {reason}")]
    StoreFailed { name: DefinitionRef, reason: String },
}

/// Why the control plane did not [delete](DeleteDefinition) a definition.
///
/// A delete that fails changed nothing.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::rule::RuleName;
/// use gaslightmq_control_api::selector::SelectorName;
///
/// let selector: SelectorName = "order-producers".parse().expect("a selector name");
/// let rule: RuleName = "slow-order-producers".parse().expect("a rule name");
/// let error = DeleteDefinitionError::InUse { name: selector.into(), users: vec![rule.into()] };
/// assert_eq!(error.to_string(), "selector \"order-producers\" is used by rule \"slow-order-producers\"");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case", deny_unknown_fields)]
pub enum DeleteDefinitionError {
    /// No definition of the kind has the name.
    #[error("{name} does not exist")]
    NotFound { name: DefinitionRef },
    /// The change expects another revision than the definition has: someone changed the definition since.
    /// `revision` is the one it has now.
    #[error("{name} changed since: it has revision {revision} now")]
    Changed { name: DefinitionRef, revision: Revision },
    /// The change expects a revision of another run than the run of the process, which is `run`:
    /// the process started again since the sender read.
    #[error("the change expects a revision of another run than {run}, which is the run of the process")]
    OtherRun { run: RunId },
    /// Other definitions refer to this one, and would refer to nothing without it. `users` names each of them.
    #[error("{name} is used by {}", all(.users))]
    InUse {
        name: DefinitionRef,
        users: Vec<DefinitionRef>,
    },
    /// A live rule that is armed in the environment uses the definition, and would not fit the workspace without it.
    /// Disarm or delete the live rule first. `reason` says what is wrong with it.
    #[error(
        "{name} was not deleted: rule {:?}, which is armed in environment {:?}, would not fit it: {reason}",
        .rule.as_str(),
        .environment.as_str()
    )]
    LiveRuleDoesNotFit {
        name: DefinitionRef,
        environment: EnvironmentName,
        rule: RuleName,
        reason: String,
    },
    /// Someone changed the file of the definition since the process read it, and the process wrote nothing.
    /// A [reload](crate::ReloadWorkspace) takes the edit in, and the delete can come again on top of it.
    /// `reason` says which file changed, and how: its bytes changed, it is gone, or it exists now.
    #[error("{name} was not deleted, because {reason}")]
    ChangedOutside { name: DefinitionRef, reason: String },
    /// A store could not read its definitions, or could not remove this one. `reason` is what the store said.
    #[error("{name} was not deleted: {reason}")]
    StoreFailed { name: DefinitionRef, reason: String },
}

/// The definitions as a sentence lists them: `a`, `a and b`, or `a, b and c`.
fn all(users: &[DefinitionRef]) -> String {
    let names: Vec<String> = users.iter().map(ToString::to_string).collect();
    match names.as_slice() {
        [] => String::new(),
        [only] => only.clone(),
        [first @ .., last] => format!("{} and {last}", first.join(", ")),
    }
}

/// What has the name of a definition: a live rule of an environment, or the workspace.
fn exists(holder: Option<&RuleHolder>) -> String {
    match holder {
        Some(RuleHolder::Environment(environment)) => {
            format!("is the name of a live rule of environment {:?}", environment.as_str())
        }
        Some(RuleHolder::Scenario(scenario)) => format!("is the name of a rule of scenario {:?}", scenario.as_str()),
        None => "exists already".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(name: &str) -> DefinitionRef {
        DefinitionRef::from(name.parse::<RuleName>().unwrap())
    }

    #[test]
    fn a_definition_in_use_names_every_user_as_a_sentence_does() {
        let selector = DefinitionRef::from("order-producers".parse::<SelectorName>().unwrap());
        let in_use = |users: Vec<DefinitionRef>| {
            DeleteDefinitionError::InUse {
                name: selector.clone(),
                users,
            }
            .to_string()
        };

        assert_eq!(
            in_use(vec![rule("a"), rule("b")]),
            "selector \"order-producers\" is used by rule \"a\" and rule \"b\""
        );
        assert_eq!(
            in_use(vec![rule("a"), rule("b"), rule("c")]),
            "selector \"order-producers\" is used by rule \"a\", rule \"b\" and rule \"c\""
        );
    }
}
