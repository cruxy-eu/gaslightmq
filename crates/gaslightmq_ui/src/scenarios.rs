//! What the Scenarios view shows of a scenario, what someone can do with it, how that reaches the control plane, and
//! what a capture of this tab captured, and what saving it does.

use std::collections::BTreeMap;

use gaslightmq_control_api::clock::TimeSpan;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::journal::Change;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Rule, RuleName};
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioName, ScenarioPosition, ScenarioRule, Step, Until};
use gaslightmq_control_api::selector::SelectorRef;

use crate::history::Subject;
use crate::process::rule_label;

/// A scenario of the workspace as one environment stands: whether it is the active one there, where its run
/// stands, and what someone can do with it.
///
/// The scenario is the definition that the workspace holds now. A scenario runs as it was activated, so the steps
/// of a run can differ from it: a step that the definition no longer has stands nowhere.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioPosition, ScenarioRule};
/// use gaslightmq_control_api::trigger::Seed;
/// use gaslightmq_ui::scenarios::{ScenarioCommand, ScenarioInEnvironment};
///
/// let environment: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let chain = Scenario::new(
///     "steady-jitter".parse().expect("a scenario name"),
///     Mode::Chain,
///     Seed::new(42),
///     Vec::<ScenarioRule>::new(),
/// )
/// .expect("a Chain without rules")
/// .with_title("Steady jitter".parse().expect("a scenario title"));
/// // The activation of the Chain was the last change of the scenario of the environment.
/// let activated = ScenarioStatus {
///     active: Some(ScenarioPosition { scenario: chain.name().clone(), step: None }),
///     revision: Revision::new(1),
/// };
///
/// let shown = ScenarioInEnvironment::new(&environment, &activated, &chain);
/// assert_eq!(shown.label(), "Steady jitter");
/// assert_eq!(shown.mode(), "Chain");
/// assert_eq!(shown.extent(), "0 rules");
/// assert!(shown.is_active());
/// assert_eq!(shown.commands(), [ScenarioCommand::Deactivate], "a Chain has no step to end");
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScenarioInEnvironment<'a> {
    environment: &'a EnvironmentName,
    status: &'a ScenarioStatus,
    scenario: &'a Scenario,
}

impl<'a> ScenarioInEnvironment<'a> {
    /// `scenario` in `environment`, whose scenario stands as `status` says.
    pub const fn new(environment: &'a EnvironmentName, status: &'a ScenarioStatus, scenario: &'a Scenario) -> Self {
        Self {
            environment,
            status,
            scenario,
        }
    }

    /// The scenario, as the workspace defines it now.
    pub const fn scenario(&self) -> &'a Scenario {
        self.scenario
    }

    /// The title of the scenario where it has one, and its name where it has none.
    pub fn label(&self) -> String {
        self.scenario
            .title()
            .map_or_else(|| self.scenario.name().to_string(), ToString::to_string)
    }

    /// The mode as the view names it: `Live`, `Chain` or `Sequence`.
    pub const fn mode(&self) -> &'static str {
        match self.scenario.mode() {
            Mode::Live => "Live",
            Mode::Chain => "Chain",
            Mode::Sequence(_) => "Sequence",
        }
    }

    /// Which rule wins a conflict in the mode of the scenario, in words.
    pub const fn conflict(&self) -> &'static str {
        match self.scenario.mode() {
            Mode::Live => "the rule armed most recently",
            Mode::Chain => "the rule listed first",
            Mode::Sequence(_) => "the rule listed first in the step, then in the scenario",
        }
    }

    /// How much the scenario holds, in a few words: the steps of a Sequence, and the rules of the others.
    pub fn extent(&self) -> String {
        let (count, one, many) = match self.scenario.mode() {
            Mode::Sequence(steps) => (steps.len(), "step", "steps"),
            Mode::Live | Mode::Chain => (self.scenario.rules().len(), "rule", "rules"),
        };
        format!("{count} {}", if count == 1 { one } else { many })
    }

    /// Whether the scenario is the active one of the environment.
    pub fn is_active(&self) -> bool {
        self.position().is_some()
    }

    /// The scenario that is active in the environment instead of this one, when another one is.
    pub fn other_active(&self) -> Option<&'a ScenarioName> {
        self.status
            .active
            .as_ref()
            .map(|active| &active.scenario)
            .filter(|active| *active != self.scenario.name())
    }

    /// Whether the scenario is an active Sequence that ran its last step: it stays active, with no step, until
    /// someone deactivates it.
    pub fn ran_last_step(&self) -> bool {
        !self.scenario.steps().is_empty() && self.position().is_some_and(|active| active.step.is_none())
    }

    /// Every step of a Sequence with where it stands, in the order of the steps.
    ///
    /// While the scenario is not the active one, every step is ahead. The steps before the one that runs are done.
    /// After the last step no step runs, and every step is done, though the scenario stays active.
    /// When the definition no longer has the step that runs, every step is ahead.
    pub fn steps(&self) -> Vec<StepInRun<'a>> {
        let steps = self.scenario.steps();
        let running = match self.position().map(|active| &active.step) {
            None => None,
            Some(None) => Some(steps.len()),
            Some(Some(step)) => steps.iter().position(|each| each.name() == step),
        };
        steps
            .iter()
            .enumerate()
            .map(|(index, step)| StepInRun {
                step,
                state: match running.map(|running| index.cmp(&running)) {
                    Some(std::cmp::Ordering::Less) => StepState::Done,
                    Some(std::cmp::Ordering::Equal) => StepState::Running,
                    Some(std::cmp::Ordering::Greater) | None => StepState::Ahead,
                },
            })
            .collect()
    }

    /// What someone can do with the scenario, as the scenario of the environment stands.
    ///
    /// A scenario that is not active activates, also while another one is: the control plane then refuses, and says
    /// which one is active. The active scenario deactivates, and steps while a step of it runs.
    pub fn commands(&self) -> Vec<ScenarioCommand> {
        match self.position() {
            Some(active) if active.step.is_some() => vec![ScenarioCommand::Step, ScenarioCommand::Deactivate],
            Some(_) => vec![ScenarioCommand::Deactivate],
            None => vec![ScenarioCommand::Activate],
        }
    }

    /// The operation that carries out `command`.
    ///
    /// It expects nothing until the view says [what it expects](ScenarioOperation::expecting), as it does for every
    /// change. A step and a deactivation name the environment alone: they mean its one active scenario.
    pub fn operation(&self, command: ScenarioCommand) -> ScenarioOperation {
        let environment = self.environment.clone();
        let expects = None;
        match command {
            ScenarioCommand::Activate => ScenarioOperation::Activate(ActivateScenario {
                environment,
                scenario: self.scenario.name().clone(),
                expects,
            }),
            ScenarioCommand::Step => ScenarioOperation::Step(StepScenario { environment, expects }),
            ScenarioCommand::Deactivate => ScenarioOperation::Deactivate(DeactivateScenario { environment, expects }),
        }
    }

    /// Where the scenario stands, while it is the active one.
    fn position(&self) -> Option<&'a ScenarioPosition> {
        self.status
            .active
            .as_ref()
            .filter(|active| &active.scenario == self.scenario.name())
    }
}

/// Where a step of a Sequence stands in the run of its scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepState {
    /// The step has not run: the scenario is not active, it runs an earlier step, or nothing ran it yet, as with the
    /// steps of a capture that nobody saved.
    Ahead,
    /// The step runs now.
    Running,
    /// The step ran, and ended.
    Done,
}

/// A step of a Sequence, with where it stands.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StepInRun<'a> {
    /// The step.
    pub step: &'a Step,
    /// Where it stands.
    pub state: StepState,
}

impl StepInRun<'_> {
    /// When the step ends, in words: `until 100 calls of order-producers`, `until refuse-with-not-leader fired 3
    /// times`, `until 20s passed`, or, for a step without a condition, `until someone steps or deactivates`.
    ///
    /// ```
    /// use gaslightmq_control_api::scenario::{Step, Until};
    /// use gaslightmq_control_api::trigger::Count;
    /// use gaslightmq_ui::scenarios::{StepInRun, StepState};
    ///
    /// let leader_churn = Step::new("leader-churn".parse().expect("a step name")).ending_on(Until::Firings {
    ///     count: Count::new(3).expect("a count"),
    ///     rule: "refuse-with-not-leader".parse().expect("a rule name"),
    /// });
    /// let back_to_normal = Step::new("back-to-normal".parse().expect("a step name"));
    ///
    /// let ahead = |step| StepInRun { step, state: StepState::Ahead };
    /// assert_eq!(ahead(&leader_churn).until(), "until refuse-with-not-leader fired 3 times");
    /// assert_eq!(ahead(&back_to_normal).until(), "until someone steps or deactivates");
    /// ```
    pub fn until(&self) -> String {
        match self.step.until() {
            Some(Until::Calls { count, selector }) => {
                let calls = if count.value() == 1 { "call" } else { "calls" };
                match selector {
                    SelectorRef::Named(name) => format!("until {} {calls} of {name}", count.value()),
                    SelectorRef::Inline(conditions) if conditions.is_empty() => {
                        format!("until {} {calls}", count.value())
                    }
                    SelectorRef::Inline(conditions) => format!("until {} {calls} of {conditions}", count.value()),
                }
            }
            Some(Until::Firings { count, rule }) if count.value() == 1 => format!("until {rule} fired once"),
            Some(Until::Firings { count, rule }) => format!("until {rule} fired {} times", count.value()),
            Some(Until::After(span)) => format!("until {span} passed"),
            None => "until someone steps or deactivates".to_owned(),
        }
    }
}

/// What someone can do with a scenario in an environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScenarioCommand {
    /// Activate the scenario. The control plane refuses it while another scenario is active.
    Activate,
    /// End the step that runs, and start the next one.
    Step,
    /// Deactivate the active scenario: every rule that it armed disarms.
    Deactivate,
}

impl ScenarioCommand {
    /// The command as a button says it.
    pub const fn name(self) -> &'static str {
        match self {
            ScenarioCommand::Activate => "Activate",
            ScenarioCommand::Step => "Step",
            ScenarioCommand::Deactivate => "Deactivate",
        }
    }
}

/// An operation on the scenario of an environment, as the Scenarios view sends it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScenarioOperation {
    /// Activate a scenario of the workspace.
    Activate(ActivateScenario),
    /// End the step that runs.
    Step(StepScenario),
    /// Deactivate the active scenario.
    Deactivate(DeactivateScenario),
}

impl ScenarioOperation {
    /// What the operation changes, which its revision belongs to: the scenario of its environment.
    pub fn subject(&self) -> Subject {
        match self {
            ScenarioOperation::Activate(ActivateScenario { environment, .. })
            | ScenarioOperation::Step(StepScenario { environment, .. })
            | ScenarioOperation::Deactivate(DeactivateScenario { environment, .. }) => Subject::scenario(environment),
        }
    }

    /// The same operation, expecting `expects` of the scenario of its environment: the run and the revision that the
    /// view showed.
    #[must_use]
    pub fn expecting(self, expects: Option<Expects>) -> Self {
        match self {
            ScenarioOperation::Activate(activate) => {
                ScenarioOperation::Activate(ActivateScenario { expects, ..activate })
            }
            ScenarioOperation::Step(step) => ScenarioOperation::Step(StepScenario { expects, ..step }),
            ScenarioOperation::Deactivate(deactivate) => {
                ScenarioOperation::Deactivate(DeactivateScenario { expects, ..deactivate })
            }
        }
    }
}

/// What the captures of this tab captured, by environment, for as long as the process keeps it.
///
/// A stop of a capture answers with the steps and the live rules that it captured, and the process keeps them until
/// a capture of the environment starts again, so someone can save them as a scenario, more than once. The tab keeps
/// what its own stops answered, and lets go of it when the process does: when a capture of the environment starts,
/// whoever starts it, when the environment stops, and when the process is another one.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::scenario::Step;
/// use gaslightmq_ui::scenarios::Captures;
///
/// let mut captures = Captures::default();
/// let environment: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let captured = CapturedSteps { steps: vec![Step::new("step-1".parse().expect("a step name"))], rules: Vec::new() };
/// captures.stopped(environment.clone(), captured.clone());
/// assert_eq!(captures.of(&environment), Some(&captured));
///
/// captures.apply(&StreamMessage::EnvironmentStopped { environment: environment.clone() });
/// assert_eq!(captures.of(&environment), None);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Captures {
    /// The run of the process that the captures belong to, once a snapshot named it.
    run: Option<RunId>,
    kept: BTreeMap<EnvironmentName, CapturedSteps>,
}

impl Captures {
    /// What the last stop of this tab captured in `environment`, while the process keeps it.
    pub fn of(&self, environment: &EnvironmentName) -> Option<&CapturedSteps> {
        self.kept.get(environment)
    }

    /// A stop of this tab answered with what the capture of `environment` captured.
    pub fn stopped(&mut self, environment: EnvironmentName, captured: CapturedSteps) {
        self.kept.insert(environment, captured);
    }

    /// Follows one message of the live stream: the process lets go of what a capture captured when a capture of the
    /// environment starts again, when the environment stops, and when it is another process.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(state) => {
                if self.run.is_some_and(|run| run != state.run) {
                    self.kept.clear();
                }
                self.run = Some(state.run);
            }
            StreamMessage::EnvironmentStopped { environment } => {
                self.kept.remove(environment);
            }
            StreamMessage::JournalEntry { environment, entry } if entry.change == Change::CaptureStarted => {
                self.kept.remove(environment);
            }
            _ => {}
        }
    }
}

/// What a capture captured, beside the environment that captured it: how long its steps run, and what a save does
/// with each rule that a step arms.
///
/// ```
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_control_api::scenario::{Step, Until};
/// use gaslightmq_ui::scenarios::CapturedInEnvironment;
///
/// let captured = CapturedSteps {
///     steps: vec![
///         Step::new("step-1".parse().expect("a step name")).ending_on(Until::After(TimeSpan::from_secs(2))),
///         Step::new("step-2".parse().expect("a step name")).ending_on(Until::After(TimeSpan::from_secs(3))),
///     ],
///     rules: Vec::new(),
/// };
/// assert_eq!(CapturedInEnvironment::new(&captured, &[]).length(), TimeSpan::from_secs(5));
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CapturedInEnvironment<'a> {
    captured: &'a CapturedSteps,
    rules: &'a [RuleStatus],
}

impl<'a> CapturedInEnvironment<'a> {
    /// What a capture captured, in an environment whose rules are `rules`.
    pub const fn new(captured: &'a CapturedSteps, rules: &'a [RuleStatus]) -> Self {
        Self { captured, rules }
    }

    /// The steps, in the order they ran.
    pub fn steps(&self) -> &'a [Step] {
        &self.captured.steps
    }

    /// What `step` arms, each by the title of the rule where it has one and by its name otherwise: the rule as the
    /// capture armed it, as the environment holds it now, or as `workspace` defines it.
    pub fn arms(&self, step: &Step, workspace: &[Rule]) -> Vec<String> {
        step.arm()
            .iter()
            .map(|rule| match rule {
                ScenarioRule::Owned(owned) => rule_label(owned),
                ScenarioRule::Named(name) => self
                    .captured
                    .rules
                    .iter()
                    .chain(self.rules.iter().map(|status| &status.rule))
                    .chain(workspace)
                    .find(|held| held.name() == name)
                    .map_or_else(|| name.to_string(), rule_label),
            })
            .collect()
    }

    /// How long the steps run together: each ends on the time until the next change.
    pub fn length(&self) -> TimeSpan {
        let millis = self
            .captured
            .steps
            .iter()
            .filter_map(|step| match step.until() {
                Some(Until::After(span)) => Some(span.as_millis()),
                _ => None,
            })
            .sum();
        TimeSpan::from_millis(millis)
    }

    /// Every rule that a step arms, in the order they first arm, with what a save does with it.
    ///
    /// A save keeps every live rule of the capture that the environment still holds as it was armed, creates the
    /// others in the workspace, and leaves a rule of the workspace as it is.
    pub fn rules(&self) -> Vec<(RuleName, RuleFate)> {
        let mut rules: Vec<(RuleName, RuleFate)> = Vec::new();
        for name in self.captured.steps.iter().flat_map(Step::arm).map(ScenarioRule::name) {
            if rules.iter().any(|(held, _)| held == name) {
                continue;
            }
            let captured_live = self.captured.rules.iter().any(|rule| rule.name() == name);
            let still_live = self
                .rules
                .iter()
                .any(|status| status.live && status.rule.name() == name);
            let fate = match (captured_live, still_live) {
                (true, true) => RuleFate::Kept,
                (true, false) => RuleFate::Created,
                (false, _) => RuleFate::OfTheWorkspace,
            };
            rules.push((name.clone(), fate));
        }
        rules
    }
}

/// What saving a capture does with a rule that one of its steps arms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RuleFate {
    /// The live rule is kept: it leaves the live set of the environment for the workspace.
    Kept,
    /// The live rule is gone from the environment, and the save creates it in the workspace as it was armed.
    Created,
    /// The rule is a rule of the workspace already.
    OfTheWorkspace,
}

impl RuleFate {
    /// What the save does, in a few words.
    pub const fn text(self) -> &'static str {
        match self {
            RuleFate::Kept => "kept: it leaves the live set for the workspace",
            RuleFate::Created => "created in the workspace",
            RuleFate::OfTheWorkspace => "a rule of the workspace already",
        }
    }
}
