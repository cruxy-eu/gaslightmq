//! What the Scenarios view shows of a scenario, what someone can do with it, how that reaches the control plane, and
//! what a capture of this tab captured.

use std::collections::BTreeMap;

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::journal::Change;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioName, Until};
use gaslightmq_control_api::selector::SelectorRef;

use crate::history::Subject;

/// A scenario's title where it has one, and its name where it has none.
///
/// ```
/// use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioRule};
/// use gaslightmq_control_api::trigger::Seed;
/// use gaslightmq_ui::scenarios::scenario_label;
///
/// let chain = Scenario::new(
///     "steady-jitter".parse().expect("a scenario name"),
///     Mode::Chain,
///     Seed::new(42),
///     Vec::<ScenarioRule>::new(),
/// )
/// .expect("a Chain without rules");
/// assert_eq!(scenario_label(&chain), "steady-jitter");
/// let titled = chain.with_title("Steady jitter".parse().expect("a scenario title"));
/// assert_eq!(scenario_label(&titled), "Steady jitter");
/// ```
pub fn scenario_label(scenario: &Scenario) -> String {
    scenario
        .title()
        .map_or_else(|| scenario.name().to_string(), ToString::to_string)
}

/// The mode as the view names it: `Live`, `Chain` or `Sequence`.
pub const fn mode_label(mode: &Mode) -> &'static str {
    match mode {
        Mode::Live => "Live",
        Mode::Chain => "Chain",
        Mode::Sequence(_) => "Sequence",
    }
}

/// Which rule wins a conflict in the mode, in words.
pub const fn conflict_text(mode: &Mode) -> &'static str {
    match mode {
        Mode::Live => "the rule armed most recently",
        Mode::Chain => "the rule listed first",
        Mode::Sequence(_) => "the rule listed first in the step, then in the scenario",
    }
}

/// How much a scenario holds, in a few words: the steps of a Sequence, and the rules of the others.
pub fn extent(scenario: &Scenario) -> String {
    let (count, one, many) = match scenario.mode() {
        Mode::Sequence(steps) => (steps.len(), "step", "steps"),
        Mode::Live | Mode::Chain => (scenario.rules().len(), "rule", "rules"),
    };
    format!("{count} {}", if count == 1 { one } else { many })
}

/// When a step ends, in words: `until 100 calls of order-producers`, `until refuse-with-not-leader fired 3 times`,
/// `until 20s passed`, or, for a step without a condition, `until someone steps or deactivates`.
///
/// ```
/// use gaslightmq_control_api::scenario::Until;
/// use gaslightmq_control_api::trigger::Count;
/// use gaslightmq_ui::scenarios::until_text;
///
/// assert_eq!(until_text(Some(&Until::After("20s".parse().expect("a time span")))), "until 20s passed");
/// let firings = Until::Firings {
///     count: Count::new(3).expect("a count"),
///     rule: "refuse-with-not-leader".parse().expect("a rule name"),
/// };
/// assert_eq!(until_text(Some(&firings)), "until refuse-with-not-leader fired 3 times");
/// assert_eq!(until_text(None), "until someone steps or deactivates");
/// ```
pub fn until_text(until: Option<&Until>) -> String {
    match until {
        Some(Until::Calls { count, selector }) => {
            let calls = if count.value() == 1 { "call" } else { "calls" };
            match selector {
                SelectorRef::Named(name) => format!("until {} {calls} of {name}", count.value()),
                SelectorRef::Inline(conditions) if conditions.is_empty() => format!("until {} {calls}", count.value()),
                SelectorRef::Inline(conditions) => format!("until {} {calls} of {conditions}", count.value()),
            }
        }
        Some(Until::Firings { count, rule }) if count.value() == 1 => format!("until {rule} fired once"),
        Some(Until::Firings { count, rule }) => format!("until {rule} fired {} times", count.value()),
        Some(Until::After(span)) => format!("until {span} passed"),
        None => "until someone steps or deactivates".to_owned(),
    }
}

/// Where a step of a Sequence stands in the run of its scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepState {
    /// The step has not run in this run, or the scenario is not active.
    Ahead,
    /// The step runs now.
    Running,
    /// The step ran, and ended.
    Done,
}

/// Where each step of `scenario` stands, in the order of its steps, as the scenario of an environment says.
///
/// While the scenario is not the active one, every step is ahead. The steps before the one that runs are done.
/// After the last step no step runs, and every step is done, though the scenario stays active.
/// A scenario runs as it was activated: when its definition no longer has the step that runs, no step of it stands
/// anywhere, and every one is ahead.
pub fn step_states(scenario: &Scenario, status: &ScenarioStatus) -> Vec<StepState> {
    let steps = scenario.steps();
    let Some(active) = status
        .active
        .as_ref()
        .filter(|active| &active.scenario == scenario.name())
    else {
        return vec![StepState::Ahead; steps.len()];
    };
    let running = match &active.step {
        Some(step) => match steps.iter().position(|each| each.name() == step) {
            Some(index) => index,
            None => return vec![StepState::Ahead; steps.len()],
        },
        None => steps.len(),
    };
    (0..steps.len())
        .map(|index| match index.cmp(&running) {
            std::cmp::Ordering::Less => StepState::Done,
            std::cmp::Ordering::Equal => StepState::Running,
            std::cmp::Ordering::Greater => StepState::Ahead,
        })
        .collect()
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

/// What someone can do with the scenario of that name, as the scenario of the environment stands.
///
/// A scenario that is not active activates, also while another one is: the control plane then refuses, and says
/// which one is active. The active scenario deactivates, and steps while a step of it runs.
pub fn commands(scenario: &ScenarioName, status: &ScenarioStatus) -> Vec<ScenarioCommand> {
    match &status.active {
        Some(active) if &active.scenario == scenario && active.step.is_some() => {
            vec![ScenarioCommand::Step, ScenarioCommand::Deactivate]
        }
        Some(active) if &active.scenario == scenario => vec![ScenarioCommand::Deactivate],
        _ => vec![ScenarioCommand::Activate],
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

/// The operation that carries out `command` on the scenario of that name in `environment`.
///
/// It expects nothing until the view says [what it expects](ScenarioOperation::expecting), as it does for every
/// change. A step and a deactivation name the environment alone: they mean its one active scenario.
pub fn operation(
    environment: &EnvironmentName,
    scenario: &ScenarioName,
    command: ScenarioCommand,
) -> ScenarioOperation {
    let environment = environment.clone();
    let expects = None;
    match command {
        ScenarioCommand::Activate => ScenarioOperation::Activate(ActivateScenario {
            environment,
            scenario: scenario.clone(),
            expects,
        }),
        ScenarioCommand::Step => ScenarioOperation::Step(StepScenario { environment, expects }),
        ScenarioCommand::Deactivate => ScenarioOperation::Deactivate(DeactivateScenario { environment, expects }),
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
