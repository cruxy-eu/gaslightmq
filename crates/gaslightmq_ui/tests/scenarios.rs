//! What the Scenarios view shows of a scenario and offers for it: where each step of a Sequence stands as the
//! scenario of the environment says, which commands someone has, which operation each sends with what it expects, and
//! how a capture that this tab stopped stays until the process lets go of it.

#![expect(
    clippy::unwrap_used,
    reason = "a panic is how a test fails, also in a helper outside a `#[test]` function"
)]

use std::collections::BTreeMap;

use gaslightmq_control_api::clock::Instant;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::IncidentSupport;
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioPosition, ScenarioRule, Step, Until};
use gaslightmq_control_api::trigger::{Count, Seed};
use gaslightmq_ui::history::{Change as HistoryChange, Outcome, Step as HistoryStep};
use gaslightmq_ui::scenarios::{
    Captures, ScenarioCommand, ScenarioOperation, StepState, commands, operation, step_states,
};
use gaslightmq_ui::{Live, UiConfiguration};

/// The run of the process, as its snapshot writes it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

/// The scenario `producer-recovers-from-leader-churn` of the specs: four steps, of which the last ends by hand.
fn leader_churn() -> Scenario {
    let refuse: gaslightmq_control_api::rule::RuleName = "refuse-with-not-leader".parse().unwrap();
    Scenario::new(
        "producer-recovers-from-leader-churn".parse().unwrap(),
        Mode::Sequence(vec![
            Step::new("warm-up".parse().unwrap()).ending_on(Until::After("10s".parse().unwrap())),
            Step::new("leader-churn".parse().unwrap())
                .arming([refuse.clone()])
                .ending_on(Until::Firings {
                    count: Count::new(3).unwrap(),
                    rule: refuse,
                }),
            Step::new("slow-recovery".parse().unwrap()).ending_on(Until::After("20s".parse().unwrap())),
            Step::new("back-to-normal".parse().unwrap()),
        ]),
        Seed::new(7),
        Vec::<ScenarioRule>::new(),
    )
    .unwrap()
}

#[test]
fn the_steps_before_the_one_that_runs_are_done_and_after_the_last_one_every_step_is() {
    let scenario = leader_churn();
    let at_leader_churn = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: Some("leader-churn".parse().unwrap()),
        }),
        revision: Revision::new(12),
    };
    // After the last step no step runs, and the scenario stays active.
    let past_the_last_step = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: None,
        }),
        revision: Revision::new(15),
    };
    let inactive = ScenarioStatus {
        active: None,
        revision: Revision::new(1),
    };

    assert_eq!(
        step_states(&scenario, &at_leader_churn),
        [StepState::Done, StepState::Running, StepState::Ahead, StepState::Ahead]
    );
    assert_eq!(step_states(&scenario, &past_the_last_step), [StepState::Done; 4]);
    assert_eq!(step_states(&scenario, &inactive), [StepState::Ahead; 4]);
}

#[test]
fn the_active_scenario_steps_while_a_step_runs_and_deactivates_and_any_other_activates() {
    let scenario = leader_churn();
    let running = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: Some("warm-up".parse().unwrap()),
        }),
        revision: Revision::new(12),
    };
    let past_the_last_step = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: None,
        }),
        revision: Revision::new(15),
    };
    // Another scenario is active: the view offers the activation, and the control plane refuses it plainly.
    let another_is_active = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: "steady-jitter".parse().unwrap(),
            step: None,
        }),
        revision: Revision::new(9),
    };

    assert_eq!(
        commands(scenario.name(), &running),
        [ScenarioCommand::Step, ScenarioCommand::Deactivate]
    );
    assert_eq!(
        commands(scenario.name(), &past_the_last_step),
        [ScenarioCommand::Deactivate]
    );
    assert_eq!(
        commands(scenario.name(), &another_is_active),
        [ScenarioCommand::Activate]
    );
}

#[test]
fn an_activation_expects_the_scenario_of_the_environment_as_the_tab_shows_it() {
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(StreamMessage::Snapshot(ProcessState {
        run: RUN.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: vec![RunningEnvironment {
            environment: environment.clone(),
            backend: BackendStatus {
                kind: BackendKind::Upstream,
                endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
                incidents: IncidentSupport::none(),
            },
            rules: Vec::new(),
            sessions: Vec::new(),
            scenario: ScenarioStatus {
                active: None,
                revision: Revision::new(1),
            },
            recording: None,
            capturing: false,
        }],
    }));
    let scenario = leader_churn();

    let activate = operation(&environment, scenario.name(), ScenarioCommand::Activate);
    let activate = activate.clone().expecting(live.expects(&activate.subject()));

    assert_eq!(
        activate,
        ScenarioOperation::Activate(ActivateScenario {
            environment,
            scenario: scenario.name().clone(),
            expects: Some(Expects {
                run: RUN.parse().unwrap(),
                revision: Revision::new(1),
            }),
        })
    );
}

#[test]
fn undo_deactivates_a_scenario_that_the_tab_activated_and_redo_starts_it_again() {
    let run: RunId = RUN.parse().unwrap();
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    let mut live = Live::new(&UiConfiguration::default());
    live.apply(StreamMessage::Snapshot(ProcessState {
        run,
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: Vec::new(),
    }));
    let activate = ActivateScenario {
        environment: environment.clone(),
        scenario: leader_churn().name().clone(),
        expects: Some(Expects {
            run,
            revision: Revision::new(1),
        }),
    };
    live.history_mut().record(HistoryStep::activated(
        activate.clone(),
        Revised {
            revision: Revision::new(12),
        },
    ));

    assert_eq!(
        live.history_mut().undo(),
        Some(HistoryChange::DeactivateScenario(DeactivateScenario {
            environment: environment.clone(),
            expects: Some(Expects {
                run,
                revision: Revision::new(12),
            }),
        }))
    );
    let report = live
        .history_mut()
        .settled(Outcome::Applied {
            revision: Revision::new(13),
        })
        .unwrap();
    assert_eq!(report.text, "Deactivated the scenario of orders-sim");
    assert_eq!(
        live.history_mut().redo(),
        Some(HistoryChange::ActivateScenario(ActivateScenario {
            expects: Some(Expects {
                run,
                revision: Revision::new(13),
            }),
            ..activate
        }))
    );
}

#[test]
fn what_a_stop_captured_stays_until_a_capture_of_the_environment_starts_again() {
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    let mut captures = Captures::default();
    let slow_then_refused = CapturedSteps {
        steps: vec![
            Step::new("step-1".parse().unwrap()).ending_on(Until::After("2s".parse().unwrap())),
            Step::new("step-2".parse().unwrap())
                .with_title("Armed slow-produce".parse().unwrap())
                .arming(["slow-produce"
                    .parse::<gaslightmq_control_api::rule::RuleName>()
                    .unwrap()])
                .ending_on(Until::After("3s".parse().unwrap())),
        ],
        rules: Vec::new(),
    };
    captures.stopped(environment.clone(), slow_then_refused.clone());

    // A save leaves what the process keeps, so it can be saved again under another name.
    assert_eq!(captures.of(&environment), Some(&slow_then_refused));

    // Someone, in this tab or another, starts a capture of the environment, and the process lets go of the last one.
    captures.apply(&StreamMessage::JournalEntry {
        environment: environment.clone(),
        entry: JournalEntry {
            id: JournalEntryId::new(42).unwrap(),
            at: Instant::ZERO,
            revision: None,
            from: ChangeSource::new(ChangeSurface::Pad),
            change: Change::CaptureStarted,
        },
    });
    assert_eq!(captures.of(&environment), None);
}
