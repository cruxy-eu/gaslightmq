//! What the Scenarios view shows of a scenario and offers for it: where each step of a Sequence stands as the
//! scenario of the environment says, which commands someone has, which operation each sends with what it expects, and
//! how a capture that this tab stopped stays until the process lets go of it, and what saving it does with its rules.

use std::collections::BTreeMap;

use gaslightmq_control_api::clock::Instant;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::IncidentSupport;
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{PresetName, Rule, RuleName, RuleState};
use gaslightmq_control_api::scenario::{Mode, Scenario, ScenarioName, ScenarioPosition, ScenarioRule, Step, Until};
use gaslightmq_control_api::selector::SelectorName;
use gaslightmq_control_api::trigger::{Count, Seed};
use gaslightmq_ui::history::{Change as HistoryChange, Outcome, Step as HistoryStep};
use gaslightmq_ui::names::NameCheck;
use gaslightmq_ui::scenarios::{
    CapturedInEnvironment, Captures, RuleFate, ScenarioCommand, ScenarioInEnvironment, ScenarioNames,
    ScenarioOperation, StepState,
};
use gaslightmq_ui::{Live, UiConfiguration};

/// The run of the process, as its snapshot writes it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

#[test]
fn the_steps_before_the_one_that_runs_are_done_and_after_the_last_one_every_step_is() {
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    // The scenario `producer-recovers-from-leader-churn` of the specs, whose last step ends by hand.
    let refuse: RuleName = "refuse-with-not-leader".parse().unwrap();
    let scenario = Scenario::new(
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
    .unwrap();
    // Where the scenario stands decides every state here, and its revision decides none.
    let revision = Revision::new(1);
    let at_leader_churn = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: Some("leader-churn".parse().unwrap()),
        }),
        revision,
    };
    // After the last step no step runs, and the scenario stays active.
    let past_the_last_step = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: None,
        }),
        revision,
    };
    let inactive = ScenarioStatus { active: None, revision };
    let states = |status: &ScenarioStatus| -> Vec<StepState> {
        ScenarioInEnvironment::new(&environment, status, &scenario)
            .steps()
            .into_iter()
            .map(|step| step.state)
            .collect()
    };

    assert_eq!(
        states(&at_leader_churn),
        [StepState::Done, StepState::Running, StepState::Ahead, StepState::Ahead]
    );
    assert_eq!(states(&past_the_last_step), [StepState::Done; 4]);
    assert!(ScenarioInEnvironment::new(&environment, &past_the_last_step, &scenario).ran_last_step());
    assert_eq!(states(&inactive), [StepState::Ahead; 4]);
}

#[test]
fn the_active_scenario_steps_while_a_step_runs_and_deactivates_and_any_other_activates() {
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    let scenario = Scenario::new(
        "warm-up-then-stop".parse().unwrap(),
        Mode::Sequence(vec![
            Step::new("warm-up".parse().unwrap()).ending_on(Until::After("10s".parse().unwrap())),
        ]),
        Seed::new(7),
        Vec::<ScenarioRule>::new(),
    )
    .unwrap();
    // Where the scenario stands decides every command here, and its revision decides none.
    let revision = Revision::new(1);
    let warming_up = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: Some("warm-up".parse().unwrap()),
        }),
        revision,
    };
    let past_the_last_step = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: scenario.name().clone(),
            step: None,
        }),
        revision,
    };
    // Another scenario is active: the view offers the activation, and the control plane refuses it plainly.
    let steady_jitter: ScenarioName = "steady-jitter".parse().unwrap();
    let another_is_active = ScenarioStatus {
        active: Some(ScenarioPosition {
            scenario: steady_jitter.clone(),
            step: None,
        }),
        revision,
    };

    assert_eq!(
        ScenarioInEnvironment::new(&environment, &warming_up, &scenario).commands(),
        [ScenarioCommand::Step, ScenarioCommand::Deactivate]
    );
    assert_eq!(
        ScenarioInEnvironment::new(&environment, &past_the_last_step, &scenario).commands(),
        [ScenarioCommand::Deactivate]
    );
    let beside_another = ScenarioInEnvironment::new(&environment, &another_is_active, &scenario);
    assert_eq!(beside_another.commands(), [ScenarioCommand::Activate]);
    assert_eq!(beside_another.other_active(), Some(&steady_jitter));
}

#[test]
fn an_activation_expects_the_scenario_of_the_environment_as_the_tab_shows_it() {
    let environment: EnvironmentName = "orders-sim".parse().unwrap();
    // The start of the environment was the last change of its scenario, and no scenario is active.
    let started = ScenarioStatus {
        active: None,
        revision: Revision::new(1),
    };
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(StreamMessage::Snapshot(ProcessState {
        run: RUN.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: vec![RunningEnvironment {
            environment: environment.clone(),
            backend: BackendStatus {
                brokers: Vec::new(),
                kind: BackendKind::Upstream,
                endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
                incidents: IncidentSupport::none(),
            },
            rules: Vec::new(),
            sessions: Vec::new(),
            scenario: started.clone(),
            recording: None,
            capturing: false,
        }],
    }));
    let chain = Scenario::new(
        "steady-jitter".parse().unwrap(),
        Mode::Chain,
        Seed::new(42),
        Vec::<ScenarioRule>::new(),
    )
    .unwrap();

    let activate = ScenarioInEnvironment::new(&environment, &started, &chain).operation(ScenarioCommand::Activate);
    let activate = activate.clone().expecting(live.expects(&activate.subject()));

    assert_eq!(
        activate,
        ScenarioOperation::Activate(ActivateScenario {
            environment,
            scenario: chain.name().clone(),
            expects: Some(Expects {
                run: RUN.parse().unwrap(),
                revision: started.revision,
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
    // Every change takes the next number of the one counter of the process.
    let started = Revision::new(1);
    let activated = Revision::new(started.number() + 1);
    let undone = Revision::new(activated.number() + 1);
    let activate = ActivateScenario {
        environment: environment.clone(),
        scenario: "steady-jitter".parse().unwrap(),
        expects: Some(Expects { run, revision: started }),
    };
    live.history_mut().record(HistoryStep::activated(
        activate.clone(),
        Revised { revision: activated },
    ));

    assert_eq!(
        live.history_mut().undo(),
        Some(HistoryChange::DeactivateScenario(DeactivateScenario {
            environment: environment.clone(),
            expects: Some(Expects {
                run,
                revision: activated,
            }),
        }))
    );
    let report = live
        .history_mut()
        .settled(Outcome::Applied { revision: undone })
        .unwrap();
    assert_eq!(report.text, "Deactivated the scenario of orders-sim");
    assert_eq!(
        live.history_mut().redo(),
        Some(HistoryChange::ActivateScenario(ActivateScenario {
            expects: Some(Expects { run, revision: undone }),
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
                .arming(["slow-produce".parse::<RuleName>().unwrap()])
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
            id: JournalEntryId::FIRST,
            at: Instant::ZERO,
            revision: None,
            from: ChangeSource::new(ChangeSurface::Pad),
            change: Change::CaptureStarted,
        },
    });
    assert_eq!(captures.of(&environment), None);
}

#[test]
fn a_save_keeps_a_live_rule_that_the_environment_holds_creates_one_that_went_and_leaves_a_workspace_rule() {
    let still_live = Rule::new(
        "coordinator-flaps".parse().unwrap(),
        "order-producers".parse::<SelectorName>().unwrap(),
        "delay-1s".parse::<PresetName>().unwrap(),
    );
    let gone = Rule::new(
        "fence-the-transactional-producer".parse().unwrap(),
        "order-producers".parse::<SelectorName>().unwrap(),
        "delay-1s".parse::<PresetName>().unwrap(),
    );
    let of_the_workspace: RuleName = "lose-heartbeats".parse().unwrap();
    let captured = CapturedSteps {
        steps: vec![
            Step::new("step-1".parse().unwrap()).ending_on(Until::After("2s".parse().unwrap())),
            Step::new("step-2".parse().unwrap())
                .arming([still_live.name().clone(), of_the_workspace.clone()])
                .ending_on(Until::After("3s".parse().unwrap())),
            Step::new("step-3".parse().unwrap())
                .arming([gone.name().clone(), still_live.name().clone()])
                .ending_on(Until::After("500ms".parse().unwrap())),
        ],
        rules: vec![still_live.clone(), gone.clone()],
    };
    // The environment still holds one of the two live rules, disarmed since the capture stopped.
    let rules = [RuleStatus {
        rule: still_live.clone(),
        live: true,
        state: RuleState::Disarmed,
        revision: Revision::new(1),
    }];

    let shown = CapturedInEnvironment::new(&captured, &rules);

    assert_eq!(
        shown.rules(),
        [
            (still_live.name().clone(), RuleFate::Kept),
            (of_the_workspace, RuleFate::OfTheWorkspace),
            (gone.name().clone(), RuleFate::Created),
        ]
    );
    assert_eq!(shown.length(), "5500ms".parse().unwrap());
}

#[test]
fn each_step_of_a_capture_shows_what_it_changed_against_the_step_before_and_the_first_shows_the_live_set_it_found() {
    let background_jitter: RuleName = "background-jitter".parse().unwrap();
    let slow_produce: RuleName = "slow-produce".parse().unwrap();
    let blackhole: RuleName = "blackhole".parse().unwrap();
    // Each step arms the whole live set after one change, the most recently armed first.
    let captured = CapturedSteps {
        steps: vec![
            Step::new("step-1".parse().unwrap())
                .arming([background_jitter.clone()])
                .ending_on(Until::After("2s".parse().unwrap())),
            Step::new("step-2".parse().unwrap())
                .arming([slow_produce.clone(), background_jitter.clone()])
                .ending_on(Until::After("3s".parse().unwrap())),
            Step::new("step-3".parse().unwrap())
                .arming([blackhole.clone(), background_jitter.clone()])
                .ending_on(Until::After("601ms".parse().unwrap())),
        ],
        rules: Vec::new(),
    };

    let shown = CapturedInEnvironment::new(&captured, &[]);
    let [found, second, third] = shown.changes().try_into().unwrap();

    // The first step is no change: it arms the live set as the capture found it.
    assert!(found.is_found_live_set());
    assert_eq!(
        found.armed().map(ScenarioRule::name).collect::<Vec<_>>(),
        [&background_jitter]
    );
    assert_eq!(found.disarmed().count(), 0);
    // The second armed slow-produce on top of what ran.
    assert!(!second.is_found_live_set());
    assert_eq!(
        second.armed().map(ScenarioRule::name).collect::<Vec<_>>(),
        [&slow_produce]
    );
    assert_eq!(second.disarmed().count(), 0);
    // The third swapped slow-produce for blackhole, and background-jitter ran through every step.
    assert_eq!(third.armed().map(ScenarioRule::name).collect::<Vec<_>>(), [&blackhole]);
    assert_eq!(
        third.disarmed().map(ScenarioRule::name).collect::<Vec<_>>(),
        [&slow_produce]
    );
}

#[test]
fn the_rules_of_a_save_read_as_one_line_and_each_group_says_once_what_the_save_does_with_its_rules() {
    let kept_rules: Vec<Rule> = ["slow-produce", "blackhole", "drop-fetches"]
        .into_iter()
        .map(|name| {
            Rule::new(
                name.parse().unwrap(),
                "order-producers".parse::<SelectorName>().unwrap(),
                "delay-1s".parse::<PresetName>().unwrap(),
            )
        })
        .collect();
    let of_the_workspace: RuleName = "lose-heartbeats".parse().unwrap();
    let kept_names: Vec<RuleName> = kept_rules.iter().map(|rule| rule.name().clone()).collect();
    let captured = CapturedSteps {
        steps: vec![
            Step::new("step-1".parse().unwrap())
                .arming(kept_names.iter().cloned().chain([of_the_workspace.clone()]))
                .ending_on(Until::After("8239ms".parse().unwrap())),
        ],
        rules: kept_rules.clone(),
    };
    // The environment still holds every live rule of the capture.
    let rules: Vec<RuleStatus> = kept_rules
        .iter()
        .map(|rule| RuleStatus {
            rule: rule.clone(),
            live: true,
            state: RuleState::Armed,
            revision: Revision::new(1),
        })
        .collect();

    let saving = CapturedInEnvironment::new(&captured, &rules).saving();

    assert_eq!(
        saving.summary(),
        "Saving keeps 3 live rules in the workspace; 1 is there already"
    );
    assert_eq!(
        saving.groups(),
        [
            (RuleFate::Kept, kept_names.as_slice()),
            (RuleFate::OfTheWorkspace, std::slice::from_ref(&of_the_workspace)),
        ]
    );
}

#[test]
fn a_capture_is_named_after_the_first_free_capture_number_and_a_name_that_cannot_be_saved_says_why() {
    let taken = ["capture-1", "capture-2"].map(|name| {
        Scenario::new(
            name.parse().unwrap(),
            Mode::Chain,
            Seed::new(42),
            Vec::<ScenarioRule>::new(),
        )
        .unwrap()
    });
    let names = ScenarioNames::new(&taken);

    let free = names.free_capture_name();
    assert_eq!(free, "capture-3");
    assert_eq!(names.check(free.as_str()), NameCheck::Free(free.clone()));

    let missing = names.check("  ");
    assert_eq!(missing, NameCheck::Missing);
    let taken_name = names.check(taken[0].name().as_str());
    assert_eq!(
        taken_name.problem().as_deref(),
        Some("The workspace has scenario \"capture-1\" already")
    );
    let invalid = names.check("Slow then refused");
    assert!(matches!(invalid, NameCheck::Invalid { .. }));
    assert!(
        invalid
            .problem()
            .is_some_and(|reason| reason.contains("Slow then refused"))
    );
    assert_eq!(invalid.free(), None);
}
