//! The `serde` form of every type, and what reading rejects.

#![cfg(feature = "serde")]
#![expect(
    clippy::unwrap_used,
    reason = "a panic is how a test fails, also in a helper outside a `#[test]` function"
)]

use std::fmt::Debug;

use gaslightmq_clock::{Duration, Instant, Speed, TimeSpan};
use gaslightmq_incident::prelude::*;
use gaslightmq_journal::prelude::*;
use gaslightmq_kernel::prelude::*;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// `json` is what the value writes, and what reads back as the same value.
fn writes<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T, json: &str) {
    assert_eq!(serde_json::to_string(value).unwrap(), json);
    assert_eq!(serde_json::from_str::<T>(json).unwrap(), *value);
}

/// Reading `json` fails with a message that holds `reason`.
fn rejects<T: DeserializeOwned + Debug>(json: &str, reason: &str) {
    let error = serde_json::from_str::<T>(json).expect_err(json).to_string();
    assert!(error.contains(reason), "{json}: {error:?} does not hold {reason:?}");
}

/// A cluster in which broker 2 leads one partition, and hosts no coordinator.
struct Cluster;

impl Topology for Cluster {
    fn partitions_led_by(&self, _broker: BrokerId) -> Vec<TopicPartition> {
        vec!["orders.eu/3".parse().unwrap()]
    }

    fn coordinators_hosted_by(&self, _broker: BrokerId) -> Vec<Coordinator> {
        vec![]
    }
}

/// What an incident writes when broker 2 goes down without a failover, which leaves its partition without a leader.
const BROKER_2_WENT_DOWN: &str = r#"{"incident":"broker-goes-down","broker":2,"consequences":[{"consequence":"leaderless","partition":"orders.eu/3"}]}"#;

#[test]
fn an_entry_id_and_a_revision_are_numbers() {
    writes(&JournalEntryId::FIRST.next().next(), "3");
    rejects::<JournalEntryId>("0", "a journal entry ID is at least one");
    rejects::<JournalEntryId>(r#""3""#, "invalid type");

    writes(&Revision::new(7), "7");
    rejects::<Revision>(r#""7""#, "invalid type");
    rejects::<Revision>("-1", "invalid value");
}

#[test]
fn a_recording_id_is_its_text() {
    writes(
        &"orders-sim.2026-11-21T14-02-11.527Z".parse::<RecordingId>().unwrap(),
        r#""orders-sim.2026-11-21T14-02-11.527Z""#,
    );
    rejects::<RecordingId>(r#""orders-sim""#, "is no recording ID");
    rejects::<RecordingId>(r#""orders-sim.1969-12-31T23-59-59.999Z""#, "is before 1970");
}

#[test]
fn a_recorded_name_is_its_text_and_a_definition_is_its_kind_and_its_name() {
    writes(
        &"slow-order-producers".parse::<RecordedName>().unwrap(),
        r#""slow-order-producers""#,
    );
    rejects::<RecordedName>(r#""""#, "recorded name \"\" is empty");

    writes(
        &RecordedDefinition::Selector("order-producers".parse().unwrap()),
        r#"{"selector":"order-producers"}"#,
    );
    writes(
        &RecordedDefinition::Preset("delay-1s".parse().unwrap()),
        r#"{"preset":"delay-1s"}"#,
    );
    writes(
        &RecordedDefinition::Rule("slow-order-producers".parse().unwrap()),
        r#"{"rule":"slow-order-producers"}"#,
    );
    writes(
        &RecordedDefinition::Scenario("black-friday".parse().unwrap()),
        r#"{"scenario":"black-friday"}"#,
    );
    writes(
        &RecordedDefinition::Layout("order-desk".parse().unwrap()),
        r#"{"layout":"order-desk"}"#,
    );
    writes(
        &RecordedDefinition::Environment("orders-sim".parse().unwrap()),
        r#"{"environment":"orders-sim"}"#,
    );
    writes(
        &RecordedDefinition::World("orders-world".parse().unwrap()),
        r#"{"world":"orders-world"}"#,
    );
    rejects::<RecordedDefinition>(r#"{"selection":"shop"}"#, "unknown variant");
}

#[test]
fn a_surface_a_cause_and_a_parameter_are_their_names() {
    let surfaces = [
        (ChangeSurface::Pad, r#""pad""#),
        (ChangeSurface::QuickInject, r#""quick-inject""#),
        (ChangeSurface::Ui, r#""ui""#),
        (ChangeSurface::Cli, r#""cli""#),
        (ChangeSurface::Test, r#""test""#),
        (ChangeSurface::Api, r#""api""#),
        (ChangeSurface::Step, r#""step""#),
        (ChangeSurface::Lifetime, r#""lifetime""#),
        (ChangeSurface::File, r#""file""#),
    ];
    for (surface, json) in surfaces {
        writes(&surface, json);
        assert_eq!(json, format!("{:?}", surface.name()));
    }
    rejects::<ChangeSurface>(r#""operator""#, "unknown variant");

    writes(&ChangeCause::Undo, r#""undo""#);
    writes(&ChangeCause::Redo, r#""redo""#);

    for parameter in [
        Parameter::Chance,
        Parameter::Every,
        Parameter::Delay,
        Parameter::Jitter,
        Parameter::Throttle,
        Parameter::Error,
        Parameter::Lifetime,
    ] {
        writes(&parameter, &format!("{:?}", parameter.name()));
    }
}

#[test]
fn a_source_leaves_out_the_cause_it_does_not_have() {
    writes(&ChangeSource::new(ChangeSurface::Pad), r#"{"surface":"pad"}"#);
    writes(
        &ChangeSource::new(ChangeSurface::Ui).with_cause(ChangeCause::Undo),
        r#"{"surface":"ui","cause":"undo"}"#,
    );
    rejects::<ChangeSource>(r#"{"cause":"undo"}"#, "missing field `surface`");
    rejects::<ChangeSource>(r#"{"surface":"ui","operator":"ana"}"#, "unknown field `operator`");
}

#[test]
fn a_change_names_itself_in_its_change_key() {
    let rule = || -> RecordedName { "slow-order-producers".parse().unwrap() };
    // Broker 2 goes down without a failover, in a cluster where it leads one partition.
    let broker_2_went_down = || {
        let down = Incident::BrokerGoesDown {
            broker: BrokerId::from(2),
            failover: false,
        };
        down.expand(&Cluster)
    };
    let definition = || RecordedDefinition::Preset("delay-1s".parse().unwrap());

    writes(
        &Change::RuleArmed { rule: rule() },
        r#"{"change":"rule-armed","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::RuleDisarmed { rule: rule() },
        r#"{"change":"rule-disarmed","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::ParameterChanged {
            rule: rule(),
            parameter: Parameter::Delay,
            old: "1s".to_owned(),
            new: "1500ms".to_owned(),
        },
        r#"{"change":"parameter-changed","rule":"slow-order-producers","parameter":"delay","old":"1s","new":"1500ms"}"#,
    );
    writes(
        &Change::RuleFiredByHand { rule: rule() },
        r#"{"change":"rule-fired-by-hand","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::LiveRuleMade { rule: rule() },
        r#"{"change":"live-rule-made","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::LiveRuleChanged { rule: rule() },
        r#"{"change":"live-rule-changed","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::LiveRuleKept { rule: rule() },
        r#"{"change":"live-rule-kept","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::LiveRuleDeleted { rule: rule() },
        r#"{"change":"live-rule-deleted","rule":"slow-order-producers"}"#,
    );
    writes(
        &Change::DefinitionCreated {
            definition: definition(),
        },
        r#"{"change":"definition-created","definition":{"preset":"delay-1s"}}"#,
    );
    writes(
        &Change::DefinitionChanged {
            definition: definition(),
        },
        r#"{"change":"definition-changed","definition":{"preset":"delay-1s"}}"#,
    );
    writes(
        &Change::DefinitionDeleted {
            definition: definition(),
        },
        r#"{"change":"definition-deleted","definition":{"preset":"delay-1s"}}"#,
    );
    writes(
        &Change::IncidentApplied {
            incident: broker_2_went_down(),
        },
        &format!(r#"{{"change":"incident-applied","incident":{BROKER_2_WENT_DOWN}}}"#),
    );
    writes(
        &Change::IncidentEmulated {
            incident: broker_2_went_down(),
        },
        &format!(r#"{{"change":"incident-emulated","incident":{BROKER_2_WENT_DOWN}}}"#),
    );
    writes(
        &Change::RecordingStopped {
            why: RecordingStopCause::FellBehind,
        },
        r#"{"change":"recording-stopped","why":"fell-behind"}"#,
    );
    writes(
        &Change::RecordingStopped {
            why: RecordingStopCause::CouldNotWrite,
        },
        r#"{"change":"recording-stopped","why":"could-not-write"}"#,
    );
    writes(&Change::CaptureStarted, r#"{"change":"capture-started"}"#);
    writes(&Change::CaptureStopped, r#"{"change":"capture-stopped"}"#);
}

#[test]
fn a_change_of_the_clock_says_its_speed_or_its_step() {
    writes(
        &Change::ClockSpeedSet {
            speed: Speed::times(10),
        },
        r#"{"change":"clock-speed-set","speed":10}"#,
    );
    writes(
        &Change::ClockSpeedSet { speed: Speed::PAUSED },
        r#"{"change":"clock-speed-set","speed":0}"#,
    );
    writes(
        &Change::ClockStepped {
            by: TimeSpan::from_secs(30),
        },
        r#"{"change":"clock-stepped","by":"30s"}"#,
    );
}

#[test]
fn a_change_of_a_scenario_names_the_scenario_and_the_step_that_runs() {
    let scenario: RecordedName = "leader-election".parse().unwrap();
    let warm_up: RecordedName = "warm-up".parse().unwrap();

    writes(
        &Change::ScenarioActivated {
            scenario: scenario.clone(),
            step: Some(warm_up.clone()),
        },
        r#"{"change":"scenario-activated","scenario":"leader-election","step":"warm-up"}"#,
    );
    writes(
        &Change::StepAdvanced {
            scenario: scenario.clone(),
            step: Some(warm_up),
        },
        r#"{"change":"step-advanced","scenario":"leader-election","step":"warm-up"}"#,
    );
    // A Chain runs no step, and neither does a Sequence after its last one.
    writes(
        &Change::ScenarioDeactivated { scenario, step: None },
        r#"{"change":"scenario-deactivated","scenario":"leader-election"}"#,
    );
}

#[test]
fn reading_a_change_rejects_what_it_does_not_know() {
    // No change renames a rule: a definition keeps its name for good.
    rejects::<Change>(
        r#"{"change":"rule-renamed","rule":"slow-order-producers"}"#,
        "unknown variant",
    );
    rejects::<Change>(
        r#"{"change":"rule-armed","rule":"slow-order-producers","by":"ana"}"#,
        "unknown field `by`",
    );
    rejects::<Change>(r#"{"change":"rule-armed","rule":"Slow producers"}"#, "recorded name");
    rejects::<Change>(r#"{"rule":"slow-order-producers"}"#, "missing field `change`");
}

#[test]
fn an_entry_is_its_change_with_its_other_parts_next_to_it() {
    let armed = JournalEntry {
        id: JournalEntryId::new(7).unwrap(),
        at: Instant::ZERO + Duration::from_millis(4200),
        revision: Some(Revision::new(12)),
        from: ChangeSource::new(ChangeSurface::Pad).with_cause(ChangeCause::Redo),
        change: Change::RuleArmed {
            rule: "slow-order-producers".parse().unwrap(),
        },
    };

    writes(
        &armed,
        r#"{"id":7,"at":4200000000,"revision":12,"from":{"surface":"pad","cause":"redo"},"change":"rule-armed","rule":"slow-order-producers"}"#,
    );
}

#[test]
fn an_entry_of_what_left_no_revision_leaves_the_key_out() {
    let fired = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Cli),
        change: Change::RuleFiredByHand {
            rule: "slow-order-producers".parse().unwrap(),
        },
    };

    writes(
        &fired,
        r#"{"id":1,"at":0,"from":{"surface":"cli"},"change":"rule-fired-by-hand","rule":"slow-order-producers"}"#,
    );
    rejects::<JournalEntry>(
        r#"{"id":0,"at":0,"from":{"surface":"cli"},"change":"rule-fired-by-hand","rule":"slow-order-producers"}"#,
        "a journal entry ID is at least one",
    );
    rejects::<JournalEntry>(
        r#"{"id":1,"at":0,"change":"rule-fired-by-hand","rule":"slow-order-producers"}"#,
        "missing field `from`",
    );
}
