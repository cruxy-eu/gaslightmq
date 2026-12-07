//! The brokers of the environment shown, as the last column of the Clients board and the left pane of the World view
//! show them: what each broker says, the switch of its state as an incident by hand, the rules that fire an incident,
//! and when the tab reads the backend of an environment again.
//!
//! What the control plane answers and streams is a plain value. No browser and no server take part.

#![expect(
    clippy::unwrap_used,
    reason = "a panic is how a test fails, also in a helper outside a `#[test]` function"
)]

use std::collections::BTreeMap;

use gaslightmq_control_api::clock::{Instant, Speed};
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::{ConnectionNumber, Endpoint};
use gaslightmq_control_api::incident::{IncidentDefinition, IncidentKind, IncidentSupport};
use gaslightmq_control_api::kernel::{BrokerId, LeaderEpoch, Offset, PartitionNumber};
use gaslightmq_control_api::lie::LieDefinition;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Action, ActionRef, Preset, PresetName, Rule, RuleState};
use gaslightmq_control_api::selector::SelectorName;
use gaslightmq_ui::brokers::{Backends, BoardRules, BrokerColumn};
use gaslightmq_ui::{Live, UiConfiguration};

/// The environment with a broker that the tab shows.
const ENVIRONMENT: &str = "orders-sim";

/// Another environment with a broker, which the tab does not show.
const OTHER_ENVIRONMENT: &str = "payments-sim";

/// The run of the process, as its snapshot names it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

/// The first broker of the cluster, which leads both partitions of the World.
const FIRST: u16 = 1;

/// The second broker, which leads none.
const SECOND: u16 = 2;

/// The address of the listener of the first broker.
const FIRST_LISTENER: &str = "127.0.0.1:9093";

/// The address of the listener of the second broker.
const SECOND_LISTENER: &str = "127.0.0.1:9094";

/// The address of the second broker in the real cluster.
const SECOND_IN_THE_CLUSTER: &str = "kafka-2.staging:9092";

/// The preset of the workspace whose action is an incident.
const BROKER_DOWN_PRESET: &str = "broker-2-down";

/// The preset of the workspace whose action is a lie.
const LIE_PRESET: &str = "blackhole";

/// The revision that the control plane told beside each rule.
const SHOWN: Revision = Revision::new(7);

/// The revision that the start of an environment took: the last change of its scenario while none is active.
const STARTED: Revision = Revision::new(1);

/// A connection to the bootstrap endpoint.
const TO_BOOTSTRAP: ConnectionNumber = ConnectionNumber::new(7);

/// The two connections to the first broker.
const TO_THE_FIRST: [ConnectionNumber; 2] = [ConnectionNumber::new(9), ConnectionNumber::new(12)];

/// How many partitions the topic of the World has.
const PARTITIONS: u16 = 2;

/// The broker `id` with the listener at `listener`, in `state`, as `get-backend` answers a node of a World.
fn node(id: u16, listener: &str, state: BrokerState) -> BrokerStatus {
    BrokerStatus {
        broker: BrokerId::from(id),
        state,
        // A node that is down has no listener: its endpoint is closed.
        listener: (state != BrokerState::Down).then(|| listener.parse().unwrap()),
        address: None,
    }
}

/// The backend of an environment with a broker and `brokers` as the nodes of its World. It applies every incident
/// but "producer fenced", as the broker does.
fn broker_backend(brokers: Vec<BrokerStatus>) -> BackendStatus {
    BackendStatus {
        kind: BackendKind::Simulated,
        endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
        brokers,
        incidents: IncidentSupport::none().applies(
            IncidentKind::ALL
                .into_iter()
                .filter(|kind| *kind != IncidentKind::ProducerFenced),
        ),
    }
}

/// The backend of a proxy in front of a real cluster that named `brokers`. It applies no incident.
fn real_cluster_backend(brokers: Vec<BrokerStatus>) -> BackendStatus {
    BackendStatus {
        kind: BackendKind::Upstream,
        endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
        brokers,
        incidents: IncidentSupport::none(),
    }
}

/// The open session of `connection`, which goes to `endpoint`.
fn session(connection: ConnectionNumber, endpoint: Endpoint) -> SessionStatus {
    SessionStatus {
        connection,
        address: "10.0.4.27:52114".parse().unwrap(),
        endpoint,
        opened: Instant::ZERO,
        identity: None,
    }
}

/// A World with the topic `orders.eu`, whose [`PARTITIONS`] partitions the broker `leader` leads.
fn world_led_by(leader: u16) -> WorldState {
    let partition = |number: u16| PartitionState {
        partition: PartitionNumber::from(number),
        leader: Some(BrokerId::from(leader)),
        epoch: LeaderEpoch::from(0_u16),
        replicas: vec![BrokerId::from(FIRST), BrokerId::from(SECOND)],
        in_sync: vec![BrokerId::from(FIRST), BrokerId::from(SECOND)],
        log_start: Offset::ZERO,
        end: Offset::ZERO,
    };
    WorldState {
        world: None,
        cluster: "BdoTmaWXRK-i_lgFwYKMMg".parse().unwrap(),
        clock: ClockState {
            now: "2026-01-01T00:00:00.000Z".parse().unwrap(),
            at: Instant::ZERO,
            speed: Speed::REAL_TIME,
        },
        topics: vec![TopicState {
            topic: "orders.eu".parse().unwrap(),
            id: "IIRwvEHWSnmOoTQDJ1KZNw".parse().unwrap(),
            records: TopicRecords::Produced,
            partitions: (0..PARTITIONS).map(partition).collect(),
        }],
        groups: Vec::new(),
    }
}

/// The environment `name` as it runs, with `backend`, no rule and no session.
fn running(name: &str, backend: BackendStatus) -> RunningEnvironment {
    RunningEnvironment {
        environment: name.parse().unwrap(),
        backend,
        rules: Vec::new(),
        sessions: Vec::new(),
        scenario: ScenarioStatus {
            active: None,
            revision: STARTED,
        },
        recording: None,
        capturing: false,
    }
}

/// The snapshot of a process in which `environments` run.
fn snapshot(environments: Vec<RunningEnvironment>) -> StreamMessage {
    StreamMessage::Snapshot(ProcessState {
        run: RUN.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments,
    })
}

/// The rule `name` of the selector `order-producers`, armed, with the revision that the tab shows.
fn armed(name: &str, action: impl Into<ActionRef>) -> RuleStatus {
    RuleStatus {
        rule: Rule::new(
            name.parse().unwrap(),
            "order-producers".parse::<SelectorName>().unwrap(),
            action,
        ),
        live: true,
        state: RuleState::Armed,
        revision: SHOWN,
    }
}

#[test]
fn a_broker_shows_its_id_its_listener_its_state_its_connections_and_the_partitions_it_leads() {
    let backend = broker_backend(vec![
        node(FIRST, FIRST_LISTENER, BrokerState::Live),
        node(SECOND, SECOND_LISTENER, BrokerState::Down),
    ]);
    // Two connections go to the first broker, one to the bootstrap endpoint, and none to the second broker.
    let first_broker = Endpoint::Broker(BrokerId::from(FIRST));
    let sessions = [
        session(TO_BOOTSTRAP, Endpoint::Bootstrap),
        session(TO_THE_FIRST[0], first_broker),
        session(TO_THE_FIRST[1], first_broker),
    ];
    let world = world_led_by(FIRST);

    let column = BrokerColumn::new(&backend, &sessions, Some(&world), Vec::new());

    assert!(column.of_a_world());
    let [first, second] = column.brokers() else {
        panic!("the column has both brokers, in the order of their IDs");
    };
    assert_eq!(first.status().broker, BrokerId::from(FIRST));
    assert_eq!(first.status().state, BrokerState::Live);
    assert_eq!(first.status().listener, Some(FIRST_LISTENER.parse().unwrap()));
    assert_eq!(first.connections(), TO_THE_FIRST.len());
    assert_eq!(first.leads(), Some(usize::from(PARTITIONS)));
    assert_eq!(second.status().state, BrokerState::Down);
    assert_eq!(second.status().listener, None, "a node that is down has no listener");
    assert_eq!(second.connections(), 0);
    assert_eq!(second.leads(), Some(0));
}

#[test]
fn a_broker_says_how_many_partitions_it_leads_once_the_tab_read_the_world() {
    let backend = broker_backend(vec![node(FIRST, FIRST_LISTENER, BrokerState::Live)]);

    let column = BrokerColumn::new(&backend, &[], None, Vec::new());

    assert_eq!(column.brokers()[0].leads(), None);
}

#[test]
fn in_front_of_a_broker_the_state_is_a_switch_and_a_switch_is_an_incident_by_hand() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let backend = broker_backend(vec![
        node(FIRST, FIRST_LISTENER, BrokerState::Live),
        node(SECOND, SECOND_LISTENER, BrokerState::Down),
    ]);
    let column = BrokerColumn::new(&backend, &[], None, Vec::new());
    let [live, down] = column.brokers() else {
        panic!("the column has both brokers");
    };
    let first = Some(BrokerId::from(FIRST));

    // *Down* applies "broker goes down", with the failover that the checkbox next to the brokers says.
    assert_eq!(
        live.switch(&environment, BrokerState::Down, true),
        Some(ApplyIncident {
            environment: environment.clone(),
            incident: IncidentDefinition::BrokerGoesDown {
                broker: first,
                failover: true
            },
        })
    );
    assert_eq!(
        live.switch(&environment, BrokerState::Down, false).unwrap().incident,
        IncidentDefinition::BrokerGoesDown {
            broker: first,
            failover: false
        }
    );
    // *Unresponsive* applies "broker goes unresponsive".
    assert_eq!(
        live.switch(&environment, BrokerState::Unresponsive, false)
            .unwrap()
            .incident,
        IncidentDefinition::BrokerGoesUnresponsive { broker: first }
    );
    // *Live* applies "broker comes back", as the request of the control plane writes it.
    let comes_back = down.switch(&environment, BrokerState::Live, false).unwrap();
    assert_eq!(
        serde_json::to_value(AnyOperation::from(comes_back)).unwrap(),
        serde_json::json!({
            "operation": "apply-incident",
            "environment": ENVIRONMENT,
            "incident": { "incident": "broker-comes-back", "broker": SECOND },
        })
    );
}

#[test]
fn a_broker_offers_no_switch_to_the_state_it_is_in() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let backend = broker_backend(vec![node(FIRST, FIRST_LISTENER, BrokerState::Live)]);
    let column = BrokerColumn::new(&backend, &[], None, Vec::new());
    let live = &column.brokers()[0];

    assert!(!live.offers(BrokerState::Live));
    assert_eq!(live.switch(&environment, BrokerState::Live, false), None);
    assert!(live.offers(BrokerState::Unresponsive));
    assert!(live.offers(BrokerState::Down));
}

#[test]
fn in_front_of_a_real_cluster_a_broker_shows_its_address_there_and_has_no_switch() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let in_the_cluster = BrokerStatus {
        broker: BrokerId::from(SECOND),
        // A broker of a real cluster is always live there: nothing of GaslightMQ changes its state.
        state: BrokerState::Live,
        listener: Some(SECOND_LISTENER.parse().unwrap()),
        address: Some(SECOND_IN_THE_CLUSTER.parse().unwrap()),
    };
    let mut backend = real_cluster_backend(vec![in_the_cluster]);

    let column = BrokerColumn::new(&backend, &[], None, Vec::new());
    let broker = &column.brokers()[0];

    assert!(!column.of_a_world());
    assert_eq!(broker.status().address, Some(SECOND_IN_THE_CLUSTER.parse().unwrap()));
    assert_eq!(broker.leads(), None, "a real cluster has no World that says so");
    for state in [BrokerState::Live, BrokerState::Unresponsive, BrokerState::Down] {
        assert!(!broker.offers(state), "{state:?}");
        assert_eq!(broker.switch(&environment, state, false), None, "{state:?}");
    }

    // Not even when the backend said that it applies the incidents: incidents need a broker.
    backend.incidents = IncidentSupport::none().applies(IncidentKind::ALL);
    let column = BrokerColumn::new(&backend, &[], None, Vec::new());
    assert!(!column.brokers()[0].offers(BrokerState::Down));
}

#[test]
fn a_broker_offers_only_the_switches_whose_incident_its_backend_applies() {
    let mut backend = broker_backend(vec![node(FIRST, FIRST_LISTENER, BrokerState::Live)]);
    backend.incidents = IncidentSupport::none().applies([IncidentKind::BrokerGoesDown]);

    let column = BrokerColumn::new(&backend, &[], None, Vec::new());
    let live = &column.brokers()[0];

    assert!(live.offers(BrokerState::Down));
    assert!(!live.offers(BrokerState::Unresponsive));
}

#[test]
fn the_rules_that_fire_an_incident_stand_with_the_brokers_and_none_in_front_of_a_real_cluster() {
    let goes_down = Action::Incident(IncidentDefinition::BrokerGoesDown {
        broker: Some(BrokerId::from(SECOND)),
        failover: false,
    });
    let presets = [
        Preset::new(BROKER_DOWN_PRESET.parse().unwrap(), goes_down.clone()),
        Preset::new(LIE_PRESET.parse().unwrap(), Action::Lie(LieDefinition::Silence)),
    ];
    let inline = armed("break-broker-2", goes_down);
    let by_preset = armed(
        "break-broker-2-by-preset",
        BROKER_DOWN_PRESET.parse::<PresetName>().unwrap(),
    );
    let lie = armed("silent-order-producers", LIE_PRESET.parse::<PresetName>().unwrap());
    let unknown = armed("of-a-preset-that-is-gone", "gone".parse::<PresetName>().unwrap());

    // A rule fires an incident when its action is one, or names a preset that is one.
    let rules = BoardRules::new(
        &[inline.clone(), lie.clone(), by_preset.clone(), unknown.clone()],
        &presets,
    );
    assert_eq!(rules.of_the_cluster(), [inline.clone(), by_preset.clone()]);
    assert_eq!(
        rules.of_clients(),
        [lie, unknown],
        "the columns of the scopes take the others, and nobody knows what a preset that is gone fires"
    );

    let incident_rules = rules.of_the_cluster().to_vec();
    let with_a_broker = BrokerColumn::new(&broker_backend(Vec::new()), &[], None, incident_rules.clone());
    assert_eq!(with_a_broker.rules(), [inline, by_preset]);
    assert_eq!(with_a_broker.rules_without_a_broker(), 0);

    // Incidents need a broker: in front of a real cluster the column has none, and the Rules view has them.
    let real_cluster = BrokerColumn::new(&real_cluster_backend(Vec::new()), &[], None, incident_rules);
    assert_eq!(real_cluster.rules(), []);
    assert_eq!(real_cluster.rules_without_a_broker(), 2);
}

#[test]
fn the_tab_reads_the_backend_again_when_the_world_of_its_environment_changed() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let both_live = vec![
        node(FIRST, FIRST_LISTENER, BrokerState::Live),
        node(SECOND, SECOND_LISTENER, BrokerState::Live),
    ];
    let second_down = vec![
        node(FIRST, FIRST_LISTENER, BrokerState::Live),
        node(SECOND, SECOND_LISTENER, BrokerState::Down),
    ];
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(snapshot(vec![running(ENVIRONMENT, broker_backend(both_live))]));

    // The snapshot brought the brokers, so the tab asks nothing.
    assert_eq!(live.backends_mut().to_read(&environment), None);

    // Someone switches broker 2 to down: the stream says that the World changed, and holds no state.
    live.apply(StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    let query = live.backends_mut().to_read(&environment).unwrap();
    assert_eq!(
        query,
        GetBackend {
            environment: environment.clone()
        }
    );
    assert_eq!(live.backends_mut().to_read(&environment), None, "once only");

    live.backend_read(&environment, broker_backend(second_down.clone()));

    assert_eq!(live.shown_running().unwrap().backend.brokers, second_down);
    assert!(!live.backends().wants_reading(&environment));
}

#[test]
fn a_world_that_changes_in_an_environment_that_is_not_shown_is_read_when_someone_shows_it() {
    let shown: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let other: EnvironmentName = OTHER_ENVIRONMENT.parse().unwrap();
    let mut backends = Backends::default();

    backends.apply(&StreamMessage::WorldChanged {
        environment: other.clone(),
    });

    assert!(!backends.wants_reading(&shown));
    assert!(backends.wants_reading(&other), "its brokers are old until the tab asks");
}

#[test]
fn a_snapshot_brings_the_backends_as_they_are_and_an_answer_that_is_out_is_asked_for_once_more() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let other: EnvironmentName = OTHER_ENVIRONMENT.parse().unwrap();
    let mut backends = Backends::default();
    for changed in [&environment, &other] {
        backends.apply(&StreamMessage::WorldChanged {
            environment: changed.clone(),
        });
    }
    backends.to_read(&environment).unwrap();

    backends.apply(&snapshot(Vec::new()));

    assert!(!backends.wants_reading(&other), "the snapshot brought its backend");
    // The answer that is out may be older than the snapshot, so the tab asks again after it.
    backends.read(&environment);
    assert!(backends.wants_reading(&environment));
}

#[test]
fn a_query_of_the_backend_that_fails_says_why_until_one_answers() {
    const STOPPED: &str = "environment \"orders-sim\" does not run";
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut backends = Backends::default();
    backends.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    backends.to_read(&environment).unwrap();

    backends.not_read(&environment, STOPPED.to_owned());

    assert_eq!(backends.read_failure(&environment), Some(STOPPED));
    assert!(
        !backends.wants_reading(&environment),
        "the tab asks again when the World changes again"
    );

    backends.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    backends.to_read(&environment).unwrap();
    backends.read(&environment);
    assert_eq!(backends.read_failure(&environment), None);
}
