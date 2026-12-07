//! What the World view knows and decides: when the tab reads the World of the environment shown, the requests of the
//! clock, the incidents that a partition, a topic and a group offer by hand, and the pages of the preview of a
//! partition.
//!
//! What the control plane answers and streams is a plain value. No browser and no server take part.

#![expect(
    clippy::unwrap_used,
    reason = "a panic is how a test fails, also in a helper outside a `#[test]` function"
)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use gaslightmq_control_api::clock::{Duration, Instant, Speed, TimeSpan};
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::incident::{
    Consequence, ExpandedIncident, Incident, IncidentDefinition, IncidentKind, IncidentSupport, PartitionCount,
};
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId};
use gaslightmq_control_api::kernel::{BrokerId, GroupId, LeaderEpoch, Offset, PartitionNumber, TopicPartition};
use gaslightmq_control_api::prelude::*;
use gaslightmq_ui::journal::Journals;
use gaslightmq_ui::recordings::Answered;
use gaslightmq_ui::world::{
    AppliedSentence, BrokerClock, ConsequenceSentence, IncidentByHand, IncidentByHandError, IncidentQuestion,
    IncidentSentence, IncidentSubject, OfferedSpeed, RecordPreview, RecordPreviewError, ShownGroup, ShownWorld,
    WorldDetail,
};
use gaslightmq_ui::{Live, UiConfiguration};

/// The environment with a broker that the tab shows.
const ENVIRONMENT: &str = "orders-sim";

/// Another environment with a broker, which the tab shows next.
const OTHER_ENVIRONMENT: &str = "payments-sim";

/// The run of the process, as its snapshot names it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

/// The run of the process after it started again.
const NEXT_RUN: &str = "9f86d081884c7d659a2feaa0c55ad015";

/// The cluster of the World.
const CLUSTER: &str = "BdoTmaWXRK-i_lgFwYKMMg";

/// The topic of the World.
const TOPIC: &str = "orders.eu";

/// The ID of that topic.
const TOPIC_ID: &str = "IIRwvEHWSnmOoTQDJ1KZNw";

/// The one partition of the topic.
const PARTITION: &str = "orders.eu/0";

/// The consumer group of the World.
const GROUP: &str = "analytics-etl";

/// The broker that leads the partition and coordinates the group.
const LEADER: u16 = 1;

/// The other broker of the cluster.
const FOLLOWER: u16 = 2;

/// Where the log of the partition starts.
const LOG_START: u32 = 100;

/// Where the log of the partition ends when the tab reads the World first.
const END: u32 = 1000;

/// Where it ends after records arrived.
const END_AFTER_ARRIVALS: u32 = 1050;

/// How long the clock of the World has run when the tab reads it first.
const RUN_FOR: Duration = Duration::from_secs(200);

/// The instant of the clock then: the `start` of the world, and the time that it has run.
const NOW: &str = "2026-01-01T00:03:20.000Z";

/// How many records a page of the preview asks for.
const PAGE: u32 = 25;

/// The revision that the start of an environment took: the last change of its scenario while none is active.
const STARTED: Revision = Revision::new(1);

/// The environment in front of a real cluster.
const REAL_CLUSTER_ENVIRONMENT: &str = "staging-proxy";

/// The generation of the group, which follows the classic protocol.
const GENERATION: u32 = 4;

/// How many members the group has.
const MEMBERS: u32 = 2;

/// How many times real time each speed of the control of the clock runs: pause, real time, ten times and sixty
/// times.
const SPEEDS_OFFERED: [u32; 4] = [0, 1, 10, 60];

/// The step of the button of the clock, as a request writes it.
const STEP: &str = "30s";

/// The clock of the World at `speed`, after it ran for [`RUN_FOR`].
fn clock(speed: Speed) -> ClockState {
    ClockState {
        now: NOW.parse().unwrap(),
        at: Instant::ZERO + RUN_FOR,
        speed,
    }
}

/// The World of the tests: one topic with one partition, which [`LEADER`] leads and whose log ends at `end`, and one
/// group of the classic protocol. Its clock runs at real time.
fn world(end: u32) -> WorldState {
    let brokers = vec![BrokerId::from(LEADER), BrokerId::from(FOLLOWER)];
    WorldState {
        world: Some("orders-world".parse().unwrap()),
        cluster: CLUSTER.parse().unwrap(),
        clock: clock(Speed::REAL_TIME),
        topics: vec![TopicState {
            topic: TOPIC.parse().unwrap(),
            id: TOPIC_ID.parse().unwrap(),
            records: TopicRecords::Produced,
            partitions: vec![PartitionState {
                partition: PartitionNumber::from(0_u16),
                leader: Some(BrokerId::from(LEADER)),
                epoch: LeaderEpoch::from(0_u16),
                replicas: brokers.clone(),
                in_sync: brokers,
                log_start: Offset::from(LOG_START),
                end: Offset::from(end),
            }],
        }],
        groups: vec![GroupState {
            group: GroupId::new(GROUP).unwrap(),
            protocol: Some(GroupProtocol::Classic),
            epoch: GENERATION,
            members: MEMBERS,
            coordinator: BrokerId::from(LEADER),
            committed: vec![CommittedOffset {
                partition: PARTITION.parse().unwrap(),
                offset: Offset::from(LOG_START),
            }],
        }],
    }
}

/// The backend of an environment with a broker: it applies every incident but "producer fenced", as the broker does.
fn broker_backend() -> BackendStatus {
    BackendStatus {
        kind: BackendKind::Simulated,
        endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
        brokers: Vec::new(),
        incidents: IncidentSupport::none().applies(
            IncidentKind::ALL
                .into_iter()
                .filter(|kind| *kind != IncidentKind::ProducerFenced),
        ),
    }
}

/// The backend of a proxy in front of a real cluster: it applies no incident.
fn real_cluster_backend() -> BackendStatus {
    BackendStatus {
        kind: BackendKind::Upstream,
        endpoints: BTreeMap::from([(Endpoint::Bootstrap, Some("127.0.0.1:9092".parse().unwrap()))]),
        brokers: Vec::new(),
        incidents: IncidentSupport::none(),
    }
}

/// The snapshot of a process of `run` in which no environment runs.
fn snapshot(run: &str) -> StreamMessage {
    StreamMessage::Snapshot(ProcessState {
        run: run.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: Vec::new(),
    })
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

/// The preview of [`PARTITION`] at its newest page, in a log from [`LOG_START`] to [`END`].
fn newest_page() -> RecordPreview {
    RecordPreview::newest(
        ENVIRONMENT.parse().unwrap(),
        PARTITION.parse().unwrap(),
        (Offset::from(LOG_START), Offset::from(END)),
        NonZeroU32::new(PAGE).unwrap(),
    )
}

/// The records at `offsets`, each without a key and a value, in a log from [`LOG_START`] to `end`, as
/// `preview-records` answers them.
fn previewed(offsets: std::ops::Range<u32>, end: u32) -> PreviewedRecords {
    PreviewedRecords {
        log_start: Offset::from(LOG_START),
        end: Offset::from(end),
        records: offsets
            .map(|offset| PreviewedRecord {
                offset: Offset::from(offset),
                timestamp: NOW.parse().unwrap(),
                made_up: false,
                key: None,
                value: None,
                headers: Vec::new(),
            })
            .collect(),
    }
}

#[test]
fn the_tab_reads_the_world_once_and_again_when_the_control_plane_says_that_it_changed() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();

    // The tab asks once, and nothing more until the answer comes.
    let query = shown.to_read(&environment, WorldDetail::Changes).unwrap();
    assert_eq!(
        query,
        GetWorld {
            environment: environment.clone()
        }
    );
    assert_eq!(shown.to_read(&environment, WorldDetail::Changes), None);
    assert_eq!(shown.state(&environment), None, "nothing to show before the answer");

    shown.read(&environment, world(END));
    assert_eq!(shown.state(&environment), Some(&world(END)));
    assert!(!shown.wants_reading(&environment, WorldDetail::Changes));

    // An incident moves the leader: the stream names the environment, and holds no state.
    shown.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    assert_eq!(
        shown.to_read(&environment, WorldDetail::Changes),
        Some(query),
        "the tab asks for the World again"
    );
    assert_eq!(
        shown.state(&environment),
        Some(&world(END)),
        "and shows the World it read before until the answer comes"
    );
}

#[test]
fn statistics_make_the_offsets_old_and_only_a_view_that_shows_them_reads_again() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.to_read(&environment, WorldDetail::Offsets).unwrap();
    shown.read(&environment, world(END));

    shown.apply(&StreamMessage::Stats {
        environment: environment.clone(),
        stats: Stats::default(),
    });

    assert!(
        !shown.wants_reading(&environment, WorldDetail::Changes),
        "a view that shows the clock alone reads nothing: no message said that the World changed"
    );
    assert!(shown.wants_reading(&environment, WorldDetail::Offsets));
    shown.to_read(&environment, WorldDetail::Offsets).unwrap();
    shown.read(&environment, world(END_AFTER_ARRIVALS));
    let partition = shown.partition(&environment, &PARTITION.parse().unwrap()).unwrap();
    assert_eq!(partition.end, Offset::from(END_AFTER_ARRIVALS));
}

#[test]
fn a_world_that_changes_while_the_query_is_out_is_read_again_after_the_answer() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.to_read(&environment, WorldDetail::Changes).unwrap();

    // The answer may hold the World as it was before the change.
    shown.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    assert_eq!(
        shown.to_read(&environment, WorldDetail::Changes),
        None,
        "one query at a time"
    );
    shown.read(&environment, world(END));

    assert!(shown.wants_reading(&environment, WorldDetail::Changes));
}

#[test]
fn the_world_of_another_environment_starts_from_nothing_and_a_late_answer_changes_nothing() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let other: EnvironmentName = OTHER_ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.to_read(&environment, WorldDetail::Changes).unwrap();
    shown.read(&environment, world(END));

    // Someone switches to the other environment, and a message of the first one changes nothing.
    assert_eq!(
        shown.to_read(&other, WorldDetail::Changes),
        Some(GetWorld {
            environment: other.clone()
        })
    );
    shown.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    shown.read(&environment, world(END_AFTER_ARRIVALS));

    assert_eq!(shown.state(&environment), None);
    assert_eq!(shown.state(&other), None, "the answer was about the first environment");
    assert_eq!(
        shown.to_read(&other, WorldDetail::Changes),
        None,
        "its query is still out"
    );
}

#[test]
fn a_query_that_fails_keeps_the_world_and_says_why_until_one_answers() {
    const STOPPED: &str = "the broker of environment \"orders-sim\" stopped";
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.to_read(&environment, WorldDetail::Offsets).unwrap();
    shown.read(&environment, world(END));
    shown.apply(&StreamMessage::WorldChanged {
        environment: environment.clone(),
    });
    shown.to_read(&environment, WorldDetail::Offsets).unwrap();

    shown.not_read(&environment, STOPPED.to_owned());

    assert_eq!(shown.read_failure(&environment), Some(STOPPED));
    assert_eq!(shown.state(&environment), Some(&world(END)));
    assert!(
        !shown.wants_reading(&environment, WorldDetail::Offsets),
        "the tab asks again when the World is old, and not in a loop"
    );

    // The next statistics make the offsets old, and the answer takes the failure away.
    shown.apply(&StreamMessage::Stats {
        environment: environment.clone(),
        stats: Stats::default(),
    });
    shown.to_read(&environment, WorldDetail::Offsets).unwrap();
    shown.read(&environment, world(END));
    assert_eq!(shown.read_failure(&environment), None);
}

#[test]
fn an_environment_that_stops_and_a_snapshot_of_another_run_leave_no_world() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.apply(&snapshot(RUN));
    shown.to_read(&environment, WorldDetail::Changes).unwrap();
    shown.read(&environment, world(END));

    // A snapshot of the same run may follow what the tab missed: the World stays, and the tab reads it again.
    shown.apply(&snapshot(RUN));
    assert_eq!(shown.state(&environment), Some(&world(END)));
    assert!(shown.wants_reading(&environment, WorldDetail::Changes));
    shown.to_read(&environment, WorldDetail::Changes).unwrap();
    shown.read(&environment, world(END));

    // The process started again: its World is another one.
    shown.apply(&snapshot(NEXT_RUN));
    assert_eq!(shown.state(&environment), None);
    shown.to_read(&environment, WorldDetail::Changes).unwrap();
    shown.read(&environment, world(END));

    // The environment stops, and its broker with it.
    shown.apply(&StreamMessage::EnvironmentStopped {
        environment: environment.clone(),
    });
    assert_eq!(shown.state(&environment), None);
    assert!(shown.wants_reading(&environment, WorldDetail::Changes));
}

#[test]
fn everything_the_ui_knows_follows_a_world_that_changed() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(snapshot(RUN));
    live.world_mut().to_read(&environment, WorldDetail::Changes).unwrap();
    live.world_mut().read(&environment, world(END));

    live.apply(StreamMessage::WorldChanged {
        environment: environment.clone(),
    });

    assert!(live.world().wants_reading(&environment, WorldDetail::Changes));
}

#[test]
fn the_control_of_the_clock_sets_its_speed_and_the_button_steps_it() {
    let configuration = UiConfiguration::default();
    let broker_clock = BrokerClock::new(ENVIRONMENT.parse().unwrap(), clock(Speed::REAL_TIME));

    // Pause, real time, ten times and sixty times, in that order.
    let requests: Vec<serde_json::Value> = configuration
        .clock_speeds
        .iter()
        .map(|speed| serde_json::to_value(AnyOperation::from(broker_clock.run_at(*speed))).unwrap())
        .collect();
    assert_eq!(
        requests,
        SPEEDS_OFFERED.map(|speed| serde_json::json!({
            "operation": "set-clock", "environment": ENVIRONMENT, "speed": speed
        }))
    );
    let labels: Vec<String> = configuration
        .clock_speeds
        .iter()
        .map(|speed| OfferedSpeed(*speed).to_string())
        .collect();
    assert_eq!(labels, ["Pause", "×1", "×10", "×60"]);

    // The button steps the clock by thirty seconds, whether it runs or stands still.
    let step = broker_clock.step(configuration.clock_step).unwrap();
    assert_eq!(
        serde_json::to_value(AnyOperation::from(step)).unwrap(),
        serde_json::json!({ "operation": "set-clock", "environment": ENVIRONMENT, "step": STEP })
    );
    assert_eq!(broker_clock.step(TimeSpan::ZERO), None, "a step is longer than nothing");
}

#[test]
fn the_clock_that_a_change_answers_with_shows_before_the_tab_reads_the_world_again() {
    const TEN_TIMES: Speed = Speed::times(10);
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut shown = ShownWorld::default();
    shown.to_read(&environment, WorldDetail::Changes).unwrap();
    shown.read(&environment, world(END));
    assert_eq!(
        shown.clock(&environment).unwrap().pace(),
        None,
        "a clock at real time says nothing"
    );

    // `set-clock` answers with the clock afterwards.
    shown.clock_set(&environment, clock(TEN_TIMES));

    let now = shown.clock(&environment).unwrap();
    assert_eq!(now.state().speed, TEN_TIMES);
    assert_eq!(
        now.pace().unwrap().to_string(),
        "×10",
        "every view says so beside the name of the environment"
    );
    let paused = BrokerClock::new(environment, clock(Speed::PAUSED));
    assert_eq!(paused.pace().unwrap().to_string(), "paused");
}

#[test]
fn only_an_environment_with_a_broker_has_a_world_to_show() {
    let with_a_broker: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let mut live = Live::new(&UiConfiguration::default());
    live.opened();
    live.apply(StreamMessage::Snapshot(ProcessState {
        run: RUN.parse().unwrap(),
        definitions: Definitions::default(),
        workspace: WorkspaceStatus::default(),
        environments: vec![
            running(REAL_CLUSTER_ENVIRONMENT, real_cluster_backend()),
            running(ENVIRONMENT, broker_backend()),
        ],
    }));

    // The tab shows the first environment that runs: the proxy in front of a real cluster, which holds its own truth.
    assert!(live.shown_running().is_some());
    assert!(live.shown_with_world().is_none());

    live.show(with_a_broker.clone());
    assert_eq!(
        live.shown_with_world().map(|running| &running.environment),
        Some(&with_a_broker)
    );
}

#[test]
fn a_partition_a_topic_and_a_group_each_offer_their_incidents_in_front_of_a_broker() {
    let backend = broker_backend();

    assert_eq!(
        IncidentSubject::Partition(PARTITION.parse().unwrap()).offers(&backend),
        [
            IncidentKind::LeaderMoves,
            IncidentKind::RecordsExpired,
            IncidentKind::LogTruncated
        ]
    );
    assert_eq!(
        IncidentSubject::Topic(TOPIC.parse().unwrap()).offers(&backend),
        [IncidentKind::PartitionAdded, IncidentKind::TopicDeleted]
    );
    assert_eq!(
        IncidentSubject::Group(GroupId::new(GROUP).unwrap()).offers(&backend),
        [
            IncidentKind::Rebalance,
            IncidentKind::CoordinatorMoves,
            IncidentKind::CommittedOffsetReset
        ]
    );
}

#[test]
fn nothing_offers_an_incident_in_front_of_a_real_cluster() {
    // A real cluster holds its own truth, and incidents need a broker.
    let backend = real_cluster_backend();

    for subject in [
        IncidentSubject::Partition(PARTITION.parse().unwrap()),
        IncidentSubject::Topic(TOPIC.parse().unwrap()),
        IncidentSubject::Group(GroupId::new(GROUP).unwrap()),
    ] {
        assert_eq!(subject.offers(&backend), [], "{subject:?}");
    }

    // Not even when a backend in front of a real cluster said that it applies one: incidents need a broker.
    let mut claims = real_cluster_backend();
    claims.incidents = IncidentSupport::none().applies(IncidentKind::ALL);
    assert_eq!(IncidentSubject::Topic(TOPIC.parse().unwrap()).offers(&claims), []);
}

#[test]
fn a_subject_offers_only_the_incidents_that_its_broker_applies() {
    let mut backend = broker_backend();
    backend.incidents = IncidentSupport::none().applies([IncidentKind::LeaderMoves, IncidentKind::TopicDeleted]);

    assert_eq!(
        IncidentSubject::Partition(PARTITION.parse().unwrap()).offers(&backend),
        [IncidentKind::LeaderMoves]
    );
    assert_eq!(
        IncidentSubject::Topic(TOPIC.parse().unwrap()).offers(&backend),
        [IncidentKind::TopicDeleted]
    );
    assert_eq!(
        IncidentSubject::Group(GroupId::new(GROUP).unwrap()).offers(&backend),
        []
    );
}

#[test]
fn an_incident_that_asks_for_nothing_applies_as_it_is_with_everything_it_is_about() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let partition: TopicPartition = PARTITION.parse().unwrap();
    let group = GroupId::new(GROUP).unwrap();

    let leader_moves =
        IncidentByHand::new(IncidentSubject::Partition(partition.clone()), IncidentKind::LeaderMoves).unwrap();
    let rebalance = IncidentByHand::new(IncidentSubject::Group(group.clone()), IncidentKind::Rebalance).unwrap();

    assert_eq!(leader_moves.question(), None);
    assert_eq!(
        leader_moves.request(&environment),
        Ok(ApplyIncident {
            environment: environment.clone(),
            // The World picks the broker: the first in-sync replica that is live and does not lead the partition.
            incident: IncidentDefinition::LeaderMoves {
                partition: Some(partition),
                to: None
            },
        })
    );
    assert_eq!(
        serde_json::to_value(AnyOperation::from(rebalance.request(&environment).unwrap())).unwrap(),
        serde_json::json!({
            "operation": "apply-incident",
            "environment": ENVIRONMENT,
            "incident": { "incident": "rebalance", "group": GROUP },
        })
    );
}

#[test]
fn an_incident_that_needs_an_offset_asks_for_it_before_it_applies() {
    const EXPIRED_TO: u32 = 500;
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let partition: TopicPartition = PARTITION.parse().unwrap();
    let mut expired = IncidentByHand::new(
        IncidentSubject::Partition(partition.clone()),
        IncidentKind::RecordsExpired,
    )
    .unwrap();

    assert_eq!(expired.question(), Some(IncidentQuestion::Offset));
    assert!(
        matches!(
            expired.request(&environment),
            Err(IncidentByHandError::InvalidOffset {
                incident: IncidentKind::RecordsExpired,
                ..
            })
        ),
        "nothing is typed yet"
    );

    expired.answer(EXPIRED_TO.to_string());

    assert_eq!(
        expired.request(&environment).unwrap().incident,
        IncidentDefinition::RecordsExpired {
            partition: Some(partition),
            to: Offset::from(EXPIRED_TO)
        }
    );
}

#[test]
fn partition_added_asks_for_a_count_that_starts_at_one() {
    const ADDED: u32 = 3;
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let topic = IncidentSubject::Topic(TOPIC.parse().unwrap());
    let mut added = IncidentByHand::new(topic, IncidentKind::PartitionAdded).unwrap();

    assert_eq!(added.question(), Some(IncidentQuestion::Count));
    assert_eq!(added.typed(), "1");
    assert_eq!(
        added.request(&environment).unwrap().incident,
        IncidentDefinition::PartitionAdded {
            topic: Some(TOPIC.parse().unwrap()),
            count: PartitionCount::ONE
        }
    );

    added.answer(ADDED.to_string());
    assert_eq!(
        added.request(&environment).unwrap().incident,
        IncidentDefinition::PartitionAdded {
            topic: Some(TOPIC.parse().unwrap()),
            count: PartitionCount::new(ADDED).unwrap()
        }
    );

    added.answer("0");
    assert_eq!(
        added.request(&environment).unwrap_err().to_string(),
        format!(
            "Partition added: partition count 0 is not between 1 and {}",
            PartitionCount::MAX
        )
    );
}

#[test]
fn a_committed_offset_reset_asks_for_the_partition_and_the_offset() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let group = GroupId::new(GROUP).unwrap();
    let partition: TopicPartition = PARTITION.parse().unwrap();
    let mut reset = IncidentByHand::new(
        IncidentSubject::Group(group.clone()),
        IncidentKind::CommittedOffsetReset,
    )
    .unwrap();
    reset.answer(LOG_START.to_string());

    assert_eq!(reset.question(), Some(IncidentQuestion::CommittedOffset));
    assert_eq!(
        reset.request(&environment),
        Err(IncidentByHandError::NoPartition {
            incident: IncidentKind::CommittedOffsetReset
        })
    );

    reset.on_partition(partition.clone());

    assert_eq!(
        reset.request(&environment).unwrap().incident,
        IncidentDefinition::CommittedOffsetReset {
            group: Some(group),
            partition: Some(partition),
            to: Offset::from(LOG_START)
        }
    );
}

#[test]
fn a_subject_has_no_incident_of_another_menu() {
    let topic = IncidentSubject::Topic(TOPIC.parse().unwrap());

    assert_eq!(IncidentByHand::new(topic, IncidentKind::LeaderMoves), None);
}

#[test]
fn the_preview_of_a_partition_opens_at_its_newest_page_and_pages_back_to_the_log_start() {
    let mut preview = newest_page();

    let newest = preview.to_send().unwrap();
    assert_eq!(
        newest,
        PreviewRecords {
            environment: ENVIRONMENT.parse().unwrap(),
            topic: TOPIC.parse().unwrap(),
            partition: PartitionNumber::from(0_u16),
            offset: Offset::from(END - PAGE),
            count: PAGE,
        }
    );
    assert_eq!(preview.to_send(), None, "it is out already");
    assert_eq!(preview.answer(), &Answered::Waiting);
    preview.answered(&newest, Ok(previewed(END - PAGE..END, END)));
    assert!(!preview.has_later(), "the page ends where the log does");
    assert!(preview.has_earlier());

    preview.earlier();
    assert_eq!(preview.to_send().unwrap().offset, Offset::from(END - 2 * PAGE));

    // The first page starts where the log does, and nothing lies before it.
    preview.to_log_start();
    let first = preview.to_send().unwrap();
    assert_eq!(first.offset, Offset::from(LOG_START));
    preview.answered(&first, Ok(previewed(LOG_START..LOG_START + PAGE, END)));
    assert!(!preview.has_earlier());
    assert!(preview.has_later());

    // The page behind it starts after the last record of the answer.
    preview.later();
    assert_eq!(preview.to_send().unwrap().offset, Offset::from(LOG_START + PAGE));
}

#[test]
fn a_page_near_the_log_start_does_not_go_before_it() {
    const NEAR_THE_START: u32 = LOG_START + 10;
    let mut preview = newest_page();
    preview.jump(&NEAR_THE_START.to_string()).unwrap();

    preview.earlier();

    assert_eq!(preview.from(), Offset::from(LOG_START));
}

#[test]
fn someone_jumps_to_any_offset_between_the_log_start_and_the_end() {
    const SOMEWHERE: u32 = 640;
    let mut preview = newest_page();
    let newest = preview.to_send().unwrap();
    preview.answered(&newest, Ok(previewed(END - PAGE..END, END)));

    preview.jump(&SOMEWHERE.to_string()).unwrap();
    assert_eq!(preview.to_send().unwrap().offset, Offset::from(SOMEWHERE));

    // An offset outside the log gives no record, so the page stays where it was.
    assert_eq!(
        preview.jump(&END.to_string()),
        Err(RecordPreviewError::OutsideTheLog {
            partition: PARTITION.parse().unwrap(),
            offset: Offset::from(END),
            log_start: Offset::from(LOG_START),
            end: Offset::from(END),
        })
    );
    assert!(preview.jump(&(LOG_START - 1).to_string()).is_err());
    assert_eq!(
        preview.jump("latest").unwrap_err().to_string(),
        "the preview of orders.eu/0: offset is not a number: \"latest\""
    );
    assert_eq!(preview.from(), Offset::from(SOMEWHERE));
}

#[test]
fn an_answer_says_where_the_log_ends_now_and_an_answer_to_an_earlier_page_is_dropped() {
    let mut preview = newest_page();
    let newest = preview.to_send().unwrap();
    preview.to_log_start();
    let first = preview.to_send().unwrap();

    // The answer to the newest page comes after someone moved on.
    preview.answered(&newest, Ok(previewed(END - PAGE..END, END)));
    assert_eq!(preview.answer(), &Answered::Waiting);

    // Records arrived since the tab read the World: the answer says where the log ends now.
    preview.answered(&first, Ok(previewed(LOG_START..LOG_START + PAGE, END_AFTER_ARRIVALS)));
    assert_eq!(
        preview.log(),
        (Offset::from(LOG_START), Offset::from(END_AFTER_ARRIVALS))
    );
    preview.to_newest();
    assert_eq!(preview.from(), Offset::from(END_AFTER_ARRIVALS - PAGE));

    // Asking again sends the same request once more.
    let newest = preview.to_send().unwrap();
    preview.again();
    assert_eq!(preview.to_send(), Some(newest));
}

#[test]
fn a_preview_that_fails_says_why() {
    const UNKNOWN: &str = "the World of environment \"orders-sim\" has no partition orders.eu/0";
    let mut preview = newest_page();
    let newest = preview.to_send().unwrap();

    preview.answered(&newest, Err(UNKNOWN.to_owned()));

    assert_eq!(
        preview.answer(),
        &Answered::Failed {
            reason: UNKNOWN.to_owned()
        }
    );
    assert!(!preview.has_later());
}

#[test]
fn the_incidents_of_an_environment_stand_newest_first_with_their_consequences() {
    let environment: EnvironmentName = ENVIRONMENT.parse().unwrap();
    let partition: TopicPartition = PARTITION.parse().unwrap();
    let went_down = ExpandedIncident::from_parts(
        Incident::BrokerGoesDown {
            broker: BrokerId::from(LEADER),
            failover: false,
        },
        vec![Consequence::Leaderless {
            partition: partition.clone(),
        }],
    );
    let leader_moved = ExpandedIncident::from_parts(
        Incident::LeaderMoves {
            partition,
            to: Some(BrokerId::from(FOLLOWER)),
        },
        Vec::new(),
    );
    // Someone breaks the broker in the UI, pauses the clock, and a rule of a scenario moves the leader.
    let by_hand = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO + RUN_FOR,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Ui),
        change: Change::IncidentApplied {
            incident: went_down.clone(),
        },
    };
    let paused = JournalEntry {
        id: by_hand.id.next(),
        at: by_hand.at,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Ui),
        change: Change::ClockSpeedSet { speed: Speed::PAUSED },
    };
    let by_a_rule = JournalEntry {
        id: paused.id.next(),
        at: paused.at,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Step),
        change: Change::IncidentApplied {
            incident: leader_moved.clone(),
        },
    };
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    journals.to_read(&environment).unwrap();
    journals.read(&environment, vec![by_hand.clone(), paused, by_a_rule.clone()]);

    let incidents = journals.of(&environment).unwrap().incidents();

    let entries: Vec<&JournalEntry> = incidents.iter().map(|applied| applied.entry).collect();
    assert_eq!(
        entries,
        [&by_a_rule, &by_hand],
        "the newest first, and no change of the clock"
    );
    assert_eq!(
        IncidentSentence(incidents[0].incident.incident()).to_string(),
        "The leader of orders.eu/0 moves to broker 2"
    );
    assert_eq!(
        IncidentSentence(incidents[1].incident.incident()).to_string(),
        "Broker 1 goes down"
    );
    assert_eq!(
        AppliedSentence(&went_down).to_string(),
        "Broker 1 goes down · 1 consequence"
    );
    let consequences: Vec<String> = incidents[1]
        .incident
        .consequences()
        .iter()
        .map(|consequence| ConsequenceSentence(consequence).to_string())
        .collect();
    assert_eq!(consequences, ["orders.eu/0 has no leader"]);
}

#[test]
fn a_group_says_where_it_stands_and_has_no_coordinator_while_its_broker_is_down() {
    let world = world(END);
    let group = &world.groups[0];
    let coordinator = |state| BrokerStatus {
        broker: BrokerId::from(LEADER),
        state,
        listener: None,
        address: None,
    };
    let mut backend = broker_backend();

    backend.brokers = vec![coordinator(BrokerState::Live)];
    let shown = ShownGroup::new(group, &backend);
    assert_eq!(shown.standing(), format!("generation {GENERATION}"));
    assert_eq!(shown.coordinator(), Some(BrokerId::from(LEADER)));

    backend.brokers = vec![coordinator(BrokerState::Down)];
    assert_eq!(ShownGroup::new(group, &backend).coordinator(), None);
}
