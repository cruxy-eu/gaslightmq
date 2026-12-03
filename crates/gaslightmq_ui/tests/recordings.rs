//! What the Recordings view knows and decides: the list follows the recordings that start and stop, a recording says
//! where it stands and which journal entries it holds, and the query of the open recording turns a click on the index
//! into a draft, pages by what the control plane answered, and drops an answer to a request it no longer makes.

use gaslightmq_control_api::call::{Call, CallId, CallTiming, Delivered, Explanation, RuleExplanation};
use gaslightmq_control_api::clock::{Duration, Instant};
use gaslightmq_control_api::environment::{EnvironmentName, RecordingMode};
use gaslightmq_control_api::field::{ConnectionNumber, FieldValue, Fields};
use gaslightmq_control_api::incident::IncidentSupport;
use gaslightmq_control_api::journal::{Change, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId, RecordingId};
use gaslightmq_control_api::kernel::{ApiKey, ClientId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::{Condition, Conditions, Selector, SelectorRef};
use gaslightmq_ui::recordings::{Answered, QueryMode, RecordingInProcess, RecordingQuery, RecordingState, Recordings};

#[test]
fn a_recording_that_starts_or_stops_lists_the_recordings_again_and_a_stopped_one_opens_again() {
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let first: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().unwrap();
    let mut recordings = Recordings::default();
    recordings.to_list().unwrap();
    recordings.listed(vec![first.clone()]);
    let open = recordings.to_open();
    assert_eq!(
        open,
        [OpenRecording {
            recording: first.clone()
        }]
    );
    assert_eq!(recordings.to_list(), None, "nothing started or stopped since");

    // The recording stops: it has an end now, so the tab opens it again, and lists again.
    recordings.apply(&StreamMessage::RecordingStopped {
        environment: orders_sim,
        recording: first.clone(),
        why: None,
    });
    assert_eq!(recordings.to_list(), Some(ListRecordings {}));
    recordings.listed(vec![first.clone()]);
    assert_eq!(recordings.to_open(), [OpenRecording { recording: first }]);
}

#[test]
fn a_recording_holds_the_journal_entries_of_its_environment_from_its_start_to_its_end() {
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let id: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().unwrap();
    // The smallest step of the clock keeps every instant in its order.
    let moment = Duration::from_nanos(1);
    let started = Instant::ZERO + moment;
    let ended = started + moment + moment;
    let before = JournalEntry {
        id: JournalEntryId::FIRST,
        at: started,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Ui),
        change: Change::CaptureStarted,
    };
    let during = JournalEntry {
        id: before.id.next(),
        at: started + moment,
        ..before.clone()
    };
    let later = JournalEntry {
        id: during.id.next(),
        at: ended + moment,
        ..before.clone()
    };
    let stopped = RecordingStatus {
        description: RecordingDescription {
            recording: id.clone(),
            clock: started,
            mode: RecordingMode::Full,
            backend: BackendKind::Upstream,
            written_by: "0.9.0".to_owned(),
            armed: Vec::new(),
            scenario: None,
            journal_after: Some(before.id),
        },
        entries: 0,
        end: Some(RecordingEnd {
            ending: RecordingEnding::Stopped,
            at: ended,
            entries: 0,
            calls: 0,
        }),
    };
    let mut recordings = Recordings::default();
    recordings.to_list().unwrap();
    recordings.listed(vec![id.clone()]);
    recordings.to_open();
    recordings.opened(stopped.clone());

    assert_eq!(
        RecordingInProcess::new(&stopped, &[]).state(),
        RecordingState::Ended(RecordingEnding::Stopped)
    );
    assert_eq!(recordings.holding(&orders_sim, &before, &[]), None);
    assert_eq!(recordings.holding(&orders_sim, &during, &[]), Some(&id));
    assert_eq!(recordings.holding(&orders_sim, &later, &[]), None);

    // While its environment writes it, it has no end yet, and holds every later entry.
    let writing = RunningEnvironment {
        environment: orders_sim.clone(),
        backend: BackendStatus {
            brokers: Vec::new(),
            kind: BackendKind::Upstream,
            endpoints: std::collections::BTreeMap::new(),
            incidents: IncidentSupport::none(),
        },
        rules: Vec::new(),
        sessions: Vec::new(),
        // The start of the environment was the last change of its scenario.
        scenario: ScenarioStatus {
            active: None,
            revision: Revision::new(1),
        },
        recording: Some(id.clone()),
        capturing: false,
    };
    recordings.opened(RecordingStatus { end: None, ..stopped });
    assert_eq!(
        recordings.holding(&orders_sim, &later, std::slice::from_ref(&writing)),
        Some(&id)
    );
}

#[test]
fn a_click_on_the_index_turns_the_saved_selector_into_a_draft_of_it() {
    let recording: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().unwrap();
    let order_producers = Selector::new(
        "order-producers".parse().unwrap(),
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
    );
    let ingest = FieldValue::from(ClientId::new("order-ingest").unwrap());
    let mut query = RecordingQuery::new(recording.clone(), Some(order_producers.name().clone()));

    query.toggle(ingest.clone(), Some(&order_producers));

    assert_eq!(query.mode(), QueryMode::Draft);
    let edited = order_producers
        .clone()
        .with_conditions(Conditions::from(Condition::is(ApiKey::PRODUCE)).with(Condition::is(ingest)));
    assert_eq!(
        query.request(),
        QueryRecording {
            recording: recording.clone(),
            selector: SelectorRef::Named(order_producers.name().clone()),
            draft: Some(edited.clone()),
            skip: 0,
        }
    );
    // The index takes no draft, so it counts with the conditions of the edit.
    assert_eq!(
        query.index_request(),
        GetRecordingIndex {
            recording,
            filter: SelectorRef::Inline(edited.conditions().clone()),
        }
    );
    query.discard();
    assert_eq!(query.mode(), QueryMode::Saved);
}

#[test]
fn the_next_page_skips_the_calls_that_the_answer_held_and_an_answer_to_an_old_request_is_dropped() {
    let recording: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().unwrap();
    let call = |id: u64| {
        Call::new(
            CallId::new(id).unwrap(),
            Fields::new()
                .with(ConnectionNumber::new(7))
                .with(ApiKey::PRODUCE)
                .without_truth(),
            Delivered::Nothing,
            Explanation::new(Vec::<RuleExplanation>::new()).unwrap(),
            CallTiming::arrived(Instant::ZERO),
        )
        .unwrap()
    };
    let mut query = RecordingQuery::new(recording, None);
    let first = query.to_send().unwrap();
    // The control plane puts two calls in an answer, of the three that every call matches.
    let page = vec![call(1), call(2)];
    let matched = 3;
    query.answered(
        &first,
        Ok(RecordedCalls {
            matched,
            calls: page.clone(),
            unreadable: 0,
        }),
    );
    assert!(query.has_next_page());

    query.next_page();
    let second = query.to_send().unwrap();
    assert_eq!(second.skip, u64::try_from(page.len()).unwrap());
    // The first answer comes again, late: the query asks something else now.
    query.answered(
        &first,
        Ok(RecordedCalls {
            matched,
            calls: page,
            unreadable: 0,
        }),
    );
    assert_eq!(query.answer(), &Answered::Waiting);

    query.answered(
        &second,
        Ok(RecordedCalls {
            matched,
            calls: vec![call(3)],
            unreadable: 0,
        }),
    );
    assert!(!query.has_next_page());
    query.previous_page();
    assert_eq!(query.skip(), 0);
}
