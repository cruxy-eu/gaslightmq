//! What the Journal view knows of the journal of an environment: an entry that the query and the live stream both
//! bring counts once, a new snapshot reads on after the last entry, the entries of one revision are one change, the
//! facets count what is left under the other conditions, and the history of a rule ends where the rule went.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use gaslightmq_control_api::clock::{Duration, Instant};
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::incident::IncidentSupport;
use gaslightmq_control_api::journal::{
    Change, ChangeCause, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId, RecordedName,
};
use gaslightmq_control_api::prelude::*;
use gaslightmq_ui::UiConfiguration;
use gaslightmq_ui::journal::{
    ChangeKind, EntrySubject, InChange, JournalFilter, JournalPage, Journals, Reading, RecordedStretch,
};

/// The run of the process, as its snapshot writes it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

#[test]
fn an_entry_that_the_query_and_the_live_stream_both_bring_is_one_entry() {
    // Every change takes the next revision of the one counter of the process.
    let first_change = Revision::new(1);
    let second_change = Revision::new(first_change.number() + 1);
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let rule: RecordedName = "slow-order-producers".parse().unwrap();
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    let armed = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO + Duration::from_millis(4200),
        revision: Some(first_change),
        from: ChangeSource::new(ChangeSurface::Pad),
        change: Change::RuleArmed { rule: rule.clone() },
    };
    let undone = JournalEntry {
        id: armed.id.next(),
        at: armed.at + Duration::from_millis(5500),
        revision: Some(second_change),
        from: ChangeSource::new(ChangeSurface::Ui).with_cause(ChangeCause::Undo),
        change: Change::RuleDisarmed { rule },
    };

    // The tab asks for the journal, and the undo comes on the live stream before the answer, which holds it too.
    let query = journals.to_read(&orders_sim).unwrap();
    journals.apply(&StreamMessage::JournalEntry {
        environment: orders_sim.clone(),
        entry: undone.clone(),
    });
    journals.read(&query.environment, vec![armed.clone(), undone.clone()]);

    let journal = journals.of(&orders_sim).unwrap();
    assert_eq!(journal.entries().cloned().collect::<Vec<_>>(), [armed, undone]);
    assert_eq!(journal.reading(), &Reading::Read);
    assert!(journal.from_the_start());
}

#[test]
fn a_new_snapshot_of_the_run_reads_on_after_the_last_entry_and_another_run_starts_over() {
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let running = RunningEnvironment {
        environment: orders_sim.clone(),
        backend: BackendStatus {
            kind: BackendKind::Upstream,
            endpoints: BTreeMap::new(),
            incidents: IncidentSupport::none(),
        },
        rules: Vec::new(),
        sessions: Vec::new(),
        // The start of the environment was the last change of its scenario.
        scenario: ScenarioStatus {
            active: None,
            revision: Revision::new(1),
        },
        recording: None,
        capturing: false,
    };
    let snapshot = |run: &str| {
        StreamMessage::Snapshot(ProcessState {
            run: run.parse().unwrap(),
            definitions: Definitions::default(),
            workspace: WorkspaceStatus::default(),
            environments: vec![running.clone()],
        })
    };
    let started = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Ui),
        change: Change::CaptureStarted,
    };
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    journals.apply(&snapshot(RUN));
    let query = journals.to_read(&orders_sim).unwrap();
    journals.read(&query.environment, vec![started.clone()]);

    // The stream broke, and a new one began with a snapshot of the same process.
    journals.apply(&snapshot(RUN));
    assert_eq!(
        journals.to_read(&orders_sim),
        Some(QueryJournal {
            environment: orders_sim.clone(),
            after: Some(started.id),
        })
    );

    // The process started again: its journals count from one, and the tab holds nothing of the one before.
    journals.apply(&snapshot("9f86d081884c7d659a2feaa0c55ad015"));
    assert_eq!(journals.of(&orders_sim), None);
    assert_eq!(
        journals.to_read(&orders_sim),
        Some(QueryJournal {
            environment: orders_sim,
            after: None,
        })
    );
}

#[test]
fn the_tab_keeps_the_newest_entries_and_tells_where_the_engine_let_go_of_some() {
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let kept = NonZeroUsize::new(2).unwrap();
    let mut journals = Journals::new(kept);
    let capture = |id: u64, change: Change| JournalEntry {
        id: JournalEntryId::new(id).unwrap(),
        at: Instant::ZERO,
        revision: None,
        from: ChangeSource::new(ChangeSurface::Pad),
        change,
    };
    // Entry 2 left the memory of the engine before the tab read the journal.
    journals.read(
        &orders_sim,
        vec![
            capture(1, Change::CaptureStarted),
            capture(3, Change::CaptureStopped),
            capture(4, Change::CaptureStarted),
        ],
    );

    let journal = journals.of(&orders_sim).unwrap();
    assert_eq!(journal.len(), kept.get());
    assert!(!journal.from_the_start());
    let ids: Vec<u64> = journal.entries().map(|entry| entry.id.value()).collect();
    assert_eq!(ids, [3, 4]);

    journals.read(&orders_sim, vec![capture(6, Change::CaptureStopped)]);
    let journal = journals.of(&orders_sim).unwrap();
    assert_eq!(
        journal.gaps(),
        [(JournalEntryId::new(4).unwrap(), JournalEntryId::new(6).unwrap())]
    );
}

#[test]
fn the_entries_of_one_revision_are_one_change_in_the_list_and_in_the_inspector() {
    // Every change takes the next revision of the one counter of the process.
    let first_change = Revision::new(1);
    let second_change = Revision::new(first_change.number() + 1);
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let rule: RecordedName = "delay-metadata".parse().unwrap();
    let scenario: RecordedName = "background-noise".parse().unwrap();
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    // A ⌘K sentence made a live rule armed, which is one change of two entries.
    let made = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO,
        revision: Some(first_change),
        from: ChangeSource::new(ChangeSurface::QuickInject),
        change: Change::LiveRuleMade { rule: rule.clone() },
    };
    let armed = JournalEntry {
        id: made.id.next(),
        change: Change::RuleArmed { rule: rule.clone() },
        ..made.clone()
    };
    // Someone fired it by hand, which leaves no revision.
    let fired = JournalEntry {
        id: armed.id.next(),
        revision: None,
        from: ChangeSource::new(ChangeSurface::Test),
        change: Change::RuleFiredByHand { rule },
        ..made.clone()
    };
    // The activation of a scenario armed nothing, and took the next revision.
    let activated = JournalEntry {
        id: fired.id.next(),
        revision: Some(second_change),
        from: ChangeSource::new(ChangeSurface::Cli),
        change: Change::ScenarioActivated { scenario, step: None },
        ..made.clone()
    };
    journals.read(
        &orders_sim,
        vec![made.clone(), armed.clone(), fired.clone(), activated.clone()],
    );
    let journal = journals.of(&orders_sim).unwrap();
    let filter = JournalFilter::default();
    let page = JournalPage::new(journal, &filter);

    let rows: Vec<(u64, InChange)> = page
        .rows()
        .iter()
        .map(|row| (row.entry.id.value(), row.in_change))
        .collect();
    assert_eq!(
        rows,
        [
            (activated.id.value(), InChange::Alone),
            (fired.id.value(), InChange::Alone),
            (armed.id.value(), InChange::Top),
            (made.id.value(), InChange::Bottom),
        ],
        "the newest on top"
    );
    assert_eq!(page.same_change(&armed), [&made, &armed]);
    assert_eq!(page.same_change(&fired), [&fired]);
}

#[test]
fn a_facet_counts_the_entries_that_the_other_facets_let_through() {
    // Every change takes the next revision of the one counter of the process.
    let first_change = Revision::new(1);
    let second_change = Revision::new(first_change.number() + 1);
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let rule: RecordedName = "slow-order-producers".parse().unwrap();
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    let pressed = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO,
        revision: Some(first_change),
        from: ChangeSource::new(ChangeSurface::Pad),
        change: Change::RuleArmed { rule: rule.clone() },
    };
    let undone = JournalEntry {
        id: pressed.id.next(),
        revision: Some(second_change),
        from: ChangeSource::new(ChangeSurface::Ui).with_cause(ChangeCause::Undo),
        change: Change::RuleDisarmed { rule: rule.clone() },
        ..pressed.clone()
    };
    let captured = JournalEntry {
        id: undone.id.next(),
        revision: None,
        from: ChangeSource::new(ChangeSurface::Pad),
        change: Change::CaptureStarted,
        ..pressed.clone()
    };
    journals.read(&orders_sim, vec![pressed.clone(), undone, captured.clone()]);
    let journal = journals.of(&orders_sim).unwrap();
    let mut filter = JournalFilter::default();
    filter.toggle_surface(ChangeSurface::Pad);
    let page = JournalPage::new(journal, &filter);
    let subjects_shown = UiConfiguration::default().journal_subjects_shown.get();

    let facets = page.facets(subjects_shown);
    // The surfaces count every entry: their own condition does not narrow them.
    assert_eq!(
        facets.surfaces,
        BTreeMap::from([(ChangeSurface::Pad, 2), (ChangeSurface::Ui, 1)])
    );
    // The kinds count only what the pads did.
    assert_eq!(
        facets.kinds,
        BTreeMap::from([(ChangeKind::ArmAndDisarm, 1), (ChangeKind::Capture, 1)])
    );
    assert_eq!(
        facets.subjects,
        [(EntrySubject::of(&Change::RuleArmed { rule }).unwrap(), 1)]
    );
    assert_eq!(page.passed(), 2);
    let shown: Vec<&JournalEntry> = page.rows().iter().map(|row| row.entry).collect();
    assert_eq!(shown, [&captured, &pressed]);
}

#[test]
fn the_history_of_a_rule_runs_from_where_it_was_made_to_where_it_went() {
    // Every change takes the next revision of the one counter of the process.
    let first_change = Revision::new(1);
    let second_change = Revision::new(first_change.number() + 1);
    let third_change = Revision::new(second_change.number() + 1);
    let fourth_change = Revision::new(third_change.number() + 1);
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let rule: RecordedName = "refuse-commits".parse().unwrap();
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    // A test made a live rule and deleted it, and a ⌘K sentence made another one of the same name later.
    let first = JournalEntry {
        id: JournalEntryId::FIRST,
        at: Instant::ZERO,
        revision: Some(first_change),
        from: ChangeSource::new(ChangeSurface::Test),
        change: Change::LiveRuleMade { rule: rule.clone() },
    };
    let gone = JournalEntry {
        id: first.id.next(),
        revision: Some(second_change),
        change: Change::LiveRuleDeleted { rule: rule.clone() },
        ..first.clone()
    };
    let second = JournalEntry {
        id: gone.id.next(),
        revision: Some(third_change),
        from: ChangeSource::new(ChangeSurface::QuickInject),
        change: Change::LiveRuleMade { rule: rule.clone() },
        ..first.clone()
    };
    let armed = JournalEntry {
        id: second.id.next(),
        revision: Some(fourth_change),
        change: Change::RuleArmed { rule },
        ..second.clone()
    };
    journals.read(
        &orders_sim,
        vec![first.clone(), gone.clone(), second.clone(), armed.clone()],
    );
    let journal = journals.of(&orders_sim).unwrap();
    let filter = JournalFilter::default();
    let page = JournalPage::new(journal, &filter);

    assert_eq!(page.history_of(&armed), [&armed, &second], "the newest first");
    assert_eq!(page.history_of(&first), [&gone, &first]);
}

#[test]
fn a_recording_holds_the_entries_after_the_last_one_before_it_until_it_ended() {
    let orders_sim: EnvironmentName = "orders-sim".parse().unwrap();
    let mut journals = Journals::new(UiConfiguration::default().journal_kept);
    let at = |seconds: u64| Instant::ZERO + Duration::from_secs(seconds);
    let entry = |id: u64, seconds: u64| JournalEntry {
        id: JournalEntryId::new(id).unwrap(),
        at: at(seconds),
        revision: None,
        from: ChangeSource::new(ChangeSurface::Ui),
        change: Change::CaptureStarted,
    };
    let before = entry(1, 10);
    let during = entry(2, 20);
    let after = entry(3, 40);
    journals.read(&orders_sim, vec![before.clone(), during.clone(), after.clone()]);
    let mut filter = JournalFilter::default();
    filter.hold_to(Some(RecordedStretch {
        recording: "orders-sim.2026-12-02T12-15-40.003Z".parse().unwrap(),
        after: Some(before.id),
        until: Some(at(30)),
    }));

    let journal = journals.of(&orders_sim).unwrap();
    let held: Vec<&JournalEntry> = JournalPage::new(journal, &filter)
        .rows()
        .iter()
        .map(|row| row.entry)
        .collect();
    assert_eq!(held, [&during]);
}
