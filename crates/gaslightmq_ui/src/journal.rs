//! What the UI knows of the journal of each environment, and what the Journal view decides about it: which entries
//! a filter lets through, which entries are one change, and what the history of a rule or a definition is.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;

use gaslightmq_control_api::clock::Instant;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::incident::ExpandedIncident;
use gaslightmq_control_api::journal::{
    Change, ChangeCause, ChangeSurface, JournalEntry, JournalEntryId, RecordedDefinition, RecordingId,
};
use gaslightmq_control_api::prelude::*;

/// The journals of the environments that run, as far as this tab read them and the live stream told the rest.
///
/// A journal is read once with [`QueryJournal`], and every later entry comes as a `journal-entry` of the live stream.
/// An entry can come both ways, and the journal holds it once, by its ID. A new snapshot of the same run may follow
/// changes that the tab missed, so the journal reads on after the last entry it holds. A snapshot of another run is
/// another process, whose journals count from one again, and a journal begins and ends with its environment.
///
/// Each journal holds the newest entries, as many as `kept` says.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::UiConfiguration;
/// use gaslightmq_ui::journal::Journals;
///
/// let orders_sim: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let mut journals = Journals::new(UiConfiguration::default().journal_kept);
///
/// // The tab reads the journal once, and only once until the answer comes.
/// let read = journals.to_read(&orders_sim);
/// assert_eq!(read, Some(QueryJournal { environment: orders_sim.clone(), after: None }));
/// assert_eq!(journals.to_read(&orders_sim), None);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Journals {
    /// The run of the process that the journals belong to, once a snapshot named it.
    run: Option<RunId>,
    kept: NonZeroUsize,
    of: BTreeMap<EnvironmentName, EnvironmentJournal>,
}

impl Journals {
    /// No journal yet. Each journal will hold the newest `kept` entries.
    pub fn new(kept: NonZeroUsize) -> Self {
        Self {
            run: None,
            kept,
            of: BTreeMap::new(),
        }
    }

    /// The journal of `environment`, once the tab read it or the live stream told an entry of it.
    pub fn of(&self, environment: &EnvironmentName) -> Option<&EnvironmentJournal> {
        self.of.get(environment)
    }

    /// The query that reads the journal of `environment`, when the tab needs it: it never read it, or a new snapshot
    /// came since. The tab sends it, and nothing more until it [read](Self::read) the answer or [did
    /// not](Self::not_read).
    pub fn to_read(&mut self, environment: &EnvironmentName) -> Option<QueryJournal> {
        let journal = self.of.entry(environment.clone()).or_default();
        let after = match journal.reading {
            Reading::Unread => None,
            Reading::Behind => journal.last(),
            Reading::Asked | Reading::AskedBehind | Reading::Read | Reading::Failed { .. } => return None,
        };
        journal.reading = match journal.reading {
            Reading::Behind => Reading::AskedBehind,
            _ => Reading::Asked,
        };
        Some(QueryJournal {
            environment: environment.clone(),
            after,
        })
    }

    /// Whether the journal of `environment` waits for the tab to read it: [`to_read`](Self::to_read) has a query.
    pub fn wants_reading(&self, environment: &EnvironmentName) -> bool {
        self.of
            .get(environment)
            .is_none_or(|journal| matches!(journal.reading, Reading::Unread | Reading::Behind))
    }

    /// The control plane answered the query of the journal of `environment` with `entries`.
    pub fn read(&mut self, environment: &EnvironmentName, entries: Vec<JournalEntry>) {
        let kept = self.kept;
        let journal = self.of.entry(environment.clone()).or_default();
        for entry in entries {
            journal.add(entry);
        }
        journal.keep(kept);
        journal.reading = match journal.reading {
            // A snapshot came while the query was out: the answer may miss what came in between.
            Reading::Behind => Reading::Behind,
            _ => Reading::Read,
        };
    }

    /// The query of the journal of `environment` failed. `reason` says why, and the tab reads again when someone
    /// [asks](Self::read_again).
    pub fn not_read(&mut self, environment: &EnvironmentName, reason: String) {
        if let Some(journal) = self.of.get_mut(environment) {
            journal.reading = Reading::Failed { reason };
        }
    }

    /// Someone asks to read the journal of `environment` again, after the query failed.
    pub fn read_again(&mut self, environment: &EnvironmentName) {
        if let Some(journal) = self.of.get_mut(environment)
            && matches!(journal.reading, Reading::Failed { .. })
        {
            journal.reading = if journal.entries.is_empty() {
                Reading::Unread
            } else {
                Reading::Behind
            };
        }
    }

    /// Follows one message of the live stream: an entry joins its journal, a journal ends with its environment, and
    /// a new snapshot leaves every journal behind what the process holds.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(state) => {
                if self.run.is_some_and(|run| run != state.run) {
                    self.of.clear();
                }
                self.run = Some(state.run);
                self.of.retain(|environment, _| {
                    state
                        .environments
                        .iter()
                        .any(|running| &running.environment == environment)
                });
                for journal in self.of.values_mut() {
                    journal.reading = match journal.reading {
                        Reading::Unread => Reading::Unread,
                        _ if journal.entries.is_empty() => Reading::Unread,
                        _ => Reading::Behind,
                    };
                }
            }
            StreamMessage::EnvironmentStarted { environment } => {
                self.of.remove(&environment.environment);
            }
            StreamMessage::EnvironmentStopped { environment } => {
                self.of.remove(environment);
            }
            StreamMessage::JournalEntry { environment, entry } => {
                let journal = self.of.entry(environment.clone()).or_default();
                journal.add(entry.clone());
                journal.keep(self.kept);
            }
            _ => {}
        }
    }
}

/// An incident that the journal of an environment records, with the entry that records it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AppliedIncident<'a> {
    /// The entry of the journal, which says when the incident happened and where it came from.
    pub entry: &'a JournalEntry,
    /// The incident with its consequences.
    pub incident: &'a ExpandedIncident,
}

/// The journal of one environment, as this tab holds it: the newest entries, the oldest first.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EnvironmentJournal {
    entries: VecDeque<JournalEntry>,
    reading: Reading,
}

impl EnvironmentJournal {
    /// Every entry the tab holds, the oldest first.
    pub fn entries(&self) -> impl DoubleEndedIterator<Item = &JournalEntry> + ExactSizeIterator {
        self.entries.iter()
    }

    /// How many entries the tab holds.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the tab holds no entry.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entry with `id`, while the tab holds it.
    pub fn entry(&self, id: JournalEntryId) -> Option<&JournalEntry> {
        self.entries.iter().find(|entry| entry.id == id)
    }

    /// The incidents of the environment, the newest first: the entries that record one, whoever applied it, by hand
    /// or with a rule. The World view lists them.
    pub fn incidents(&self) -> Vec<AppliedIncident<'_>> {
        self.entries
            .iter()
            .rev()
            .filter_map(|entry| match &entry.change {
                Change::IncidentApplied { incident } => Some(AppliedIncident { entry, incident }),
                _ => None,
            })
            .collect()
    }

    /// Whether the journal begins with its environment: the tab holds its first entry.
    pub fn from_the_start(&self) -> bool {
        self.entries
            .front()
            .is_some_and(|entry| entry.id == JournalEntryId::FIRST)
    }

    /// The stretches of entries that the tab does not hold between two it does: the engine let go of them before
    /// the tab read them.
    pub fn gaps(&self) -> Vec<Gap> {
        self.entries
            .iter()
            .zip(self.entries.iter().skip(1))
            .filter(|(before, after)| before.id.next() != after.id)
            .map(|(before, after)| Gap {
                after: before.id,
                before: after.id,
            })
            .collect()
    }

    /// Whether the tab reads the journal now, read it, or could not.
    pub fn reading(&self) -> &Reading {
        &self.reading
    }

    /// The ID of the newest entry the tab holds.
    fn last(&self) -> Option<JournalEntryId> {
        self.entries.back().map(|entry| entry.id)
    }

    /// Adds `entry` where its ID puts it, unless the journal holds it already.
    fn add(&mut self, entry: JournalEntry) {
        match self.entries.binary_search_by_key(&entry.id, |held| held.id) {
            Ok(_) => {}
            Err(place) => self.entries.insert(place, entry),
        }
    }

    /// Lets go of the oldest entries, until `kept` are left.
    fn keep(&mut self, kept: NonZeroUsize) {
        while self.entries.len() > kept.get() {
            self.entries.pop_front();
        }
    }
}

/// A stretch of entries that the tab does not hold between two that it does: the engine let go of them before the
/// tab read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Gap {
    /// The last entry the tab holds before the stretch.
    pub after: JournalEntryId,
    /// The first entry the tab holds after the stretch.
    pub before: JournalEntryId,
}

/// Where the reading of a journal stands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Reading {
    /// The tab never read the journal. It may hold entries that the live stream told it.
    #[default]
    Unread,
    /// The query is out.
    Asked,
    /// The query is out, and reads on after the entries that the tab held.
    AskedBehind,
    /// The tab read the journal, and the live stream tells it every later entry.
    Read,
    /// A new snapshot came since the tab read the journal: it reads on after the last entry it holds.
    Behind,
    /// The query failed. `reason` says why.
    Failed { reason: String },
}

/// What a change is about, as the Journal view groups the changes: arming and disarming, a parameter, a live rule,
/// a definition, the scenario, an incident, a capture or a recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ChangeKind {
    /// A rule armed or disarmed.
    ArmAndDisarm,
    /// A turn of an encoder changed a parameter of a live rule.
    Parameters,
    /// Someone fired a rule by hand.
    FiredByHand,
    /// A live rule was made, changed as a whole, kept or deleted.
    LiveRules,
    /// A definition of the workspace was created, changed or deleted.
    Definitions,
    /// The scenario was activated or deactivated, or advanced a step.
    Scenario,
    /// A backend applied an incident.
    Incidents,
    /// A capture started or stopped.
    Capture,
    /// The recording stopped by itself.
    Recording,
    /// Someone set the speed of the clock of the broker, or stepped it.
    Clock,
}

impl ChangeKind {
    /// Every kind, in the order the view lists them.
    pub const ALL: [ChangeKind; 10] = [
        ChangeKind::ArmAndDisarm,
        ChangeKind::Parameters,
        ChangeKind::FiredByHand,
        ChangeKind::LiveRules,
        ChangeKind::Definitions,
        ChangeKind::Scenario,
        ChangeKind::Incidents,
        ChangeKind::Capture,
        ChangeKind::Recording,
        ChangeKind::Clock,
    ];

    /// The kind of `change`.
    pub const fn of(change: &Change) -> Self {
        match change {
            Change::RuleArmed { .. } | Change::RuleDisarmed { .. } => ChangeKind::ArmAndDisarm,
            Change::ParameterChanged { .. } => ChangeKind::Parameters,
            Change::RuleFiredByHand { .. } => ChangeKind::FiredByHand,
            Change::LiveRuleMade { .. }
            | Change::LiveRuleChanged { .. }
            | Change::LiveRuleKept { .. }
            | Change::LiveRuleDeleted { .. } => ChangeKind::LiveRules,
            Change::DefinitionCreated { .. } | Change::DefinitionChanged { .. } | Change::DefinitionDeleted { .. } => {
                ChangeKind::Definitions
            }
            Change::ScenarioActivated { .. } | Change::ScenarioDeactivated { .. } | Change::StepAdvanced { .. } => {
                ChangeKind::Scenario
            }
            Change::IncidentApplied { .. } => ChangeKind::Incidents,
            Change::CaptureStarted | Change::CaptureStopped => ChangeKind::Capture,
            Change::RecordingStopped { .. } => ChangeKind::Recording,
            Change::ClockSpeedSet { .. } | Change::ClockStepped { .. } => ChangeKind::Clock,
        }
    }

    /// The kind as the view names it.
    pub const fn label(self) -> &'static str {
        match self {
            ChangeKind::ArmAndDisarm => "Arm and disarm",
            ChangeKind::Parameters => "Parameters",
            ChangeKind::FiredByHand => "Fired by hand",
            ChangeKind::LiveRules => "Live rules",
            ChangeKind::Definitions => "Definitions",
            ChangeKind::Scenario => "Scenario",
            ChangeKind::Incidents => "Incidents",
            ChangeKind::Capture => "Capture",
            ChangeKind::Recording => "Recording",
            ChangeKind::Clock => "Clock",
        }
    }
}

/// What an entry is about: a rule, a scenario or another definition, by the name it had.
///
/// A rule of an environment and a rule of the workspace are both a rule: a live rule that someone keeps goes on
/// under its name, so its history runs on. A firing, an incident, a capture and a recording are about none.
///
/// ```
/// use gaslightmq_control_api::journal::{Change, RecordedDefinition};
/// use gaslightmq_ui::journal::EntrySubject;
///
/// let armed = Change::RuleArmed { rule: "slow-order-producers".parse().expect("a recorded name") };
/// let changed = Change::DefinitionChanged {
///     definition: RecordedDefinition::Rule("slow-order-producers".parse().expect("a recorded name")),
/// };
/// assert_eq!(EntrySubject::of(&armed), EntrySubject::of(&changed));
/// assert_eq!(EntrySubject::of(&Change::CaptureStarted), None);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntrySubject(RecordedDefinition);

impl EntrySubject {
    /// What `change` is about, when it is about a rule or a definition.
    pub fn of(change: &Change) -> Option<Self> {
        let definition = match change {
            Change::RuleArmed { rule }
            | Change::RuleDisarmed { rule }
            | Change::ParameterChanged { rule, .. }
            | Change::RuleFiredByHand { rule }
            | Change::LiveRuleMade { rule }
            | Change::LiveRuleChanged { rule }
            | Change::LiveRuleKept { rule }
            | Change::LiveRuleDeleted { rule } => RecordedDefinition::Rule(rule.clone()),
            Change::DefinitionCreated { definition }
            | Change::DefinitionChanged { definition }
            | Change::DefinitionDeleted { definition } => definition.clone(),
            Change::ScenarioActivated { scenario, .. }
            | Change::ScenarioDeactivated { scenario, .. }
            | Change::StepAdvanced { scenario, .. } => RecordedDefinition::Scenario(scenario.clone()),
            Change::IncidentApplied { .. }
            | Change::RecordingStopped { .. }
            | Change::CaptureStarted
            | Change::CaptureStopped
            | Change::ClockSpeedSet { .. }
            | Change::ClockStepped { .. } => return None,
        };
        Some(Self(definition))
    }

    /// The definition, with its kind and the name it had.
    pub const fn definition(&self) -> &RecordedDefinition {
        &self.0
    }

    /// Whether `change` begins a history of the subject: a live rule was made, or a definition created.
    fn begins(change: &Change) -> bool {
        matches!(change, Change::LiveRuleMade { .. } | Change::DefinitionCreated { .. })
    }

    /// Whether `change` ends a history of the subject: a live rule or a definition was deleted.
    fn ends(change: &Change) -> bool {
        matches!(
            change,
            Change::LiveRuleDeleted { .. } | Change::DefinitionDeleted { .. }
        )
    }
}

/// The entries of a journal that a recording holds: those after the last entry before it started, until it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStretch {
    /// The recording.
    pub recording: RecordingId,
    /// The last entry of the environment before the recording started, or `None` when its journal began with it.
    pub after: Option<JournalEntryId>,
    /// When the recording ended, on the clock of the environment, or `None` while it runs.
    pub until: Option<Instant>,
}

impl RecordedStretch {
    /// Whether the recording holds `entry`.
    pub fn holds(&self, entry: &JournalEntry) -> bool {
        self.after.is_none_or(|after| entry.id > after) && self.until.is_none_or(|until| entry.at <= until)
    }
}

/// The entries that someone wants to see: by surface, by kind, by subject and by cause, each a set of values of
/// which an entry has one, and the stretch of a recording. The sets combine with **and**, and the values of one set
/// with **or**. An empty set lets every entry through.
///
/// The control plane reads the journal after an ID alone, so the filter works on the entries that the tab holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalFilter {
    surfaces: BTreeSet<ChangeSurface>,
    kinds: BTreeSet<ChangeKind>,
    subjects: BTreeSet<EntrySubject>,
    causes: BTreeSet<ChangeCause>,
    stretch: Option<RecordedStretch>,
}

impl JournalFilter {
    /// Adds `surface`, or takes it away when the filter holds it.
    pub fn toggle_surface(&mut self, surface: ChangeSurface) {
        toggle(&mut self.surfaces, surface);
    }

    /// Adds `kind`, or takes it away when the filter holds it.
    pub fn toggle_kind(&mut self, kind: ChangeKind) {
        toggle(&mut self.kinds, kind);
    }

    /// Adds `subject`, or takes it away when the filter holds it.
    pub fn toggle_subject(&mut self, subject: EntrySubject) {
        toggle(&mut self.subjects, subject);
    }

    /// Adds `cause`, or takes it away when the filter holds it.
    pub fn toggle_cause(&mut self, cause: ChangeCause) {
        toggle(&mut self.causes, cause);
    }

    /// Lets through only the entries that `stretch` holds, or every entry again with `None`.
    pub fn hold_to(&mut self, stretch: Option<RecordedStretch>) {
        self.stretch = stretch;
    }

    /// Takes every condition of one facet away.
    pub fn clear(&mut self, facet: JournalFacet) {
        match facet {
            JournalFacet::Surface => self.surfaces.clear(),
            JournalFacet::Kind => self.kinds.clear(),
            JournalFacet::Subject => self.subjects.clear(),
            JournalFacet::Cause => self.causes.clear(),
            JournalFacet::Stretch => self.stretch = None,
        }
    }

    /// The surfaces the filter lets through, or none for every one.
    pub fn surfaces(&self) -> &BTreeSet<ChangeSurface> {
        &self.surfaces
    }

    /// The kinds the filter lets through, or none for every one.
    pub fn kinds(&self) -> &BTreeSet<ChangeKind> {
        &self.kinds
    }

    /// The subjects the filter lets through, or none for every one.
    pub fn subjects(&self) -> &BTreeSet<EntrySubject> {
        &self.subjects
    }

    /// The causes the filter lets through, or none for every one.
    pub fn causes(&self) -> &BTreeSet<ChangeCause> {
        &self.causes
    }

    /// The stretch of a recording that the filter holds to.
    pub fn stretch(&self) -> Option<&RecordedStretch> {
        self.stretch.as_ref()
    }

    /// Whether the filter lets every entry through.
    pub fn is_empty(&self) -> bool {
        self.surfaces.is_empty()
            && self.kinds.is_empty()
            && self.subjects.is_empty()
            && self.causes.is_empty()
            && self.stretch.is_none()
    }

    /// Whether the filter lets `entry` through.
    pub fn passes(&self, entry: &JournalEntry) -> bool {
        self.passes_but(entry, None)
    }

    /// Whether the filter lets `entry` through, leaving out the conditions of `facet`.
    fn passes_but(&self, entry: &JournalEntry, facet: Option<JournalFacet>) -> bool {
        let unless = |checked: JournalFacet, passes: bool| facet == Some(checked) || passes;
        unless(
            JournalFacet::Surface,
            self.surfaces.is_empty() || self.surfaces.contains(&entry.from.surface),
        ) && unless(
            JournalFacet::Kind,
            self.kinds.is_empty() || self.kinds.contains(&ChangeKind::of(&entry.change)),
        ) && unless(
            JournalFacet::Subject,
            self.subjects.is_empty()
                || EntrySubject::of(&entry.change).is_some_and(|subject| self.subjects.contains(&subject)),
        ) && unless(
            JournalFacet::Cause,
            self.causes.is_empty() || entry.from.cause.is_some_and(|cause| self.causes.contains(&cause)),
        ) && unless(
            JournalFacet::Stretch,
            self.stretch.as_ref().is_none_or(|stretch| stretch.holds(entry)),
        )
    }
}

/// One part of the [`JournalFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JournalFacet {
    /// The surfaces.
    Surface,
    /// The kinds of change.
    Kind,
    /// What the entries are about.
    Subject,
    /// The causes.
    Cause,
    /// The stretch of a recording.
    Stretch,
}

/// Adds `value` to `set`, or takes it away when the set holds it.
fn toggle<T: Ord>(set: &mut BTreeSet<T>, value: T) {
    if !set.remove(&value) {
        set.insert(value);
    }
}

/// Where an entry stands among the entries of its change, as the list shows them, the newest on top.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InChange {
    /// The change has this entry alone, or the entries of the change around it do not pass the filter.
    Alone,
    /// The top row of a change: it shows the revision of the change.
    Top,
    /// A row between the top and the bottom of a change.
    Middle,
    /// The bottom row of a change.
    Bottom,
}

/// One row of the list of the Journal view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalRow<'a> {
    /// The entry.
    pub entry: &'a JournalEntry,
    /// Where it stands among the rows of its change.
    pub in_change: InChange,
}

/// How many entries have each value of a facet, under the conditions of the other facets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalFacets {
    /// The entries of each surface.
    pub surfaces: BTreeMap<ChangeSurface, usize>,
    /// The entries of each kind.
    pub kinds: BTreeMap<ChangeKind, usize>,
    /// The entries of each subject, the subject with the most first.
    pub subjects: Vec<(EntrySubject, usize)>,
    /// The entries of each cause.
    pub causes: BTreeMap<ChangeCause, usize>,
}

/// The journal of an environment under a filter: what the Journal view lists and offers.
///
/// ```
/// use gaslightmq_control_api::clock::Instant;
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::journal::{
///     Change, ChangeSource, ChangeSurface, JournalEntry, JournalEntryId, RecordedName,
/// };
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::UiConfiguration;
/// use gaslightmq_ui::journal::{InChange, JournalFilter, JournalPage, Journals};
///
/// let orders_sim: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let mut journals = Journals::new(UiConfiguration::default().journal_kept);
/// // A ⌘K sentence made a live rule armed: two entries, one change.
/// let rule: RecordedName = "delay-metadata".parse().expect("a name");
/// let made = Revision::new(12);
/// let entry = |id, change| JournalEntry {
///     id,
///     at: Instant::ZERO,
///     revision: Some(made),
///     from: ChangeSource::new(ChangeSurface::QuickInject),
///     change,
/// };
/// journals.read(&orders_sim, vec![
///     entry(JournalEntryId::FIRST, Change::LiveRuleMade { rule: rule.clone() }),
///     entry(JournalEntryId::FIRST.next(), Change::RuleArmed { rule }),
/// ]);
///
/// let journal = journals.of(&orders_sim).expect("a journal");
/// let every_entry = JournalFilter::default();
/// let page = JournalPage::new(journal, &every_entry);
/// let rows: Vec<InChange> = page.rows().iter().map(|row| row.in_change).collect();
/// assert_eq!(rows, [InChange::Top, InChange::Bottom]);
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct JournalPage<'a> {
    journal: &'a EnvironmentJournal,
    filter: &'a JournalFilter,
}

impl<'a> JournalPage<'a> {
    /// `journal`, under `filter`.
    pub const fn new(journal: &'a EnvironmentJournal, filter: &'a JournalFilter) -> Self {
        Self { journal, filter }
    }

    /// The entries that the filter lets through, the newest first, each with where it stands in its change.
    ///
    /// Entries that hold one revision are one change. Rows of one change that stand next to each other in the list
    /// show as one: the top one shows the revision.
    pub fn rows(&self) -> Vec<JournalRow<'a>> {
        let passed: Vec<&'a JournalEntry> = self
            .journal
            .entries()
            .rev()
            .filter(|entry| self.filter.passes(entry))
            .collect();
        let shares = |one: Option<&&JournalEntry>, other: &JournalEntry| {
            one.is_some_and(|one| other.revision.is_some() && one.revision == other.revision)
        };
        passed
            .iter()
            .enumerate()
            .map(|(place, entry)| {
                let above = place.checked_sub(1).and_then(|above| passed.get(above));
                let below = passed.get(place + 1);
                let in_change = match (shares(above, entry), shares(below, entry)) {
                    (false, false) => InChange::Alone,
                    (false, true) => InChange::Top,
                    (true, true) => InChange::Middle,
                    (true, false) => InChange::Bottom,
                };
                JournalRow { entry, in_change }
            })
            .collect()
    }

    /// How many entries the filter lets through.
    pub fn passed(&self) -> usize {
        self.journal.entries().filter(|entry| self.filter.passes(entry)).count()
    }

    /// How many entries of each value of every facet the filter would let through, under the conditions of the other
    /// facets: what is left if someone narrows down further. The subjects are those with the most entries, as many
    /// as `subjects_shown` says: the [`journal_subjects_shown`](crate::UiConfiguration::journal_subjects_shown) of
    /// the configuration.
    pub fn facets(&self, subjects_shown: NonZeroUsize) -> JournalFacets {
        let mut facets = JournalFacets::default();
        let mut by_subject: BTreeMap<EntrySubject, usize> = BTreeMap::new();
        for entry in self.journal.entries() {
            if self.filter.passes_but(entry, Some(JournalFacet::Surface)) {
                *facets.surfaces.entry(entry.from.surface).or_default() += 1;
            }
            if self.filter.passes_but(entry, Some(JournalFacet::Kind)) {
                *facets.kinds.entry(ChangeKind::of(&entry.change)).or_default() += 1;
            }
            if self.filter.passes_but(entry, Some(JournalFacet::Subject))
                && let Some(subject) = EntrySubject::of(&entry.change)
            {
                *by_subject.entry(subject).or_default() += 1;
            }
            if self.filter.passes_but(entry, Some(JournalFacet::Cause))
                && let Some(cause) = entry.from.cause
            {
                *facets.causes.entry(cause).or_default() += 1;
            }
        }
        let mut by_subject: Vec<(EntrySubject, usize)> = by_subject.into_iter().collect();
        by_subject.sort_by(|(_, one), (_, other)| other.cmp(one));
        by_subject.truncate(subjects_shown.get());
        facets.subjects = by_subject;
        facets
    }

    /// The entry someone picked, or the newest when they picked none or one that the journal no longer holds.
    pub fn picked(&self, id: Option<JournalEntryId>) -> Option<&'a JournalEntry> {
        id.and_then(|id| self.journal.entry(id))
            .or_else(|| self.journal.entries().next_back())
    }

    /// Every entry of the change that `entry` belongs to, the oldest first, whatever the filter: those that hold its
    /// revision. An entry without a revision is a change alone.
    pub fn same_change(&self, entry: &'a JournalEntry) -> Vec<&'a JournalEntry> {
        match entry.revision {
            Some(revision) => self
                .journal
                .entries()
                .filter(|other| other.revision == Some(revision))
                .collect(),
            None => vec![entry],
        }
    }

    /// The history of what `entry` is about, the newest first, whatever the filter: the entries about the same rule
    /// or definition, from the entry that made or created it to the one that deleted it, as far as the tab holds them.
    /// The history of one rule never runs into the history of another of its name.
    pub fn history_of(&self, entry: &'a JournalEntry) -> Vec<&'a JournalEntry> {
        let Some(subject) = EntrySubject::of(&entry.change) else {
            return Vec::new();
        };
        let about: Vec<&'a JournalEntry> = self
            .journal
            .entries()
            .filter(|other| EntrySubject::of(&other.change).as_ref() == Some(&subject))
            .collect();
        let Some(place) = about.iter().position(|other| other.id == entry.id) else {
            return Vec::new();
        };
        let first = about[..=place]
            .iter()
            .rposition(|other| EntrySubject::begins(&other.change))
            .unwrap_or(0);
        let last = about[place..]
            .iter()
            .position(|other| EntrySubject::ends(&other.change))
            .map_or(about.len() - 1, |end| place + end);
        about[first..=last].iter().rev().copied().collect()
    }
}
