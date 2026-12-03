//! What the Recordings view knows and decides: the recordings of the process as this tab listed and opened them,
//! where each one stands, which journal entries it holds, and the query of the one someone opened.

use std::collections::BTreeMap;

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::field::{Field, FieldValue};
use gaslightmq_control_api::journal::{JournalEntry, RecordedName, RecordingId};
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::selector::{Conditions, Glob, Selector, SelectorName, SelectorRef};

use crate::filter::TrafficFilter;
use crate::journal::RecordedStretch;

/// The recordings of the process, as this tab listed them, and what each one is, as far as the tab opened them.
///
/// The tab lists the recordings with [`ListRecordings`], and opens each with [`OpenRecording`]. A recording that
/// starts or stops, which the live stream tells, makes the list old: the tab lists again, and opens again what
/// stopped, which has an end now. A snapshot may follow what the tab missed, and lists again too, and a snapshot of
/// another run is another process.
///
/// ```
/// use gaslightmq_control_api::journal::RecordingId;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::recordings::Recordings;
///
/// let mut recordings = Recordings::default();
/// assert_eq!(recordings.to_list(), Some(ListRecordings {}));
/// assert_eq!(recordings.to_list(), None, "once only, until the answer comes");
///
/// let first: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().expect("a recording ID");
/// recordings.listed(vec![first.clone()]);
/// assert_eq!(recordings.to_open(), [OpenRecording { recording: first }]);
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Recordings {
    /// The run of the process that the recordings belong to, once a snapshot named it.
    run: Option<RunId>,
    listing: Listing,
    ids: Vec<RecordingId>,
    opened: BTreeMap<RecordingId, Opened>,
}

impl Recordings {
    /// The query that lists the recordings, when the tab needs it: it never listed them, or a recording started or
    /// stopped since. The tab sends it, and nothing more until it [listed](Self::listed) the answer or [did
    /// not](Self::not_listed).
    pub fn to_list(&mut self) -> Option<ListRecordings> {
        self.listing = match self.listing {
            Listing::Unlisted => Listing::Asked,
            Listing::Behind => Listing::AskedBehind,
            Listing::Asked | Listing::AskedBehind | Listing::Listed | Listing::Failed { .. } => return None,
        };
        Some(ListRecordings {})
    }

    /// Whether the tab needs to list the recordings: [`to_list`](Self::to_list) has a query.
    pub fn wants_listing(&self) -> bool {
        matches!(self.listing, Listing::Unlisted | Listing::Behind)
    }

    /// The control plane listed `ids`.
    pub fn listed(&mut self, ids: Vec<RecordingId>) {
        self.opened.retain(|id, _| ids.contains(id));
        self.ids = ids;
        self.listing = match self.listing {
            // A recording started or stopped while the query was out: the answer may miss it.
            Listing::AskedBehind | Listing::Behind => Listing::Behind,
            _ => Listing::Listed,
        };
    }

    /// The list failed. `reason` says why, and the tab lists again when someone [asks](Self::list_again).
    pub fn not_listed(&mut self, reason: String) {
        self.listing = Listing::Failed { reason };
    }

    /// Someone asks to list the recordings again, after the list failed.
    pub fn list_again(&mut self) {
        if matches!(self.listing, Listing::Failed { .. }) {
            self.listing = Listing::Unlisted;
        }
    }

    /// Why the last list failed, while nobody listed again.
    pub fn list_failure(&self) -> Option<&str> {
        match &self.listing {
            Listing::Failed { reason } => Some(reason),
            _ => None,
        }
    }

    /// Whether the tab listed the recordings once at least.
    pub fn is_listed(&self) -> bool {
        !matches!(self.listing, Listing::Unlisted | Listing::Asked)
    }

    /// Every recording of the process, as the control plane listed it last.
    pub fn ids(&self) -> &[RecordingId] {
        &self.ids
    }

    /// The queries that open every listed recording the tab has not opened. The tab sends them, and nothing more for
    /// those recordings until it [opened](Self::opened) the answers or [did not](Self::not_opened).
    pub fn to_open(&mut self) -> Vec<OpenRecording> {
        let unopened: Vec<RecordingId> = self
            .ids
            .iter()
            .filter(|id| !self.opened.contains_key(*id))
            .cloned()
            .collect();
        for id in &unopened {
            self.opened.insert(id.clone(), Opened::Asked);
        }
        unopened
            .into_iter()
            .map(|recording| OpenRecording { recording })
            .collect()
    }

    /// Whether a listed recording waits for the tab to open it: [`to_open`](Self::to_open) has a query.
    pub fn wants_opening(&self) -> bool {
        self.ids.iter().any(|id| !self.opened.contains_key(id))
    }

    /// The control plane opened a recording, and says what it is.
    pub fn opened(&mut self, status: RecordingStatus) {
        let id = status.description.recording.clone();
        self.opened.insert(id, Opened::Open(Box::new(status)));
    }

    /// The control plane did not open `recording`. `reason` says why.
    pub fn not_opened(&mut self, recording: RecordingId, reason: String) {
        self.opened.insert(recording, Opened::Failed { reason });
    }

    /// Someone asks to open `recording` again: it runs and grew, or it did not open.
    pub fn open_again(&mut self, recording: &RecordingId) {
        self.opened.remove(recording);
    }

    /// What the tab knows of `recording`: whether it opened it, and what it is.
    pub fn status(&self, recording: &RecordingId) -> Option<&Opened> {
        self.opened.get(recording)
    }

    /// The recordings, by environment: the environment shown first, then the others by their name, and in each the
    /// newest recording first.
    pub fn by_environment(&self, shown: Option<&EnvironmentName>) -> Vec<(RecordedName, Vec<&RecordingId>)> {
        let mut groups: BTreeMap<&RecordedName, Vec<&RecordingId>> = BTreeMap::new();
        for id in &self.ids {
            groups.entry(id.environment()).or_default().push(id);
        }
        let mut groups: Vec<(RecordedName, Vec<&RecordingId>)> = groups
            .into_iter()
            .map(|(environment, mut ids)| {
                ids.sort_by_key(|id| std::cmp::Reverse(id.started()));
                (environment.clone(), ids)
            })
            .collect();
        if let Some(shown) = shown
            && let Some(place) = groups
                .iter()
                .position(|(environment, _)| environment.as_str() == shown.as_str())
        {
            let first = groups.remove(place);
            groups.insert(0, first);
        }
        groups
    }

    /// The recording of `environment` that holds `entry`, among those the tab opened: the entry came after the last
    /// one before the recording started, and before it ended. `environments` says which recordings run.
    pub fn holding(
        &self,
        environment: &EnvironmentName,
        entry: &JournalEntry,
        environments: &[RunningEnvironment],
    ) -> Option<&RecordingId> {
        self.opened.iter().find_map(|(id, opened)| match opened {
            Opened::Open(status)
                if id.environment().as_str() == environment.as_str()
                    && RecordingInProcess::new(status, environments).holds(entry) =>
            {
                Some(id)
            }
            _ => None,
        })
    }

    /// Follows one message of the live stream: a recording that starts or stops makes the list old.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(state) => {
                if self.run.is_some_and(|run| run != state.run) {
                    self.ids.clear();
                    self.opened.clear();
                }
                self.run = Some(state.run);
                self.behind();
            }
            StreamMessage::RecordingStarted { .. } => self.behind(),
            StreamMessage::RecordingStopped { recording, .. } => {
                self.opened.remove(recording);
                self.behind();
            }
            _ => {}
        }
    }

    /// The list is old: the tab lists again.
    fn behind(&mut self) {
        self.listing = match self.listing {
            Listing::Unlisted => Listing::Unlisted,
            Listing::Asked | Listing::AskedBehind => Listing::AskedBehind,
            Listing::Listed | Listing::Behind | Listing::Failed { .. } => Listing::Behind,
        };
    }
}

/// Where the list of the recordings stands.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Listing {
    /// The tab never listed the recordings.
    #[default]
    Unlisted,
    /// The query is out.
    Asked,
    /// The query is out, and a recording started or stopped since it went.
    AskedBehind,
    /// The tab listed the recordings, and none started or stopped since.
    Listed,
    /// A recording started or stopped since the tab listed them.
    Behind,
    /// The list failed. `reason` says why.
    Failed { reason: String },
}

/// What the tab knows of one recording.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    /// The tab asked to open it.
    Asked,
    /// What the recording is, how many entries it holds, and how it ended.
    Open(Box<RecordingStatus>),
    /// It did not open. `reason` says why.
    Failed { reason: String },
}

/// Where a recording stands: it runs, it ended, or it has no end and runs no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecordingState {
    /// Its environment writes it.
    Runs,
    /// It ended in order.
    Ended(RecordingEnding),
    /// It has no end, and its environment writes it no more: it was cut short, and opens up to its last commit.
    CutShort,
}

impl RecordingState {
    /// The state in a few words.
    pub const fn label(self) -> &'static str {
        match self {
            RecordingState::Runs => "recording",
            RecordingState::Ended(RecordingEnding::Stopped) => "stopped",
            RecordingState::Ended(RecordingEnding::EnvironmentStopped) => "its environment stopped",
            RecordingState::Ended(RecordingEnding::FellBehind) => "stopped by itself · fell behind",
            RecordingState::CutShort => "no end · cut short",
        }
    }

    /// Whether the recording stopped without someone asking: by itself, or cut short.
    pub const fn went_wrong(self) -> bool {
        matches!(
            self,
            RecordingState::Ended(RecordingEnding::FellBehind) | RecordingState::CutShort
        )
    }
}

/// A recording that the tab opened, with whether it runs: where it stands, and which journal entries it holds.
///
/// ```
/// use gaslightmq_control_api::clock::Instant;
/// use gaslightmq_control_api::environment::RecordingMode;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::recordings::{RecordingInProcess, RecordingState};
///
/// let without_an_end = RecordingStatus {
///     description: RecordingDescription {
///         recording: "orders-sim.2026-12-02T12-15-40.003Z".parse().expect("a recording ID"),
///         clock: Instant::ZERO,
///         mode: RecordingMode::Full,
///         backend: BackendKind::Upstream,
///         written_by: "0.9.0".to_owned(),
///         armed: Vec::new(),
///         scenario: None,
///         journal_after: None,
///     },
///     entries: 0,
///     end: None,
/// };
/// // No environment writes it, and it has no end: it was cut short.
/// assert_eq!(RecordingInProcess::new(&without_an_end, &[]).state(), RecordingState::CutShort);
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RecordingInProcess<'a> {
    status: &'a RecordingStatus,
    runs: bool,
}

impl<'a> RecordingInProcess<'a> {
    /// The recording that `status` says, which runs when one of `environments` writes it.
    pub fn new(status: &'a RecordingStatus, environments: &[RunningEnvironment]) -> Self {
        let id = &status.description.recording;
        Self {
            status,
            runs: environments
                .iter()
                .any(|running| running.recording.as_ref() == Some(id)),
        }
    }

    /// What the control plane said of the recording.
    pub const fn status(&self) -> &'a RecordingStatus {
        self.status
    }

    /// Where the recording stands.
    pub fn state(&self) -> RecordingState {
        match (&self.status.end, self.runs) {
            (Some(end), _) => RecordingState::Ended(end.ending),
            (None, true) => RecordingState::Runs,
            (None, false) => RecordingState::CutShort,
        }
    }

    /// How many calls the recording holds, once it ended in order.
    pub fn calls(&self) -> Option<u64> {
        self.status.end.map(|end| end.calls)
    }

    /// The journal entries that the recording holds, as far as the tab can tell: none of a recording that was cut
    /// short, whose end nobody knows.
    pub fn stretch(&self) -> Option<RecordedStretch> {
        let until = match self.state() {
            RecordingState::Runs => None,
            RecordingState::Ended(_) => self.status.end.map(|end| end.at),
            RecordingState::CutShort => return None,
        };
        Some(RecordedStretch {
            recording: self.status.description.recording.clone(),
            after: self.status.description.journal_after,
            until,
        })
    }

    /// Whether the recording holds `entry`: the entry came after the recording started, after the last entry before
    /// it, and before it ended.
    pub fn holds(&self, entry: &JournalEntry) -> bool {
        entry.at >= self.status.description.clock && self.stretch().is_some_and(|stretch| stretch.holds(entry))
    }
}

/// How someone queries a recording: with a selector of the workspace, an edit of one that nobody saved, or a filter
/// built on the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryMode {
    /// A selector of the workspace, by its name.
    Saved,
    /// An edit of a selector of the workspace that nobody saved yet.
    Draft,
    /// Conditions that someone clicked on the index.
    Filter,
}

impl QueryMode {
    /// Every mode, in the order the view offers them.
    pub const ALL: [QueryMode; 3] = [QueryMode::Saved, QueryMode::Draft, QueryMode::Filter];

    /// The mode as the view names it.
    pub const fn label(self) -> &'static str {
        match self {
            QueryMode::Saved => "Saved selector",
            QueryMode::Draft => "Draft",
            QueryMode::Filter => "Filter",
        }
    }
}

/// What someone queries a recording with.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Asking {
    Saved(SelectorName),
    Draft(Selector),
    Filter(TrafficFilter),
}

/// What came of a request of the Recordings view: nothing yet, the answer, or why there is none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answered<T> {
    /// The request is out, or nothing asked yet.
    Waiting,
    /// The answer.
    Answer(T),
    /// The request failed. `reason` says why.
    Failed { reason: String },
}

/// The query of the recording someone opened: what it asks with, which page it shows, and what came back.
///
/// The view sends what [`to_send`](Self::to_send) and [`index_to_send`](Self::index_to_send) return, and hands
/// each answer back with the request it answers. Whatever someone changes makes another request, so an answer to a
/// request that the query no longer makes is dropped. An answer holds as many calls as the process puts in one, and
/// the next page skips them: the size of a page is the control plane's.
///
/// ```
/// use gaslightmq_control_api::journal::RecordingId;
/// use gaslightmq_control_api::selector::SelectorRef;
/// use gaslightmq_ui::recordings::RecordingQuery;
///
/// let recording: RecordingId = "orders-sim.2026-12-02T12-15-40.003Z".parse().expect("a recording ID");
/// let order_producers = "order-producers".parse().expect("a selector name");
/// let mut query = RecordingQuery::new(recording, Some(order_producers));
///
/// let request = query.to_send().expect("a first request");
/// assert_eq!(request.selector, SelectorRef::Named("order-producers".parse().expect("a selector name")));
/// assert_eq!(request.skip, 0);
/// assert_eq!(query.to_send(), None, "it is out already");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordingQuery {
    recording: RecordingId,
    asking: Asking,
    /// How many matched calls the page leaves out at the start.
    skip: u64,
    /// The skips of the pages before this one, the last one last.
    earlier: Vec<u64>,
    sent: Option<QueryRecording>,
    answer: Answered<RecordedCalls>,
    index_sent: Option<GetRecordingIndex>,
    index: Answered<RecordingIndex>,
}

impl RecordingQuery {
    /// The query of `recording` with the selector `saved`, or with a filter without conditions when the workspace has
    /// no selector: every call.
    pub fn new(recording: RecordingId, saved: Option<SelectorName>) -> Self {
        Self {
            recording,
            asking: saved.map_or_else(|| Asking::Filter(TrafficFilter::default()), Asking::Saved),
            skip: 0,
            earlier: Vec::new(),
            sent: None,
            answer: Answered::Waiting,
            index_sent: None,
            index: Answered::Waiting,
        }
    }

    /// The recording.
    pub const fn recording(&self) -> &RecordingId {
        &self.recording
    }

    /// How the query asks.
    pub const fn mode(&self) -> QueryMode {
        match self.asking {
            Asking::Saved(_) => QueryMode::Saved,
            Asking::Draft(_) => QueryMode::Draft,
            Asking::Filter(_) => QueryMode::Filter,
        }
    }

    /// The selector of the workspace that the query asks with, or whose edit it asks with.
    pub fn selector(&self) -> Option<&SelectorName> {
        match &self.asking {
            Asking::Saved(name) => Some(name),
            Asking::Draft(draft) => Some(draft.name()),
            Asking::Filter(_) => None,
        }
    }

    /// The edit of a selector that nobody saved yet, while the query asks with one.
    pub fn draft(&self) -> Option<&Selector> {
        match &self.asking {
            Asking::Draft(draft) => Some(draft),
            Asking::Saved(_) | Asking::Filter(_) => None,
        }
    }

    /// The conditions that someone can change in place: of the draft, or of the filter. A saved selector has none
    /// here: a click on the index makes an edit of it.
    pub fn conditions(&self) -> Option<&Conditions> {
        match &self.asking {
            Asking::Saved(_) => None,
            Asking::Draft(draft) => Some(draft.conditions()),
            Asking::Filter(filter) => Some(filter.conditions()),
        }
    }

    /// Whether the conditions that someone can change name `value`.
    pub fn holds(&self, value: &FieldValue) -> bool {
        self.conditions()
            .is_some_and(|conditions| TrafficFilter::from(conditions.clone()).holds(value))
    }

    /// Whether the condition of `field` that someone can change is the pattern.
    pub fn holds_pattern(&self, field: Field, pattern: &Glob) -> bool {
        self.conditions()
            .is_some_and(|conditions| TrafficFilter::from(conditions.clone()).holds_pattern(field, pattern))
    }

    /// How many matched calls the page leaves out at the start.
    pub const fn skip(&self) -> u64 {
        self.skip
    }

    /// The query of the recording that the view shows.
    pub fn request(&self) -> QueryRecording {
        let (selector, draft) = match &self.asking {
            Asking::Saved(name) => (SelectorRef::Named(name.clone()), None),
            Asking::Draft(draft) => (SelectorRef::Named(draft.name().clone()), Some(draft.clone())),
            Asking::Filter(filter) => (filter.selector(), None),
        };
        QueryRecording {
            recording: self.recording.clone(),
            selector,
            draft,
            skip: self.skip,
        }
    }

    /// The request of the index under what the query asks with.
    ///
    /// The index takes a selector of the workspace or conditions, and no draft: an edit counts with its own
    /// conditions.
    pub fn index_request(&self) -> GetRecordingIndex {
        let filter = match &self.asking {
            Asking::Saved(name) => SelectorRef::Named(name.clone()),
            Asking::Draft(draft) => SelectorRef::Inline(draft.conditions().clone()),
            Asking::Filter(filter) => filter.selector(),
        };
        GetRecordingIndex {
            recording: self.recording.clone(),
            filter,
        }
    }

    /// The query to send, when the view has not sent it: someone opened the recording, or changed what it asks.
    pub fn to_send(&mut self) -> Option<QueryRecording> {
        let request = self.request();
        if self.sent.as_ref() == Some(&request) {
            return None;
        }
        self.sent = Some(request.clone());
        self.answer = Answered::Waiting;
        Some(request)
    }

    /// The request of the index to send, when the view has not sent it. The index stays the same from page to page.
    pub fn index_to_send(&mut self) -> Option<GetRecordingIndex> {
        let request = self.index_request();
        if self.index_sent.as_ref() == Some(&request) {
            return None;
        }
        self.index_sent = Some(request.clone());
        self.index = Answered::Waiting;
        Some(request)
    }

    /// Whether the view has a request to send: [`to_send`](Self::to_send) or [`index_to_send`](Self::index_to_send)
    /// has one.
    pub fn wants_sending(&self) -> bool {
        self.sent.as_ref() != Some(&self.request()) || self.index_sent.as_ref() != Some(&self.index_request())
    }

    /// The control plane answered `request`. An answer to a request that the query no longer makes is dropped.
    pub fn answered(&mut self, request: &QueryRecording, answer: Result<RecordedCalls, String>) {
        if self.sent.as_ref() == Some(request) {
            self.answer = match answer {
                Ok(calls) => Answered::Answer(calls),
                Err(reason) => Answered::Failed { reason },
            };
        }
    }

    /// The control plane answered the request of the index. An answer to a request that the query no longer makes is
    /// dropped.
    pub fn indexed(&mut self, request: &GetRecordingIndex, answer: Result<RecordingIndex, String>) {
        if self.index_sent.as_ref() == Some(request) {
            self.index = match answer {
                Ok(index) => Answered::Answer(index),
                Err(reason) => Answered::Failed { reason },
            };
        }
    }

    /// What the last query answered.
    pub const fn answer(&self) -> &Answered<RecordedCalls> {
        &self.answer
    }

    /// What the last request of the index answered.
    pub const fn index(&self) -> &Answered<RecordingIndex> {
        &self.index
    }

    /// Asks the same again: the recording runs, and grew since, or the engine was busy reading.
    pub fn again(&mut self) {
        self.sent = None;
        self.index_sent = None;
    }

    /// Asks with the selector of the workspace `name`, from the first page.
    pub fn pick(&mut self, name: SelectorName) {
        self.ask(Asking::Saved(name));
    }

    /// Asks with an edit of `selector` that nobody saved yet, from the first page.
    pub fn edit(&mut self, selector: Selector) {
        self.ask(Asking::Draft(selector));
    }

    /// Asks with the selector that the draft is an edit of again, from the first page.
    pub fn discard(&mut self) {
        if let Asking::Draft(draft) = &self.asking {
            let name = draft.name().clone();
            self.ask(Asking::Saved(name));
        }
    }

    /// Asks with a filter, from the first page, which begins with no condition.
    pub fn filter(&mut self) {
        if !matches!(self.asking, Asking::Filter(_)) {
            self.ask(Asking::Filter(TrafficFilter::default()));
        }
    }

    /// Asks with a filter of `conditions`, from the first page, unless it asks with them already: the conditions of
    /// a selector that someone builds from a call of the recording.
    pub fn filter_with(&mut self, conditions: Conditions) {
        let filter = TrafficFilter::from(conditions);
        if self.asking != Asking::Filter(filter.clone()) {
            self.ask(Asking::Filter(filter));
        }
    }

    /// Adds `value` to the conditions, or takes it away when they name it, from the first page.
    ///
    /// A query with a selector of the workspace becomes an edit of `saved`, the definition of that selector.
    pub fn toggle(&mut self, value: FieldValue, saved: Option<&Selector>) {
        self.change(saved, |filter| filter.toggle(value));
    }

    /// Makes the condition of `field` the pattern, or takes it away, from the first page.
    ///
    /// A query with a selector of the workspace becomes an edit of `saved`, the definition of that selector.
    pub fn toggle_pattern(&mut self, field: Field, pattern: Glob, saved: Option<&Selector>) {
        self.change(saved, |filter| filter.toggle_pattern(field, pattern));
    }

    /// Takes the condition of `field` away, from the first page.
    pub fn clear(&mut self, field: Field) {
        self.change(None, |filter| filter.clear(field));
    }

    /// Whether a later page holds more calls: the answer holds calls, and more matched behind them.
    pub fn has_next_page(&self) -> bool {
        self.shown()
            .is_some_and(|(shown, matched)| shown > 0 && self.skip.saturating_add(shown) < matched)
    }

    /// Whether an earlier page holds calls.
    pub fn has_previous_page(&self) -> bool {
        !self.earlier.is_empty()
    }

    /// The page behind the calls of the answer: the next request skips them too.
    pub fn next_page(&mut self) {
        if let (true, Some((shown, _))) = (self.has_next_page(), self.shown()) {
            self.earlier.push(self.skip);
            self.skip = self.skip.saturating_add(shown);
        }
    }

    /// The page before this one.
    pub fn previous_page(&mut self) {
        if let Some(skip) = self.earlier.pop() {
            self.skip = skip;
        }
    }

    /// How many calls the answer holds, and how many the selector matched in the whole recording.
    fn shown(&self) -> Option<(u64, u64)> {
        match &self.answer {
            Answered::Answer(calls) => Some((u64::try_from(calls.calls.len()).unwrap_or(u64::MAX), calls.matched)),
            Answered::Waiting | Answered::Failed { .. } => None,
        }
    }

    /// Asks with `asking`, from the first page.
    fn ask(&mut self, asking: Asking) {
        self.asking = asking;
        self.skip = 0;
        self.earlier.clear();
    }

    /// Changes the conditions as `change` says, from the first page: of the draft, of the filter, or of an edit of
    /// `saved` when the query asks with the selector of the workspace.
    fn change(&mut self, saved: Option<&Selector>, change: impl FnOnce(&mut TrafficFilter)) {
        let asking = match &self.asking {
            Asking::Saved(name) => match saved.filter(|saved| saved.name() == name) {
                Some(saved) => Asking::Draft(saved.clone()),
                None => return,
            },
            other => other.clone(),
        };
        let asking = match asking {
            Asking::Draft(draft) => {
                let mut filter = TrafficFilter::from(draft.conditions().clone());
                change(&mut filter);
                Asking::Draft(draft.with_conditions(filter.conditions().clone()))
            }
            Asking::Filter(mut filter) => {
                change(&mut filter);
                Asking::Filter(filter)
            }
            Asking::Saved(name) => Asking::Saved(name),
        };
        self.ask(asking);
    }
}
