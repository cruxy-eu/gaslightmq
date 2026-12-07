//! What the World view knows and decides: the World of the environment shown as this tab read it last, the requests
//! that set and step its clock, the incidents that a partition, a topic and a group offer by hand, and the preview of
//! the records of a partition.
//!
//! Nothing here is a change of what someone set: an incident and a change of the clock are what happened, so none of
//! them leaves a step in the undo history of the tab.

use std::fmt;
use std::num::NonZeroU32;

use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::incident::{
    Consequence, Coordinator, ExpandedIncident, Incident, IncidentDefinition, IncidentKind, PartitionCount,
    PartitionCountError,
};
use gaslightmq_control_api::kernel::{BrokerId, GroupId, Offset, OffsetError, TopicName, TopicPartition};
use gaslightmq_control_api::prelude::*;

use crate::recordings::Answered;

/// Whether an environment has a World: a broker stands behind its proxy. A real cluster holds its own truth.
pub(crate) fn has_world(backend: &BackendStatus) -> bool {
    backend.kind == BackendKind::Simulated
}

/// How much of a World a view shows, which says how often the tab reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorldDetail {
    /// What the live stream tells of with a [`WorldChanged`](StreamMessage::WorldChanged): the clock, the topics,
    /// the leaders and the groups. Every view shows the clock beside the name of its environment.
    Changes,
    /// The offsets too. They move with every Produce and with every tick of an arriving topic, and no message says
    /// so: the World view reads again with every [`Stats`], for as long as it shows them.
    Offsets,
}

/// The World of one environment, as this tab read it last with [`GetWorld`].
///
/// The World is old when the control plane says that it changed, and its offsets are old with every [`Stats`] of
/// the environment. A snapshot may follow what the tab missed, so it makes the World old too. The tab reads the World
/// of the environment it shows: another environment starts from nothing.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::world::{ShownWorld, WorldDetail};
///
/// let orders: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let mut world = ShownWorld::default();
/// assert_eq!(world.to_read(&orders, WorldDetail::Changes), Some(GetWorld { environment: orders.clone() }));
/// assert_eq!(world.to_read(&orders, WorldDetail::Changes), None, "once only, until the answer comes");
///
/// world.not_read(&orders, "the broker of environment \"orders-sim\" stopped".to_owned());
/// world.apply(&StreamMessage::WorldChanged { environment: orders.clone() });
/// assert!(world.wants_reading(&orders, WorldDetail::Changes), "a World that changed is read again");
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShownWorld {
    /// The run of the process that the World belongs to, once a snapshot named it.
    run: Option<RunId>,
    /// The environment whose World the tab reads, once it read one.
    environment: Option<EnvironmentName>,
    /// Whether a query is out.
    asked: bool,
    /// What happened since the tab asked last.
    age: Age,
    world: Option<WorldState>,
    /// Why the last query failed, until one answers.
    failure: Option<String>,
}

impl ShownWorld {
    /// The query that reads the World of `environment`, when a view that shows `detail` of it needs one: the tab
    /// never read it, it changed, its offsets moved and the view shows them, or the tab held the World of another
    /// environment. The tab sends it, and nothing more until it [read](Self::read) the answer or
    /// [did not](Self::not_read).
    pub fn to_read(&mut self, environment: &EnvironmentName, detail: WorldDetail) -> Option<GetWorld> {
        if !self.wants_reading(environment, detail) {
            return None;
        }
        self.hold(environment);
        self.asked = true;
        self.age = Age::Current;
        Some(GetWorld {
            environment: environment.clone(),
        })
    }

    /// Whether a view that shows `detail` of the World of `environment` needs to read it:
    /// [`to_read`](Self::to_read) has a query.
    pub fn wants_reading(&self, environment: &EnvironmentName, detail: WorldDetail) -> bool {
        if self.environment.as_ref() != Some(environment) {
            return true;
        }
        !self.asked
            && match self.age {
                Age::Current => false,
                Age::OffsetsMoved => detail == WorldDetail::Offsets,
                Age::Changed => true,
            }
    }

    /// The control plane answered with the World of `environment`. An answer about an environment that the tab no
    /// longer reads changes nothing.
    pub fn read(&mut self, environment: &EnvironmentName, world: WorldState) {
        if self.environment.as_ref() == Some(environment) {
            self.world = Some(world);
            self.failure = None;
            self.asked = false;
        }
    }

    /// The query of the World of `environment` failed. `reason` says why. The tab keeps the World it read before,
    /// and reads again when it is old.
    pub fn not_read(&mut self, environment: &EnvironmentName, reason: String) {
        if self.environment.as_ref() == Some(environment) {
            self.failure = Some(reason);
            self.asked = false;
        }
    }

    /// The control plane answered a [`SetClock`] of `environment` with the clock afterwards, so the tab shows it
    /// before it reads the World again.
    pub fn clock_set(&mut self, environment: &EnvironmentName, clock: ClockState) {
        if self.environment.as_ref() == Some(environment)
            && let Some(world) = &mut self.world
        {
            world.clock = clock;
        }
    }

    /// The World of `environment`, as the control plane answered last. `None` until the tab read it.
    pub fn state(&self, environment: &EnvironmentName) -> Option<&WorldState> {
        self.world
            .as_ref()
            .filter(|_| self.environment.as_ref() == Some(environment))
    }

    /// The clock of the broker of `environment`, as the tab read it last.
    pub fn clock(&self, environment: &EnvironmentName) -> Option<BrokerClock> {
        self.state(environment)
            .map(|world| BrokerClock::new(environment.clone(), world.clock))
    }

    /// The partition `partition` of the World of `environment`, while the World has it: an incident can delete its
    /// topic.
    pub fn partition(&self, environment: &EnvironmentName, partition: &TopicPartition) -> Option<&PartitionState> {
        self.state(environment)?
            .topics
            .iter()
            .find(|topic| &topic.topic == partition.topic())?
            .partitions
            .iter()
            .find(|state| state.partition == partition.partition())
    }

    /// Why the last query of the World of `environment` failed, until one answers.
    pub fn read_failure(&self, environment: &EnvironmentName) -> Option<&str> {
        self.failure
            .as_deref()
            .filter(|_| self.environment.as_ref() == Some(environment))
    }

    /// Follows one message of the live stream: a [`WorldChanged`](StreamMessage::WorldChanged) of the environment
    /// makes its World old, and every statistics of it its offsets. A snapshot makes the World old too. A snapshot
    /// of another run, and an environment that stops or starts again, leave no World: the next one is another.
    pub fn apply(&mut self, message: &StreamMessage) {
        match message {
            StreamMessage::Snapshot(state) => {
                if self.run.is_some_and(|run| run != state.run) {
                    self.forget();
                }
                self.run = Some(state.run);
                self.age = Age::Changed;
            }
            StreamMessage::WorldChanged { environment } if self.environment.as_ref() == Some(environment) => {
                self.age = Age::Changed;
            }
            StreamMessage::Stats { environment, .. } if self.environment.as_ref() == Some(environment) => {
                self.age = self.age.max(Age::OffsetsMoved);
            }
            StreamMessage::EnvironmentStopped { environment } if self.environment.as_ref() == Some(environment) => {
                self.forget();
            }
            StreamMessage::EnvironmentStarted { environment }
                if self.environment.as_ref() == Some(&environment.environment) =>
            {
                self.forget();
            }
            _ => {}
        }
    }

    /// The tab reads the World of `environment` from here on: another environment starts from nothing.
    fn hold(&mut self, environment: &EnvironmentName) {
        if self.environment.as_ref() != Some(environment) {
            self.environment = Some(environment.clone());
            self.asked = false;
            self.forget();
        }
    }

    /// The World that the tab held is no more: it reads the one that is there now.
    fn forget(&mut self) {
        self.world = None;
        self.failure = None;
        self.age = Age::Changed;
    }
}

/// What happened to a World since the tab asked for it last, the least first.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Age {
    /// Nothing: the tab holds the World as it is.
    Current,
    /// Statistics came, so the offsets may have moved.
    OffsetsMoved,
    /// The tab never read the World, or the control plane said that it changed.
    #[default]
    Changed,
}

/// The clock of the broker of one environment, as the tab read it last: where it stands, how fast it runs, and the
/// requests that change it.
///
/// Nothing undoes a change of the clock: time that passed has passed, and whoever paused the clock lets it run
/// again.
///
/// ```
/// use gaslightmq_control_api::clock::{Instant, Speed, TimeSpan};
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::world::BrokerClock;
///
/// let state = ClockState {
///     now: "2026-01-01T00:03:20.000Z".parse().expect("an instant"),
///     at: Instant::ZERO,
///     speed: Speed::REAL_TIME,
/// };
/// let clock = BrokerClock::new("orders-sim".parse().expect("an environment name"), state);
///
/// assert_eq!(clock.run_at(Speed::PAUSED).change, ClockChange::Speed(Speed::PAUSED));
/// assert_eq!(clock.step(TimeSpan::ZERO), None, "a step is longer than nothing");
/// assert_eq!(clock.pace(), None, "a clock at real time says nothing");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerClock {
    environment: EnvironmentName,
    state: ClockState,
}

impl BrokerClock {
    /// The clock of the broker of `environment`, which stands as `state` says.
    pub const fn new(environment: EnvironmentName, state: ClockState) -> Self {
        Self { environment, state }
    }

    /// Where the clock stands, and how fast it runs.
    pub const fn state(&self) -> &ClockState {
        &self.state
    }

    /// The request that lets the clock run at `speed` from here on. [`Speed::PAUSED`] pauses it, and
    /// [`Speed::REAL_TIME`] lets it run as real time does.
    pub fn run_at(&self, speed: Speed) -> SetClock {
        SetClock {
            environment: self.environment.clone(),
            change: ClockChange::Speed(speed),
        }
    }

    /// The request that steps the clock forward by `by` at once, whether it runs or stands still.
    /// `None` when `by` is no time at all: a step is longer than nothing.
    pub fn step(&self, by: TimeSpan) -> Option<SetClock> {
        let change = ClockChange::step(by).ok()?;
        Some(SetClock {
            environment: self.environment.clone(),
            change,
        })
    }

    /// What the clock says beside the name of its environment, in every view, while it does not run at real time:
    /// the clients of the environment still live in real time. `None` for a clock that runs as real time does.
    pub fn pace(&self) -> Option<Pace> {
        (self.state.speed != Speed::REAL_TIME).then_some(Pace(self.state.speed))
    }
}

/// A speed of the clock of a broker, as the control of the clock offers it. It writes itself as its button reads:
/// `Pause`, `×1`, `×10`.
///
/// ```
/// use gaslightmq_control_api::clock::Speed;
/// use gaslightmq_ui::world::OfferedSpeed;
///
/// assert_eq!(OfferedSpeed(Speed::PAUSED).to_string(), "Pause");
/// assert_eq!(OfferedSpeed(Speed::times(60)).to_string(), "×60");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfferedSpeed(pub Speed);

/// Writes the speed as its button reads: `Pause`, or `×` and how many times real time the clock runs.
impl fmt::Display for OfferedSpeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_paused() {
            f.write_str("Pause")
        } else {
            write!(f, "×{}", self.0.factor())
        }
    }
}

/// The pace of a clock that does not run at real time, as its environment says it in every view: `paused`, or
/// `×10`. A [`BrokerClock`] [gives](BrokerClock::pace) it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pace(Speed);

impl Pace {
    /// How fast the clock runs.
    pub const fn speed(self) -> Speed {
        self.0
    }
}

/// Writes the pace as the environment says it: `paused`, or `×` and how many times real time the clock runs.
impl fmt::Display for Pace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_paused() {
            f.write_str("paused")
        } else {
            write!(f, "×{}", self.0.factor())
        }
    }
}

/// What an incident by hand is about: a partition, a topic or a consumer group of the World.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncidentSubject {
    /// A partition, which offers "leader moves", "records expired" and "log truncated".
    Partition(TopicPartition),
    /// A topic, which offers "partition added" and "topic deleted".
    Topic(TopicName),
    /// A consumer group, which offers "rebalance", "coordinator moves" and "committed offset reset".
    Group(GroupId),
}

impl IncidentSubject {
    /// The incidents that the subject offers by hand in front of `backend`, in the order of its menu: those that
    /// the backend applies.
    ///
    /// Incidents need a broker. In front of a real cluster the backend applies none, so the subject offers none.
    pub fn offers(&self, backend: &BackendStatus) -> Vec<IncidentKind> {
        if !has_world(backend) {
            return Vec::new();
        }
        self.menu()
            .iter()
            .copied()
            .filter(|kind| backend.incidents.support(*kind).is_supported())
            .collect()
    }

    /// The incidents of the menu of the subject, whatever the backend applies.
    const fn menu(&self) -> &'static [IncidentKind] {
        match self {
            IncidentSubject::Partition(_) => &[
                IncidentKind::LeaderMoves,
                IncidentKind::RecordsExpired,
                IncidentKind::LogTruncated,
            ],
            IncidentSubject::Topic(_) => &[IncidentKind::PartitionAdded, IncidentKind::TopicDeleted],
            IncidentSubject::Group(_) => &[
                IncidentKind::Rebalance,
                IncidentKind::CoordinatorMoves,
                IncidentKind::CommittedOffsetReset,
            ],
        }
    }
}

/// What an incident asks someone for before it applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncidentQuestion {
    /// The offset that the log of the partition starts or ends at afterwards.
    Offset,
    /// How many partitions the topic gets.
    Count,
    /// The partition whose committed offset the group gets, and that offset.
    CommittedOffset,
}

/// An incident that someone applies by hand to a subject of the World, with what they typed where it asks.
///
/// An incident that needs an offset or a count asks for it before it applies. Every other one applies as it is:
/// a leader and a coordinator move to the broker that the World picks.
///
/// ```
/// use gaslightmq_control_api::environment::EnvironmentName;
/// use gaslightmq_control_api::incident::{IncidentDefinition, IncidentKind};
/// use gaslightmq_control_api::kernel::{Offset, TopicPartition};
/// use gaslightmq_ui::world::{IncidentByHand, IncidentByHandError, IncidentQuestion, IncidentSubject};
///
/// let orders: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// let partition: TopicPartition = "orders.eu/3".parse().expect("a partition");
/// let mut expired = IncidentByHand::new(IncidentSubject::Partition(partition.clone()), IncidentKind::RecordsExpired)
///     .expect("a partition offers it");
/// assert_eq!(expired.question(), Some(IncidentQuestion::Offset));
///
/// expired.answer("5000");
/// assert_eq!(
///     expired.request(&orders)?.incident,
///     IncidentDefinition::RecordsExpired { partition: Some(partition), to: Offset::from(5000_u32) },
/// );
/// # Ok::<(), IncidentByHandError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidentByHand {
    subject: IncidentSubject,
    /// The incident, with a first value where it asks for one.
    incident: IncidentDefinition,
    /// The offset or the count, as someone typed it.
    typed: String,
    /// The partition of a committed offset, once someone picked it.
    partition: Option<TopicPartition>,
}

impl IncidentByHand {
    /// The incident of `kind` on `subject`, before someone answered what it asks. `None` when the menu of the
    /// subject has no such incident.
    ///
    /// A count starts at one, as an incident that leaves it out adds one.
    pub fn new(subject: IncidentSubject, kind: IncidentKind) -> Option<Self> {
        let incident = match (&subject, kind) {
            (IncidentSubject::Partition(partition), IncidentKind::LeaderMoves) => IncidentDefinition::LeaderMoves {
                partition: Some(partition.clone()),
                to: None,
            },
            (IncidentSubject::Partition(partition), IncidentKind::RecordsExpired) => {
                IncidentDefinition::RecordsExpired {
                    partition: Some(partition.clone()),
                    to: Offset::ZERO,
                }
            }
            (IncidentSubject::Partition(partition), IncidentKind::LogTruncated) => IncidentDefinition::LogTruncated {
                partition: Some(partition.clone()),
                to: Offset::ZERO,
            },
            (IncidentSubject::Topic(topic), IncidentKind::PartitionAdded) => IncidentDefinition::PartitionAdded {
                topic: Some(topic.clone()),
                count: PartitionCount::ONE,
            },
            (IncidentSubject::Topic(topic), IncidentKind::TopicDeleted) => IncidentDefinition::TopicDeleted {
                topic: Some(topic.clone()),
            },
            (IncidentSubject::Group(group), IncidentKind::Rebalance) => IncidentDefinition::Rebalance {
                group: Some(group.clone()),
            },
            (IncidentSubject::Group(group), IncidentKind::CoordinatorMoves) => IncidentDefinition::CoordinatorMoves {
                coordinator: Some(Coordinator::Group(group.clone())),
                to: None,
            },
            (IncidentSubject::Group(group), IncidentKind::CommittedOffsetReset) => {
                IncidentDefinition::CommittedOffsetReset {
                    group: Some(group.clone()),
                    partition: None,
                    to: Offset::ZERO,
                }
            }
            _ => return None,
        };
        let typed = match incident {
            IncidentDefinition::PartitionAdded { count, .. } => count.to_string(),
            _ => String::new(),
        };
        Some(Self {
            subject,
            incident,
            typed,
            partition: None,
        })
    }

    /// What the incident is about.
    pub const fn subject(&self) -> &IncidentSubject {
        &self.subject
    }

    /// Which incident it is.
    pub fn kind(&self) -> IncidentKind {
        self.incident.kind()
    }

    /// What the incident asks before it applies, or `None` for one that applies as it is.
    pub const fn question(&self) -> Option<IncidentQuestion> {
        match self.incident {
            IncidentDefinition::RecordsExpired { .. } | IncidentDefinition::LogTruncated { .. } => {
                Some(IncidentQuestion::Offset)
            }
            IncidentDefinition::PartitionAdded { .. } => Some(IncidentQuestion::Count),
            IncidentDefinition::CommittedOffsetReset { .. } => Some(IncidentQuestion::CommittedOffset),
            _ => None,
        }
    }

    /// The offset or the count, as someone typed it.
    pub fn typed(&self) -> &str {
        &self.typed
    }

    /// Someone typed `typed` as the offset or the count.
    pub fn answer(&mut self, typed: impl Into<String>) {
        self.typed = typed.into();
    }

    /// The partition whose committed offset the group gets, once someone picked one.
    pub const fn partition(&self) -> Option<&TopicPartition> {
        self.partition.as_ref()
    }

    /// Someone picked `partition` as the one whose committed offset the group gets.
    pub fn on_partition(&mut self, partition: TopicPartition) {
        self.partition = Some(partition);
    }

    /// The request that hands the incident to the broker of `environment`, with what someone typed.
    ///
    /// # Errors
    ///
    /// An [`IncidentByHandError`] when the incident asks for something that is not there yet: what is typed is no
    /// offset or no count, or a committed offset names no partition.
    pub fn request(&self, environment: &EnvironmentName) -> Result<ApplyIncident, IncidentByHandError> {
        let incident = self.kind();
        let mut definition = self.incident.clone();
        match &mut definition {
            IncidentDefinition::RecordsExpired { to, .. } | IncidentDefinition::LogTruncated { to, .. } => {
                *to = self.offset()?;
            }
            IncidentDefinition::PartitionAdded { count, .. } => {
                let typed = self.typed.trim();
                let number: u32 = typed.parse().map_err(|_| IncidentByHandError::CountNotANumber {
                    incident,
                    input: typed.to_owned(),
                })?;
                *count = PartitionCount::new(number)
                    .map_err(|error| IncidentByHandError::InvalidCount { incident, error })?;
            }
            IncidentDefinition::CommittedOffsetReset { partition, to, .. } => {
                let picked = self
                    .partition
                    .clone()
                    .ok_or(IncidentByHandError::NoPartition { incident })?;
                *partition = Some(picked);
                *to = self.offset()?;
            }
            _ => {}
        }
        Ok(ApplyIncident {
            environment: environment.clone(),
            incident: definition,
        })
    }

    /// The offset that someone typed.
    fn offset(&self) -> Result<Offset, IncidentByHandError> {
        self.typed
            .trim()
            .parse()
            .map_err(|error| IncidentByHandError::InvalidOffset {
                incident: self.kind(),
                error,
            })
    }
}

/// Why an [`IncidentByHand`] is no request yet: what it asks for is not there.
///
/// ```
/// use gaslightmq_control_api::incident::IncidentKind;
/// use gaslightmq_ui::world::{IncidentByHand, IncidentSubject};
///
/// let topic = IncidentSubject::Topic("orders.eu".parse().expect("a topic name"));
/// let mut added = IncidentByHand::new(topic, IncidentKind::PartitionAdded).expect("a topic offers it");
/// added.answer("two");
/// let error = added.request(&"orders-sim".parse().expect("an environment name")).expect_err("no count");
/// assert_eq!(error.to_string(), "Partition added: the count \"two\" is not a number");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IncidentByHandError {
    /// What is typed is no offset.
    #[error("{}: {error}", .incident.title())]
    InvalidOffset { incident: IncidentKind, error: OffsetError },
    /// What is typed is no whole number.
    #[error("{}: the count {input:?} is not a number", .incident.title())]
    CountNotANumber { incident: IncidentKind, input: String },
    /// The number that is typed is no count of partitions: it is zero, or too high.
    #[error("{}: {error}", .incident.title())]
    InvalidCount {
        incident: IncidentKind,
        error: PartitionCountError,
    },
    /// Nobody picked the partition whose committed offset the group gets.
    #[error("{} needs a partition", .incident.title())]
    NoPartition { incident: IncidentKind },
}

/// The preview of the records of one partition: the offset that its page starts at, and what the control plane
/// answered.
///
/// The view sends what [`to_send`](Self::to_send) returns, and hands the answer back with the request it answers.
/// Whatever moves the page makes another request, so an answer to a request that the preview no longer makes is
/// dropped. A page holds as many records as the configuration of the UI says, and at most as many as the process
/// gives in one answer.
///
/// ```
/// use std::num::NonZeroU32;
///
/// use gaslightmq_control_api::kernel::{Offset, TopicPartition};
/// use gaslightmq_ui::world::RecordPreview;
///
/// let partition: TopicPartition = "orders.eu/0".parse().expect("a partition");
/// let page = NonZeroU32::new(25).expect("25 is no zero");
/// let log = (Offset::ZERO, Offset::from(1000_u32));
/// let mut preview = RecordPreview::newest("orders-sim".parse().expect("an environment name"), partition, log, page);
///
/// let request = preview.to_send().expect("a first request");
/// assert_eq!(request.offset, Offset::from(975_u32), "the newest page");
/// assert_eq!(preview.to_send(), None, "it is out already");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordPreview {
    environment: EnvironmentName,
    partition: TopicPartition,
    /// The offset that the page starts at.
    from: Offset,
    /// Where the log starts and ends, as the control plane said last.
    log_start: Offset,
    end: Offset,
    /// How many records a page asks for.
    page: NonZeroU32,
    sent: Option<PreviewRecords>,
    answer: Answered<PreviewedRecords>,
}

impl RecordPreview {
    /// The preview of `partition` of `environment`, at its newest page: the last records before the end of the log.
    /// `log` says where the log starts and where it ends, as the World does, and a page asks for `page` records.
    pub fn newest(
        environment: EnvironmentName,
        partition: TopicPartition,
        log: (Offset, Offset),
        page: NonZeroU32,
    ) -> Self {
        let (log_start, end) = log;
        let mut preview = Self {
            environment,
            partition,
            from: log_start,
            log_start,
            end,
            page,
            sent: None,
            answer: Answered::Waiting,
        };
        preview.to_newest();
        preview
    }

    /// The environment of the partition.
    pub const fn environment(&self) -> &EnvironmentName {
        &self.environment
    }

    /// The partition.
    pub const fn partition(&self) -> &TopicPartition {
        &self.partition
    }

    /// The offset that the page starts at.
    pub const fn from(&self) -> Offset {
        self.from
    }

    /// Where the log starts and where it ends, as the control plane said last: with the last answer, or with the
    /// World before the first one.
    pub const fn log(&self) -> (Offset, Offset) {
        (self.log_start, self.end)
    }

    /// The request of the page that the preview shows.
    pub fn request(&self) -> PreviewRecords {
        PreviewRecords {
            environment: self.environment.clone(),
            topic: self.partition.topic().clone(),
            partition: self.partition.partition(),
            offset: self.from,
            count: self.page.get(),
        }
    }

    /// The request to send, when the view has not sent it: someone opened the preview, or moved its page.
    pub fn to_send(&mut self) -> Option<PreviewRecords> {
        let request = self.request();
        if self.sent.as_ref() == Some(&request) {
            return None;
        }
        self.sent = Some(request.clone());
        self.answer = Answered::Waiting;
        Some(request)
    }

    /// Whether the view has a request to send: [`to_send`](Self::to_send) has one.
    pub fn wants_sending(&self) -> bool {
        self.sent.as_ref() != Some(&self.request())
    }

    /// The control plane answered `request`. An answer to a request that the preview no longer makes is dropped.
    /// An answer says where the log starts and ends now, also when it holds no record.
    pub fn answered(&mut self, request: &PreviewRecords, answer: Result<PreviewedRecords, String>) {
        if self.sent.as_ref() != Some(request) {
            return;
        }
        self.answer = match answer {
            Ok(records) => {
                self.log_start = records.log_start;
                self.end = records.end;
                Answered::Answer(records)
            }
            Err(reason) => Answered::Failed { reason },
        };
    }

    /// What the last request answered.
    pub const fn answer(&self) -> &Answered<PreviewedRecords> {
        &self.answer
    }

    /// Asks the same again: records arrived, or an incident moved the log.
    pub fn again(&mut self) {
        self.sent = None;
    }

    /// Jumps to the offset that someone typed: the page starts there.
    ///
    /// # Errors
    ///
    /// A [`RecordPreviewError`] when `typed` is no offset, or one outside the log: the page stays where it was.
    pub fn jump(&mut self, typed: &str) -> Result<(), RecordPreviewError> {
        let offset: Offset = typed
            .trim()
            .parse()
            .map_err(|error| RecordPreviewError::InvalidOffset {
                partition: self.partition.clone(),
                error,
            })?;
        if offset < self.log_start || offset >= self.end {
            return Err(RecordPreviewError::OutsideTheLog {
                partition: self.partition.clone(),
                offset,
                log_start: self.log_start,
                end: self.end,
            });
        }
        self.from = offset;
        Ok(())
    }

    /// Whether the log holds records behind those of the answer.
    pub fn has_later(&self) -> bool {
        self.after_the_answer().is_some()
    }

    /// The page behind the records of the answer.
    pub fn later(&mut self) {
        if let Some(next) = self.after_the_answer() {
            self.from = next;
        }
    }

    /// Whether the log holds records before the page.
    pub fn has_earlier(&self) -> bool {
        self.from > self.log_start
    }

    /// The page before this one, which starts at the log start at the earliest.
    pub fn earlier(&mut self) {
        self.from = self.back_from(self.from);
    }

    /// The first page: the one that starts where the log does.
    pub fn to_log_start(&mut self) {
        self.from = self.log_start;
    }

    /// The newest page: the last records before the end of the log.
    pub fn to_newest(&mut self) {
        self.from = self.back_from(self.end);
    }

    /// The offset behind the last record of the answer, while the log holds a record there.
    fn after_the_answer(&self) -> Option<Offset> {
        let Answered::Answer(records) = &self.answer else {
            return None;
        };
        let next = records.records.last()?.offset.checked_add(1)?;
        (next < self.end).then_some(next)
    }

    /// The offset one page before `offset`, and the log start at the earliest.
    fn back_from(&self, offset: Offset) -> Offset {
        let back = offset.value().saturating_sub(u64::from(self.page.get()));
        Offset::new(back).map_or(self.log_start, |back| back.max(self.log_start))
    }
}

/// Why a [`RecordPreview`] does not jump to what someone typed.
///
/// ```
/// use std::num::NonZeroU32;
///
/// use gaslightmq_control_api::kernel::{Offset, TopicPartition};
/// use gaslightmq_ui::world::RecordPreview;
///
/// let partition: TopicPartition = "orders.eu/0".parse().expect("a partition");
/// let page = NonZeroU32::new(25).expect("25 is no zero");
/// let log = (Offset::from(100_u32), Offset::from(1000_u32));
/// let mut preview = RecordPreview::newest("orders-sim".parse().expect("an environment name"), partition, log, page);
///
/// let error = preview.jump("1000").expect_err("the log ends there");
/// assert_eq!(error.to_string(), "the log of orders.eu/0 has no offset 1000: it starts at 100 and ends at 1000");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordPreviewError {
    /// What is typed is no offset.
    #[error("the preview of {partition}: {error}")]
    InvalidOffset {
        partition: TopicPartition,
        error: OffsetError,
    },
    /// The offset lies before the log start, or at or behind the end.
    #[error("the log of {partition} has no offset {offset}: it starts at {log_start} and ends at {end}")]
    OutsideTheLog {
        partition: TopicPartition,
        offset: Offset,
        log_start: Offset,
        end: Offset,
    },
}

/// Where the records of a topic come from, as the World view says it in a few words. It writes itself as
/// `virtual · avro`, `file data/payments.jsonl · json`, `recording staging-proxy.2026-11-21T14-02-11.527Z` or
/// `produced`.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::world::RecordsSource;
///
/// let rate: ArrivalRate = "50/s".parse().expect("a rate");
/// let orders = TopicRecords::Virtual { existing: 100_000_000, arriving: Some(rate), format: RecordFormat::Avro };
///
/// assert_eq!(RecordsSource(&orders).to_string(), "virtual · avro");
/// assert_eq!(RecordsSource(&orders).arriving(), Some(rate));
/// assert_eq!(RecordsSource(&TopicRecords::Produced).arriving(), None);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordsSource<'a>(pub &'a TopicRecords);

impl RecordsSource<'_> {
    /// How fast records arrive in the topic while the clock runs, when they do.
    pub const fn arriving(self) -> Option<ArrivalRate> {
        match self.0 {
            TopicRecords::Virtual { arriving, .. } => *arriving,
            TopicRecords::File { .. } | TopicRecords::Recording { .. } | TopicRecords::Produced => None,
        }
    }
}

/// Writes the source, and how its records are written when it says so.
impl fmt::Display for RecordsSource<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        /// The name of a format, as a world definition writes it.
        const fn name(format: RecordFormat) -> &'static str {
            match format {
                RecordFormat::Json => "json",
                RecordFormat::Avro => "avro",
                RecordFormat::Protobuf => "protobuf",
            }
        }
        match self.0 {
            TopicRecords::Virtual { format, .. } => write!(f, "virtual · {}", name(*format)),
            TopicRecords::File { file, format } => write!(f, "file {file} · {}", name(*format)),
            TopicRecords::Recording { recording } => write!(f, "recording {recording}"),
            TopicRecords::Produced => f.write_str("produced"),
        }
    }
}

/// A consumer group of a World, as the World view shows it: where it stands, and who coordinates it.
///
/// ```
/// use std::collections::BTreeMap;
///
/// use gaslightmq_control_api::incident::IncidentSupport;
/// use gaslightmq_control_api::kernel::{BrokerId, GroupId};
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::world::ShownGroup;
///
/// let second = BrokerId::from(2_u16);
/// let group = GroupState {
///     group: GroupId::new("analytics-etl").expect("a group ID"),
///     protocol: Some(GroupProtocol::Consumer),
///     epoch: 14,
///     members: 2,
///     coordinator: second,
///     committed: Vec::new(),
/// };
/// let down = BrokerStatus { broker: second, state: BrokerState::Down, listener: None, address: None };
/// let backend = BackendStatus {
///     kind: BackendKind::Simulated,
///     endpoints: BTreeMap::new(),
///     brokers: vec![down],
///     incidents: IncidentSupport::none(),
/// };
///
/// let shown = ShownGroup::new(&group, &backend);
/// assert_eq!(shown.standing(), "group epoch 14");
/// assert_eq!(shown.coordinator(), None, "the broker that hosts the coordinator is down");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShownGroup<'a> {
    group: &'a GroupState,
    brokers: &'a [BrokerStatus],
}

impl<'a> ShownGroup<'a> {
    /// `group` of the World of an environment whose backend is `backend`, which says the state of each broker.
    pub fn new(group: &'a GroupState, backend: &'a BackendStatus) -> Self {
        Self {
            group,
            brokers: &backend.brokers,
        }
    }

    /// The group as the World holds it.
    pub const fn state(&self) -> &'a GroupState {
        self.group
    }

    /// Where the group stands, as its protocol counts it: `generation 4` for the classic protocol, `group epoch 14`
    /// for the consumer protocol. A group that never had a member has no protocol, and says so.
    pub fn standing(&self) -> String {
        match self.group.protocol {
            Some(GroupProtocol::Classic) => format!("generation {}", self.group.epoch),
            Some(GroupProtocol::Consumer) => format!("group epoch {}", self.group.epoch),
            None => "never had a member".to_owned(),
        }
    }

    /// The broker that coordinates the group, or `None` while the broker that hosts its coordinator is down: the
    /// group has no coordinator then.
    pub fn coordinator(&self) -> Option<BrokerId> {
        let down = self
            .brokers
            .iter()
            .any(|broker| broker.broker == self.group.coordinator && broker.state == BrokerState::Down);
        (!down).then_some(self.group.coordinator)
    }
}

/// A key, a value or the value of a header of a previewed record, as text. It writes a text as it is, any other JSON
/// on one line, and bytes as the control plane writes them, `{"bytes":"…"}` in Base64. Its alternate form, `{:#}`,
/// writes JSON over several lines, with one key on each.
///
/// ```
/// use gaslightmq_control_api::prelude::*;
/// use gaslightmq_ui::world::RecordText;
///
/// let key = RecordData::Json(serde_json::json!("order-90000000"));
/// let value = RecordData::Json(serde_json::json!({ "amount": 233 }));
///
/// assert_eq!(RecordText(&key).to_string(), "order-90000000");
/// assert_eq!(RecordText(&value).to_string(), "{\"amount\":233}");
/// assert_eq!(format!("{:#}", RecordText(&value)), "{\n  \"amount\": 233\n}");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordText<'a>(pub &'a RecordData);

/// Writes the data on one line, or over several lines in the alternate form.
impl fmt::Display for RecordText<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self.0 {
            RecordData::Json(serde_json::Value::String(text)) => return f.write_str(text),
            other if f.alternate() => serde_json::to_string_pretty(other),
            other => serde_json::to_string(other),
        };
        // What the control plane sent as JSON writes as JSON again.
        f.write_str(&text.map_err(|_| fmt::Error)?)
    }
}

/// What an incident did, as a sentence: `The leader of orders.eu/3 moves to broker 2`.
///
/// ```
/// use gaslightmq_control_api::incident::Incident;
/// use gaslightmq_control_api::kernel::BrokerId;
/// use gaslightmq_ui::world::IncidentSentence;
///
/// let down = Incident::BrokerGoesDown { broker: BrokerId::from(2_u16), failover: false };
/// assert_eq!(IncidentSentence(&down).to_string(), "Broker 2 goes down");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncidentSentence<'a>(pub &'a Incident);

/// Writes what the incident did, with everything that it is about.
impl fmt::Display for IncidentSentence<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Incident::LeaderMoves { partition, to } => write!(f, "The leader of {partition} moves{}", ToBroker(*to)),
            Incident::BrokerGoesDown { broker, failover: true } => {
                write!(f, "Broker {broker} goes down, and its leaders and coordinators move")
            }
            Incident::BrokerGoesDown {
                broker,
                failover: false,
            } => write!(f, "Broker {broker} goes down"),
            Incident::BrokerGoesUnresponsive { broker } => write!(f, "Broker {broker} goes unresponsive"),
            Incident::BrokerComesBack { broker } => write!(f, "Broker {broker} comes back"),
            Incident::Rebalance { group } => write!(f, "Group {group} rebalances"),
            Incident::CoordinatorMoves { coordinator, to } => {
                write!(
                    f,
                    "The coordinator of {} moves{}",
                    Coordinated(coordinator),
                    ToBroker(*to)
                )
            }
            Incident::PartitionAdded { topic, count } if *count == PartitionCount::ONE => {
                write!(f, "Topic {topic} gets 1 more partition")
            }
            Incident::PartitionAdded { topic, count } => write!(f, "Topic {topic} gets {count} more partitions"),
            Incident::TopicDeleted { topic } => write!(f, "Topic {topic} is deleted"),
            Incident::RecordsAppended { partition, count } => write!(f, "{count} records arrive in {partition}"),
            Incident::RecordsExpired { partition, to } => write!(f, "The log of {partition} starts at {to}"),
            Incident::LogTruncated { partition, to } => write!(f, "The log of {partition} ends at {to}"),
            Incident::CommittedOffsetReset { group, partition, to } => {
                write!(f, "Group {group} has the committed offset {to} on {partition}")
            }
            Incident::ProducerFenced { transactional_id } => {
                write!(f, "The producer of {transactional_id} is fenced")
            }
        }
    }
}

/// What an incident brought about besides its own effect, as a sentence: `orders.eu/3 has no leader`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsequenceSentence<'a>(pub &'a Consequence);

/// Writes what the incident brought about. An incident that follows writes itself as an [`IncidentSentence`].
impl fmt::Display for ConsequenceSentence<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Consequence::Leaderless { partition } => write!(f, "{partition} has no leader"),
            Consequence::CoordinatorUnavailable { coordinator } => {
                write!(f, "{} has no coordinator", Coordinated(coordinator))
            }
            Consequence::Incident(incident) => IncidentSentence(incident).fmt(f),
        }
    }
}

/// What the broker applied, as the answer to an incident by hand says it: the incident, and how many consequences
/// it had. `The leader of orders.eu/3 moves`, or `Broker 2 goes down · 3 consequences`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedSentence<'a>(pub &'a ExpandedIncident);

/// Writes the incident as an [`IncidentSentence`], and then how many consequences it had, when it had any.
impl fmt::Display for AppliedSentence<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        IncidentSentence(self.0.incident()).fmt(f)?;
        match self.0.consequences().len() {
            0 => Ok(()),
            1 => f.write_str(" · 1 consequence"),
            consequences => write!(f, " · {consequences} consequences"),
        }
    }
}

/// Where a leader or a coordinator moves, when the incident names the broker: ` to broker 2`.
struct ToBroker(Option<BrokerId>);

impl fmt::Display for ToBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(broker) => write!(f, " to broker {broker}"),
            None => Ok(()),
        }
    }
}

/// Whose coordinator it is, in words: `group payments`, or `transactional ID payments-tx-1`.
struct Coordinated<'a>(&'a Coordinator);

impl fmt::Display for Coordinated<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Coordinator::Group(group) => write!(f, "group {group}"),
            Coordinator::Transaction(transactional_id) => write!(f, "transactional ID {transactional_id}"),
        }
    }
}
