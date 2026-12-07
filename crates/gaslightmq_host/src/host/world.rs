//! The World of an environment with a broker, on the side of the host: the start of the broker, its clock, an incident
//! by hand, and the built-in schema registry next to it.

#[cfg(feature = "simulated")]
use std::collections::BTreeMap;
use std::net::SocketAddr;
#[cfg(feature = "simulated")]
use std::sync::Arc;

#[cfg(feature = "simulated")]
use gaslightmq_broker::Broker;
#[cfg(feature = "simulated")]
use gaslightmq_clock::{Speed, TimeSpan};
#[cfg(feature = "simulated")]
use gaslightmq_definition_api::Store;
#[cfg(feature = "simulated")]
use gaslightmq_engine::{Engine, EngineConfiguration, QueryRecordingError, ReadRecordingError};
use gaslightmq_environment::EnvironmentName;
#[cfg(feature = "simulated")]
use gaslightmq_environment::WorldName;
use gaslightmq_incident::{ExpandedIncident, Incident};
use gaslightmq_journal::{Change, ChangeSource};
#[cfg(feature = "simulated")]
use gaslightmq_kernel::{Offset, TopicPartition};
#[cfg(feature = "simulated")]
use gaslightmq_recording::RecordingId;
#[cfg(feature = "simulated")]
use gaslightmq_schema::Subjects;
#[cfg(feature = "simulated")]
use gaslightmq_schema_registry::RegistryServer;
#[cfg(feature = "simulated")]
use gaslightmq_selector::EffectiveSelector;
#[cfg(feature = "simulated")]
use gaslightmq_virtual_log::{Records, Seed, Source, VirtualTopic};
use gaslightmq_workspace::WorkspaceContext;
#[cfg(feature = "simulated")]
use gaslightmq_workspace::{CreateError, DefinitionName, Revision, Stores};
#[cfg(feature = "simulated")]
use gaslightmq_world::{World, WorldDefinition, WorldStart, WorldStore, WorldTitle};
#[cfg(feature = "simulated")]
use gaslightmq_world_seed::{RecordedRecords, RecordedRecordsError, SeedError, WorldSeed};

use super::Host;
#[cfg(feature = "simulated")]
use super::proxy::Proxy;
#[cfg(feature = "simulated")]
use super::simulated::{self, BrokerTask, PacedClock};
#[cfg(feature = "simulated")]
use super::unread;
#[cfg(feature = "simulated")]
use crate::world::ValueFormats;
use crate::{ApplyIncidentError, NotRunningError};
#[cfg(feature = "simulated")]
use crate::{
    ClockState, EnvironmentStartError, HostChange, PreviewRecordsError, PreviewedRecords,
    SimulatedBackendConfiguration, WorldError, WorldSaveError, WorldSeedError, WorldSeeded, WorldState,
};

impl<C: WorkspaceContext> Host<C> {
    /// Hands one incident to the backend of an environment, by hand, and returns what the backend applied: the
    /// incident with its consequences.
    ///
    /// A broker expands the incident with the topology of its World, and applies it and its consequences in one step.
    /// `from` says where the incident comes from, and the journal of the environment records what the broker applied,
    /// with that source and without a revision: what happened is no change of what someone set, and nothing undoes it.
    /// Whoever wants a broker back applies "broker comes back". Whoever follows the host learns that the World
    /// changed.
    ///
    /// # Errors
    ///
    /// - [`ApplyIncidentError::NotRunning`] when no environment of that name runs.
    /// - [`ApplyIncidentError::Rejected`] when the backend rejected the incident, which changed nothing:
    ///   it cannot happen in the World as it is, such as a broker that the cluster does not have, or the backend
    ///   cannot apply it. In front of a real cluster the backend rejects every incident.
    pub async fn apply_incident(
        &self,
        environment: &EnvironmentName,
        incident: Incident,
        from: impl Into<ChangeSource>,
    ) -> Result<ExpandedIncident, ApplyIncidentError> {
        let from = from.into();
        let not_running = |NotRunningError { name }| ApplyIncidentError::NotRunning { environment: name };
        let (backend, journal) = self
            .with_running(environment, |running| {
                (running.proxy.backend(), running.proxy.journal().clone())
            })
            .map_err(not_running)?;
        let applied = backend
            .apply(incident)
            .await
            .map_err(|error| ApplyIncidentError::Rejected {
                environment: environment.clone(),
                error,
            })?;
        journal.record(
            Change::IncidentApplied {
                incident: applied.clone(),
            },
            from,
            None,
        );
        Ok(applied)
    }

    /// Sets the speed of the clock of an environment with a broker, and returns where the clock stands then.
    ///
    /// The clock of the broker is the clock of the whole environment. It runs `speed` times real time from here on,
    /// and [`Speed::PAUSED`] stands it still. `from` says where the change comes from, and the journal of the
    /// environment records it as `clock-speed-set`, without a revision: nothing undoes a change of the clock, and
    /// whoever paused the clock lets it run again. Whoever follows the host learns that the World changed.
    ///
    /// # Errors
    ///
    /// - [`WorldError::NotRunning`] when no environment of that name runs.
    /// - [`WorldError::NoBroker`] when the environment stands in front of a real cluster, which has no clock to
    ///   change.
    /// - [`WorldError::BrokerStopped`] when the broker of the environment failed.
    #[cfg(feature = "simulated")]
    pub async fn set_clock_speed(
        &self,
        environment: &EnvironmentName,
        speed: Speed,
        from: impl Into<ChangeSource>,
    ) -> Result<ClockState, WorldError> {
        let from = from.into();
        let clock = self
            .with_broker(environment, |broker| broker.set_speed(speed))?
            .await
            .ok_or_else(|| WorldError::BrokerStopped {
                environment: environment.clone(),
            })?;
        self.record_clock_change(environment, Change::ClockSpeedSet { speed }, from);
        Ok(clock)
    }

    /// Steps the clock of an environment with a broker forward by `by`, at once, and returns where the clock stands
    /// then.
    ///
    /// A step skips nothing: it moves the clock through every instant that the broker waits for, in the order of
    /// those instants, such as a Fetch that waits and the session timeout of a member, and every wait of the proxy
    /// ends as the clock passes it. The call returns once the clock stands at its new time, whether it runs or stands
    /// still. `from` says where the step comes from, and the journal of the environment records it as
    /// `clock-stepped` after the step, without a revision. Whoever follows the host learns that the World changed.
    ///
    /// # Errors
    ///
    /// As [`set_clock_speed`](Self::set_clock_speed).
    #[cfg(feature = "simulated")]
    pub async fn step_clock(
        &self,
        environment: &EnvironmentName,
        by: TimeSpan,
        from: impl Into<ChangeSource>,
    ) -> Result<ClockState, WorldError> {
        let from = from.into();
        let clock = self
            .with_broker(environment, |broker| broker.step(by.duration()))?
            .await
            .ok_or_else(|| WorldError::BrokerStopped {
                environment: environment.clone(),
            })?;
        self.record_clock_change(environment, Change::ClockStepped { by }, from);
        Ok(clock)
    }

    /// The World of an environment with a broker, at this instant of its clock: the definition that it started from,
    /// its state as the crate of the World has it, and where its clock stands.
    ///
    /// The virtual records that arrived by now lie in the logs of the World, so the end of a log is where the next
    /// Fetch of a client finds it. Reading changes nothing, and it waits for no call of a client.
    /// The brokers of the cluster are the endpoints of the environment: see [`endpoints`](Self::endpoints).
    ///
    /// [`save_world`](Self::save_world) starts from this: the World as it stands, with the definition that says
    /// where the records of its topics come from.
    ///
    /// # Errors
    ///
    /// As [`set_clock_speed`](Self::set_clock_speed).
    #[cfg(feature = "simulated")]
    pub async fn world(&self, environment: &EnvironmentName) -> Result<WorldState, WorldError> {
        self.with_broker(environment, BrokerTask::world)?
            .await
            .ok_or_else(|| WorldError::BrokerStopped {
                environment: environment.clone(),
            })
    }

    /// The records of a partition of the World of an environment from `offset` on, with where the log of the
    /// partition starts and ends.
    ///
    /// A preview reads the log as a consumer would, without being one: no call happens, no session opens, and no
    /// recording and no journal holds it. A partition without a leader reads too.
    ///
    /// - **It holds `count` records at most**, and never more than
    ///   [`preview_records`](crate::HostConfiguration::preview_records) of the host.
    /// - **An offset outside the log gives no record**, and the answer still says where the log starts and ends.
    /// - **A value is decoded when its topic says how**: a topic with a format in the world definition gives the
    ///   value as the tree that every format shares. A record of a topic without one, and a value that does not
    ///   decode, has its bytes alone.
    ///
    /// # Errors
    ///
    /// - [`PreviewRecordsError::NotRunning`] when no environment of that name runs.
    /// - [`PreviewRecordsError::NoBroker`] when the environment stands in front of a real cluster.
    /// - [`PreviewRecordsError::BrokerStopped`] when the broker of the environment failed.
    /// - [`PreviewRecordsError::UnknownPartition`] when the World has no such topic, or the topic no such partition.
    #[cfg(feature = "simulated")]
    pub async fn preview_records(
        &self,
        environment: &EnvironmentName,
        partition: &TopicPartition,
        offset: Offset,
        count: u32,
    ) -> Result<PreviewedRecords, PreviewRecordsError> {
        let count = usize::try_from(count.min(self.preview_records.records())).unwrap_or(usize::MAX);
        let asked = self.with_running(environment, |running| {
            let broker = running.proxy.broker()?;
            Some(broker.records(partition.clone(), offset, count))
        });
        let reading = match asked {
            Ok(Some(reading)) => reading,
            Ok(None) => {
                return Err(PreviewRecordsError::NoBroker {
                    environment: environment.clone(),
                });
            }
            Err(NotRunningError { name }) => return Err(PreviewRecordsError::NotRunning { environment: name }),
        };
        match reading.await {
            Some(Some(records)) => Ok(records),
            Some(None) => Err(PreviewRecordsError::UnknownPartition {
                environment: environment.clone(),
                partition: partition.clone(),
            }),
            None => Err(PreviewRecordsError::BrokerStopped {
                environment: environment.clone(),
            }),
        }
    }

    /// Saves the World of an environment that runs as a new world of the workspace, under `name`, and returns the
    /// revision that the world has.
    ///
    /// The world is a starting state: the seed, the start, the broker nodes and the properties of the cluster, the
    /// topics that are there with the partitions that they have now, the properties of each and where its records
    /// come from, and the groups that are there. It holds no clock, no record that a client produced, no state of a
    /// node, no leader, no member and no committed offset.
    ///
    /// The new world is a definition like every other: `from` says where it comes from, the journal of every
    /// environment that runs records that it was created, and whoever follows the host learns of it. A save
    /// never overwrites a world, and nothing undoes it.
    ///
    /// # Errors
    ///
    /// - [`WorldSaveError::NotRunning`] when no environment of that name runs.
    /// - [`WorldSaveError::NoBroker`] when the environment stands in front of a real cluster, which has no World.
    /// - [`WorldSaveError::BrokerStopped`] when the broker of the environment failed.
    /// - [`WorldSaveError::ReadOnly`] when the workspace takes no change.
    /// - [`WorldSaveError::NotCreated`] with the [`CreateError`] of the workspace: a world has the name, or the
    ///   store did not write.
    #[cfg(feature = "simulated")]
    pub async fn save_world(
        &self,
        environment: &EnvironmentName,
        name: gaslightmq_world::WorldName,
        title: Option<WorldTitle>,
        from: impl Into<ChangeSource>,
    ) -> Result<Revision, WorldSaveError> {
        let state = self.world(environment).await.map_err(|error| match error {
            WorldError::NotRunning { environment } => WorldSaveError::NotRunning { environment },
            WorldError::NoBroker { environment } => WorldSaveError::NoBroker { environment },
            WorldError::BrokerStopped { environment } => WorldSaveError::BrokerStopped { environment },
        })?;
        let saved = state.saved_as(name, title);
        self.create_world(saved, from.into())
            .await
            .map_err(|error| match error {
                WorldNotCreated::ReadOnly { world } => WorldSaveError::ReadOnly { world },
                WorldNotCreated::NotCreated { error } => WorldSaveError::NotCreated { error },
            })
    }

    /// Seeds a new world of the workspace from a recording, as `seed` asks, and returns the revision that the world
    /// has, and whether it got the records.
    ///
    /// The world gets what the recording showed of its cluster: the instant at which the recording started as its
    /// start, the brokers that the answers of the cluster named, every topic that a call named and the cluster
    /// knew, with its partitions and its replication, and every group that a call named.
    /// A seed that asks for the records gives each topic the recording as the source of its records: the records
    /// stay in the recording, and the broker of an environment reads them when it starts from the world.
    /// A recording that is metadata-only holds none, so its seed writes the structure alone.
    ///
    /// A seed needs no environment: it reads a recording of the storage of the host, whichever environment wrote
    /// it, and whether that one still runs. A recording that runs is committed first.
    /// The new world is a definition like every other, as after a [save](Self::save_world).
    ///
    /// # Errors
    ///
    /// - [`WorldSeedError::NoRecording`] when the storage has no recording with that ID.
    /// - [`WorldSeedError::RecordingNotRead`] when the recording gave no seed.
    /// - [`WorldSeedError::ReadOnly`] when the workspace takes no change.
    /// - [`WorldSeedError::NotCreated`] with the [`CreateError`] of the workspace: a world has the name, or the
    ///   store did not write.
    #[cfg(feature = "simulated")]
    pub async fn seed_world(
        &self,
        recording: &RecordingId,
        seed: WorldSeed,
        from: impl Into<ChangeSource>,
    ) -> Result<WorldSeeded, WorldSeedError> {
        let not_read = |reason: String| WorldSeedError::RecordingNotRead {
            recording: recording.clone(),
            reason,
        };
        let no_recording = || WorldSeedError::NoRecording {
            recording: recording.clone(),
        };
        let reader = self.recordings.reader(recording).await.map_err(|error| match error {
            ReadRecordingError::NotFound { .. } => no_recording(),
            ReadRecordingError::Unreadable { reason, .. } => not_read(reason),
        })?;
        // The index of the recording says which topics and which groups its calls named, under no filter.
        let named = self.recordings.index(recording, &EffectiveSelector::new()).await;
        let named = named.map_err(|error| match error {
            QueryRecordingError::NotFound { .. } => no_recording(),
            QueryRecordingError::Unreadable { reason, .. }
            | QueryRecordingError::StorageUnavailable { reason, .. }
            | QueryRecordingError::Busy { reason, .. } => not_read(reason),
        })?;
        let seeded = seed.read(&reader, &named.facets).await.map_err(|error| match error {
            SeedError::NotRead { reason } | SeedError::Busy { reason } => not_read(reason),
        })?;
        let created = self.create_world(seeded.definition, from.into()).await;
        let revision = created.map_err(|error| match error {
            WorldNotCreated::ReadOnly { world } => WorldSeedError::ReadOnly { world },
            WorldNotCreated::NotCreated { error } => WorldSeedError::NotCreated { error },
        })?;
        Ok(WorldSeeded {
            revision,
            records: seeded.records,
        })
    }

    /// Adds a world that a save or a seed made to the workspace, records it in the journal of every environment
    /// that runs, and tells whoever follows the host. A workspace that is read-only is asked for nothing.
    #[cfg(feature = "simulated")]
    async fn create_world(&self, world: WorldDefinition, from: ChangeSource) -> Result<Revision, WorldNotCreated> {
        let name: DefinitionName = world.name().clone().into();
        let revision = {
            let mut workspace = self.workspace.lock().await;
            if workspace.read_only() {
                return Err(WorldNotCreated::ReadOnly {
                    world: world.name().clone(),
                });
            }
            let added = self.add_in(&mut workspace, world, from).await;
            added.map_err(|error| WorldNotCreated::NotCreated { error })?
        };
        self.publish(HostChange::DefinitionChanged { name });
        self.publish_unsaved().await;
        Ok(revision)
    }

    /// The address on which the built-in schema registry of an environment answers, or `None` for an environment
    /// without one.
    ///
    /// It names the port that the system picked, where the registry asked for port 0.
    ///
    /// # Errors
    ///
    /// [`NotRunningError`] when no environment of that name runs.
    pub fn registry_address(&self, environment: &EnvironmentName) -> Result<Option<SocketAddr>, NotRunningError> {
        self.with_running(environment, |running| running.proxy.registry_address())
    }

    /// Records a change of the clock of an environment, with where it comes from and without a revision, and tells
    /// whoever follows the host that its World changed. An environment that stopped in between records nothing.
    #[cfg(feature = "simulated")]
    fn record_clock_change(&self, environment: &EnvironmentName, change: Change, from: ChangeSource) {
        let recorded = self.with_running(environment, |running| {
            running.proxy.journal().record(change, from, None);
        });
        if recorded.is_ok() {
            self.publish(HostChange::WorldChanged {
                environment: environment.clone(),
            });
        }
    }

    /// What `ask` makes of the task of the broker of an environment.
    #[cfg(feature = "simulated")]
    fn with_broker<T>(
        &self,
        environment: &EnvironmentName,
        ask: impl FnOnce(&BrokerTask) -> T,
    ) -> Result<T, WorldError> {
        let asked = self.with_running(environment, |running| running.proxy.broker().map(ask));
        match asked {
            Ok(Some(asked)) => Ok(asked),
            Ok(None) => Err(WorldError::NoBroker {
                environment: environment.clone(),
            }),
            Err(NotRunningError { name }) => Err(WorldError::NotRunning { environment: name }),
        }
    }

    /// Starts the broker of an environment from its World, the built-in schema registry next to it when the
    /// environment names one, and the proxy in front of the broker, on the clock that the task of the broker moves.
    #[cfg(feature = "simulated")]
    pub(super) async fn start_in_front_of_broker(
        &self,
        name: &EnvironmentName,
        engine: EngineConfiguration,
        simulated: SimulatedBackendConfiguration,
    ) -> Result<Proxy, EnvironmentStartError> {
        let SimulatedBackendConfiguration {
            world,
            broker,
            clock_speed,
            schema_registry,
        } = simulated;
        let WorldRead {
            definition,
            world,
            virtual_topics,
            subjects,
        } = match world {
            Some(world) => self.read_world(name, &world).await?,
            // The empty World needs no file and no workspace. The ID of its cluster follows from the seed of a world
            // and the empty text.
            None => WorldRead {
                definition: None,
                world: World::empty(Seed::default().cluster_id(None)),
                virtual_topics: Vec::new(),
                subjects: Subjects::default(),
            },
        };
        let formats = ValueFormats::new(definition, subjects.clone());
        let mut broker = virtual_topics
            .into_iter()
            .fold(Broker::start(world, broker), Broker::with_virtual_topic);
        broker.set_speed(clock_speed);
        let registry = match schema_registry {
            Some(configuration) => match RegistryServer::start(configuration, subjects).await {
                Ok(registry) => Some(registry),
                Err(error) => {
                    return Err(EnvironmentStartError::RegistryNotStarted {
                        name: name.clone(),
                        reason: error.to_string(),
                    });
                }
            },
            None => None,
        };
        let clock = PacedClock::new(clock_speed);
        let (backend, task) = simulated::start(
            broker,
            clock.clone(),
            &engine.listeners,
            name.clone(),
            self.changes.clone(),
            formats,
        );
        let lies = Arc::clone(&self.lies);
        match Engine::start(engine, Arc::new(backend), clock, lies, self.recordings.clone()).await {
            Ok(engine) => {
                // The events first, and the open sessions after them, so no session is in neither.
                let events = engine.every_event();
                task.follow(events, engine.sessions(), engine.journal().clone());
                Ok(Proxy::InFrontOfBroker {
                    engine,
                    broker: task,
                    registry,
                })
            }
            Err(error) => {
                task.stop().await;
                if let Some(registry) = registry {
                    registry.stop().await;
                }
                Err(EnvironmentStartError::ProxyNotStarted {
                    name: name.clone(),
                    error,
                })
            }
        }
    }

    /// The world of that name from the workspace, read with its files into the start of a World, its virtual topics
    /// and its subjects.
    #[cfg(feature = "simulated")]
    async fn read_world(&self, name: &EnvironmentName, world: &WorldName) -> Result<WorldRead, EnvironmentStartError> {
        let store_failed = |error| EnvironmentStartError::WorldStoreFailed {
            name: name.clone(),
            world: world.clone(),
            reason: unread::<WorldDefinition>(error),
        };
        let not_found = || EnvironmentStartError::WorldNotFound {
            name: name.clone(),
            world: world.clone(),
        };
        let does_not_fit = |reason: String| EnvironmentStartError::WorldDoesNotFit {
            name: name.clone(),
            world: world.clone(),
            reason,
        };
        // A world of the workspace has a name of its own there, which follows the same rule.
        let Ok(of_the_workspace) = world.as_str().parse::<gaslightmq_world::WorldName>() else {
            return Err(not_found());
        };
        let (definition, files) = {
            let workspace = self.workspace.lock().await;
            let worlds = workspace.stores().worlds();
            let definition = worlds
                .get(&of_the_workspace)
                .await
                .map_err(store_failed)?
                .ok_or_else(not_found)?;
            let files = worlds.files_of(&definition).await.map_err(store_failed)?;
            (definition, files)
        };
        let read = definition.read(&files).map_err(|error| {
            let misfits: Vec<String> = error.errors.iter().map(ToString::to_string).collect();
            does_not_fit(misfits.join("; "))
        })?;
        let (mut start, virtual_topics, subjects) = read.into_parts();
        self.read_recorded_records(name, world, &definition, &mut start).await?;
        let world = World::new(start).map_err(|error| does_not_fit(error.to_string()))?;
        Ok(WorldRead {
            definition: Some(Arc::new(definition)),
            world,
            virtual_topics,
            subjects,
        })
    }

    /// Gives every topic of `definition` whose records come from a recording the logs that the recording holds of
    /// it, in `start`. The recordings are those of the storage of the host, and each is read once.
    #[cfg(feature = "simulated")]
    async fn read_recorded_records(
        &self,
        name: &EnvironmentName,
        world: &WorldName,
        definition: &WorldDefinition,
        start: &mut WorldStart,
    ) -> Result<(), EnvironmentStartError> {
        let not_read = |recording: &RecordingId, reason: String| EnvironmentStartError::RecordingNotRead {
            name: name.clone(),
            world: world.clone(),
            recording: recording.clone(),
            reason,
        };
        let partitions_of_the_cluster = start.configs.num_partitions;
        let mut read: BTreeMap<RecordingId, RecordedRecords> = BTreeMap::new();
        for defined in definition.topics() {
            let Some(Source::Recording(recording)) = defined.records().map(Records::source) else {
                continue;
            };
            if !read.contains_key(recording) {
                let reader = self.recordings.reader(recording).await.map_err(|error| match error {
                    ReadRecordingError::NotFound { recording } => EnvironmentStartError::RecordingNotFound {
                        name: name.clone(),
                        world: world.clone(),
                        recording,
                    },
                    ReadRecordingError::Unreadable { recording, reason } => not_read(&recording, reason),
                })?;
                let records = RecordedRecords::read(&reader).await.map_err(|error| match error {
                    RecordedRecordsError::NoRecords { recording } => {
                        not_read(&recording, "it is metadata-only, and holds no records".to_owned())
                    }
                    RecordedRecordsError::NotRead { reason } | RecordedRecordsError::Busy { reason } => {
                        not_read(recording, reason)
                    }
                })?;
                read.insert(recording.clone(), records);
            }
            let topic = start.topics.iter_mut().find(|topic| topic.name == *defined.name());
            if let (Some(topic), Some(records)) = (topic, read.get(recording)) {
                let partitions = topic.partitions.unwrap_or(partitions_of_the_cluster);
                topic.records = records.of(&topic.name, partitions);
            }
        }
        Ok(())
    }
}

/// Why a world that a save or a seed made is no world of the workspace, for each to say in the words of its own
/// error.
#[cfg(feature = "simulated")]
enum WorldNotCreated {
    ReadOnly { world: gaslightmq_world::WorldName },
    NotCreated { error: CreateError },
}

/// What a broker starts from: the World, the virtual records of its topics and its subjects, and the definition
/// that they were read from, or none for the empty World.
#[cfg(feature = "simulated")]
struct WorldRead {
    definition: Option<Arc<WorldDefinition>>,
    world: World,
    virtual_topics: Vec<VirtualTopic>,
    subjects: Subjects,
}
