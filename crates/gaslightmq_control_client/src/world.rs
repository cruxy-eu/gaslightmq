//! The clock and the World of an environment with a broker, in the words of whoever works with it.

use gaslightmq_control_api::clock::{Speed, TimeSpan};
use gaslightmq_control_api::incident::ExpandedIncident;
use gaslightmq_control_api::kernel::{Offset, TopicPartition};
use gaslightmq_control_api::prelude::*;

use crate::environment::answered;
use crate::{
    ApplyError, ClockError, ClockStepError, ControlledEnvironment, IncidentToApply, RecordsError, WorldStateError,
};

impl ControlledEnvironment {
    /// The clock of the environment, which its broker moves: to pause it, to set its speed, to step it, and to read
    /// its time.
    ///
    /// An environment in front of a real cluster runs on the wall clock, which nobody changes: every word of its
    /// clock fails there with [`WorldError::NoBroker`].
    pub fn clock(&self) -> EnvironmentClock {
        EnvironmentClock {
            environment: self.clone(),
        }
    }

    /// The World of the environment: to read its state and the records of a partition, and to apply an incident by
    /// hand.
    ///
    /// An environment in front of a real cluster has no World: a real cluster holds its own truth.
    pub fn world(&self) -> EnvironmentWorld {
        EnvironmentWorld {
            environment: self.clone(),
        }
    }
}

/// The clock of an [environment](ControlledEnvironment) with a broker.
///
/// The clock of the broker is the clock of its whole environment: its rules, its scenario and its journal read it.
/// A test of a timeout pauses the clock and steps over the timeout, and waits for no real second.
///
/// ```no_run
/// use gaslightmq_control_api::clock::TimeSpan;
/// use gaslightmq_control_client::ControlClient;
///
/// /// The session timeout of the consumer under test.
/// const SESSION_TIMEOUT: TimeSpan = TimeSpan::from_secs(45);
///
/// # async fn step(client: ControlClient) -> anyhow::Result<()> {
/// let orders = client.environment("orders-sim".parse()?);
/// let paused = orders.clock().pause().await?;
/// let later = orders.clock().step(SESSION_TIMEOUT).await?;
/// assert_eq!(later.at, paused.at + SESSION_TIMEOUT.duration());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct EnvironmentClock {
    environment: ControlledEnvironment,
}

impl EnvironmentClock {
    /// Stands the clock still, and returns where it stands. Whoever paused the clock lets it run again with a
    /// [speed](Self::set_speed).
    ///
    /// # Errors
    ///
    /// [`ClockError`] with the [`WorldError`] that the control plane refused with, or why no answer came.
    pub async fn pause(&self) -> Result<ClockState, ClockError> {
        self.set_speed(Speed::PAUSED).await
    }

    /// Lets the clock run `speed` times real time from here on, and returns where it stands.
    /// [`Speed::REAL_TIME`] lets it run as real time does.
    ///
    /// # Errors
    ///
    /// [`ClockError`] with the [`WorldError`] that the control plane refused with, or why no answer came.
    pub async fn set_speed(&self, speed: Speed) -> Result<ClockState, ClockError> {
        let set = SetClock {
            environment: self.environment.name().clone(),
            change: ClockChange::Speed(speed),
        };
        answered(
            self.environment.client(),
            set,
            |error| ClockError::Refused { error },
            |error| ClockError::Unanswered { error },
        )
        .await
    }

    /// Moves the clock forward by `by` at once, whether it runs or stands still, and returns where it stands then.
    ///
    /// A step skips nothing: the clock passes every instant that the broker and the proxy wait for, in their order.
    ///
    /// # Errors
    ///
    /// - [`ClockStepError::NoStep`] when `by` is no time at all.
    /// - [`ClockStepError::Refused`] with the [`WorldError`] that the control plane refused with.
    /// - [`ClockStepError::Unanswered`] when no answer of its own came.
    pub async fn step(&self, by: TimeSpan) -> Result<ClockState, ClockStepError> {
        // The control plane reads no step of nothing, so the client sends none.
        if by == TimeSpan::ZERO {
            return Err(ClockStepError::NoStep);
        }
        let step = SetClock {
            environment: self.environment.name().clone(),
            change: ClockChange::Step(by),
        };
        answered(
            self.environment.client(),
            step,
            |error| ClockStepError::Refused { error },
            |error| ClockStepError::Unanswered { error },
        )
        .await
    }

    /// Where the clock stands, and how fast it runs.
    ///
    /// # Errors
    ///
    /// [`ClockError`] with the [`WorldError`] that the control plane refused with, or why no answer came.
    pub async fn state(&self) -> Result<ClockState, ClockError> {
        let get = GetWorld {
            environment: self.environment.name().clone(),
        };
        let world = answered(
            self.environment.client(),
            get,
            |error| ClockError::Refused { error },
            |error| ClockError::Unanswered { error },
        );
        world.await.map(|world| world.clock)
    }
}

/// The World of an [environment](ControlledEnvironment) with a broker.
///
/// A test asserts on what the cluster holds there, as it asserts on a real cluster through the handles of a test
/// cluster.
///
/// ```no_run
/// use gaslightmq_control_api::incident::Consequence;
/// use gaslightmq_control_client::{ControlClient, incident};
///
/// # async fn break_a_broker(client: ControlClient) -> anyhow::Result<()> {
/// let orders = client.environment("orders-sim".parse()?);
/// let down = orders.world().apply(incident! { incident: broker-goes-down, broker: 2 }).await?;
/// // Nobody asked for failover, so every partition that broker 2 led has no leader while it is down.
/// assert!(down.consequences().iter().all(|consequence| matches!(consequence, Consequence::Leaderless { .. })));
/// let world = orders.world().state().await?;
/// let partitions = world.topics.iter().flat_map(|topic| &topic.partitions);
/// assert_eq!(partitions.filter(|partition| partition.leader.is_none()).count(), down.consequences().len());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct EnvironmentWorld {
    environment: ControlledEnvironment,
}

impl EnvironmentWorld {
    /// The state of the World as it is now: its clock, its topics with their partitions, and its groups.
    ///
    /// # Errors
    ///
    /// [`WorldStateError`] with the [`WorldError`] that the control plane refused with, or why no answer came.
    pub async fn state(&self) -> Result<WorldState, WorldStateError> {
        let get = GetWorld {
            environment: self.environment.name().clone(),
        };
        answered(
            self.environment.client(),
            get,
            |error| WorldStateError::Refused { error },
            |error| WorldStateError::Unanswered { error },
        )
        .await
    }

    /// Hands `incident` to the broker of the environment, by hand, and returns what the broker applied: the incident
    /// with its consequences.
    ///
    /// The incident names everything that it is about, because an incident by hand has no call that could.
    ///
    /// # Errors
    ///
    /// - [`ApplyError::Unreadable`] when the incident does not read.
    /// - [`ApplyError::Refused`] with the [`ApplyIncidentError`] that the control plane refused with: the incident
    ///   leaves out what it is about, the broker rejected it, or the environment has no broker that applies it.
    /// - [`ApplyError::Unanswered`] when no answer of its own came.
    pub async fn apply(&self, incident: impl Into<IncidentToApply>) -> Result<ExpandedIncident, ApplyError> {
        let incident = incident
            .into()
            .read()
            .map_err(|error| ApplyError::Unreadable { error })?;
        let apply = ApplyIncident {
            environment: self.environment.name().clone(),
            incident,
        };
        answered(
            self.environment.client(),
            apply,
            |error| ApplyError::Refused { error },
            |error| ApplyError::Unanswered { error },
        )
        .await
    }

    /// The records of `partition` from the offset `from` on, `count` of them at most, with where the log of the
    /// partition starts and ends.
    ///
    /// Reading is no call of a client: no session opens, and no recording holds it. The control plane gives no more
    /// records in one answer than its process says, and an offset outside the log gives none.
    ///
    /// # Errors
    ///
    /// [`RecordsError`] with the [`PreviewRecordsError`] that the control plane refused with, or why no answer came.
    pub async fn records(
        &self,
        partition: &TopicPartition,
        from: Offset,
        count: u32,
    ) -> Result<PreviewedRecords, RecordsError> {
        let preview = PreviewRecords {
            environment: self.environment.name().clone(),
            topic: partition.topic().clone(),
            partition: partition.partition(),
            offset: from,
            count,
        };
        answered(
            self.environment.client(),
            preview,
            |error| RecordsError::Refused { error },
            |error| RecordsError::Unanswered { error },
        )
        .await
    }
}
