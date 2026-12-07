//! The proxy of an environment that runs, over the backend and the clock of what stands behind it.
//!
//! An engine is generic over its backend and its clock, and what stands behind a proxy says which pair it runs:
//! a proxy in front of a real cluster runs on the wall clock, and a proxy in front of a broker on the clock that the
//! task of its broker moves. The host holds every environment alike, so it holds the engine as one of the two,
//! and asks it what it asks of every engine. Which of the two a host runs, its features say.

use std::net::SocketAddr;
use std::sync::Arc;

use gaslightmq_backend::{Backend, IncidentRejection};
#[cfg(feature = "upstream")]
use gaslightmq_backend_upstream::UpstreamBackend;
use gaslightmq_clock::{Clock, Instant};
#[cfg(feature = "upstream")]
use gaslightmq_clock_waitable::WallClock;
use gaslightmq_engine::{ArmedRules, Engine, EveryEvent, Journal, LiveEvents, NotOpenError, OpenSession, Recorder};
use gaslightmq_field::{ConnectionNumber, Endpoint};
use gaslightmq_incident::{ExpandedIncident, Incident, IncidentSupport};
use gaslightmq_recording::RecordedBackend;
#[cfg(feature = "simulated")]
use gaslightmq_schema_registry::RegistryServer;
use gaslightmq_session::ClientContexts;

#[cfg(feature = "simulated")]
use super::simulated::{BrokerTask, PacedClock, SimulatedBackend};

/// The proxy of an environment that runs: its engine, over the backend and the clock of what stands behind it.
pub(super) enum Proxy {
    /// A proxy in front of a real cluster, on the wall clock.
    #[cfg(feature = "upstream")]
    InFrontOfCluster(Engine<Arc<UpstreamBackend>, WallClock>),
    /// A proxy in front of a broker, on the clock that the task of the broker moves, with the built-in schema registry
    /// of the environment when it names one.
    #[cfg(feature = "simulated")]
    InFrontOfBroker {
        engine: Engine<Arc<SimulatedBackend>, PacedClock>,
        broker: BrokerTask,
        registry: Option<RegistryServer>,
    },
}

/// Runs `$body` with `$engine` bound to the engine of `$proxy`, whatever stands behind it.
macro_rules! engine_of {
    ($proxy:expr, $engine:ident => $body:expr) => {
        match $proxy {
            #[cfg(feature = "upstream")]
            Proxy::InFrontOfCluster($engine) => $body,
            #[cfg(feature = "simulated")]
            Proxy::InFrontOfBroker { engine: $engine, .. } => $body,
        }
    };
}

impl Proxy {
    /// The rules that the proxy has armed.
    pub(super) fn rules(&self) -> &ArmedRules {
        engine_of!(self, engine => engine.rules())
    }

    /// The journal of the environment.
    pub(super) fn journal(&self) -> &Journal {
        engine_of!(self, engine => engine.journal())
    }

    /// The recorder of the environment.
    pub(super) fn recorder(&self) -> &Recorder {
        engine_of!(self, engine => engine.recorder())
    }

    /// The instant on the clock of the proxy.
    pub(super) fn now(&self) -> Instant {
        engine_of!(self, engine => engine.clock().now())
    }

    /// The address that `endpoint` accepts connections on, while it is open.
    pub(super) fn address_of(&self, endpoint: Endpoint) -> Option<SocketAddr> {
        engine_of!(self, engine => engine.address_of(endpoint))
    }

    /// The endpoints that have a listener.
    pub(super) fn endpoints(&self) -> Vec<Endpoint> {
        engine_of!(self, engine => engine.endpoints())
    }

    /// The events of the proxy from now on, for a follower that may fall behind.
    pub(super) fn live_events(&self) -> LiveEvents {
        engine_of!(self, engine => engine.live_events())
    }

    /// Every event of the proxy from now on.
    pub(super) fn every_event(&self) -> EveryEvent {
        engine_of!(self, engine => engine.every_event())
    }

    /// The sessions that are open.
    pub(super) fn sessions(&self) -> Vec<OpenSession> {
        engine_of!(self, engine => engine.sessions())
    }

    /// The client contexts that the sessions of the proxy share.
    pub(super) fn client_contexts(&self) -> &ClientContexts {
        engine_of!(self, engine => engine.shared_by_sessions().contexts())
    }

    /// Closes the session of `connection`.
    pub(super) fn close_session(&self, connection: ConnectionNumber) -> Result<(), NotOpenError> {
        engine_of!(self, engine => engine.close_session(connection))
    }

    /// The backend behind the proxy, which whoever holds it reaches without holding the proxy.
    pub(super) fn backend(&self) -> Behind {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(engine) => Behind::Cluster(Arc::clone(engine.backend())),
            #[cfg(feature = "simulated")]
            Self::InFrontOfBroker { engine, .. } => Behind::Broker(Arc::clone(engine.backend())),
        }
    }

    /// The backend of the proxy, as a recording of its environment names it.
    pub(super) fn recorded_backend(&self) -> RecordedBackend {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(_) => RecordedBackend::Upstream,
            #[cfg(feature = "simulated")]
            Self::InFrontOfBroker { .. } => RecordedBackend::Simulated,
        }
    }

    /// The task of the broker behind the proxy, or `None` in front of a real cluster.
    #[cfg(feature = "simulated")]
    pub(super) fn broker(&self) -> Option<&BrokerTask> {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(_) => None,
            Self::InFrontOfBroker { broker, .. } => Some(broker),
        }
    }

    /// The address on which the built-in schema registry of the environment listens, when it has one.
    pub(super) fn registry_address(&self) -> Option<SocketAddr> {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(_) => None,
            #[cfg(feature = "simulated")]
            Self::InFrontOfBroker { registry, .. } => registry.as_ref().map(RegistryServer::address),
        }
    }

    /// Stops the proxy, and waits until it has stopped. A broker stops after its proxy, and the World goes with it.
    pub(super) async fn stop(self) {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(engine) => engine.stop().await,
            #[cfg(feature = "simulated")]
            Self::InFrontOfBroker {
                engine,
                broker,
                registry,
            } => {
                engine.stop().await;
                broker.stop().await;
                if let Some(registry) = registry {
                    registry.stop().await;
                }
            }
        }
    }
}

/// The backend behind the proxy of an environment, which the host hands an incident that someone fires by hand.
pub(super) enum Behind {
    /// The backend in front of a real cluster.
    #[cfg(feature = "upstream")]
    Cluster(Arc<UpstreamBackend>),
    /// The backend in front of the broker of the environment.
    #[cfg(feature = "simulated")]
    Broker(Arc<SimulatedBackend>),
}

impl Behind {
    /// What the backend does with each kind of incident.
    pub(super) fn incident_support(&self) -> IncidentSupport {
        match self {
            #[cfg(feature = "upstream")]
            Self::Cluster(backend) => backend.incident_support(),
            #[cfg(feature = "simulated")]
            Self::Broker(backend) => backend.incident_support(),
        }
    }

    /// Applies `incident`, and returns it with its consequences.
    pub(super) async fn apply(&self, incident: Incident) -> Result<ExpandedIncident, IncidentRejection> {
        match self {
            #[cfg(feature = "upstream")]
            Self::Cluster(backend) => backend.apply(incident).await,
            #[cfg(feature = "simulated")]
            Self::Broker(backend) => backend.apply(incident).await,
        }
    }
}
