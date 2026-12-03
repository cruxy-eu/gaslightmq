//! The proxy of an environment that runs, over the backend and the clock of the shape of its environment.
//!
//! An engine is generic over its backend and its clock, and each shape of an environment runs one pair:
//! a proxy in front of a real cluster runs on the wall clock, and a proxy in front of a broker on the clock that the
//! task of its broker moves. The host holds every environment alike, so it holds the engine as one of these shapes,
//! and asks it what it asks of every engine. Which shapes a host runs, its features say.

use std::net::SocketAddr;
#[cfg(feature = "upstream")]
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
use gaslightmq_session::ClientContexts;

/// The proxy of an environment that runs: its engine, over the backend and the clock of its shape.
pub(super) enum Proxy {
    /// A proxy in front of a real cluster, on the wall clock.
    #[cfg(feature = "upstream")]
    InFrontOfCluster(Engine<Arc<UpstreamBackend>, WallClock>),
}

/// Runs `$body` with `$engine` bound to the engine of the shape that `$proxy` has.
macro_rules! each_shape {
    ($proxy:expr, $engine:ident => $body:expr) => {
        match $proxy {
            #[cfg(feature = "upstream")]
            Proxy::InFrontOfCluster($engine) => $body,
        }
    };
}

impl Proxy {
    /// The rules that the proxy has armed.
    pub(super) fn rules(&self) -> &ArmedRules {
        each_shape!(self, engine => engine.rules())
    }

    /// The journal of the environment.
    pub(super) fn journal(&self) -> &Journal {
        each_shape!(self, engine => engine.journal())
    }

    /// The recorder of the environment.
    pub(super) fn recorder(&self) -> &Recorder {
        each_shape!(self, engine => engine.recorder())
    }

    /// The instant on the clock of the proxy.
    pub(super) fn now(&self) -> Instant {
        each_shape!(self, engine => engine.clock().now())
    }

    /// The address that `endpoint` accepts connections on, while it is open.
    pub(super) fn address_of(&self, endpoint: Endpoint) -> Option<SocketAddr> {
        each_shape!(self, engine => engine.address_of(endpoint))
    }

    /// The endpoints that have a listener.
    pub(super) fn endpoints(&self) -> Vec<Endpoint> {
        each_shape!(self, engine => engine.endpoints())
    }

    /// The events of the proxy from now on, for a follower that may fall behind.
    pub(super) fn live_events(&self) -> LiveEvents {
        each_shape!(self, engine => engine.live_events())
    }

    /// Every event of the proxy from now on.
    pub(super) fn every_event(&self) -> EveryEvent {
        each_shape!(self, engine => engine.every_event())
    }

    /// The sessions that are open.
    pub(super) fn sessions(&self) -> Vec<OpenSession> {
        each_shape!(self, engine => engine.sessions())
    }

    /// The client contexts that the sessions of the proxy share.
    pub(super) fn client_contexts(&self) -> &ClientContexts {
        each_shape!(self, engine => engine.shared_by_sessions().contexts())
    }

    /// Closes the session of `connection`.
    pub(super) fn close_session(&self, connection: ConnectionNumber) -> Result<(), NotOpenError> {
        each_shape!(self, engine => engine.close_session(connection))
    }

    /// The backend behind the proxy, which whoever holds it reaches without holding the proxy.
    pub(super) fn backend(&self) -> Behind {
        match self {
            #[cfg(feature = "upstream")]
            Self::InFrontOfCluster(engine) => Behind::Cluster(Arc::clone(engine.backend())),
        }
    }

    /// Stops the proxy, and waits until it has stopped.
    pub(super) async fn stop(self) {
        each_shape!(self, engine => engine.stop().await);
    }
}

/// The backend behind the proxy of an environment, which the host hands an incident that someone fires by hand.
pub(super) enum Behind {
    /// The backend in front of a real cluster.
    #[cfg(feature = "upstream")]
    Cluster(Arc<UpstreamBackend>),
}

impl Behind {
    /// What the backend does with each kind of incident.
    pub(super) fn incident_support(&self) -> IncidentSupport {
        match self {
            #[cfg(feature = "upstream")]
            Self::Cluster(backend) => backend.incident_support(),
        }
    }

    /// Applies `incident`, and returns it with its consequences.
    pub(super) async fn apply(&self, incident: Incident) -> Result<ExpandedIncident, IncidentRejection> {
        match self {
            #[cfg(feature = "upstream")]
            Self::Cluster(backend) => backend.apply(incident).await,
        }
    }
}
