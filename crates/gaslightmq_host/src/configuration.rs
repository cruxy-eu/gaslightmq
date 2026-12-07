//! What a host is configured with, and what it starts one environment with.
//!
//! A property is a public field, and its type only holds values that the property allows.

use std::fmt;

#[cfg(feature = "upstream")]
use gaslightmq_backend_upstream::UpstreamBackendConfiguration;
#[cfg(feature = "simulated")]
use gaslightmq_broker::BrokerConfiguration;
#[cfg(feature = "simulated")]
use gaslightmq_clock::Speed;
use gaslightmq_engine::EngineConfiguration;
use gaslightmq_environment::{Environment, EnvironmentName, Instances, RecordingMode};
#[cfg(feature = "simulated")]
use gaslightmq_environment::{SchemaRegistry, WorldName};
use gaslightmq_quick_inject::QuickInjectConfiguration;
#[cfg(feature = "simulated")]
use gaslightmq_schema_registry::RegistryServerConfiguration;
use gaslightmq_surface::EncoderMapping;
use gaslightmq_traffic::TrafficConfiguration;

/// What a [`Host`](crate::Host) is configured with: what holds for every environment it runs.
///
/// What one environment runs with is an [`EnvironmentConfiguration`], which its caller hands to
/// [`start`](crate::Host::start).
///
/// ```
/// use gaslightmq_clock::TimeSpan;
/// use gaslightmq_host::prelude::*;
///
/// let mut configuration = HostConfiguration::default();
/// assert_eq!(configuration.quick_inject.completion_limit, 5);
///
/// configuration.quick_inject.default_delay = TimeSpan::from_millis(750);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HostConfiguration {
    /// Ours. Default: the defaults of quick inject.
    ///
    /// What a ⌘K sentence means where it leaves a value out, and how many completions it offers.
    /// Every environment reads its sentences with it: see [`read_sentence`](crate::Host::read_sentence).
    pub quick_inject: QuickInjectConfiguration,
    /// Ours. Default: the defaults of the encoder mapping.
    ///
    /// What one step of each encoder is worth, when someone turns one at a pad: see
    /// [`send_intent`](crate::Host::send_intent).
    pub encoders: EncoderMapping,
    /// Ours. Default: the defaults of the traffic.
    ///
    /// What the traffic of every environment keeps: the calls of its live window, and the names that its calls named.
    /// The statistics come from it, and a ⌘K sentence knows the names.
    pub traffic: TrafficConfiguration,
    /// Ours. Default: 1024 changes.
    ///
    /// How many [changes](crate::HostChange) the host keeps for a follower that falls behind.
    /// A follower that falls further behind learns how many it missed.
    pub change_backlog: ChangeBacklog,
    /// Ours. Default: 1024 calls.
    ///
    /// How many calls the host keeps for a follower of the calls of an environment that falls behind:
    /// see [`follow_calls`](crate::Host::follow_calls). A follower that falls further behind misses the oldest calls.
    pub call_backlog: CallBacklog,
    /// Ours. Default: 100 records.
    ///
    /// How many records one preview of a partition of a World holds at most, however many its caller asks for:
    /// `world.preview_records` of `gaslight.yaml`. See [`preview_records`](crate::Host::preview_records).
    pub preview_records: PreviewLimit,
}

impl Default for HostConfiguration {
    fn default() -> Self {
        Self {
            quick_inject: QuickInjectConfiguration::default(),
            encoders: EncoderMapping::default(),
            traffic: TrafficConfiguration::default(),
            change_backlog: ChangeBacklog::DEFAULT,
            call_backlog: CallBacklog::DEFAULT,
            preview_records: PreviewLimit::DEFAULT,
        }
    }
}

/// How many changes a host keeps for a follower of its [changes](crate::Host::changes) that falls behind.
///
/// A backlog holds at least one change, and at most [`ChangeBacklog::MAX`].
/// The host sets the room for them aside when it starts, so a backlog has a largest size.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let backlog = ChangeBacklog::new(64)?;
/// assert_eq!(backlog.changes(), 64);
/// assert_eq!(backlog.to_string(), "64 changes");
/// assert_eq!(ChangeBacklog::new(0), Err(ChangeBacklogError::Zero));
/// # Ok::<(), ChangeBacklogError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChangeBacklog(usize);

impl ChangeBacklog {
    /// The default backlog: 1024 changes.
    pub const DEFAULT: Self = Self(1024);

    /// The largest backlog: 1 048 576 changes, which a host can still set the room aside for.
    pub const MAX: Self = Self(1 << 20);

    /// Check that `changes` is a number of changes that a backlog can hold, and keep it.
    ///
    /// # Errors
    ///
    /// [`ChangeBacklogError::Zero`] when `changes` is zero,
    /// and [`ChangeBacklogError::TooLarge`] when it is more than [`ChangeBacklog::MAX`].
    pub const fn new(changes: usize) -> Result<Self, ChangeBacklogError> {
        if changes == 0 {
            return Err(ChangeBacklogError::Zero);
        }
        if changes > Self::MAX.0 {
            return Err(ChangeBacklogError::TooLarge { changes });
        }
        Ok(Self(changes))
    }

    /// The backlog as a plain number of changes.
    pub const fn changes(self) -> usize {
        self.0
    }
}

/// Writes the number of changes: `1024 changes`.
impl fmt::Display for ChangeBacklog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} changes", self.0)
    }
}

/// Why a number of changes is no [`ChangeBacklog`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChangeBacklogError {
    /// A backlog of no change would keep nothing for a follower.
    #[error("a change backlog holds at least one change")]
    Zero,
    /// The backlog is larger than [`ChangeBacklog::MAX`].
    #[error("a change backlog holds at most 1048576 changes, and not {changes}")]
    TooLarge { changes: usize },
}

/// How many calls a host keeps for a follower of the calls of an environment that falls behind.
///
/// A backlog holds at least one call, and at most [`CallBacklog::MAX`].
/// The host sets the room for them aside when someone follows the calls, so a backlog has a largest size.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let backlog = CallBacklog::new(64)?;
/// assert_eq!(backlog.calls(), 64);
/// assert_eq!(backlog.to_string(), "64 calls");
/// assert_eq!(CallBacklog::new(0), Err(CallBacklogError::Zero));
/// # Ok::<(), CallBacklogError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CallBacklog(usize);

impl CallBacklog {
    /// The default backlog: 1024 calls.
    pub const DEFAULT: Self = Self(1024);

    /// The largest backlog: 1 048 576 calls, which a host can still set the room aside for.
    pub const MAX: Self = Self(1 << 20);

    /// Check that `calls` is a number of calls that a backlog can hold, and keep it.
    ///
    /// # Errors
    ///
    /// [`CallBacklogError::Zero`] when `calls` is zero,
    /// and [`CallBacklogError::TooLarge`] when it is more than [`CallBacklog::MAX`].
    pub const fn new(calls: usize) -> Result<Self, CallBacklogError> {
        if calls == 0 {
            return Err(CallBacklogError::Zero);
        }
        if calls > Self::MAX.0 {
            return Err(CallBacklogError::TooLarge { calls });
        }
        Ok(Self(calls))
    }

    /// The backlog as a plain number of calls.
    pub const fn calls(self) -> usize {
        self.0
    }
}

/// Writes the number of calls: `1024 calls`.
impl fmt::Display for CallBacklog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} calls", self.0)
    }
}

/// Why a number of calls is no [`CallBacklog`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CallBacklogError {
    /// A backlog of no call would keep nothing for a follower.
    #[error("a call backlog holds at least one call")]
    Zero,
    /// The backlog is larger than [`CallBacklog::MAX`].
    #[error("a call backlog holds at most 1048576 calls, and not {calls}")]
    TooLarge { calls: usize },
}

/// How many records one preview of a partition of a World holds at most.
///
/// A preview holds at least one record, or it would show nothing.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let limit = PreviewLimit::new(25)?;
/// assert_eq!(limit.records(), 25);
/// assert_eq!(limit.to_string(), "25 records");
/// assert_eq!(PreviewLimit::DEFAULT.records(), 100);
/// assert_eq!(PreviewLimit::new(0), Err(PreviewLimitError::Zero));
/// # Ok::<(), PreviewLimitError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PreviewLimit(u32);

impl PreviewLimit {
    /// The default limit: 100 records.
    pub const DEFAULT: Self = Self(100);

    /// Check that `records` is a number of records that a preview can hold, and keep it.
    ///
    /// # Errors
    ///
    /// [`PreviewLimitError::Zero`] when `records` is zero.
    pub const fn new(records: u32) -> Result<Self, PreviewLimitError> {
        if records == 0 {
            return Err(PreviewLimitError::Zero);
        }
        Ok(Self(records))
    }

    /// The limit as a plain number of records.
    pub const fn records(self) -> u32 {
        self.0
    }
}

/// Writes the number of records: `100 records`.
impl fmt::Display for PreviewLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} records", self.0)
    }
}

/// Why a number of records is no [`PreviewLimit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PreviewLimitError {
    /// A preview of no record would show nothing.
    #[error("a preview holds at least one record")]
    Zero,
}

/// What a host starts one environment with: its name, and the configuration of each instance it runs.
///
/// [`new`](Self::new) reads the environment, and gives every instance what the environment says and the defaults
/// for everything else.
/// Whoever starts the environment then changes the properties that a flag, a variable or a file sets,
/// in the [order](gaslightmq_environment::SettingSource) in which they win.
///
/// | Instance | Configuration | From the environment |
/// |---|---|---|
/// | The proxy | [`engine`](Self::engine) | Its listeners: where clients connect, and the host they see. |
/// | The backend in front of a real cluster | [`BackendConfiguration::Upstream`] | The cluster, and the host clients see. |
/// | The broker, and its built-in schema registry | [`BackendConfiguration::Simulated`] | The world it starts from, and where the registry listens. |
///
/// What the engine and the backend do with each property, their own configurations say.
/// The host listens where [`engine`](Self::engine) says, and where the built-in registry says, and checks those
/// listeners against the environments that run already.
///
/// ```
/// use gaslightmq_environment::prelude::*;
/// use gaslightmq_host::prelude::*;
/// use gaslightmq_trigger::prelude::*;
///
/// let listen = Listeners::new(
///     "0.0.0.0:9092".parse().expect("a listen address"),
///     "0.0.0.0:19092-19191".parse().expect("broker listeners"),
///     "gaslight.staging".parse().expect("a host name"),
/// )
/// .expect("a bootstrap port outside the ports of the brokers");
/// let staging = Environment::new(
///     "staging-proxy".parse().expect("an environment name"),
///     Instances::ProxyInFrontOfCluster {
///         proxy: ProxyDefinition::new(listen.clone()),
///         upstream: Upstream::new("kafka-1.staging:9092".parse().expect("a server address")),
///     },
/// );
///
/// let mut configuration = EnvironmentConfiguration::new(&staging)?;
/// assert_eq!(configuration.name(), staging.name());
/// assert_eq!(configuration.engine.listeners, listen);
/// let BackendConfiguration::Upstream(upstream) = &configuration.backend else {
///     unreachable!("the environment stands in front of a real cluster");
/// };
/// assert_eq!(upstream.advertised_host, "gaslight.staging");
///
/// // The workspace settings name a seed for every environment.
/// configuration.engine.seed = Seed::new(1337);
/// # Ok::<(), EnvironmentConfigurationError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EnvironmentConfiguration {
    /// The name of the environment, which the host runs it under.
    pub(crate) name: EnvironmentName,
    /// Ours. Required.
    ///
    /// The engine of the proxy: where it listens, and its waits and limits.
    /// [`new`](Self::new) takes its listeners from the environment.
    pub engine: EngineConfiguration,
    /// Ours. Required.
    ///
    /// The backend of the proxy: the real cluster behind it, or the broker of the environment.
    /// [`new`](Self::new) takes it from the environment.
    pub backend: BackendConfiguration,
    /// Ours. Default: what the proxy of the environment says, or `metadata-only` in front of a real cluster and
    /// `full` in front of a broker.
    ///
    /// How much of a call a recording of the environment keeps.
    /// A real cluster can carry production-like data, so a recording in front of one drops the keys, the values and
    /// the headers of records until someone says otherwise. The data of a broker is synthetic or was recorded
    /// already, so a recording in front of one keeps the whole of every call.
    pub recording: RecordingMode,
}

/// The backend of the proxy of an environment, and its configuration: one in front of a real cluster, and one for a
/// broker.
///
/// Which of the two a host runs, its features say: `upstream` and `simulated`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendConfiguration {
    /// The backend in front of a real cluster: the cluster, the host clients see, and its waits and limits.
    #[cfg(feature = "upstream")]
    Upstream(UpstreamBackendConfiguration),
    /// The broker of the environment, in the same process, and the built-in schema registry next to it.
    #[cfg(feature = "simulated")]
    Simulated(SimulatedBackendConfiguration),
}

/// What the broker of an environment starts with, and the built-in schema registry next to it.
///
/// The broker sends clients to the listeners of the proxy, under the host and the advertised listeners of the
/// [listeners of the engine](gaslightmq_engine::EngineConfiguration::listeners).
///
/// ```
/// use gaslightmq_clock::Speed;
/// use gaslightmq_host::prelude::*;
///
/// let configuration = SimulatedBackendConfiguration::new(Some("orders-world".parse().expect("a world name")));
/// assert_eq!(configuration.world.as_ref().map(|world| world.as_str()), Some("orders-world"));
/// assert_eq!(configuration.clock_speed, Speed::REAL_TIME);
/// assert_eq!(configuration.schema_registry, None);
/// ```
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SimulatedBackendConfiguration {
    /// Ours. Default: none, the empty World.
    ///
    /// The world of the workspace that the broker starts from, which the host reads with its files when the
    /// environment starts. A broker without one starts from the empty World: one node, no topic, and Kafka's defaults.
    pub world: Option<WorldName>,
    /// Kafka: the properties of a broker that its World does not hold. Default: Kafka's.
    pub broker: BrokerConfiguration,
    /// Ours. Default: real time.
    ///
    /// How many times real time the clock of the broker runs when the environment starts.
    /// [`Speed::PAUSED`] starts it standing still, at the start of its World, until someone lets it run or steps it.
    pub clock_speed: Speed,
    /// Ours. Default: none.
    ///
    /// The built-in schema registry, which serves the subjects of the World on its listener, or `None` for an
    /// environment that names none.
    pub schema_registry: Option<RegistryServerConfiguration>,
}

#[cfg(feature = "simulated")]
impl SimulatedBackendConfiguration {
    /// A broker that starts from `world`, or from the empty World, with every other property at its default.
    pub fn new(world: Option<WorldName>) -> Self {
        Self {
            world,
            broker: BrokerConfiguration::default(),
            clock_speed: Speed::REAL_TIME,
            schema_registry: None,
        }
    }
}

impl EnvironmentConfiguration {
    /// The configuration that `environment` says, with the defaults for everything it leaves out.
    ///
    /// # Errors
    ///
    /// - [`EnvironmentConfigurationError::BuiltWithoutBroker`] when the environment is a proxy in front of a broker,
    ///   and the host was built without the feature `simulated`.
    /// - [`EnvironmentConfigurationError::BuiltWithoutUpstream`] when the environment is a proxy in front of a real
    ///   cluster, and the host was built without the feature `upstream`.
    ///
    /// A host with both features has a configuration for every environment.
    pub fn new(environment: &Environment) -> Result<Self, EnvironmentConfigurationError> {
        let instances = environment.instances();
        let proxy = instances.proxy();
        let listeners = proxy.listen().clone();
        // The backend that the environment stands in front of, as this build of the host runs it.
        let backend = match instances {
            #[cfg(feature = "upstream")]
            Instances::ProxyInFrontOfCluster { proxy, upstream } => {
                let listeners = proxy.listen();
                let mut upstream =
                    UpstreamBackendConfiguration::new(upstream.clone(), listeners.advertised_host().clone());
                upstream.advertised_listeners = listeners.advertised_listeners().clone();
                BackendConfiguration::Upstream(upstream)
            }
            #[cfg(not(feature = "upstream"))]
            Instances::ProxyInFrontOfCluster { .. } => {
                return Err(EnvironmentConfigurationError::BuiltWithoutUpstream {
                    name: environment.name().clone(),
                });
            }
            #[cfg(feature = "simulated")]
            Instances::ProxyInFrontOfBroker { broker, .. } => {
                let mut simulated = SimulatedBackendConfiguration::new(broker.world().cloned());
                simulated.schema_registry =
                    environment
                        .schema_registry()
                        .and_then(SchemaRegistry::listen)
                        .map(|listen| {
                            let mut registry = RegistryServerConfiguration::default();
                            registry.listen = listen.into();
                            registry
                        });
                BackendConfiguration::Simulated(simulated)
            }
            #[cfg(not(feature = "simulated"))]
            Instances::ProxyInFrontOfBroker { .. } => {
                return Err(EnvironmentConfigurationError::BuiltWithoutBroker {
                    name: environment.name().clone(),
                });
            }
        };
        Ok(Self {
            name: environment.name().clone(),
            engine: EngineConfiguration::new(listeners),
            backend,
            recording: proxy.recording().unwrap_or_else(|| instances.default_recording()),
        })
    }

    /// The name of the environment.
    pub fn name(&self) -> &EnvironmentName {
        &self.name
    }
}

/// Why an environment has no [`EnvironmentConfiguration`]: this build of the host does not run its backend.
///
/// ```
/// use gaslightmq_host::prelude::*;
///
/// let error = EnvironmentConfigurationError::BuiltWithoutBroker {
///     name: "orders-sim".parse().expect("an environment name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "environment \"orders-sim\" runs a broker, and this build of the host runs none"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvironmentConfigurationError {
    /// The environment runs a broker, and the host was built without the feature `simulated`.
    #[error("environment {:?} runs a broker, and this build of the host runs none", .name.as_str())]
    BuiltWithoutBroker { name: EnvironmentName },
    /// The environment stands in front of a real cluster, and the host was built without the feature `upstream`.
    #[error(
        "environment {:?} stands in front of a real cluster, and this build of the host runs no proxy in front of one",
        .name.as_str()
    )]
    BuiltWithoutUpstream { name: EnvironmentName },
}

#[cfg(test)]
mod tests {
    use gaslightmq_environment::{BrokerDefinition, Listeners, ProxyDefinition, Upstream};

    use super::*;

    fn listeners() -> Listeners {
        Listeners::new(
            "0.0.0.0:9092".parse().unwrap(),
            "0.0.0.0:19092-19191".parse().unwrap(),
            "gaslight.staging".parse().unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn a_proxy_in_front_of_a_cluster_listens_and_connects_where_its_environment_says() {
        let upstream = Upstream::new("kafka-1.staging:9092".parse().unwrap());
        let staging = Environment::new(
            "staging-proxy".parse().unwrap(),
            Instances::ProxyInFrontOfCluster {
                proxy: ProxyDefinition::new(listeners()),
                upstream: upstream.clone(),
            },
        );

        let configuration = EnvironmentConfiguration::new(&staging).unwrap();

        assert_eq!(configuration.name(), staging.name());
        assert_eq!(configuration.engine, EngineConfiguration::new(listeners()));
        assert_eq!(
            configuration.backend,
            BackendConfiguration::Upstream(UpstreamBackendConfiguration::new(
                upstream,
                "gaslight.staging".parse().unwrap()
            ))
        );
        assert_eq!(configuration.recording, RecordingMode::MetadataOnly);
    }

    #[test]
    fn a_proxy_in_front_of_a_broker_starts_the_world_and_the_registry_of_its_environment() {
        let registry = SchemaRegistry::BuiltIn {
            listen: "127.0.0.1:8081".parse().unwrap(),
        };
        let orders = Environment::new(
            "orders-sim".parse().unwrap(),
            Instances::ProxyInFrontOfBroker {
                proxy: ProxyDefinition::new(listeners()),
                broker: BrokerDefinition::new("orders-world".parse().unwrap()),
            },
        )
        .with_schema_registry(registry)
        .unwrap();

        let configuration = EnvironmentConfiguration::new(&orders).unwrap();

        let BackendConfiguration::Simulated(simulated) = configuration.backend else {
            panic!("the environment runs a broker");
        };
        assert_eq!(simulated.world, Some("orders-world".parse().unwrap()));
        let listen = simulated.schema_registry.map(|registry| registry.listen);
        assert_eq!(listen, Some("127.0.0.1:8081".parse().unwrap()));
        // The data of a broker is synthetic, so a recording keeps the whole of every call.
        assert_eq!(configuration.recording, RecordingMode::Full);
    }

    #[test]
    fn a_broker_without_a_world_starts_from_the_empty_world_and_without_a_registry() {
        let empty = Environment::new(
            "empty-sim".parse().unwrap(),
            Instances::ProxyInFrontOfBroker {
                proxy: ProxyDefinition::new(listeners()).with_recording(RecordingMode::MetadataOnly),
                broker: BrokerDefinition::empty(),
            },
        );

        let configuration = EnvironmentConfiguration::new(&empty).unwrap();

        assert_eq!(
            configuration.backend,
            BackendConfiguration::Simulated(SimulatedBackendConfiguration::new(None))
        );
        // What the environment says wins over the default.
        assert_eq!(configuration.recording, RecordingMode::MetadataOnly);
    }
}
