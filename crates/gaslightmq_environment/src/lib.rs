//! Environments: the instances that run together, where they listen, and what stands behind them.
//!
//! An environment is a definition in a workspace.
//! It names a proxy, and what stands behind it: a real cluster or a broker. A process starts one environment or several.
//!
//! | Type | Is |
//! |---|---|
//! | [`Environment`] | A named definition of instances that run together, with a [`SchemaRegistry`] when it has one. |
//! | [`Instances`] | The instances of an environment: a proxy in front of a real cluster, or a proxy in front of a broker. |
//! | [`ProxyDefinition`], [`BrokerDefinition`] | What an environment says about its proxy and about its broker. |
//! | [`Upstream`] | The real cluster behind a proxy: its bootstrap [`ServerAddress`], [`Tls`] and [`Sasl`]. |
//! | [`Listeners`] | Where an instance listens for clients: a bootstrap [`ListenAddress`], [`BrokerListeners`], and the [`HostName`] clients see. |
//! | [`SecretRef`] | Where a secret lives: a [`FilePath`] or a [`VariableName`]. Never the secret. |
//! | [`RecordingMode`] | How much of a call a recording keeps. |
//! | [`EnvironmentSet`] | The environments of a workspace by [`EnvironmentName`], and the ones a process can start together. |
//! | [`Setting`] | One setting with what each [`SettingSource`] gave for it, and the [`EffectiveSetting`] that wins. |
//! | [`WorkspaceSettings`] | The settings of a workspace, as its `gaslight.yaml` holds them: [`ControlSettings`], [`RecordingSettings`], [`TrafficSettings`], [`WorldSettings`], with sizes as a [`ByteSize`] and the [`RecordingCodec`] of a recording. |
//! | [`EnvironmentStore`] | What keeps the environments: the store contract. |
//!
//! ```
//! use gaslightmq_environment::prelude::*;
//! use gaslightmq_kernel::prelude::*;
//!
//! // A proxy in front of a real cluster, as `environments/staging-proxy.yaml` describes it.
//! let upstream = Upstream::new("kafka-1.staging:9092".parse().expect("a server address"))
//!     .with_tls(Tls::new().with_ca("/run/secrets/kafka-ca.pem".parse().expect("a file path")))
//!     .with_sasl(Sasl::new(
//!         SaslMechanism::ScramSha512,
//!         "gaslight".parse().expect("a SASL username"),
//!         SecretRef::File("/run/secrets/kafka-password".parse().expect("a file path")),
//!     ));
//! let listen = Listeners::new(
//!     "0.0.0.0:9092".parse()?,
//!     "0.0.0.0:19092-19191".parse().expect("broker listeners"),
//!     "gaslight.staging".parse().expect("a host name"),
//! )
//! .expect("a bootstrap port outside the ports of the brokers");
//! let staging = Environment::new(
//!     "staging-proxy".parse().expect("an environment name"),
//!     Instances::ProxyInFrontOfCluster {
//!         proxy: ProxyDefinition::new(listen),
//!         upstream,
//!     },
//! );
//!
//! // The proxy discovers the brokers 1, 2 and 3, and each one gets a listener of its own.
//! let listeners = staging.listeners().brokers().assign([1, 2, 3].map(BrokerId::from)).expect("a port for every broker");
//! assert_eq!(listeners[&BrokerId::from(2)], "0.0.0.0:19093".parse()?);
//!
//! // Nothing names a recording mode, so the default for a real cluster holds.
//! let recording = Setting::with_default(staging.instances().default_recording())
//!     .set(SettingSource::Environment, staging.recording())
//!     .into_effective()
//!     .expect("the default sets it");
//! assert_eq!(recording.into_value(), RecordingMode::MetadataOnly);
//! # Ok::<(), ListenAddressError>(())
//! ```
//!
//! # A real cluster or a broker
//!
//! The proxy of an environment stands in front of a real cluster or in front of a broker, and [`Instances`] holds
//! nothing else. Clients connect to the proxy in front of either, so its [`Listeners`] are the only ones.
//! No broker runs alone: clients reach a broker through the proxy of its environment.
//!
//! A proxy has no backend of its own to choose.
//! In front of a real cluster it has an [`Upstream`], and in front of a broker it has the broker of its environment.
//!
//! # Listeners that do not meet
//!
//! Two listeners cannot take the same port of the same address.
//! `::` stands for every address, and `0.0.0.0` for every IPv4 address, so they meet those on the same port.
//! Port zero asks the system for a free port, and meets nothing.
//!
//! Each whole checks its own parts:
//!
//! - [`Listeners`]: the bootstrap listener takes no port of a broker listener.
//! - [`BrokerListeners`]: no two pinned brokers have one address.
//! - [`Environment`]: the built-in schema registry takes no port of a Kafka listener.
//! - [`EnvironmentSet::to_start`]: no two environments that start together share a listener.
//!
//! # Secrets
//!
//! A definition holds a [`SecretRef`], and never a secret.
//! Reading a value where a reference belongs fails with [`SecretRefError::Literal`].
//! No error of a secret reference repeats what it read, whatever stands there: a value, a key, a path or a name.
//! [`SecretRefError`], [`FilePathError`] and [`VariableNameError`] hold at most the one character that is wrong.
//! The [`SchemaRegistryUrlError`] of a URL with credentials does not repeat the URL either.
//!
//! This crate never reads a secret.
//! It has no type that holds one, and no code that opens a file or looks at an environment variable.
//!
//! # The order of flags, variables and files
//!
//! A setting can come from several places, and the first one that sets it wins:
//! a flag, an environment variable, the environment, the workspace settings, and the built-in default.
//! [`SettingSource`] is that order, and a [`Setting`] applies it to the values that its caller passes in.
//!
//! # The `serde` feature
//!
//! With the `serde` feature, every definition type has a `serde` form.
//! The forms are those of an environment file.
//!
//! | Type | Form |
//! |---|---|
//! | A name, an [`EnvironmentTitle`], a [`HostName`], an address, a [`PortRange`], a [`SchemaRegistryUrl`], a [`FilePath`], a [`VariableName`] | The text. |
//! | [`RecordingMode`], [`SaslMechanism`], [`SettingSource`] | The name. |
//! | [`SecretRef`] | A map with one entry: `file` and the path, or `env` and the name of the variable. |
//! | [`BrokerListeners`] | The text of a range or of any port, or a map from broker IDs to addresses. |
//! | [`Listeners`] | A map with `bootstrap`, `brokers` and `advertise`. |
//! | [`Upstream`] | A map with `bootstrap`, and with `tls` and `sasl` when it has them. |
//! | [`Tls`] | A map with `ca` when it has one. |
//! | [`Sasl`] | A map with `mechanism`, `username` and `password`. |
//! | [`SchemaRegistry`] | A map with `listen`, or a map with `url`. |
//! | [`Environment`] | A map with `name`, with `title` when it has one, and with the `broker`, `proxy` and `schema_registry` blocks it has. |
//! | [`EffectiveSetting`] | A map with `value` and `source`. |
//! | [`RecordingCodec`], [`ByteSize`] | The text. |
//! | [`WorkspaceSettings`] | A map with the keys of `gaslight.yaml`, each optional: `environments`, `seed`, `write_back`, `control` and `recordings`. |
//!
//! The `proxy` block has `listen`, and `upstream` and `recording` when the proxy has them.
//! The `broker` block has `world` when the broker names one, and no `listen`: clients reach a broker through its proxy.
//! `broker: {}` starts from the empty World: one broker node, no topic, and Kafka's defaults.
//! Reading checks that the blocks make one of the two, and refuses a key it does not know.
//!
//! ```yaml
//! name: orders-sim
//! title: The order cluster behind a proxy
//! broker:
//!   world: orders-world
//! proxy:
//!   listen:
//!     bootstrap: 0.0.0.0:29092
//!     brokers: 0.0.0.0:29093-29192
//!     advertise: localhost
//! schema_registry:
//!   listen: 0.0.0.0:8081
//! ```
//!
//! # Errors
//!
//! Every type that checks its value has an error of its own, named after it.
//!
//! | Type | Error | What is wrong |
//! |---|---|---|
//! | [`EnvironmentName`], [`WorldName`] | [`EnvironmentNameError`], [`WorldNameError`] | The text breaks a part of the [rule for names](EnvironmentName#the-rule-for-names). |
//! | [`EnvironmentTitle`], [`WorldTitle`] | [`EnvironmentTitleError`], [`WorldTitleError`] | The text breaks a part of the [rule for titles](EnvironmentTitle#the-rule-for-titles). |
//! | [`HostName`] | [`HostNameError`] | The text is no IP address and no name of a host. |
//! | [`ServerAddress`] | [`ServerAddressError`] | The host or the port is missing or wrong. |
//! | [`ListenAddress`] | [`ListenAddressError`] | The text is not an IP address and a port. |
//! | [`PortRange`] | [`PortRangeError`] | A port is no port, or the range ends before it starts. |
//! | [`BrokerListeners`] | [`BrokerListenersError`] | The text is no range and no port 0, pins do not hold together, or a broker gets no address. |
//! | [`Listeners`] | [`ListenersError`] | The bootstrap listener takes a port of a broker listener. |
//! | [`SchemaRegistryUrl`] | [`SchemaRegistryUrlError`] | The text breaks a part of the rule for URLs. |
//! | [`FilePath`], [`VariableName`] | [`FilePathError`], [`VariableNameError`] | The text is empty, or holds a character it cannot hold. |
//! | [`SecretRef`] | [`SecretRefError`] | A value stands where a reference belongs, or the reference names no place or two. |
//! | [`SaslMechanism`], [`SaslUsername`] | [`SaslMechanismError`], [`SaslUsernameError`] | No mechanism has this name, or the user name is empty. |
//! | [`RecordingMode`], [`SettingSource`], [`RecordingCodec`] | [`RecordingModeError`], [`SettingSourceError`], [`RecordingCodecError`] | Nothing has this name. |
//! | [`ByteSize`] | [`ByteSizeError`] | The text is no whole number with a unit of 1024s. |
//! | [`SchemaRegistry`] | [`SchemaRegistryError`] | The registry names no place, or two. |
//! | [`Environment`] | [`EnvironmentError`] | The blocks make neither a proxy in front of a real cluster nor one in front of a broker, or the schema registry does not fit. |
//! | [`EnvironmentSet`] | [`EnvironmentSetError`] | Two environments share a name or a listener, or a name is unknown. |
//!
//! The message of every error is complete, so no error has a [`source`](std::error::Error::source).
//! An error that holds the error of a part writes it once, after the text it read.
//!
//! # A store
//!
//! An [`Environment`] is a definition that a store holds under its name.
//! An [`EnvironmentStore`] is the store contract of `gaslightmq_definition_api` for environments.
//! The crate holds the trait, and no store.
//!
//! | Feature | Adds |
//! |---|---|
//! | `memory` | The store of environments in memory: [`EnvironmentStore`] for the `MemoryStore` of `gaslightmq_definition_memory`. |
//!
//! # No IO
//!
//! The crate depends on `gaslightmq_kernel` for the broker ID that a broker listener belongs to,
//! on `gaslightmq_definition_api` for the store contract, and on `gaslightmq_clock` for the waits of the settings.
//! It has no IO, no system clock and no randomness, and it compiles to WebAssembly.
//! It has no async code: an [`EnvironmentStore`] asks nothing more than the store contract.
//! An address is a value here: nothing listens, connects or resolves a name.

mod address;
mod advertised;
mod environment;
mod host;
mod listeners;
mod name;
mod ports;
mod recording;
mod schema_registry;
mod secret;
#[cfg(feature = "serde")]
mod serde;
mod set;
mod setting;
mod settings;
mod store;
mod text;
mod title;
mod upstream;

pub use address::{ListenAddress, ListenAddressError, ServerAddress, ServerAddressError};
pub use advertised::{AdvertisedListeners, AdvertisedListenersError};
pub use environment::{BrokerDefinition, Environment, EnvironmentError, Instances, ProxyDefinition};
pub use host::{HostName, HostNameError};
pub use listeners::{BrokerListeners, BrokerListenersError, Listeners, ListenersError};
pub use name::{EnvironmentName, EnvironmentNameError, WorldName, WorldNameError};
pub use ports::{PortRange, PortRangeError};
pub use recording::{RecordingMode, RecordingModeError};
pub use schema_registry::{SchemaRegistry, SchemaRegistryError, SchemaRegistryUrl, SchemaRegistryUrlError};
pub use secret::{FilePath, FilePathError, SecretRef, SecretRefError, VariableName, VariableNameError};
pub use set::{EnvironmentSet, EnvironmentSetError};
pub use setting::{EffectiveSetting, Setting, SettingSource, SettingSourceError};
pub use settings::{
    ByteSize, ByteSizeError, ControlSettings, RecordingCodec, RecordingCodecError, RecordingSettings, TrafficSettings,
    WorkspaceSettings, WorldSettings,
};
pub use store::EnvironmentStore;
pub use title::{EnvironmentTitle, EnvironmentTitleError, WorldTitle, WorldTitleError};
pub use upstream::{Sasl, SaslMechanism, SaslMechanismError, SaslUsername, SaslUsernameError, Tls, Upstream};

/// Every item of this crate.
///
/// Import it whole wherever code speaks in environments, next to the prelude of the kernel.
/// No name in it is a name of the standard prelude or of the preludes of the other crates, so the import shadows
/// nothing.
///
/// ```
/// use gaslightmq_environment::prelude::*;
/// use gaslightmq_kernel::prelude::*;
///
/// let listeners: Result<BrokerListeners, BrokerListenersError> = "0.0.0.0:19092-19191".parse();
/// let addresses = listeners?.assign([BrokerId::from(1)])?;
/// assert_eq!(addresses[&BrokerId::from(1)].port(), 19092);
/// # Ok::<(), gaslightmq_environment::BrokerListenersError>(())
/// ```
pub mod prelude {
    #[doc(no_inline)]
    pub use crate::{
        AdvertisedListeners, AdvertisedListenersError, BrokerDefinition, BrokerListeners, BrokerListenersError,
        ByteSize, ByteSizeError, ControlSettings, EffectiveSetting, Environment, EnvironmentError, EnvironmentName,
        EnvironmentNameError, EnvironmentSet, EnvironmentSetError, EnvironmentStore, EnvironmentTitle,
        EnvironmentTitleError, FilePath, FilePathError, HostName, HostNameError, Instances, ListenAddress,
        ListenAddressError, Listeners, ListenersError, PortRange, PortRangeError, ProxyDefinition, RecordingCodec,
        RecordingCodecError, RecordingMode, RecordingModeError, RecordingSettings, Sasl, SaslMechanism,
        SaslMechanismError, SaslUsername, SaslUsernameError, SchemaRegistry, SchemaRegistryError, SchemaRegistryUrl,
        SchemaRegistryUrlError, SecretRef, SecretRefError, ServerAddress, ServerAddressError, Setting, SettingSource,
        SettingSourceError, Tls, TrafficSettings, Upstream, VariableName, VariableNameError, WorkspaceSettings,
        WorldName, WorldNameError, WorldSettings, WorldTitle, WorldTitleError,
    };
}
