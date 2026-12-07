//! Why a host, a proxy, a broker or a saved environment did not start, and why a workspace was not taken.

use std::path::PathBuf;

use gaslightmq_control_api::environment::EnvironmentName;
#[cfg(feature = "simulated")]
use gaslightmq_control_client::ReadDefinitionError;
use gaslightmq_control_server::ControlServerError;
#[cfg(feature = "simulated")]
use gaslightmq_host::CreateDefinitionError;
use gaslightmq_host::{EnvironmentConfigurationError, EnvironmentStartError};
use gaslightmq_workspace_fs::{FileError, OpenError};

/// Why a start did not take the workspace that the program named: see
/// [`Host::in_workspace`](crate::Host::in_workspace), [`ProxyStart::with_workspace`](crate::ProxyStart::with_workspace)
/// and [`BrokerStart::with_workspace`](crate::BrokerStart::with_workspace).
///
/// ```
/// use gaslightmq::WorkspaceSettingsError;
///
/// let error = WorkspaceSettingsError::Invalid {
///     key: "world.preview_records".to_owned(),
///     reason: "a preview holds at least one record".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "world.preview_records of gaslight.yaml: a preview holds at least one record"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkspaceSettingsError {
    /// `gaslight.yaml` of the workspace does not read. `error` names the file and the key that failed.
    #[error("the settings of the workspace in {}: {error}", .directory.display())]
    Unreadable { directory: PathBuf, error: FileError },
    /// A setting of `gaslight.yaml` holds a value that what it configures does not take. `key` is its path, and
    /// `reason` says what is wrong with it.
    #[error("{key} of gaslight.yaml: {reason}")]
    Invalid { key: String, reason: String },
}

/// Why a [`Host`](crate::Host) did not start: see [`HostStart::start`](crate::HostStart::start).
///
/// Nothing of it runs then: whatever had started stopped again, and its ports are free.
///
/// ```
/// use gaslightmq::HostStartError;
///
/// let error = HostStartError::NoRandomness { reason: "no entropy source".to_owned() };
/// assert_eq!(error.to_string(), "the system gave no randomness for the ID of the run: no entropy source");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HostStartError {
    /// The program named no run, and the system gave no randomness to make one from. `reason` is what the system
    /// said.
    #[error("the system gave no randomness for the ID of the run: {reason}")]
    NoRandomness { reason: String },
    /// The files of the workspace do not read. `error` holds every file that does not, each with the key that
    /// failed.
    #[error("{}: {error}", .directory.display())]
    WorkspaceUnreadable { directory: PathBuf, error: OpenError },
    /// The control plane did not start: it cannot listen where the program said.
    #[error("{error}")]
    ControlPlaneNotStarted { error: ControlServerError },
}

/// Why a [`Proxy`](crate::Proxy) did not start: see [`ProxyStart::start`](crate::ProxyStart::start).
///
/// Nothing of it runs then: whatever had started stopped again, and its ports are free.
///
/// ```
/// use gaslightmq::ProxyStartError;
///
/// let error = ProxyStartError::NameTaken {
///     name: "proxy".parse().expect("an environment name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the workspace holds an environment named \"proxy\": name the environment of the proxy another way"
/// );
/// ```
#[cfg(feature = "upstream")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProxyStartError {
    /// The host of the proxy did not start: the files of its workspace do not read, or its control plane cannot
    /// listen.
    #[error("{error}")]
    HostNotStarted { error: HostStartError },
    /// The workspace holds an environment with the name of the environment of the proxy, which the control plane
    /// would take for it.
    #[error(
        "the workspace holds an environment named {:?}: name the environment of the proxy another way",
        .name.as_str()
    )]
    NameTaken { name: EnvironmentName },
    /// The environments of the workspace could not be read. `reason` is what the store said.
    #[error("the environments of the workspace could not be read: {reason}")]
    WorkspaceNotRead { reason: String },
    /// The proxy did not start: it did not reach the cluster, a listener is taken, or a broker of the cluster got no
    /// listener.
    #[error("{error}")]
    ProxyNotStarted { error: EnvironmentStartError },
}

/// Why a [`Broker`](crate::Broker) did not start: see [`BrokerStart::start`](crate::BrokerStart::start).
///
/// Nothing of it runs then: whatever had started stopped again, and its ports are free.
///
/// ```
/// use gaslightmq::BrokerStartError;
///
/// let error = BrokerStartError::NameTaken {
///     name: "broker".parse().expect("an environment name"),
/// };
/// assert_eq!(
///     error.to_string(),
///     "the workspace holds an environment named \"broker\": name the environment of the broker another way"
/// );
/// ```
#[cfg(feature = "simulated")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokerStartError {
    /// The host of the broker did not start: the files of its workspace do not read, or its control plane cannot
    /// listen.
    #[error("{error}")]
    HostNotStarted { error: HostStartError },
    /// The workspace holds an environment with the name of the environment of the broker, which the control plane
    /// would take for it.
    #[error(
        "the workspace holds an environment named {:?}: name the environment of the broker another way",
        .name.as_str()
    )]
    NameTaken { name: EnvironmentName },
    /// The environments of the workspace could not be read. `reason` is what the store said.
    #[error("the environments of the workspace could not be read: {reason}")]
    WorkspaceNotRead { reason: String },
    /// The world that the program wrote as text does not read. `error` names the path of the key that failed.
    #[error("the world does not read: {error}")]
    WorldUnreadable { error: ReadDefinitionError },
    /// The workspace did not take the world that the program handed over: it holds a world of the name, the world
    /// is no start of a World, such as a template that does not fit its schema, or the workspace is read-only.
    #[error("{error}")]
    WorldNotTaken { error: CreateDefinitionError },
    /// The broker or its proxy did not start: the workspace does not have the world, the world does not fit, a
    /// listener is taken, or a node of the World got no listener.
    #[error("{error}")]
    BrokerNotStarted { error: EnvironmentStartError },
}

/// Why a saved environment did not start: see [`Host::start_environment`](crate::Host::start_environment).
///
/// The host runs what it ran before.
///
/// ```
/// use gaslightmq::SavedEnvironmentStartError;
///
/// let error = SavedEnvironmentStartError::NotFound {
///     name: "orders-sim".parse().expect("an environment name"),
/// };
/// assert_eq!(error.to_string(), "the workspace has no environment named \"orders-sim\"");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SavedEnvironmentStartError {
    /// The environments of the workspace could not be read. `reason` is what the store said.
    #[error("the environments of the workspace could not be read: {reason}")]
    WorkspaceNotRead { reason: String },
    /// The workspace has no environment of that name.
    #[error("the workspace has no environment named {:?}", .name.as_str())]
    NotFound { name: EnvironmentName },
    /// This build of GaslightMQ does not run what stands behind the proxy of the environment.
    #[error("{error}")]
    BuiltWithout { error: EnvironmentConfigurationError },
    /// The environment did not start: it runs already, a listener is taken, its proxy did not reach the cluster, or
    /// the workspace does not have the world of its broker.
    #[error("{error}")]
    NotStarted { error: EnvironmentStartError },
}
