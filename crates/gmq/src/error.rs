//! Why a command of `gmq` failed.

use std::path::PathBuf;

use gaslightmq_control_api::{ReloadWorkspaceError, Unhealthy};
use gaslightmq_control_client::{CertificateAuthoritiesError, SendError};
use gaslightmq_control_server::ControlServerError;
use gaslightmq_environment::{
    AdvertisedListenersError, EnvironmentError, EnvironmentName, EnvironmentSetError, ListenersError,
};
use gaslightmq_host::{
    EnvironmentConfigurationError, EnvironmentStartError, RecordingStartError, ScenarioActivationError,
};
use gaslightmq_workspace_fs::{FileError, OpenError};

/// Why `gmq start` or `gmq run` did not start, or did not wait for its stop.
///
/// Nothing of it runs then: whatever had started stopped again. A start is all or nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StartError {
    /// The bootstrap listener of the flags takes a port of the brokers.
    #[error("{error}")]
    ListenersMeet { error: ListenersError },
    /// The built-in schema registry of the flags takes a port of the proxy.
    #[error("{error}")]
    RegistryMeetsListeners { error: EnvironmentError },
    /// The standard input, which `--advertised-listeners -` names, ended or could not be read before it named the
    /// advertised listeners. `reason` says why.
    #[error("the advertised listeners did not come from the standard input: {reason}")]
    AdvertisedListenersUnread { reason: String },
    /// The line of the standard input names no advertised listeners.
    #[error("the advertised listeners of the standard input: {error}")]
    InvalidAdvertisedListeners { error: AdvertisedListenersError },
    /// The files of the workspace do not read. `error` holds every file that does not, which the command prints one
    /// per line.
    #[error("{}: {error}", .directory.display())]
    WorkspaceUnreadable { directory: PathBuf, error: OpenError },
    /// `gaslight.yaml` of the workspace does not read. `error` names the file and the key that failed.
    #[error("the settings of the workspace in {}: {error}", .directory.display())]
    SettingsUnreadable { directory: PathBuf, error: FileError },
    /// A setting of `gaslight.yaml` holds a value that what it configures does not take. `key` is its path, and
    /// `reason` says what is wrong with it.
    #[error("{key} of gaslight.yaml: {reason}")]
    InvalidSetting { key: String, reason: String },
    /// The command names no environment, and no flag for what stands behind a proxy, and `environments` of
    /// `gaslight.yaml`, the file `settings`, names none either.
    #[error(
        "nothing to start: name the saved environments to start, as `gmq start <environment>…`, or what stands behind \
         the proxy, as `gmq start --upstream <cluster>` or `gmq start --simulated`; `environments` of {} names none",
        .settings.display()
    )]
    NothingToStart { settings: PathBuf },
    /// `gmq run` names no environment, and `environments` of `gaslight.yaml` names several, of which it would run
    /// one.
    #[error(
        "gmq run runs one environment, and `environments` of gaslight.yaml names {}: name the one to run",
        names(.environments)
    )]
    OneToRun { environments: Vec<EnvironmentName> },
    /// The workspace has no environment of a name that the start names.
    #[error("the workspace has no environment named {:?}", .name.as_str())]
    UnknownEnvironment { name: EnvironmentName },
    /// Two environments of the start would listen on the same port of the same address.
    #[error("{error}")]
    EnvironmentsMeet { error: EnvironmentSetError },
    /// A flag that sets something of one environment, on a start of several.
    #[error(
        "{flag} sets something of one environment, and the start has {}: {}",
        .environments.len(),
        names(.environments)
    )]
    FlagOfOneEnvironment {
        flag: String,
        environments: Vec<EnvironmentName>,
    },
    /// The host refuses to run an environment of the start. `error` says why.
    #[error("{error}")]
    Refused { error: EnvironmentConfigurationError },
    /// `--clock` names the speed of the clock of a broker, and the environment stands in front of a real cluster,
    /// whose time nobody sets.
    #[error(
        "--clock sets the clock of a broker, and environment {:?} stands in front of a real cluster, whose clock \
         nobody sets",
        .name.as_str()
    )]
    ClockWithoutBroker { name: EnvironmentName },
    /// The scenario of `--scenario` did not activate: the workspace does not have it, it does not resolve, or the
    /// backend does not support its incidents.
    #[error("{error}")]
    ScenarioNotActivated { error: ScenarioActivationError },
    /// The recording of `--record` did not start.
    #[error("{error}")]
    RecordingNotStarted { error: RecordingStartError },
    /// The workspace holds an environment with the name of the environment of the flags, which the control plane
    /// would take for it.
    #[error(
        "the workspace holds an environment named {:?}: name the environment of the flags another way with --name",
        .name.as_str()
    )]
    NameTaken { name: EnvironmentName },
    /// The environments or the scenarios of the workspace could not be read. `reason` is what the store said.
    #[error("the definitions of the workspace could not be read: {reason}")]
    WorkspaceNotRead { reason: String },
    /// The system gave no randomness for the ID of the run. `reason` is what the system said.
    #[error("the system gave no randomness for the ID of the run: {reason}")]
    NoRandomness { reason: String },
    /// An environment did not start: its proxy did not reach the cluster, a listener is taken, a broker of the
    /// cluster got no listener, or the workspace does not have the world of its broker.
    #[error("{error}")]
    ProxyNotStarted { error: EnvironmentStartError },
    /// The control plane did not start: it cannot listen where the flags say.
    #[error("{error}")]
    ControlPlaneNotStarted { error: ControlServerError },
    /// The process cannot hear the signal that stops it. `reason` is what the system said.
    #[error("the process cannot wait for the signal that stops it: {reason}")]
    NoStopSignal { reason: String },
}

/// The names of the environments, in quotes, with commas between them.
fn names(environments: &[EnvironmentName]) -> String {
    let names: Vec<String> = environments.iter().map(|name| format!("{:?}", name.as_str())).collect();
    names.join(", ")
}

/// Why `gmq reload` reloaded nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ReloadError {
    /// No control plane answered the reload: nothing listens at the address, or it did not take the request.
    #[error("{error}")]
    Unanswered { error: SendError },
    /// The control plane refused the reload, and the process holds what it held. `error` says why: the files do not
    /// read or do not fit each other, or a live rule stands in the way.
    #[error("{error}")]
    Refused { error: ReloadWorkspaceError },
    /// The file of certificate authorities that `--control-ca` names does not read. `reason` is what the system said.
    #[error("the file of certificate authorities {} cannot be read: {reason}", path.display())]
    AuthoritiesUnread { path: PathBuf, reason: String },
    /// The file of certificate authorities that `--control-ca` names reads, and holds none.
    #[error("the file of certificate authorities {}: {error}", path.display())]
    InvalidAuthorities {
        path: PathBuf,
        error: CertificateAuthoritiesError,
    },
}

/// Why `gmq health` found the process not healthy.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum HealthError {
    /// No control plane answered the check: nothing listens at the address, or it did not take the request.
    #[error("{error}")]
    Unanswered { error: SendError },
    /// An environment that the process was started with does not run. `error` names each environment of the start,
    /// with whether it runs, which the command prints.
    #[error("{error}")]
    Unhealthy { error: Unhealthy },
    /// The file of certificate authorities that `--control-ca` names does not read. `reason` is what the system said.
    #[error("the file of certificate authorities {} cannot be read: {reason}", path.display())]
    AuthoritiesUnread { path: PathBuf, reason: String },
    /// The file of certificate authorities that `--control-ca` names reads, and holds none.
    #[error("the file of certificate authorities {}: {error}", path.display())]
    InvalidAuthorities {
        path: PathBuf,
        error: CertificateAuthoritiesError,
    },
}
