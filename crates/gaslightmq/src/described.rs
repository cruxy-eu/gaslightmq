//! What the one environment of a proxy and of a broker share: the defaults of an environment without a file, as the
//! flags of `gmq` have them, and where it listens once it runs.

use std::net::SocketAddr;

use gaslightmq_control_api::environment::{
    BrokerListeners, Environment, EnvironmentName, HostName, Instances, ListenAddress, Listeners,
};
use gaslightmq_control_api::field::Endpoint;
use gaslightmq_definition_api::Store;
use gaslightmq_host::{EnvironmentConfiguration, Host};
use gaslightmq_workspace::Stores;

use crate::stores::WorkspaceStores;

/// The bootstrap listener of an environment without a file, until the program says another: `--listen` of `gmq`.
const LISTEN: &str = "0.0.0.0:9092";

/// The broker listeners of an environment without a file, until the program says others: `--brokers` of `gmq`.
const BROKERS: &str = "0.0.0.0:19092-19191";

/// The host that clients see in Metadata for an environment without a file, until the program says another:
/// `--advertise` of `gmq`.
const ADVERTISE: &str = "localhost";

/// The listeners of an environment that names none.
pub(crate) fn default_listeners() -> Listeners {
    let bootstrap: ListenAddress = LISTEN.parse().expect("the default bootstrap listener reads");
    let brokers: BrokerListeners = BROKERS.parse().expect("the default broker listeners read");
    let advertise: HostName = ADVERTISE.parse().expect("the default advertised host reads");
    Listeners::new(bootstrap, brokers, advertise).expect("the default bootstrap port is none of the brokers")
}

/// The name of an environment that names none: `by_default`, which says what stands behind its proxy.
pub(crate) fn default_name(by_default: &str) -> EnvironmentName {
    by_default.parse().expect("the default name of an environment reads")
}

/// What the host starts the environment `name` with, which runs `instances`: what they say, and the default of
/// everything else. A type of this crate describes only what its feature has the host run.
pub(crate) fn configured(name: EnvironmentName, instances: Instances) -> EnvironmentConfiguration {
    EnvironmentConfiguration::new(&Environment::new(name, instances))
        .expect("a feature of this crate for a backend is the feature of the host for it")
}

/// Whether the workspace of `host` holds an environment named `name`, or what its store said when it could not be
/// read. The environment of a proxy or of a broker is no definition of the workspace, and takes no name of one.
pub(crate) async fn held_by_the_workspace(
    host: &Host<WorkspaceStores>,
    name: &EnvironmentName,
) -> Result<bool, String> {
    let workspace = host.workspace().await;
    match workspace.stores().environments().get(name).await {
        Ok(held) => Ok(held.is_some()),
        Err(error) => Err(error.to_string()),
    }
}

/// The address of the bootstrap listener of `environment`, which runs.
pub(crate) fn bootstrap_of(host: &Host<WorkspaceStores>, environment: &EnvironmentName) -> SocketAddr {
    host.address_of(environment, Endpoint::Bootstrap)
        .expect("the environment runs")
        .expect("a proxy starts once its bootstrap endpoint listens")
}
