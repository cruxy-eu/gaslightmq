//! GaslightMQ as a part of a program: the one crate that a library user names.
//!
//! A program that runs GaslightMQ as a part of itself builds on this crate: a tool of a platform team, or a harness
//! that is no test. A test of an application uses `gaslightmq_test`, which has the words of a test.
//!
//! | Type | Is |
//! |---|---|
//! | [`Proxy`], [`ProxyStart`] | One environment: a proxy in front of a real cluster, and what it starts with. |
//! | [`Broker`], [`BrokerStart`], [`StartingWorld`] | One environment: a proxy with a broker behind it, started from a world or empty, what it starts with, and the world that it starts from: a name, the text of [`world!`], or a definition. |
//! | [`Host`], [`HostStart`] | A process with several environments: it starts and stops the environments that its workspace names. And what it starts with. |
//! | [`WorkspaceFiles`] | The files of the workspace that a process holds, and whether it writes them. |
//! | [`WorkspaceStores`], [`DefinitionStore`] | The stores of the workspace of a process, files or memory, and the store of one kind of definition. |
//! | [`ProxyStartError`], [`BrokerStartError`], [`HostStartError`], [`SavedEnvironmentStartError`] | Why a proxy, a broker, a host or a saved environment did not start. |
//! | [`WorkspaceSettingsError`] | Why a start did not take the workspace that the program named. |
//! | [`rule!`], [`scenario!`], [`selector!`], [`incident!`], [`world!`] | A definition as a file of a workspace writes it, inside the code of the program. |
//!
//! ```no_run
//! use gaslightmq::BrokerStartError;
//! use gaslightmq::clock::Speed;
//! use gaslightmq::journal::ChangeSurface;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), BrokerStartError> {
//! // A fake cluster of three broker nodes, written as the file of a world writes it.
//! let fake = gaslightmq::Broker::of(gaslightmq::world! {
//!     brokers: 3,
//!     topics: [{ name: orders, partitions: 3, replication: 3 }],
//! })
//! .start()
//! .await?;
//!
//! // The clients of the program connect here.
//! let bootstrap = fake.bootstrap();
//! # let _ = bootstrap;
//!
//! // Everything else goes through the host: the clock of the broker stands still from now on.
//! let paused = fake
//!     .host()
//!     .set_clock_speed(fake.environment(), Speed::PAUSED, ChangeSurface::Api)
//!     .await
//!     .expect("the environment has a broker");
//! assert_eq!(paused.speed, Speed::PAUSED);
//!
//! fake.stop().await;
//! # Ok(())
//! # }
//! ```
//!
//! # What it puts together
//!
//! The facade puts a process together, as `gmq` does, and holds no behaviour of its own.
//!
//! - **A proxy and a broker are a host with one environment.**
//!   Whatever a [`Proxy`], a [`Broker`] or a [`Host`] does, it does through the host of `gaslightmq_host`, and each of
//!   the three hands that host out for everything else.
//! - **The workspace is files or memory.**
//!   A start that names the [files of a workspace](WorkspaceFiles) keeps its definitions there, its recordings in the
//!   segment layout below `recordings.directory`, and its live rules in the scratch files, unless the workspace is
//!   read-only. A start that names none keeps all of them in memory, and they go with the process.
//!   Either way the host holds its workspace over [`WorkspaceStores`], so it is one type.
//! - **A workspace brings its settings.**
//!   A start reads the `gaslight.yaml` of a workspace when the program names it, with `with_workspace` or
//!   [`Host::in_workspace`], and sets every property that the file names then. So the start holds what the file
//!   says, and whatever the program changes afterwards wins: a program names its workspace first.
//!   `environments` and `control.listen` say what `gmq start` starts and where its control plane listens: the facade
//!   starts what the program names, and listens where it is told.
//! - **It listens where it is told.**
//!   Its defaults are those of the flags of `gmq`, and not the free ports of a test.
//! - **It has a control plane when it is asked for one.**
//!   Without `with_control_plane`, the process serves no control plane and no UI, and the program drives the host
//!   with calls. With it, the facade starts the control server in front of the host, and hands out a client.
//! - **The environment of a proxy or of a broker is no definition of the workspace**, as the one that the flags of
//!   `gmq start` describe is none. The workspace holds no environment of its name, or the start fails.
//! - **A run of its own.**
//!   A program that names no run gets one from the randomness of the system.
//! - **It tells the lies of its build**: see [features](#features).
//!
//! # What its user names
//!
//! A user of this crate depends on no other crate of GaslightMQ: the crate re-exports each one that its user names,
//! as a module.
//!
//! | Module | Holds |
//! |---|---|
//! | [`call`], [`clock`], [`environment`], [`field`], [`incident`](mod@incident), [`journal`], [`kernel`], [`lie`], [`rule`](mod@rule), [`scenario`](mod@scenario), [`selector`](mod@selector), [`surface`], [`trigger`] | The definition types and the vocabulary, one module per domain, as the control plane names them. |
//! | [`world`](mod@world), [`virtual_log`], [`schema`] | The world definition, the World, the records and the templates of a world, and its schemas. |
//! | [`control_api`], [`control_client`], [`control_server`] | The operations of the control plane, the client that sends them, and the configuration of the server. |
//! | [`host`], [`engine`], [`backend`], [`backend_upstream`], [`broker`], [`schema_registry`], [`traffic`], [`quick_inject`] | The host and the configuration of each part, with the error of every call. |
//! | [`workspace`], [`workspace_fs`], [`definition_api`] | The workspace and its revisions, the access to its files, and the store contract. |
//! | [`recording`], [`session`], [`wire`] | What a recording holds, the sessions of an environment, and the records of Kafka. |
//!
//! # Errors
//!
//! Each start has its error, named after it, in the words of this crate.
//!
//! | What fails | Error | What is wrong |
//! |---|---|---|
//! | [`Host::in_workspace`], [`ProxyStart::with_workspace`], [`BrokerStart::with_workspace`] | [`WorkspaceSettingsError`] | `gaslight.yaml` does not read, or a setting holds a value that what it configures does not take. |
//! | [`HostStart::start`] | [`HostStartError`] | A file of the workspace does not read, the system gives no randomness for the run, or the control plane cannot listen. |
//! | [`ProxyStart::start`] | [`ProxyStartError`] | Its host did not start, the workspace holds an environment of its name or could not be asked, or the proxy did not start. |
//! | [`BrokerStart::start`] | [`BrokerStartError`] | Its host did not start, the workspace holds an environment of its name or could not be asked, the world that the program wrote does not read, the workspace did not take the world of the program, or the broker or its proxy did not start. |
//! | [`Host::start_environment`] | [`SavedEnvironmentStartError`] | The workspace could not be read or has no environment of the name, the build does not run what stands behind its proxy, or the environment did not start. |
//! | [`Host::stop_environment`] | [`NotRunningError`](host::NotRunningError) | No environment of that name runs. |
//!
//! A proxy and a broker are a host with one environment, so their errors keep the error of the host, and the error of
//! the environment that did not start, each in a field `error`: a program reads from it that a listener is taken.
//! What a store said is text, in a field `reason`.
//! A variant writes either one once, and the message of every error is complete, so no error has a
//! [`source`](std::error::Error::source).
//! Every call of the host that the three hand out has the error of `gaslightmq_host`: see [`host`].
//!
//! # IO
//!
//! This crate is part of the IO edge: it is async, and it runs on Tokio.
//! The host, each environment and the control plane run their tasks on the runtime of the program that starts them.
//! The files of a workspace, the starts and the errors are plain values that never wait.
//!
//! # Features
//!
//! One feature for each backend and one for each crate of a lie kind, all on until a build leaves one out, and one for
//! each crypto provider.
//!
//! | Feature | Default | Adds |
//! |---|---|---|
//! | `upstream` | On | [`Proxy`]: a proxy in front of a real cluster. It turns the feature `upstream` of the host on. |
//! | `simulated` | On | [`Broker`]: a proxy in front of a broker in the same process. It turns the feature `simulated` of the host on. |
//! | `refusal` | On | The refusal: a rule answers a call with an error code. |
//! | `rustls-aws-lc-rs` | On | The client of the control plane encrypts an `https` address with `aws-lc-rs`. |
//! | `ring` | Off | It encrypts with `ring`. A build needs this one or the one before, and with both it takes `aws-lc-rs`. |
//!
//! A crypto provider that the program installs for its whole process wins over both.
//! The lies that every build tells come without a feature: timing, silence and hang-up.
//! A [`Host`] starts whatever its workspace names, where the host of the build runs it.

#[cfg(any(feature = "upstream", feature = "simulated"))]
mod described;
mod error;
mod files;
mod process;
#[cfg(feature = "upstream")]
mod proxy;
mod scratch;
mod settings;
#[cfg(feature = "simulated")]
mod simulated;
mod stores;

#[cfg(feature = "simulated")]
pub use error::BrokerStartError;
#[cfg(feature = "upstream")]
pub use error::ProxyStartError;
pub use error::{HostStartError, SavedEnvironmentStartError, WorkspaceSettingsError};
pub use files::WorkspaceFiles;
pub use process::{Host, HostStart};
#[cfg(feature = "upstream")]
pub use proxy::{Proxy, ProxyStart};
#[cfg(feature = "simulated")]
pub use simulated::{Broker, BrokerStart, StartingWorld};
pub use stores::{DefinitionStore, WorkspaceStores};

// The definition types and the vocabulary, one module per domain, as the control plane names them.
pub use gaslightmq_control_api::{
    call, clock, environment, field, incident, journal, kernel, lie, rule, scenario, selector, surface, trigger,
};

// What stands behind the proxy of an environment.
pub use gaslightmq_backend as backend;
#[cfg(feature = "upstream")]
pub use gaslightmq_backend_upstream as backend_upstream;
#[cfg(feature = "simulated")]
pub use gaslightmq_broker as broker;
#[cfg(feature = "simulated")]
pub use gaslightmq_schema as schema;
#[cfg(feature = "simulated")]
pub use gaslightmq_schema_registry as schema_registry;
pub use gaslightmq_virtual_log as virtual_log;
pub use gaslightmq_world as world;

// The control plane.
pub use gaslightmq_control_api as control_api;
pub use gaslightmq_control_client as control_client;
// A definition as a file of a workspace writes it, inside the code of a program.
pub use gaslightmq_control_client::{incident, rule, scenario, selector, world};
pub use gaslightmq_control_server as control_server;

// The host, and the parts that it is configured with and hands out.
pub use gaslightmq_engine as engine;
pub use gaslightmq_host as host;
pub use gaslightmq_quick_inject as quick_inject;
pub use gaslightmq_recording as recording;
pub use gaslightmq_session as session;
pub use gaslightmq_traffic as traffic;
pub use gaslightmq_wire as wire;

// The workspace.
pub use gaslightmq_definition_api as definition_api;
pub use gaslightmq_workspace as workspace;
pub use gaslightmq_workspace_fs as workspace_fs;
