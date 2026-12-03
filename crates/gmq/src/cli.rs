//! The commands of `gmq`, with their flags and the environment variables that stand in for them.
//!
//! A flag wins over its variable. Both win over the files of the workspace, and those over the default:
//! [`configuration`](crate::configuration) puts them together.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use clap::{Args, Parser, Subcommand, ValueEnum};
use gaslightmq_control_api::scenario::ScenarioName;
use gaslightmq_control_client::ControlPlaneAddress;
use gaslightmq_control_server::ControlServerConfiguration;
use gaslightmq_definition_api::WriteBack;
use gaslightmq_environment::{BrokerListeners, EnvironmentName, HostName, ListenAddress, ServerAddress};

use crate::advertised::{AdvertisedListenersFlag, advertised_listeners};
use crate::brokers::broker_listeners;

/// GaslightMQ: a Kafka proxy that lies to its clients on purpose.
#[derive(Debug, Parser)]
#[command(name = "gmq", version)]
pub(crate) struct Gmq {
    /// How much of what GaslightMQ logs reaches the standard error. Every command takes it.
    #[arg(long, global = true, env = "GMQ_LOG", value_name = "LEVEL", default_value = "warn")]
    pub(crate) log: LogLevel,
    #[command(subcommand)]
    pub(crate) command: Command,
}

/// How much of what GaslightMQ logs reaches the standard error: a level, and every level above it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum LogLevel {
    /// Nothing.
    Off,
    /// What failed: a listener that stopped, a connection that a handler gave up.
    Error,
    /// What went wrong and was taken care of: a cluster that answered out of step, a broker without a listener.
    Warn,
    /// What the process does.
    Info,
    /// Every connection and every answer of the cluster.
    Debug,
    /// Everything.
    Trace,
}

/// What `gmq` does.
#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Start environments, with the control plane and the UI in front of them, until a signal stops them.
    ///
    /// `gmq start [<environment>…]` starts the saved environments of the workspace by their names, or the
    /// `environments` of its `gaslight.yaml` when it names none. `gmq start --upstream <cluster>` starts a proxy in
    /// front of a real cluster that no file describes: its flags do. The two forms do not mix.
    Start(StartFlags),
    /// Start one environment with a scenario, and end once the scenario ended.
    ///
    /// `gmq run <environment> --scenario <scenario>`, or `gmq run --upstream <cluster> --scenario <scenario>`.
    /// Without either, the environment is the one environment of `gaslight.yaml`.
    /// A Sequence ends after its last step; a scenario of another mode runs until a signal stops it.
    Run(RunFlags),
    /// Create the layout of a workspace in a directory: `gaslight.yaml`, the directories of the definitions, and a
    /// `.gitignore` for `secrets/`, `recordings/` and `.gaslight/`.
    ///
    /// It writes no definition, and refuses a directory that holds a `gaslight.yaml` already.
    Init(InitFlags),
    /// Ask a process that runs to read the files of its workspace again, and print what changed.
    ///
    /// It fails with every error when the files do not read, or do not fit each other, and the process then
    /// keeps what it holds.
    Reload(ReloadFlags),
    /// Ask a process that runs whether every environment that it was started with runs: the health check of a
    /// container.
    ///
    /// It prints each environment with whether it runs, and fails when one does not, or when nothing answers.
    Health(ControlFlags),
}

/// The flags of `gmq start`.
#[derive(Debug, Args)]
pub(crate) struct StartFlags {
    /// The saved environments of the workspace to start, by their names. Default: `environments` of
    /// `gaslight.yaml`. `GMQ_ENV` names them with commas between them.
    #[arg(id = NAMES, value_name = "ENVIRONMENT", env = "GMQ_ENV", value_delimiter = ',')]
    pub(crate) environments: Vec<EnvironmentName>,
    #[command(flatten)]
    pub(crate) environment: EnvironmentFlags,
    /// The scenario to activate once the environment runs. Default: none, and nothing is armed. It needs one
    /// environment.
    #[arg(long, env = "GMQ_SCENARIO", value_name = "SCENARIO")]
    pub(crate) scenario: Option<ScenarioName>,
    #[command(flatten)]
    pub(crate) process: ProcessFlags,
}

/// The flags of `gmq run`.
#[derive(Debug, Args)]
pub(crate) struct RunFlags {
    /// The saved environment of the workspace to run the scenario in, by its name. Default: the one environment of
    /// `environments` of `gaslight.yaml`.
    #[arg(id = NAMES, value_name = "ENVIRONMENT", env = "GMQ_ENV")]
    pub(crate) environment: Option<EnvironmentName>,
    #[command(flatten)]
    pub(crate) flags: EnvironmentFlags,
    /// The scenario to activate once the environment runs. The command ends with it.
    #[arg(long, env = "GMQ_SCENARIO", value_name = "SCENARIO")]
    pub(crate) scenario: ScenarioName,
    #[command(flatten)]
    pub(crate) process: ProcessFlags,
}

/// The ID of the names of saved environments, which the flags of an environment without a file are refused next to.
const NAMES: &str = "names";

/// The ID of the flags that say what stands behind the proxy of an environment without a file.
const BEHIND: &str = "behind";

/// What a start starts: saved environments of the workspace by their names, or one environment without a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Start {
    /// The saved environments of these names, or of `environments` of `gaslight.yaml` when there are none.
    Saved { names: Vec<EnvironmentName> },
    /// A proxy in front of the real cluster of this bootstrap server, which no file describes.
    Upstream { bootstrap: ServerAddress },
}

impl StartFlags {
    /// What the flags start.
    pub(crate) fn start(&self) -> Start {
        self.environment.start(self.environments.clone())
    }
}

impl RunFlags {
    /// What the flags start.
    pub(crate) fn start(&self) -> Start {
        self.flags.start(self.environment.iter().cloned().collect())
    }
}

/// The flags of one environment: what stands behind an environment without a file, what describes it, and where
/// clients reach any environment.
#[derive(Debug, Args)]
pub(crate) struct EnvironmentFlags {
    #[command(flatten)]
    pub(crate) behind: BehindFlags,
    /// The name of an environment without a file, which the control plane and the UI know it by. Default: `proxy`
    /// in front of a real cluster.
    #[arg(long, env = "GMQ_NAME", value_name = "NAME", requires = BEHIND)]
    pub(crate) name: Option<EnvironmentName>,
    /// Where clients connect first: the bootstrap listener of an environment without a file. Default:
    /// `0.0.0.0:9092`.
    #[arg(long, env = "GMQ_LISTEN", value_name = "IP:PORT", requires = BEHIND)]
    pub(crate) listen: Option<ListenAddress>,
    /// Where the brokers listen in the proxy of an environment without a file: a range of ports, one for each
    /// broker that the proxy discovers; port 0, such as `127.0.0.1:0`, for a free port for each broker that the
    /// proxy discovers; or a pin for every broker, such as `1=0.0.0.0:19092,2=0.0.0.0:19093`. Default:
    /// `0.0.0.0:19092-19191`.
    #[arg(
        long,
        env = "GMQ_BROKERS",
        value_name = "IP:PORTS",
        requires = BEHIND,
        value_parser = broker_listeners
    )]
    pub(crate) brokers: Option<BrokerListeners>,
    #[command(flatten)]
    pub(crate) reached: ReachedFlags,
    /// A recording starts with the environment. It needs one environment.
    #[arg(long, env = "GMQ_RECORD")]
    pub(crate) record: bool,
}

impl EnvironmentFlags {
    /// What the flags start, next to the names of saved environments that the command names.
    fn start(&self, names: Vec<EnvironmentName>) -> Start {
        match &self.behind.upstream {
            Some(bootstrap) => Start::Upstream {
                bootstrap: bootstrap.clone(),
            },
            None => Start::Saved { names },
        }
    }
}

/// What stands behind the proxy of an environment without a file. Next to the name of a saved environment, it is
/// refused: a saved environment says in its file what stands behind its proxy.
#[derive(Debug, Args)]
#[group(id = BEHIND, multiple = false, conflicts_with = NAMES)]
pub(crate) struct BehindFlags {
    /// No saved environment: a proxy in front of a real cluster, whose bootstrap server this is.
    #[arg(long, env = "GMQ_UPSTREAM", value_name = "HOST:PORT")]
    pub(crate) upstream: Option<ServerAddress>,
}

/// Where clients reach the proxy of one environment: these win over the file of a saved environment.
#[derive(Debug, Args)]
pub(crate) struct ReachedFlags {
    /// The host that clients see in Metadata, under which they reach the brokers of the proxy. Default: what the
    /// file of the environment says, or `localhost` for an environment without a file. It needs one environment.
    #[arg(long, env = "GMQ_ADVERTISE", value_name = "HOST")]
    pub(crate) advertise: Option<HostName>,
    /// Kafka's `advertised.listeners`: the address that clients see in Metadata for a broker whose listener they
    /// reach through another port, by the port it listens on, such as a port that a container publishes:
    /// `19092=localhost:55002,19093=localhost:55003`. A broker whose port it does not name is seen under
    /// `--advertise` and the port of its listener. `-` reads them from the first line of the standard input, and the
    /// command waits for it before it starts. Default: what the file of the environment says, or none. It needs one
    /// environment.
    #[arg(
        long,
        env = "GMQ_ADVERTISED_LISTENERS",
        value_name = "PORT=HOST:PORT,...",
        value_parser = advertised_listeners
    )]
    pub(crate) advertised_listeners: Option<AdvertisedListenersFlag>,
}

impl ReachedFlags {
    /// The flags that are given, by their names, each of which needs one environment.
    pub(crate) fn given(&self) -> Vec<&'static str> {
        let mut given = Vec::new();
        if self.advertise.is_some() {
            given.push("--advertise");
        }
        if self.advertised_listeners.is_some() {
            given.push("--advertised-listeners");
        }
        given
    }
}

/// The flags of the process: its workspace and its control plane.
#[derive(Debug, Args)]
pub(crate) struct ProcessFlags {
    #[command(flatten)]
    pub(crate) workspace: WorkspaceFlags,
    #[command(flatten)]
    pub(crate) control: ControlPlaneFlags,
}

/// Which workspace a process holds, and whether it writes back to its files.
#[derive(Debug, Args)]
pub(crate) struct WorkspaceFlags {
    /// The directory of the workspace, whose files hold the definitions and `gaslight.yaml`. Default: the directory
    /// that the command runs in. A start that names nothing of a workspace, such as `--upstream` without
    /// `--scenario`, holds every definition in memory without it.
    #[arg(long, env = "GMQ_WORKSPACE", value_name = "DIRECTORY")]
    pub(crate) workspace: Option<PathBuf>,
    /// Read the files of the workspace, and never write them: the UI keeps no rule, and every change of a
    /// definition fails. A reload still reads them again.
    #[arg(long, env = "GMQ_READ_ONLY", requires = "workspace")]
    pub(crate) read_only: bool,
    /// When an edit of the UI reaches the files: as it happens, or when someone saves every edit that waits, in one
    /// go. Default: `write_back` of `gaslight.yaml`, or `each-change`.
    #[arg(
        long,
        env = "GMQ_WRITE_BACK",
        value_name = "WHEN",
        requires = "workspace",
        conflicts_with = "read_only"
    )]
    pub(crate) write_back: Option<WriteBackFlag>,
}

impl WorkspaceFlags {
    /// The directory of the workspace: the one that the flags name, or `here` when the start names something of a
    /// workspace, or none.
    pub(crate) fn directory(&self, names_something: bool, here: &Path) -> Option<PathBuf> {
        match &self.workspace {
            Some(directory) => Some(directory.clone()),
            None if names_something => Some(here.to_path_buf()),
            None => None,
        }
    }
}

/// When an edit of the UI reaches the files of the workspace, as `--write-back` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum WriteBackFlag {
    /// Every edit writes its file before it answers.
    EachChange,
    /// Every edit waits in memory, and one save writes them all.
    OnSave,
}

impl From<WriteBackFlag> for WriteBack {
    fn from(flag: WriteBackFlag) -> Self {
        match flag {
            WriteBackFlag::EachChange => Self::EachChange,
            WriteBackFlag::OnSave => Self::OnSave,
        }
    }
}

/// Where the control plane of a process listens, and whether it has one.
#[derive(Debug, Args)]
pub(crate) struct ControlPlaneFlags {
    /// Where the control plane and the UI listen. Default: `control.listen` of `gaslight.yaml`, or
    /// `127.0.0.1:7092`.
    #[arg(long, env = "GMQ_CONTROL_LISTEN", value_name = "IP:PORT")]
    pub(crate) control_listen: Option<SocketAddr>,
    /// Run without a control plane, and without the UI.
    #[arg(long, env = "GMQ_NO_CONTROL", conflicts_with = "control_listen")]
    pub(crate) no_control: bool,
}

/// The control plane of a process that runs, which a command asks.
#[derive(Debug, Args)]
pub(crate) struct ControlFlags {
    /// The address of the control plane of the process. Default: `http://127.0.0.1:7092`, where a process listens
    /// unless it names another address.
    #[arg(long, env = "GMQ_CONTROL", value_name = "URL")]
    pub(crate) control: Option<ControlPlaneAddress>,
}

/// The flags of `gmq init`.
#[derive(Debug, Args)]
pub(crate) struct InitFlags {
    /// The directory of the new workspace, which is made when it is not there. Default: the directory that the
    /// command runs in.
    #[arg(value_name = "DIRECTORY")]
    pub(crate) directory: Option<PathBuf>,
}

/// The flags of `gmq reload`.
#[derive(Debug, Args)]
pub(crate) struct ReloadFlags {
    /// Let go of the edits that wait for a save, and take what the files hold. Without it, a reload refuses while
    /// an edit waits.
    #[arg(long, env = "GMQ_DISCARD_UNSAVED")]
    pub(crate) discard_unsaved: bool,
    #[command(flatten)]
    pub(crate) control: ControlFlags,
}

impl ControlFlags {
    /// The address of the control plane: the one the flags name, or the one a process listens on by default.
    pub(crate) fn address(&self) -> ControlPlaneAddress {
        self.control
            .clone()
            .unwrap_or_else(|| ControlServerConfiguration::default().listen.into())
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;
    use clap::error::ErrorKind;

    use super::*;

    /// A cluster that the tests name, and that nothing reaches.
    const CLUSTER: &str = "kafka:9092";

    fn start(arguments: &[&str]) -> StartFlags {
        let gmq = Gmq::try_parse_from(["gmq", "start"].iter().chain(arguments)).unwrap();
        let Command::Start(flags) = gmq.command else {
            panic!("gmq start starts");
        };
        flags
    }

    #[test]
    fn the_commands_hold_together() {
        Gmq::command().debug_assert();
    }

    #[test]
    fn every_command_logs_its_warnings_until_the_flags_say_otherwise() {
        let gmq = Gmq::try_parse_from(["gmq", "reload"]).unwrap();
        assert_eq!(gmq.log, LogLevel::Warn);

        let gmq = Gmq::try_parse_from(["gmq", "start", "--upstream", CLUSTER, "--log", "debug"]).unwrap();
        assert_eq!(gmq.log, LogLevel::Debug);
    }

    #[test]
    fn a_start_names_saved_environments_or_what_stands_behind_its_proxy() {
        let saved = start(&["checkout-test", "orders-sim"]);
        assert_eq!(
            saved.start(),
            Start::Saved {
                names: vec!["checkout-test".parse().unwrap(), "orders-sim".parse().unwrap()]
            }
        );

        assert_eq!(start(&[]).start(), Start::Saved { names: Vec::new() });

        assert_eq!(
            start(&["--upstream", CLUSTER]).start(),
            Start::Upstream {
                bootstrap: CLUSTER.parse().unwrap()
            }
        );
    }

    #[test]
    fn the_two_forms_of_a_start_do_not_mix() {
        let both = Gmq::try_parse_from(["gmq", "start", "checkout-test", "--upstream", CLUSTER]).unwrap_err();
        assert_eq!(both.kind(), ErrorKind::ArgumentConflict);

        for describing in [
            ["--name", "orders"],
            ["--listen", "0.0.0.0:9093"],
            ["--brokers", "0.0.0.0:19092-19093"],
        ] {
            let next_to_a_name =
                Gmq::try_parse_from(["gmq", "start", "checkout-test"].iter().chain(&describing)).unwrap_err();
            assert_eq!(
                next_to_a_name.kind(),
                ErrorKind::MissingRequiredArgument,
                "{describing:?}"
            );
        }
    }

    #[test]
    fn a_flag_may_say_where_a_saved_environment_is_reached() {
        let flags = start(&[
            "checkout-test",
            "--advertise",
            "gaslight.local",
            "--advertised-listeners",
            "-",
        ]);

        assert_eq!(
            flags.environment.reached.advertise,
            Some("gaslight.local".parse().unwrap())
        );
        assert_eq!(
            flags.environment.reached.given(),
            ["--advertise", "--advertised-listeners"]
        );
    }

    #[test]
    fn a_run_names_one_environment_and_needs_its_scenario() {
        let gmq = Gmq::try_parse_from(["gmq", "run", "checkout-test", "--scenario", "flaky-orders"]).unwrap();
        let Command::Run(flags) = gmq.command else {
            panic!("gmq run runs");
        };
        assert_eq!(
            flags.start(),
            Start::Saved {
                names: vec!["checkout-test".parse().unwrap()]
            }
        );
        assert_eq!(flags.scenario, "flaky-orders");

        let without = Gmq::try_parse_from(["gmq", "run", "checkout-test"]).unwrap_err();
        assert_eq!(without.kind(), ErrorKind::MissingRequiredArgument);
        let two = Gmq::try_parse_from([
            "gmq",
            "run",
            "checkout-test",
            "orders-sim",
            "--scenario",
            "flaky-orders",
        ]);
        assert!(two.is_err());
    }

    #[test]
    fn a_workspace_is_the_directory_of_the_command_when_the_start_names_something_of_one() {
        let here = Path::new("/srv/gaslight");
        let flags = start(&["--upstream", CLUSTER]);
        assert_eq!(flags.process.workspace.directory(false, here), None);
        assert_eq!(flags.process.workspace.directory(true, here), Some(here.to_path_buf()));

        let flags = start(&["--workspace", "ci"]);
        assert_eq!(
            flags.process.workspace.directory(false, here),
            Some(PathBuf::from("ci"))
        );
    }

    #[test]
    fn a_read_only_workspace_names_its_directory() {
        let without = Gmq::try_parse_from(["gmq", "start", "--upstream", CLUSTER, "--read-only"]);
        assert!(without.is_err());

        let flags = start(&["--upstream", CLUSTER, "--workspace", "gaslight", "--read-only"]);
        assert!(flags.process.workspace.read_only);

        // A read-only workspace writes nothing, so nothing waits for a save either.
        let both = Gmq::try_parse_from([
            "gmq",
            "start",
            "--workspace",
            "gaslight",
            "--read-only",
            "--write-back",
            "on-save",
        ]);
        assert!(both.is_err());
    }

    #[test]
    fn a_process_without_a_control_plane_names_no_address_for_it() {
        let both = Gmq::try_parse_from([
            "gmq",
            "start",
            "--upstream",
            CLUSTER,
            "--no-control",
            "--control-listen",
            "127.0.0.1:7093",
        ]);
        assert!(both.is_err());
    }

    #[test]
    fn a_health_check_asks_the_control_plane_that_the_flags_name() {
        let gmq = Gmq::try_parse_from(["gmq", "health", "--control", "http://127.0.0.1:7093"]).unwrap();

        let Command::Health(flags) = gmq.command else {
            panic!("gmq health is the health check");
        };
        assert_eq!(flags.address(), "http://127.0.0.1:7093".parse().unwrap());
    }

    #[test]
    fn a_reload_asks_the_control_plane_where_a_process_listens_by_default() {
        let gmq = Gmq::try_parse_from(["gmq", "reload"]).unwrap();

        let Command::Reload(flags) = gmq.command else {
            panic!("gmq reload is the reload");
        };
        assert!(!flags.discard_unsaved);
        assert_eq!(
            flags.control.address(),
            ControlServerConfiguration::default().listen.into()
        );
    }
}
