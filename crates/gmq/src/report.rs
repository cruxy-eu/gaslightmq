//! What `gmq` prints for whoever runs it: where a process listens once it runs, and what a reload changed.
//!
//! Each line says one thing, so a script or a test reads the line it wants by how it starts.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;

use gaslightmq_control_api::field::Endpoint;
use gaslightmq_control_api::journal::RecordingId;
use gaslightmq_control_api::scenario::{ScenarioName, ScenarioPosition};
use gaslightmq_control_api::{Health, Reloaded};
use gaslightmq_environment::EnvironmentName;
use gaslightmq_host::RunId;
use gaslightmq_workspace_fs::Access;

use crate::cli::Behind;

/// The files that a process holds its definitions and its recordings in, or memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Holding {
    /// The files of the workspace in `directory`, and the recordings in `recordings`.
    Files {
        directory: PathBuf,
        access: Access,
        recordings: PathBuf,
    },
    /// Memory: nothing is written to disk, a recording neither.
    Memory,
}

/// A process of `gmq start` that runs: its run, its workspace, each environment with what stands behind its proxy
/// and where it listens, and where its control plane does. It writes one line for each, and `ready` last.
///
/// ```text
/// run 4be0643f1d98573b97cdca98a65347dd
/// workspace gaslight, each change written back
/// recordings in gaslight/recordings
/// environment "staging-proxy" in front of kafka-1.staging:9092
/// bootstrap on 0.0.0.0:9092
/// broker 1 on 0.0.0.0:19092
/// scenario "flaky-orders" active, at step "slow-acks"
/// recording staging-proxy.2026-12-03T10-00-00.000Z
/// environment "orders-sim" in front of a broker of the world "orders-world"
/// bootstrap on 0.0.0.0:29092
/// broker 1 on 0.0.0.0:29093
/// schema registry on http://0.0.0.0:8081
/// control plane and UI on http://127.0.0.1:7092
/// ready: Ctrl-C stops it
/// ```
///
/// An environment whose broker names no world stands `in front of a broker of the empty World`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Running {
    pub(crate) run: RunId,
    pub(crate) holding: Holding,
    /// Every environment of the start, in its order.
    pub(crate) environments: Vec<RunningEnvironment>,
    /// Where the control plane listens, or `None` for a process without one.
    pub(crate) control: Option<SocketAddr>,
}

/// One environment of a process that runs: what stands behind its proxy, where it listens, its scenario and its
/// recording.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunningEnvironment {
    pub(crate) name: EnvironmentName,
    /// What stands behind the proxy: the real cluster, or the broker with the world that it started from.
    pub(crate) behind: Behind,
    /// Every endpoint of the proxy that accepts connections, with its address: the bootstrap endpoint, and one for
    /// each broker of the cluster, or each node of the World.
    pub(crate) endpoints: Vec<(Endpoint, SocketAddr)>,
    /// Where the built-in schema registry listens, or `None` for an environment without one.
    pub(crate) schema_registry: Option<SocketAddr>,
    /// The scenario that the start activated, and where it stands.
    pub(crate) scenario: Option<ScenarioPosition>,
    /// The recording that the start started.
    pub(crate) recording: Option<RecordingId>,
}

impl fmt::Display for Running {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "run {}", self.run)?;
        match &self.holding {
            Holding::Files {
                directory,
                access,
                recordings,
            } => {
                let access = match access {
                    Access::ReadWrite => "each change written back",
                    Access::WriteOnSave => "written back on save",
                    Access::ReadOnly => "read-only",
                };
                writeln!(f, "workspace {}, {access}", directory.display())?;
                writeln!(f, "recordings in {}", recordings.display())?;
            }
            Holding::Memory => writeln!(f, "no workspace: every definition and every recording lives in memory")?,
        }
        for environment in &self.environments {
            writeln!(
                f,
                "environment {:?} in front of {}",
                environment.name.as_str(),
                InFrontOf(&environment.behind)
            )?;
            for (endpoint, address) in &environment.endpoints {
                writeln!(f, "{endpoint} on {address}")?;
            }
            if let Some(address) = &environment.schema_registry {
                writeln!(f, "schema registry on http://{address}")?;
            }
            if let Some(scenario) = &environment.scenario {
                writeln!(f, "{}", Step(scenario))?;
            }
            if let Some(recording) = &environment.recording {
                writeln!(f, "recording {recording}")?;
            }
        }
        match self.control {
            Some(address) => writeln!(f, "control plane and UI on http://{address}")?,
            None => writeln!(f, "no control plane")?,
        }
        write!(f, "ready: Ctrl-C stops it")
    }
}

/// What a proxy stands in front of: the bootstrap server of a real cluster, or a broker with its world.
///
/// ```text
/// kafka-1.staging:9092
/// a broker of the world "orders-world"
/// a broker of the empty World
/// ```
struct InFrontOf<'a>(&'a Behind);

impl fmt::Display for InFrontOf<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Behind::Cluster { bootstrap } => write!(f, "{bootstrap}"),
            Behind::Broker { world: Some(world) } => write!(f, "a broker of the world {:?}", world.as_str()),
            Behind::Broker { world: None } => write!(f, "a broker of the empty World"),
        }
    }
}

/// Where a scenario stands: the step that runs, when it has one.
///
/// ```text
/// scenario "flaky-orders" active, at step "slow-acks"
/// scenario "background-noise" active
/// ```
pub(crate) struct Step<'a>(pub(crate) &'a ScenarioPosition);

impl fmt::Display for Step<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ScenarioPosition { scenario, step } = self.0;
        write!(f, "scenario {:?} active", scenario.as_str())?;
        match step {
            Some(step) => write!(f, ", at step {:?}", step.as_str()),
            None => Ok(()),
        }
    }
}

/// The end of the scenario of `gmq run`: a Sequence that ran its last step.
///
/// ```text
/// scenario "flaky-orders" ended
/// ```
pub(crate) struct Ended<'a>(pub(crate) &'a ScenarioName);

impl fmt::Display for Ended<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scenario {:?} ended", self.0.as_str())
    }
}

/// What a reload took in: a line for each definition that it changed, and its revision last.
///
/// ```text
/// rule "order-acknowledgements-get-lost" changed
/// reloaded at revision 12
/// ```
pub(crate) struct ReloadReport<'a>(pub(crate) &'a Reloaded);

impl fmt::Display for ReloadReport<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Reloaded { revision, changes } = self.0;
        for change in changes {
            writeln!(f, "{change}")?;
        }
        if changes.is_empty() {
            write!(f, "nothing changed, at revision {revision}")
        } else {
            write!(f, "reloaded at revision {revision}")
        }
    }
}

/// The environments that a process was started with: a line for each, which says whether it runs.
///
/// ```text
/// environment "proxy" runs
/// environment "orders-sim" does not run
/// ```
pub(crate) struct HealthReport<'a>(pub(crate) &'a Health);

impl fmt::Display for HealthReport<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Health { environments } = self.0;
        if environments.is_empty() {
            return write!(f, "the process started with no environment");
        }
        for (position, environment) in environments.iter().enumerate() {
            let separator = if position == 0 { "" } else { "\n" };
            let runs = if environment.running { "runs" } else { "does not run" };
            write!(
                f,
                "{separator}environment {:?} {runs}",
                environment.environment.as_str()
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_control_api::kernel::BrokerId;
    use gaslightmq_control_api::{DefinitionChange, EnvironmentHealth, Revision};

    use super::*;

    #[test]
    fn a_running_proxy_says_where_it_listens_and_that_it_is_ready_last() {
        let running = Running {
            run: RunId::from_random_bits(0x4be0_643f_1d98_573b_97cd_ca98_a653_47dd),
            holding: Holding::Files {
                directory: "gaslight".into(),
                access: Access::ReadOnly,
                recordings: "gaslight/recordings".into(),
            },
            environments: vec![RunningEnvironment {
                name: "proxy".parse().unwrap(),
                behind: Behind::Cluster {
                    bootstrap: "kafka-1.staging:9092".parse().unwrap(),
                },
                endpoints: vec![
                    (Endpoint::Bootstrap, "0.0.0.0:9092".parse().unwrap()),
                    (Endpoint::Broker(BrokerId::from(1)), "0.0.0.0:19092".parse().unwrap()),
                ],
                schema_registry: None,
                scenario: None,
                recording: None,
            }],
            control: Some("127.0.0.1:7092".parse().unwrap()),
        };

        assert_eq!(
            running.to_string(),
            "run 4be0643f1d98573b97cdca98a65347dd\n\
             workspace gaslight, read-only\n\
             recordings in gaslight/recordings\n\
             environment \"proxy\" in front of kafka-1.staging:9092\n\
             bootstrap on 0.0.0.0:9092\n\
             broker 1 on 0.0.0.0:19092\n\
             control plane and UI on http://127.0.0.1:7092\n\
             ready: Ctrl-C stops it"
        );
    }

    #[test]
    fn an_environment_with_a_broker_says_its_world_every_node_and_its_registry() {
        let broker = |id: u16, address: &str| (Endpoint::Broker(BrokerId::from(id)), address.parse().unwrap());
        let orders = RunningEnvironment {
            name: "orders-sim".parse().unwrap(),
            behind: Behind::Broker {
                world: Some("orders-world".parse().unwrap()),
            },
            endpoints: vec![
                (Endpoint::Bootstrap, "0.0.0.0:29092".parse().unwrap()),
                broker(1, "0.0.0.0:29093"),
                broker(2, "0.0.0.0:29094"),
            ],
            schema_registry: Some("0.0.0.0:8081".parse().unwrap()),
            scenario: None,
            recording: None,
        };
        let empty = RunningEnvironment {
            name: "broker".parse().unwrap(),
            behind: Behind::Broker { world: None },
            endpoints: vec![
                (Endpoint::Bootstrap, "0.0.0.0:9092".parse().unwrap()),
                broker(1, "0.0.0.0:19092"),
            ],
            schema_registry: None,
            scenario: None,
            recording: None,
        };
        let running = Running {
            run: RunId::from_random_bits(1),
            holding: Holding::Memory,
            environments: vec![orders, empty],
            control: None,
        };

        let lines: Vec<String> = running.to_string().lines().map(str::to_owned).collect();
        assert_eq!(
            lines[2..10],
            [
                "environment \"orders-sim\" in front of a broker of the world \"orders-world\"",
                "bootstrap on 0.0.0.0:29092",
                "broker 1 on 0.0.0.0:29093",
                "broker 2 on 0.0.0.0:29094",
                "schema registry on http://0.0.0.0:8081",
                "environment \"broker\" in front of a broker of the empty World",
                "bootstrap on 0.0.0.0:9092",
                "broker 1 on 0.0.0.0:19092",
            ]
        );
    }

    #[test]
    fn a_proxy_without_files_or_control_plane_says_so() {
        let running = Running {
            run: RunId::from_random_bits(1),
            holding: Holding::Memory,
            environments: vec![RunningEnvironment {
                name: "proxy".parse().unwrap(),
                behind: Behind::Cluster {
                    bootstrap: "kafka:9092".parse().unwrap(),
                },
                endpoints: Vec::new(),
                schema_registry: None,
                scenario: None,
                recording: None,
            }],
            control: None,
        };

        let lines: Vec<String> = running.to_string().lines().map(str::to_owned).collect();
        assert_eq!(
            lines[1],
            "no workspace: every definition and every recording lives in memory"
        );
        assert_eq!(lines[3], "no control plane");
    }

    #[test]
    fn each_environment_says_where_it_listens_with_its_scenario_and_its_recording() {
        let environment = |name: &str, bootstrap: &str| RunningEnvironment {
            name: name.parse().unwrap(),
            behind: Behind::Cluster {
                bootstrap: "kafka:9092".parse().unwrap(),
            },
            endpoints: vec![(Endpoint::Bootstrap, bootstrap.parse().unwrap())],
            schema_registry: None,
            scenario: None,
            recording: None,
        };
        let staging = RunningEnvironment {
            scenario: Some(ScenarioPosition {
                scenario: "flaky-orders".parse().unwrap(),
                step: Some("slow-acks".parse().unwrap()),
            }),
            recording: Some("staging-proxy.2026-12-03T10-00-00.000Z".parse().unwrap()),
            ..environment("staging-proxy", "0.0.0.0:9092")
        };
        let running = Running {
            run: RunId::from_random_bits(1),
            holding: Holding::Memory,
            environments: vec![staging, environment("orders-proxy", "0.0.0.0:9093")],
            control: None,
        };

        let lines: Vec<String> = running.to_string().lines().map(str::to_owned).collect();
        assert_eq!(
            lines[2..7],
            [
                "environment \"staging-proxy\" in front of kafka:9092",
                "bootstrap on 0.0.0.0:9092",
                "scenario \"flaky-orders\" active, at step \"slow-acks\"",
                "recording staging-proxy.2026-12-03T10-00-00.000Z",
                "environment \"orders-proxy\" in front of kafka:9092",
            ]
        );
    }

    #[test]
    fn a_scenario_says_where_it_stands_and_that_it_ended() {
        let after_the_last = ScenarioPosition {
            scenario: "flaky-orders".parse().unwrap(),
            step: None,
        };

        assert_eq!(Step(&after_the_last).to_string(), "scenario \"flaky-orders\" active");
        assert_eq!(
            Ended(&after_the_last.scenario).to_string(),
            "scenario \"flaky-orders\" ended"
        );
    }

    #[test]
    fn a_reload_names_each_change_and_its_revision() {
        let reloaded = Reloaded {
            revision: Revision::new(12),
            changes: vec![DefinitionChange::Updated(
                "order-acknowledgements-get-lost"
                    .parse::<gaslightmq_control_api::rule::RuleName>()
                    .unwrap()
                    .into(),
            )],
        };

        assert_eq!(
            ReloadReport(&reloaded).to_string(),
            "rule \"order-acknowledgements-get-lost\" changed\nreloaded at revision 12"
        );
    }

    #[test]
    fn a_health_check_says_of_each_environment_whether_it_runs() {
        let health = Health {
            environments: vec![
                EnvironmentHealth {
                    environment: "proxy".parse().unwrap(),
                    running: true,
                },
                EnvironmentHealth {
                    environment: "orders-sim".parse().unwrap(),
                    running: false,
                },
            ],
        };

        assert_eq!(
            HealthReport(&health).to_string(),
            "environment \"proxy\" runs\nenvironment \"orders-sim\" does not run"
        );
        assert_eq!(
            HealthReport(&Health::default()).to_string(),
            "the process started with no environment"
        );
    }

    #[test]
    fn a_reload_that_changed_nothing_says_so() {
        let reloaded = Reloaded {
            revision: Revision::new(3),
            changes: Vec::new(),
        };

        assert_eq!(ReloadReport(&reloaded).to_string(), "nothing changed, at revision 3");
    }
}
