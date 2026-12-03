//! The live rules of `gmq start` outlive the process in the scratch file of a workspace that it may write, and only
//! there.
//!
//! The cluster is the one of `gaslightmq_test_kafka`, so the tests need Docker.
//! Each test reads what `gmq start --upstream` prints, makes a live rule through the control plane, and stops the
//! environment, which waits until the scratch holds every change.

use std::process::Stdio;

use anyhow::Context;
use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::kernel::ApiKey;
use gaslightmq_control_api::lie::LieDefinition;
use gaslightmq_control_api::prelude::*;
use gaslightmq_control_api::rule::{Rule, RuleState};
use gaslightmq_control_api::selector::{Condition, Conditions};
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration, ControlPlaneAddress};
use gaslightmq_test_kafka::KafkaCluster;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

/// The environment of `gmq start --upstream`, which no file describes.
const PROXY: &str = "proxy";

/// The scratch file of that environment, below the directory of the workspace.
const SCRATCH_FILE: &str = ".gaslight/scratch/proxy.yaml";

/// "Answer no Fetch", as a pad makes it.
fn quiet_fetch() -> anyhow::Result<Rule> {
    Ok(Rule::new(
        "quiet-fetch".parse()?,
        Conditions::from(Condition::is(ApiKey::FETCH)),
        LieDefinition::Silence,
    ))
}

#[tokio::test]
async fn a_live_rule_comes_back_disarmed_when_gmq_starts_again_on_the_workspace() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let workspace = tempfile::tempdir()?;
    let proxy: EnvironmentName = PROXY.parse()?;
    let quiet = quiet_fetch()?;
    let mut gmq = Command::new(GMQ)
        .args(["start", "--upstream", &cluster.bootstrap_servers()])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .arg("--workspace")
        .arg(workspace.path())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let mut control = None;
    while let Some(line) = lines.next_line().await? {
        if let Some(address) = line.strip_prefix("control plane and UI on ") {
            control = Some(address.parse::<ControlPlaneAddress>()?);
        }
        if line.starts_with("ready") {
            break;
        }
    }
    let mut configuration = ControlClientConfiguration::new(control.context("gmq printed its control plane")?);
    configuration.surface = RequestSurface::Test;
    let control = ControlClient::new(configuration);

    // A pad makes a live rule, armed. Then the environment stops, and the process dies.
    control
        .send(CreateLiveRule {
            environment: proxy.clone(),
            rule: quiet.clone(),
            armed: true,
        })
        .await??;
    control
        .send(StopEnvironment {
            environment: proxy.clone(),
        })
        .await??;
    gmq.kill().await?;

    // The scratch file holds the definition, and not that it was armed.
    let scratch = std::fs::read_to_string(workspace.path().join(SCRATCH_FILE))?;
    assert_eq!(
        scratch,
        "- name: quiet-fetch\n  selector:\n    api: Fetch\n  action:\n    lie: silence\n"
    );

    // `gmq` starts again on the workspace: the live rule is there, disarmed.
    let mut again = Command::new(GMQ)
        .args(["start", "--upstream", &cluster.bootstrap_servers()])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .arg("--workspace")
        .arg(workspace.path())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(again.stdout.take().context("the output of gmq")?).lines();
    let mut control = None;
    while let Some(line) = lines.next_line().await? {
        if let Some(address) = line.strip_prefix("control plane and UI on ") {
            control = Some(address.parse::<ControlPlaneAddress>()?);
        }
        if line.starts_with("ready") {
            break;
        }
    }
    let mut configuration = ControlClientConfiguration::new(control.context("gmq printed its control plane")?);
    configuration.surface = RequestSurface::Test;
    let control = ControlClient::new(configuration);

    let rules = control.send(ListEnvironmentRules { environment: proxy }).await??;

    let rules: Vec<(Rule, bool, RuleState)> = rules
        .into_iter()
        .map(|status| (status.rule, status.live, status.state))
        .collect();
    assert_eq!(rules, [(quiet, true, RuleState::Disarmed)]);
    again.kill().await?;
    Ok(())
}

#[tokio::test]
async fn a_read_only_workspace_and_a_start_without_one_write_no_scratch_file() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let proxy: EnvironmentName = PROXY.parse()?;
    let read_only = tempfile::tempdir()?;
    let here = tempfile::tempdir()?;

    // One process holds a read-only workspace, and the other runs in a directory and names no workspace.
    let mut on_read_only = Command::new(GMQ)
        .args(["start", "--upstream", &cluster.bootstrap_servers()])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .arg("--workspace")
        .arg(read_only.path())
        .arg("--read-only")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(on_read_only.stdout.take().context("the output of gmq")?).lines();
    let mut control = None;
    while let Some(line) = lines.next_line().await? {
        if let Some(address) = line.strip_prefix("control plane and UI on ") {
            control = Some(address.parse::<ControlPlaneAddress>()?);
        }
        if line.starts_with("ready") {
            break;
        }
    }
    let mut configuration = ControlClientConfiguration::new(control.context("gmq printed its control plane")?);
    configuration.surface = RequestSurface::Test;
    let read_only_control = ControlClient::new(configuration);

    let mut without = Command::new(GMQ)
        .args(["start", "--upstream", &cluster.bootstrap_servers()])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", "127.0.0.1", "--control-listen", "127.0.0.1:0"])
        .current_dir(here.path())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(without.stdout.take().context("the output of gmq")?).lines();
    let mut control = None;
    while let Some(line) = lines.next_line().await? {
        if let Some(address) = line.strip_prefix("control plane and UI on ") {
            control = Some(address.parse::<ControlPlaneAddress>()?);
        }
        if line.starts_with("ready") {
            break;
        }
    }
    let mut configuration = ControlClientConfiguration::new(control.context("gmq printed its control plane")?);
    configuration.surface = RequestSurface::Test;
    let without_control = ControlClient::new(configuration);

    // Both make a live rule, and stop the environment.
    for control in [&read_only_control, &without_control] {
        control
            .send(CreateLiveRule {
                environment: proxy.clone(),
                rule: quiet_fetch()?,
                armed: false,
            })
            .await??;
        control
            .send(StopEnvironment {
                environment: proxy.clone(),
            })
            .await??;
    }
    on_read_only.kill().await?;
    without.kill().await?;

    assert!(!read_only.path().join(".gaslight").exists());
    assert_eq!(std::fs::read_dir(here.path())?.count(), 0);
    Ok(())
}
