//! `gmq start` and `gmq run` of the saved environments of a workspace, in front of a real cluster.
//!
//! The cluster is the one of `gaslightmq_test_kafka`, so the tests need Docker.
//! Each test writes a workspace of its own, whose environment stands in front of the cluster, and reads what `gmq`
//! prints.

use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use gaslightmq_kafka_client_api::ClientError;
use gaslightmq_kafka_client_native::{KafkaProducer, ProducerConfiguration};
use gaslightmq_test_kafka::KafkaCluster;
use gaslightmq_wire::{Partition, Record, ResponseError};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

/// The saved environment of the tests: a proxy in front of the cluster, on free ports.
const ORDERS_PROXY: &str = "orders-proxy";

/// The rule of the scenario: the cluster writes the record, and the client is told that the Produce timed out.
const LOSE_ACKNOWLEDGEMENTS: &str = "\
- name: lose-order-acknowledgements
  selector:
    api: Produce
  action:
    lie: refusal
    error: REQUEST_TIMED_OUT
    stage: after
";

/// A Sequence of one step, which ends once its rule fired once.
const LOST_ORDERS: &str = "\
name: lost-orders
mode: sequence
seed: 7
steps:
  - name: lose-one
    arm: [lose-order-acknowledgements]
    until: { firings: 1, rule: lose-order-acknowledgements }
";

/// How long `gmq run` takes at most to end once its scenario ended.
const ENDS_WITHIN: Duration = Duration::from_secs(30);

/// Writes a workspace whose one environment, `orders-proxy`, stands in front of the cluster of `bootstrap`, with
/// `gaslight.yaml` as `settings` say.
fn workspace(bootstrap: &str, settings: &str) -> anyhow::Result<tempfile::TempDir> {
    let workspace = tempfile::tempdir()?;
    let directory = workspace.path();
    std::fs::write(directory.join("gaslight.yaml"), settings)?;
    std::fs::create_dir(directory.join("environments"))?;
    std::fs::write(
        directory.join("environments/orders-proxy.yaml"),
        format!(
            "name: {ORDERS_PROXY}\n\
             proxy:\n  upstream:\n    bootstrap: {bootstrap}\n  \
             listen:\n    bootstrap: 127.0.0.1:0\n    brokers: 127.0.0.1:0\n    advertise: 127.0.0.1\n"
        ),
    )?;
    std::fs::create_dir(directory.join("rules"))?;
    std::fs::write(directory.join("rules/orders.yaml"), LOSE_ACKNOWLEDGEMENTS)?;
    std::fs::create_dir(directory.join("scenarios"))?;
    std::fs::write(directory.join("scenarios/lost-orders.yaml"), LOST_ORDERS)?;
    Ok(workspace)
}

/// Every line that `gmq` printed up to `ready`, which it prints last.
///
/// # Errors
///
/// What `gmq` wrote on its standard error, when it ended before it was ready.
async fn until_ready(
    gmq: &mut tokio::process::Child,
    lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
) -> anyhow::Result<Vec<String>> {
    let mut printed = Vec::new();
    while let Some(line) = lines.next_line().await? {
        let ready = line.starts_with("ready");
        printed.push(line);
        if ready {
            return Ok(printed);
        }
    }
    let mut why = String::new();
    if let Some(mut stderr) = gmq.stderr.take() {
        tokio::io::AsyncReadExt::read_to_string(&mut stderr, &mut why).await?;
    }
    anyhow::bail!("gmq ended before it was ready, after {printed:?}: {why}")
}

#[tokio::test]
async fn a_start_without_names_starts_the_environments_of_gaslight_yaml_in_the_directory_it_runs_in()
-> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let workspace = workspace(
        &cluster.bootstrap_servers(),
        "environments: [orders-proxy]\ncontrol:\n  listen: 127.0.0.1:0\n",
    )?;

    // No flag names the workspace, the environment or where the control plane listens.
    let mut gmq = Command::new(GMQ)
        .arg("start")
        .current_dir(workspace.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;

    assert!(
        printed.contains(&format!(
            "environment {ORDERS_PROXY:?} in front of {}",
            cluster.bootstrap_servers()
        )),
        "{printed:?}"
    );
    let control = printed
        .iter()
        .find_map(|line| line.strip_prefix("control plane and UI on "))
        .context("gmq printed its control plane")?;
    // The control plane listens on a free port, as `control.listen` of `gaslight.yaml` says.
    assert_ne!(control, "http://127.0.0.1:7092");
    let health = Command::new(GMQ)
        .args(["health", "--control", control])
        .output()
        .await?;
    assert!(health.status.success(), "{}", String::from_utf8_lossy(&health.stderr));
    assert_eq!(
        String::from_utf8(health.stdout)?,
        format!("environment {ORDERS_PROXY:?} runs\n")
    );
    gmq.kill().await?;
    Ok(())
}

#[tokio::test]
async fn a_run_ends_once_the_last_step_of_its_sequence_ended() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let orders = cluster.topics().create("orders.eu").await?;
    let workspace = workspace(&cluster.bootstrap_servers(), "")?;

    let mut gmq = Command::new(GMQ)
        .args(["run", ORDERS_PROXY, "--scenario", "lost-orders", "--no-control"])
        .arg("--workspace")
        .arg(workspace.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let printed = until_ready(&mut gmq, &mut lines).await?;
    assert!(
        printed.contains(&"scenario \"lost-orders\" active, at step \"lose-one\"".to_owned()),
        "{printed:?}"
    );
    let bootstrap = printed
        .iter()
        .find_map(|line| line.strip_prefix("bootstrap on "))
        .context("gmq printed where the proxy listens")?
        .parse::<SocketAddr>()?;

    // The one Produce of the client takes the one firing of the step, and the scenario ends with it.
    let mut producer = ProducerConfiguration::new(bootstrap);
    producer.retries = 0;
    let written = KafkaProducer::new(producer)
        .send(orders.name().as_str(), Partition::new(0), &[Record::new("placed")])
        .await;
    let ended = tokio::time::timeout(ENDS_WITHIN, gmq.wait()).await??;

    assert_eq!(
        written,
        Err(ClientError::Refused {
            error: ResponseError::RequestTimedOut
        })
    );
    assert!(ended.success());
    let mut after = Vec::new();
    while let Some(line) = lines.next_line().await? {
        after.push(line);
    }
    assert_eq!(after, ["scenario \"lost-orders\" ended"]);
    Ok(())
}
