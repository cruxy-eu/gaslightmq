//! Example 11: the fake cluster of a complete setup, as its Compose file and its CI file start it.
//!
//! Both files publish the ports of the fake cluster on the machine that runs them, so these two tests run on the
//! machine of the test, with the image `ghcr.io/cruxy-eu/gaslightmq:latest` that the files name and `just image`
//! builds, and one after the other. The proxy in front of a real cluster, `staging-proxy`, waits for TLS and SASL.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use gaslightmq_control_api::CheckHealth;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration, ControlPlaneAddress};
use gaslightmq_kafka_client_native::{
    BootstrapServers, ConsumerConfiguration, KafkaConsumer, KafkaProducer, ProducerConfiguration,
};
use gaslightmq_test_clients::Kcat;
use gaslightmq_wire::{Offset, Partition, Record};
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::Mutex;

/// The directory of the example, and the root of the repository, which the step of the CI file runs in.
const COMPLETE_ORDERS_SETUP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/11-complete-orders-setup");
const REPOSITORY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// The CI file of the example, and the step of it that starts the fake cluster.
const CI_FILE: &str = "ci/github-actions.yaml";
const START_OF_THE_FAKE_CLUSTER: &str = "Start the fake cluster and activate the scenario";

/// The container that the step of the CI file starts, by the name that the step gives it.
const CONTAINER_OF_THE_STEP: &str = "gaslightmq";

/// What the name of the Compose project of a test starts with, the service of the fake cluster in the Compose file,
/// and what Compose calls the network of a project after the name of the project.
const PROJECT: &str = "complete-orders-setup";
const GASLIGHTMQ: &str = "gaslightmq";
const NETWORK_OF_A_PROJECT: &str = "_default";

/// Where the Compose file tells an application to connect: its `KAFKA_BOOTSTRAP_SERVERS` and its
/// `SCHEMA_REGISTRY_URL`.
const KAFKA_ON_THE_NETWORK: &str = "gaslightmq:9092";
const REGISTRY_ON_THE_NETWORK: &str = "http://gaslightmq:8081";

/// Where the CI file tells the tests of the runner to connect, its `KAFKA_BOOTSTRAP_SERVERS`, and where the README
/// says the UI and the control plane are.
const KAFKA_ON_THE_RUNNER: &str = "localhost:9092";
const CONTROL_PLANE_ON_THE_RUNNER: &str = "http://localhost:7092";

/// The environment of the fake cluster, and the scenario that the step of the CI file activates.
const ORDERS_SIM: &str = "orders-sim";
const LEADER_CHURN: &str = "consumer-survives-leader-churn";

/// The topics of the world that the tests read: a fixed set of payments with its file, a topic of Avro orders
/// that the broker makes up from the schema alone, and the topic that holds what an application produces.
const PAYMENTS: &str = "payments.settled";
const PAYMENTS_FILE: &str = "gaslight/data/payments.jsonl";
const ORDERS_US: &str = "orders.us";
const AUDIT_LOG: &str = "audit.log";

/// The orders that the application of a test reads.
const ORDERS_READ: usize = 3;

/// The record that the tests of the runner write to the audit log: its key, its value, and when it was written, in
/// milliseconds since 1970.
const AUDIT_KEY: &str = "order-17";
const AUDITED: &str = "refund approved";
const AUDITED_AT: i64 = 1_700_000_000_000;

/// How long the fake cluster of the CI file gets until its control plane says that it runs, and how long the test
/// waits between two questions.
const STARTS_WITHIN: Duration = Duration::from_secs(60);
const ASKS_AGAIN_AFTER: Duration = Duration::from_millis(250);

/// The ports of the machine that both files publish: the tests take them in turn.
static PORTS_OF_THE_MACHINE: Mutex<()> = Mutex::const_new(());

/// What a file of the example started on the machine of the test, which this command removes once the test ends,
/// also when it fails.
struct RemovedAtTheEnd(std::process::Command);

impl Drop for RemovedAtTheEnd {
    fn drop(&mut self) {
        let _ = self.0.stdout(Stdio::null()).stderr(Stdio::null()).status();
    }
}

/// The part of a workflow of GitHub Actions that the test reads: the steps of its jobs, with what each runs.
#[derive(Debug, Deserialize)]
struct Workflow {
    jobs: BTreeMap<String, Job>,
}

#[derive(Debug, Deserialize)]
struct Job {
    steps: Vec<Step>,
}

#[derive(Debug, Deserialize)]
struct Step {
    name: Option<String>,
    run: Option<String>,
}

#[tokio::test]
async fn the_compose_file_starts_the_fake_cluster_where_an_application_of_its_network_reaches_it() -> anyhow::Result<()>
{
    let _ports = PORTS_OF_THE_MACHINE.lock().await;
    let project = format!("{PROJECT}-{}", std::process::id());
    let mut down = std::process::Command::new("docker");
    down.args(["compose", "--project-name", &project, "down", "--volumes"])
        .current_dir(COMPLETE_ORDERS_SETUP);
    let _down = RemovedAtTheEnd(down);

    // `docker compose up gaslightmq`, as the README says, in a project of the test's own, and back once the
    // container says that it is healthy.
    let up = Command::new("docker")
        .args([
            "compose",
            "--project-name",
            &project,
            "up",
            "--detach",
            "--wait",
            GASLIGHTMQ,
        ])
        .current_dir(COMPLETE_ORDERS_SETUP)
        .output()
        .await?;
    if !up.status.success() {
        // What the fake cluster wrote says why it did not get healthy.
        let logs = Command::new("docker")
            .args(["compose", "--project-name", &project, "logs", GASLIGHTMQ])
            .current_dir(COMPLETE_ORDERS_SETUP)
            .output()
            .await?;
        anyhow::bail!(
            "{}\n{}",
            String::from_utf8_lossy(&up.stderr),
            String::from_utf8_lossy(&logs.stdout)
        );
    }
    // The application of the Compose file: a consumer on the network of the project.
    let application = Kcat::on_network(format!("{project}{NETWORK_OF_A_PROJECT}"));
    let payments = application
        .run(["-b", KAFKA_ON_THE_NETWORK, "-C", "-t", PAYMENTS, "-e"])
        .await?;
    let orders = application
        .run([
            "-b",
            KAFKA_ON_THE_NETWORK,
            "-C",
            "-t",
            ORDERS_US,
            "-c",
            &ORDERS_READ.to_string(),
            "-s",
            "value=avro",
            "-r",
            REGISTRY_ON_THE_NETWORK,
        ])
        .await?;

    // The proxy names its brokers as the environment file advertises them, so the application reads every
    // partition: the payments of the file, whatever their order across the partitions.
    let file = std::fs::read_to_string(format!("{COMPLETE_ORDERS_SETUP}/{PAYMENTS_FILE}"))?;
    assert_eq!(payments.lines().len(), file.lines().count(), "{payments:?}");
    // The registry of the environment serves the schema of the orders, which the application decodes them with.
    assert_eq!(orders.lines().len(), ORDERS_READ, "{orders:?}");
    for line in orders.lines() {
        serde_json::from_str::<Value>(line).with_context(|| format!("an order is a JSON object: {line}"))?;
    }
    Ok(())
}

#[tokio::test]
async fn the_step_of_the_ci_file_starts_the_fake_cluster_for_the_tests_of_the_runner() -> anyhow::Result<()> {
    let _ports = PORTS_OF_THE_MACHINE.lock().await;
    let workflow: Workflow =
        serde_saphyr::from_str(&std::fs::read_to_string(format!("{COMPLETE_ORDERS_SETUP}/{CI_FILE}"))?)?;
    let start = workflow
        .jobs
        .values()
        .flat_map(|job| &job.steps)
        .find(|step| step.name.as_deref() == Some(START_OF_THE_FAKE_CLUSTER))
        .and_then(|step| step.run.as_deref())
        .context("the CI file has a step that starts the fake cluster")?;
    let mut remove = std::process::Command::new("docker");
    remove.args(["rm", "--force", "--volumes", CONTAINER_OF_THE_STEP]);
    let _removed = RemovedAtTheEnd(remove);

    // The step, as the runner of the CI file runs it: its script, from the root of the repository.
    let started = Command::new("sh")
        .args(["-e", "-c", start])
        .current_dir(REPOSITORY)
        .output()
        .await?;
    anyhow::ensure!(started.status.success(), "{}", String::from_utf8_lossy(&started.stderr));
    let address: ControlPlaneAddress = CONTROL_PLANE_ON_THE_RUNNER.parse()?;
    let control = ControlClient::new(ControlClientConfiguration::new(address));
    let healthy = async {
        loop {
            if let Ok(Ok(health)) = control.send(CheckHealth {}).await {
                return health;
            }
            tokio::time::sleep(ASKS_AGAIN_AFTER).await;
        }
    };
    let Ok(health) = tokio::time::timeout(STARTS_WITHIN, healthy).await else {
        // What the fake cluster wrote says why its control plane does not answer.
        let logs = Command::new("docker")
            .args(["logs", CONTAINER_OF_THE_STEP])
            .output()
            .await?;
        anyhow::bail!(
            "the fake cluster of the CI file does not run: {}{}",
            String::from_utf8_lossy(&logs.stdout),
            String::from_utf8_lossy(&logs.stderr)
        );
    };
    let scenario = control.environment(ORDERS_SIM.parse()?).scenario_status().await?;
    // The tests of the runner: `--advertise=localhost` of the step names the brokers where the runner reaches them.
    let bootstrap: BootstrapServers = KAFKA_ON_THE_RUNNER.parse()?;
    let audited = Record::new(AUDITED).with_key(AUDIT_KEY).with_timestamp(AUDITED_AT);
    let written = KafkaProducer::new(ProducerConfiguration::new(bootstrap.clone()))
        .send(AUDIT_LOG, Partition::new(0), std::slice::from_ref(&audited))
        .await;
    let read = KafkaConsumer::new(ConsumerConfiguration::new(bootstrap))
        .fetch(AUDIT_LOG, Partition::new(0), Offset::new(0))
        .await?;

    assert!(health.is_healthy(), "{health:?}");
    let active = scenario.active.map(|position| position.scenario);
    assert_eq!(active, Some(LEADER_CHURN.parse()?));
    assert_eq!(written, Ok(Offset::new(0)));
    assert_eq!(read, [audited.with_offset(Offset::new(0))]);
    Ok(())
}
