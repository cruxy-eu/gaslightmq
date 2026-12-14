//! Example 11: the fake cluster of a complete setup, as its Compose file and its CI file start it.
//!
//! This example hands its reader two files to run with tools of the machine, and no line for a client, so its
//! tests run those files, and say here what stands for which line of the README.
//!
//! - **"Run it with Docker Compose": `docker compose up`.** The test brings the Compose file up with
//!   `testcontainers`, which runs `docker compose --project-name <a name of its own> up -d --wait`: detached and
//!   waiting, so the test goes on once the fake cluster is healthy, and in a project of its own, so tests run side
//!   by side. The README tells its reader to give `order-consumer` an image first: `order-consumer.compose.yaml`
//!   next to this file is that image, and it takes the published ports away, which the application does not use.
//! - **"Run a scenario in CI": `ci/github-actions.yaml`.** The test runs the script of the step that starts the
//!   fake cluster, as the file writes it. That step names its container `gaslightmq` and publishes the ports of the
//!   fake cluster on its runner, because the tests of a runner connect to `localhost`: the test needs that name and
//!   those ports free on its machine, and the step says so when they are not. The test removes the container that
//!   the step started, by the ID that the step printed, and nothing else.
//! - **"Run it on Kubernetes"** starts `staging-proxy`, the proxy in front of a real cluster, which waits for TLS
//!   and SASL.
//!
//! Both tests run the image `ghcr.io/cruxy-eu/gaslightmq:latest`, which the files name and `just image` builds.

use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::Context;
use gaslightmq_control_api::CheckHealth;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration, ControlPlaneAddress};
use gaslightmq_kafka_client_native::{
    BootstrapServers, ConsumerConfiguration, KafkaConsumer, KafkaProducer, ProducerConfiguration,
};
use gaslightmq_test_clients::{ContainerImage, WorkflowStep};
use gaslightmq_wire::{Offset, Partition, Record};
use serde_json::Value;
use testcontainers::compose::DockerCompose;
use tokio::io::AsyncBufReadExt;

/// The directory of the example, and the root of the repository, which the step of the CI file runs in.
const COMPLETE_ORDERS_SETUP: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/11-complete-orders-setup");
const REPOSITORY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// The Compose file of the example, and the file of the test that gives its application an image.
const COMPOSE_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/11-complete-orders-setup/docker-compose.yaml"
);
const APPLICATION_OF_THE_TEST: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/examples/order-consumer.compose.yaml"
);

/// The service of the application in the Compose file, the variable that the file of the test reads its image
/// from, and what the application prints once it read everything.
const ORDER_CONSUMER: &str = "order-consumer";
const ORDER_CONSUMER_IMAGE: &str = "ORDER_CONSUMER_IMAGE";
const READ_EVERYTHING: &str = "the application read everything";

/// The CI file of the example, and the step of it that starts the fake cluster.
const CI_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/11-complete-orders-setup/ci/github-actions.yaml"
);
const START_OF_THE_FAKE_CLUSTER: &str = "Start the fake cluster and activate the scenario";

/// Where the CI file tells the tests of the runner to connect, its `KAFKA_BOOTSTRAP_SERVERS`, and where the README
/// says the UI and the control plane are.
const KAFKA_ON_THE_RUNNER: &str = "localhost:9092";
const CONTROL_PLANE_ON_THE_RUNNER: &str = "http://localhost:7092";

/// The environment of the fake cluster, and the scenario that the step of the CI file activates.
const ORDERS_SIM: &str = "orders-sim";
const LEADER_CHURN: &str = "consumer-survives-leader-churn";

/// The file of the payments, below the directory of the example: a record on each line, with its value under
/// `value`. And the topic that holds what an application produces.
const PAYMENTS_FILE: &str = "gaslight/data/payments.jsonl";
const VALUE: &str = "value";
const AUDIT_LOG: &str = "audit.log";

/// The orders that the application of the test reads: `-c 3` of its line.
const ORDERS_READ: usize = 3;

/// The record that the tests of the runner write to the audit log: its key, its value, and when it was written, in
/// milliseconds since 1970.
const AUDIT_KEY: &str = "order-17";
const AUDITED: &str = "refund approved";
const AUDITED_AT: i64 = 1_700_000_000_000;

/// How long the application gets to read everything, how long the fake cluster of the CI file gets until its
/// control plane says that it runs, and how long the test waits between two questions.
const READS_WITHIN: Duration = Duration::from_secs(120);
const STARTS_WITHIN: Duration = Duration::from_secs(60);
const ASKS_AGAIN_AFTER: Duration = Duration::from_millis(250);

#[tokio::test]
async fn the_compose_file_starts_the_fake_cluster_and_an_application_of_its_network_reads_from_it() -> anyhow::Result<()>
{
    let mut setup = DockerCompose::with_local_client(&[COMPOSE_FILE, APPLICATION_OF_THE_TEST])
        .with_env(ORDER_CONSUMER_IMAGE, ContainerImage::kcat().to_string());

    setup.up().await?;
    let application = setup
        .service(ORDER_CONSUMER)
        .context("the Compose file has the service of the application")?;
    let mut output = application.stdout(true).lines();
    let reading = async {
        let mut read = Vec::new();
        while let Ok(Some(line)) = output.next_line().await {
            if line == READ_EVERYTHING {
                return Some(read);
            }
            read.push(line);
        }
        None
    };
    let Ok(Some(read)) = tokio::time::timeout(READS_WITHIN, reading).await else {
        // What the application logged says why it did not read everything.
        let logged = application.stderr_to_vec().await?;
        anyhow::bail!(
            "the application did not read everything: {}",
            String::from_utf8_lossy(&logged)
        );
    };

    // The proxy names its brokers as the environment file advertises them, so the application reads every
    // partition: exactly the payments of the file, in whatever order the partitions come.
    let file = std::fs::read_to_string(format!("{COMPLETE_ORDERS_SETUP}/{PAYMENTS_FILE}"))?;
    let mut in_the_file = BTreeSet::new();
    for line in file.lines() {
        in_the_file.insert(serde_json::from_str::<Value>(line)?[VALUE].to_string());
    }
    anyhow::ensure!(read.len() == in_the_file.len() + ORDERS_READ, "{read:?}");
    let (payments, orders) = read.split_at(in_the_file.len());
    let mut printed = BTreeSet::new();
    for line in payments {
        printed.insert(serde_json::from_str::<Value>(line)?.to_string());
    }
    assert_eq!(printed, in_the_file);
    // The registry of the environment serves the schema of the orders, which the application decodes them with.
    for line in orders {
        let order: Value = serde_json::from_str(line)?;
        assert!(order.is_object(), "{line}");
    }
    setup.down().await?;
    Ok(())
}

#[tokio::test]
async fn the_step_of_the_ci_file_starts_the_fake_cluster_for_the_tests_of_the_runner() -> anyhow::Result<()> {
    let step = WorkflowStep::read(CI_FILE, START_OF_THE_FAKE_CLUSTER).await?;

    // The step, as the runner of the CI file runs it: its script, from the root of the repository.
    let fake_cluster = step.start_in(REPOSITORY).await?;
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
        anyhow::bail!(
            "the fake cluster of the CI file does not run: {}",
            fake_cluster.log().await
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
    fake_cluster.remove().await;
    Ok(())
}
