//! Example 10: a fake cluster and a proxy in front of a real cluster, side by side in one process.

use gaslightmq_test_clients::Example;
use gaslightmq_test_kafka::{ContainerNetwork, KafkaCluster, NetworkListener, NewTopic};

/// The directory of the example.
const SEVERAL_ENVIRONMENTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/10-several-environments");

/// The bootstrap server of the real cluster, as `environments/staging.yaml` names it. The cluster of the test is
/// known under that name on the network of the reader's machine, so the example runs as its files are.
const STAGING_HOST: &str = "kafka-1.staging.internal";
const STAGING_PORT: u16 = 9092;

/// What the name of the network of the test starts with.
const STAGING_NETWORK: &str = "staging";

/// A topic that the real cluster alone holds, and how kcat lists it and the topic of the fake cluster.
const PAYMENTS: &str = "payments";
const PAYMENTS_LISTED: &str = "topic \"payments\" with 1 partitions:";
const ORDERS_LISTED: &str = "topic \"orders\" with 3 partitions:";

/// How kcat counts the brokers of each cluster: the three nodes of the world, and the one broker of the real
/// cluster.
const THREE_BROKERS: &str = "3 brokers:";
const ONE_BROKER: &str = "1 brokers:";

/// What `gmq start` prints for each of the two environments of `gaslight.yaml`.
const ENVIRONMENTS: [&str; 2] = [
    "environment \"checkout-test\" in front of a broker of the world \"orders-world\"",
    "environment \"staging\" in front of kafka-1.staging.internal:9092",
];

/// How every line of `gmq start` about an environment starts.
const ENVIRONMENT: &str = "environment ";

#[tokio::test]
async fn one_process_serves_the_fake_cluster_and_the_real_one_each_on_its_own_ports() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique(STAGING_NETWORK);
    let staging = KafkaCluster::plaintext()
        .with_network(&network, NetworkListener::new(STAGING_HOST, STAGING_PORT))
        .start()
        .await?;
    staging.topics().create(NewTopic::named(PAYMENTS)).await?;
    let example = Example::in_directory(SEVERAL_ENVIRONMENTS)
        .on_network(network.name())
        .open()
        .await?;

    let gmq = example.start("gmq start").await?;
    let fake = example.run("kcat -b localhost:29092 -L").await?;
    let real = example.run("kcat -b localhost:9092 -L").await?;

    let started = gmq.lines();
    let environments: Vec<&String> = started.iter().filter(|line| line.starts_with(ENVIRONMENT)).collect();
    assert_eq!(environments, ENVIRONMENTS);
    // A client on port 29092 talks to the fake cluster, which holds the orders of its world on three nodes.
    let listed = |printed: &[String], what: &str| printed.iter().any(|line| line.trim() == what);
    assert!(listed(fake.lines(), THREE_BROKERS), "{fake:?}");
    assert!(listed(fake.lines(), ORDERS_LISTED), "{fake:?}");
    assert!(!listed(fake.lines(), PAYMENTS_LISTED), "{fake:?}");
    // A client on port 9092 talks to the real cluster, through the proxy in front of it.
    assert!(listed(real.lines(), ONE_BROKER), "{real:?}");
    assert!(listed(real.lines(), PAYMENTS_LISTED), "{real:?}");
    assert!(!listed(real.lines(), ORDERS_LISTED), "{real:?}");
    example.ran_every_line()?;
    gmq.stop().await;
    Ok(())
}
