//! Example 08: an incident that changes the fake cluster.

use gaslightmq_clock::TimeSpan;
use gaslightmq_control_api::kernel::BrokerId;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration};
use gaslightmq_test_clients::Example;

/// The directory of the example.
const BROKER_NODE_GOES_DOWN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/08-broker-node-goes-down");

/// The environment of the example, and the selector of its rule: the fetches of the orders.
const CHECKOUT_TEST: &str = "checkout-test";
const ORDER_FETCHES: &str = "{ api: Fetch, topic: orders }";

/// The fetch that causes the incident, and the node that fails with it.
const FETCH_OF_THE_INCIDENT: u64 = 50;
const SECOND_NODE: u16 = 2;

/// How kcat lists a broker and the leader of a partition of the second node.
const SECOND_NODE_LISTED: &str = "broker 2 at ";
const LED_BY_THE_SECOND_NODE: &str = ", leader 2,";

/// How kcat lists each partition, and the partitions of the topic.
const PARTITION_LISTED: &str = "partition ";
const PARTITIONS: usize = 6;

/// How long the consumer gets to print more orders once the node is down.
const WITHIN: TimeSpan = TimeSpan::from_secs(60);

#[tokio::test]
async fn the_second_node_fails_on_the_fiftieth_fetch_and_its_partitions_get_new_leaders() -> anyhow::Result<()> {
    let example = Example::in_directory(BROKER_NODE_GOES_DOWN).open().await?;
    let gmq = example.start("gmq start checkout-test --scenario node-failure").await?;
    let control = ControlClient::new(ControlClientConfiguration::new(example.control_plane().into()));
    let checkout = control.environment(CHECKOUT_TEST.parse()?);
    let mut fetches = checkout.follow(ORDER_FETCHES).await?;

    let consumer = example.follow("kcat -b localhost:9092 -C -t orders").await?;
    fetches.wait_for(FETCH_OF_THE_INCIDENT).await?;
    let read_before = consumer.count();
    let listed = example.run("kcat -b localhost:9092 -L").await?;
    let world = checkout.world().state().await?;

    // This is no lie: the World changed, and every client sees the same new state.
    let leaders: Vec<Option<BrokerId>> = world
        .topics
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.leader)
        .collect();
    assert_eq!(leaders.len(), PARTITIONS);
    assert!(
        !leaders.contains(&None) && !leaders.contains(&Some(BrokerId::from(SECOND_NODE))),
        "{leaders:?}"
    );
    // Metadata shows the new leaders, and the node that is down is no broker of the cluster for now.
    let partitions = listed
        .lines()
        .iter()
        .filter(|line| line.trim_start().starts_with(PARTITION_LISTED));
    assert_eq!(partitions.count(), PARTITIONS, "{listed:?}");
    assert!(
        !listed
            .lines()
            .iter()
            .any(|line| line.contains(LED_BY_THE_SECOND_NODE) || line.contains(SECOND_NODE_LISTED)),
        "{listed:?}"
    );
    // The consumer follows the leaders that moved, and reads on.
    consumer.prints_past(read_before, WITHIN).await?;
    example.ran_every_line()?;
    consumer.stop().await;
    gmq.stop().await;
    Ok(())
}
