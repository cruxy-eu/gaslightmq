//! Example 04: a topic that sometimes returns an error.

use gaslightmq_control_api::kernel::Offset;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration};
use gaslightmq_test_clients::Example;

/// The directory of the example.
const ERRORS_ON_A_TOPIC: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/04-errors-on-a-topic");

/// The environment of the example, its topic, and the scenario that the start activates.
const CHECKOUT_TEST: &str = "checkout-test";
const ORDERS: &str = "orders";
const FLAKY_ORDERS: &str = "flaky-orders";

/// How many times the reader sends `hello`: the rule refuses one Produce in five, so some of these are tried again.
const SENDS: u64 = 10;

#[tokio::test]
async fn every_record_that_the_producer_sends_is_written_once_whatever_the_proxy_refuses() -> anyhow::Result<()> {
    let example = Example::in_directory(ERRORS_ON_A_TOPIC).open().await?;
    let gmq = example.start("gmq start checkout-test --scenario flaky-orders").await?;
    let control = ControlClient::new(ControlClientConfiguration::new(example.control_plane().into()));
    let checkout = control.environment(CHECKOUT_TEST.parse()?);

    // The producer of kcat tries a refused Produce again, so each run ends with its record written.
    for _ in 0..SENDS {
        example
            .run("echo \"hello\" | kcat -b localhost:9092 -P -t orders")
            .await?;
    }
    let scenario = checkout.scenario_status().await?;
    let world = checkout.world().state().await?;

    let active = scenario.active.map(|position| position.scenario);
    assert_eq!(active, Some(FLAKY_ORDERS.parse()?));
    // The broker never lies: a refused call never reached it, so it holds each record once.
    let written: Vec<Offset> = world
        .topics
        .iter()
        .filter(|topic| topic.topic == ORDERS)
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.end)
        .collect();
    let records: u64 = written.iter().map(|end| u64::from(*end)).sum();
    assert_eq!(records, SENDS, "{written:?}");
    example.ran_every_line()?;
    gmq.stop().await;
    Ok(())
}
