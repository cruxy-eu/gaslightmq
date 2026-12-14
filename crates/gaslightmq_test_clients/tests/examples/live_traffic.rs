//! Example 03: a topic that keeps receiving new records.

use gaslightmq_clock::TimeSpan;
use gaslightmq_test_clients::Example;
use serde_json::Value;

/// The directory of the example.
const LIVE_TRAFFIC: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/03-live-traffic");

/// The key of an order that holds its ID, and what the template puts before the sequence number of an order.
const ID: &str = "id";
const ORDER: &str = "order-";

/// The orders of the history of the topic: `existing` of the world file. A new order has a sequence number from
/// there on.
const HISTORY: u64 = 1000;

/// The new orders that the test waits for: those of two seconds, at five orders per second.
const NEW_ORDERS: usize = 10;

/// How long the consumer gets to print them. It writes into a pipe, so it prints once its buffer is full or it
/// ends, and a few hundred bytes per second fill a buffer slowly.
const WITHIN: TimeSpan = TimeSpan::from_secs(120);

#[tokio::test]
async fn the_consumer_starts_at_the_end_of_the_topic_and_prints_the_orders_that_arrive() -> anyhow::Result<()> {
    let example = Example::in_directory(LIVE_TRAFFIC).open().await?;
    let gmq = example.start("gmq start --simulated --world orders-world").await?;

    let consumer = example.follow("kcat -b localhost:9092 -C -t orders -o end").await?;
    let arrived = consumer.lines(NEW_ORDERS, WITHIN).await?;

    // Nobody produces: the orders arrive while the clock of the broker runs, and none of them is of the history.
    for line in &arrived {
        let order: Value = serde_json::from_str(line)?;
        let sequence_number: u64 = order[ID]
            .as_str()
            .and_then(|id| id.strip_prefix(ORDER))
            .and_then(|number| number.parse().ok())
            .ok_or_else(|| anyhow::anyhow!("an order has the ID of the template: {line}"))?;
        assert!(sequence_number >= HISTORY, "{line}");
    }
    example.ran_every_line()?;
    consumer.stop().await;
    gmq.stop().await;
    Ok(())
}
