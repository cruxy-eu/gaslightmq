//! Example 02: a giant topic that is already there, without anyone filling it.

use gaslightmq_test_clients::Example;
use serde_json::Value;

/// The directory of the example.
const VIRTUAL_RECORDS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/02-virtual-records");

/// The key of an order that holds its ID.
const ID: &str = "id";

/// The IDs of the three orders from offset thirty million of partition 0 on. The template gives an order the ID
/// `order-{{seq}}`, and `{{seq}}` is the offset times the three partitions of the topic, plus the partition.
const ORDERS_AT_THIRTY_MILLION: [&str; 3] = ["order-90000000", "order-90000003", "order-90000006"];

#[tokio::test]
async fn the_consumer_jumps_to_offset_thirty_million_and_prints_the_same_three_orders_in_every_run()
-> anyhow::Result<()> {
    let example = Example::in_directory(VIRTUAL_RECORDS).open().await?;
    let gmq = example.start("gmq start --simulated --world orders-world").await?;

    let consumer = example
        .run("kcat -b localhost:9092 -C -t orders -p 0 -o 30000000 -c 3")
        .await?;
    let again = example
        .run("kcat -b localhost:9092 -C -t orders -p 0 -o 30000000 -c 3")
        .await?;

    let mut ids = Vec::new();
    for line in consumer.lines() {
        ids.push(serde_json::from_str::<Value>(line)?[ID].take());
    }
    // The broker stores nothing: it makes each order up from the world file, the partition and the offset.
    assert_eq!(ids, ORDERS_AT_THIRTY_MILLION);
    assert_eq!(again, consumer);
    example.ran_every_line()?;
    gmq.stop().await;
    Ok(())
}
