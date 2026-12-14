//! Example 01: a topic that holds exactly the records of a file.

use gaslightmq_test_clients::Example;
use serde_json::Value;

/// The directory of the example.
const FIXED_RECORDS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/01-fixed-records");

/// The file of the payments, below the directory of the example: a record on each line, with its value under
/// `value`.
const PAYMENTS_FILE: &str = "data/payments.jsonl";
const VALUE: &str = "value";

#[tokio::test]
async fn the_consumer_prints_the_payments_of_the_file_and_stops_at_the_end_of_the_topic() -> anyhow::Result<()> {
    let example = Example::in_directory(FIXED_RECORDS).open().await?;
    let gmq = example.start("gmq start --simulated --world payments-world").await?;

    let consumer = example.run("kcat -b localhost:9092 -C -t payments.settled -e").await?;
    let again = example.run("kcat -b localhost:9092 -C -t payments.settled -e").await?;

    let file = std::fs::read_to_string(example.directory().join(PAYMENTS_FILE))?;
    let mut in_the_file = Vec::new();
    for line in file.lines() {
        in_the_file.push(serde_json::from_str::<Value>(line)?[VALUE].take());
    }
    let mut printed = Vec::new();
    for line in consumer.lines() {
        printed.push(serde_json::from_str::<Value>(line)?);
    }
    // Nobody produced a payment: the topic holds the records of the file, in the order of their lines.
    assert_eq!(printed, in_the_file);
    // Every run prints the same records.
    assert_eq!(again, consumer);
    example.ran_every_line()?;
    gmq.stop().await;
    Ok(())
}
