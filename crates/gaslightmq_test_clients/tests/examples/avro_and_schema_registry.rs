//! Example 06: Avro records with a schema, and a schema registry that consumers read the schema from.

use std::collections::BTreeSet;

use gaslightmq_test_clients::Example;
use serde_json::Value;

/// The directory of the example.
const AVRO_AND_SCHEMA_REGISTRY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../examples/06-avro-and-schema-registry"
);

/// The schema of an order, below the directory of the example, and where it names its fields.
const ORDER_SCHEMA: &str = "schemas/order.avsc";
const FIELDS: &str = "fields";
const NAME: &str = "name";

/// What the registry lists: the subject of the values of the one topic of the world.
const SUBJECTS: [&str; 1] = [r#"["orders-value"]"#];

/// The orders that the consumer prints: `-c 3` of its line.
const ORDERS_READ: usize = 3;

#[tokio::test]
async fn the_registry_lists_the_subject_and_the_consumer_decodes_three_orders_with_its_schema() -> anyhow::Result<()> {
    let example = Example::in_directory(AVRO_AND_SCHEMA_REGISTRY).open().await?;
    let gmq = example.start("gmq start checkout-test").await?;

    let subjects = example.run("curl http://localhost:8081/subjects").await?;
    let consumer = example
        .run("kcat -b localhost:9092 -C -t orders -c 3 -s value=avro -r http://localhost:8081")
        .await?;
    let again = example
        .run("kcat -b localhost:9092 -C -t orders -c 3 -s value=avro -r http://localhost:8081")
        .await?;

    let schema: Value = serde_json::from_str(&std::fs::read_to_string(example.directory().join(ORDER_SCHEMA))?)?;
    let fields_of_the_schema: BTreeSet<&str> = schema[FIELDS]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|field| field[NAME].as_str())
        .collect();
    assert_eq!(subjects.lines(), SUBJECTS);
    // The consumer fetched Avro, looked the schema up in the registry by the ID in front of each record, and
    // printed each order with the fields of the schema.
    assert_eq!(consumer.lines().len(), ORDERS_READ);
    for line in consumer.lines() {
        let order: Value = serde_json::from_str(line)?;
        let fields: BTreeSet<&str> = order
            .as_object()
            .into_iter()
            .flat_map(|order| order.keys())
            .map(String::as_str)
            .collect();
        assert_eq!(fields, fields_of_the_schema, "{line}");
    }
    // The schema has the same ID in every run, and the broker makes up the same orders.
    assert_eq!(again, consumer);
    example.ran_every_line()?;
    gmq.stop().await;
    Ok(())
}
