//! Asks a broker of Kafka for every property that it has, and writes the table that the broker of GaslightMQ answers
//! `DescribeConfigs` from. `just broker-properties-refresh` runs it, and it needs Docker.
//!
//! The cluster is the one that the tests run, so its brokers set what a cluster of one broker needs to run: a node
//! ID, listeners, a directory. Nothing of that reaches the table. A row holds the default of a property, which Kafka
//! lists behind whatever a broker sets, and what Kafka says about the property whoever sets it.
//!
//! ```text
//! cargo run -p gaslightmq_test_kafka --example broker_properties -- crates/gaslightmq_broker/src/kafka_properties.rs
//! ```

use std::fmt::Write as _;

use anyhow::Context as _;
use gaslightmq_kernel::prelude::*;
use gaslightmq_test_kafka::{Answer, BrokerRequests, KafkaCluster};
use gaslightmq_wire::messages::DescribeConfigsRequest;
use gaslightmq_wire::messages::describe_configs_request::DescribeConfigsResource;
use gaslightmq_wire::messages::describe_configs_response::DescribeConfigsResourceResult;
use gaslightmq_wire::protocol::StrBytes;

/// Kafka's type of the resource "broker".
const BROKER: i8 = 4;

/// Where a value comes from that nobody set, as Kafka writes it.
const DEFAULT_CONFIG: i8 = 5;

/// The version of `DescribeConfigs` that tells everything about a property: its type and its documentation too.
const VERSION: i16 = 4;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let path = std::env::args()
        .nth(1)
        .context("the first argument is the path of the table to write")?;
    let kafka = KafkaCluster::plaintext().start().await?;
    let broker = kafka.brokers().first().context("the cluster has no broker")?;
    let every_property = DescribeConfigsRequest::default()
        .with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(BROKER)
                .with_resource_name(StrBytes::from_string(BrokerId::to_wire(Some(broker.id())).to_string()))
                .with_configuration_keys(None),
        ])
        .with_include_synonyms(true)
        .with_include_documentation(true);
    let Answer::Response(answer) = BrokerRequests::to(broker.address())
        .ask(VERSION, &every_property)
        .await?
    else {
        anyhow::bail!("Kafka closed the connection of a DescribeConfigs v{VERSION}");
    };
    let described = answer.results.first().context("Kafka described no resource")?;
    anyhow::ensure!(
        described.error_code == 0,
        "Kafka does not describe its broker: error {} {:?}",
        described.error_code,
        described.error_message
    );
    let mut properties: Vec<&DescribeConfigsResourceResult> = described.configs.iter().collect();
    properties.sort_by(|one, other| one.name.as_str().cmp(other.name.as_str()));

    std::fs::write(&path, table(kafka.image().tag(), &properties)?)?;
    Ok(())
}

/// The table as the source of `kafka_properties.rs`: a row for each property, in the order of the names.
fn table(version: &str, properties: &[&DescribeConfigsResourceResult]) -> Result<String, std::fmt::Error> {
    let mut table = String::new();
    writeln!(
        table,
        "//! Every property of a broker of Kafka {version}, as a broker that sets none of them describes it."
    )?;
    writeln!(table, "//!")?;
    writeln!(
        table,
        "//! `just broker-properties-refresh` writes this file from what a broker of Kafka answers. Do not edit it."
    )?;
    writeln!(table)?;
    writeln!(table, "use crate::kafka_property::KafkaProperty;")?;
    writeln!(table)?;
    writeln!(table, "#[rustfmt::skip]")?;
    writeln!(table, "pub(crate) static KAFKA_PROPERTIES: &[KafkaProperty] = &[")?;
    for property in properties {
        // Kafka lists the default of a property under the name of the property, behind whatever a broker sets.
        let default = property
            .synonyms
            .iter()
            .find(|synonym| synonym.source == DEFAULT_CONFIG && synonym.name == property.name)
            .and_then(|synonym| synonym.value.as_deref());
        let documentation = property.documentation.as_deref().unwrap_or_default();
        writeln!(table, "    KafkaProperty {{")?;
        writeln!(table, "        name: {:?},", property.name.as_str())?;
        writeln!(table, "        config_type: {},", property.config_type)?;
        writeln!(table, "        default: {default:?},")?;
        writeln!(table, "        sensitive: {},", property.is_sensitive)?;
        writeln!(table, "        read_only: {},", property.read_only)?;
        writeln!(table, "        documentation: {documentation:?},")?;
        writeln!(table, "    }},")?;
    }
    writeln!(table, "];")?;
    Ok(table)
}
