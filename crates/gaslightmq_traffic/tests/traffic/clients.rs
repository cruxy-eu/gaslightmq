//! A traffic counts what each client did: one `client.id` on one host, over all its connections.

use anyhow::Context;
use gaslightmq_field::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_traffic::prelude::*;

use crate::support::{HOST, Proxy};

/// The `client.id` of the producer of these tests.
const ORDER_INGEST: &str = "order-ingest";

/// A `client.id` that no call of these tests carries.
const ANALYTICS: &str = "analytics";

/// A host other than the [host](HOST) of the tests.
const OTHER_HOST: &str = "10.0.4.28";

/// A partition of `orders.eu`, which the calls of these tests name.
const ORDERS_EU: &str = "orders.eu/3";

/// A partition of `orders.us`, which the calls of these tests name.
const ORDERS_US: &str = "orders.us/0";

/// A partition of `payments`, which the calls of these tests name.
const PAYMENTS: &str = "payments/0";

/// The library that an `ApiVersions` request of the producer names, and its version.
const JAVA: (&str, &str) = ("apache-kafka-java", "3.8.0");

/// How many topics a client keeps in the test of the bound.
const CLIENT_TOPICS: usize = 2;

#[test]
fn a_client_counts_the_calls_of_every_connection_of_its_client_id_on_its_host() -> anyhow::Result<()> {
    let orders_eu: TopicPartition = ORDERS_EU.parse()?;
    let orders_us: TopicPartition = ORDERS_US.parse()?;
    let order_ingest: ClientId = ORDER_INGEST.parse()?;
    let here: ClientHost = HOST.parse()?;
    let elsewhere: ClientHost = OTHER_HOST.parse()?;
    let java = ClientSoftware::new(JAVA.0, JAVA.1)?;
    let mut traffic = Traffic::new(TrafficConfiguration::new());
    let proxy = Proxy::new();
    // Two connections of the client on one host, and one of the same `client.id` on another host.
    let to_broker_1 = proxy.accepts(order_ingest.clone()).named(java.clone());
    let to_broker_2 = proxy.accepts(order_ingest.clone());
    let other_host = proxy.accepts_from(order_ingest.clone(), elsewhere);

    traffic.record(to_broker_1.produce(&orders_us).ended());
    traffic.record(to_broker_2.produce(&orders_eu).ended());
    traffic.record(to_broker_2.heartbeat().ended());
    traffic.record(other_host.fetch(&orders_eu).ended());

    let client = traffic
        .client(Some(&order_ingest), here)
        .context("the traffic saw the client")?;
    assert_eq!(
        client.apis().collect::<Vec<_>>(),
        [(ApiKey::PRODUCE, 2), (ApiKey::HEARTBEAT, 1)]
    );
    assert_eq!(
        client.topics().collect::<Vec<_>>(),
        [orders_eu.topic(), orders_us.topic()]
    );
    assert_eq!(client.software(), Some(&java));
    let other = traffic
        .client(Some(&order_ingest), elsewhere)
        .context("the other host is another client")?;
    assert_eq!(other.apis().collect::<Vec<_>>(), [(ApiKey::FETCH, 1)]);
    assert_eq!(other.software(), None);
    assert!(traffic.client(Some(&ANALYTICS.parse()?), here).is_none());
    assert!(traffic.client(None, here).is_none());
    Ok(())
}

#[test]
fn a_new_topic_that_finds_those_of_its_client_full_pushes_out_the_topic_named_longest_ago() -> anyhow::Result<()> {
    let orders_eu: TopicPartition = ORDERS_EU.parse()?;
    let orders_us: TopicPartition = ORDERS_US.parse()?;
    let payments: TopicPartition = PAYMENTS.parse()?;
    let order_ingest: ClientId = ORDER_INGEST.parse()?;
    let mut configuration = TrafficConfiguration::new();
    configuration.client_topics = CLIENT_TOPICS;
    let mut traffic = Traffic::new(configuration);
    let ingest = Proxy::new().accepts(order_ingest.clone());

    // `orders.eu` is named again after `orders.us`, so `orders.us` was named longest ago once `payments` comes.
    traffic.record(ingest.produce(&orders_eu).ended());
    traffic.record(ingest.produce(&orders_us).ended());
    traffic.record(ingest.produce(&orders_eu).ended());
    traffic.record(ingest.produce(&payments).ended());

    let client = traffic
        .client(Some(&order_ingest), HOST.parse()?)
        .context("the traffic saw the client")?;
    assert_eq!(
        client.topics().collect::<Vec<_>>(),
        [orders_eu.topic(), payments.topic()]
    );
    assert_eq!(client.calls_of(ApiKey::PRODUCE), 4);
    Ok(())
}

#[test]
fn a_client_that_left_starts_again_at_zero() -> anyhow::Result<()> {
    let orders_eu: TopicPartition = ORDERS_EU.parse()?;
    let order_ingest: ClientId = ORDER_INGEST.parse()?;
    let here: ClientHost = HOST.parse()?;
    let mut traffic = Traffic::new(TrafficConfiguration::new());
    let proxy = Proxy::new();
    let before = proxy.accepts(order_ingest.clone());
    traffic.record(before.produce(&orders_eu).ended());

    traffic.client_left(Some(&order_ingest), here);
    assert!(traffic.client(Some(&order_ingest), here).is_none());

    // It comes back on a new connection, and what it did before is gone. The statistics still count every call.
    let after = proxy.accepts(order_ingest.clone());
    traffic.record(after.heartbeat().ended());
    let client = traffic
        .client(Some(&order_ingest), here)
        .context("the traffic saw the client again")?;
    assert_eq!(client.apis().collect::<Vec<_>>(), [(ApiKey::HEARTBEAT, 1)]);
    assert_eq!(client.topics().count(), 0);
    assert_eq!(traffic.statistics().calls(), 2);
    Ok(())
}
