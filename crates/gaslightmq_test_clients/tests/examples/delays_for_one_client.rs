//! Example 05: a slow cluster for one client, and a normal one for everyone else.

use gaslightmq_clock::TimeSpan;
use gaslightmq_control_client::{ControlClient, ControlClientConfiguration};
use gaslightmq_test_clients::Example;
use serde_json::Value;

/// The directory of the example.
const DELAYS_FOR_ONE_CLIENT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/05-delays-for-one-client");

/// The environment of the example, and the rule that its scenario arms.
const CHECKOUT_TEST: &str = "checkout-test";
const SLOW_FOR_ANALYTICS: &str = "order-fetches-are-slow-for-analytics";

/// The order fetches of each of the two clients, as conditions of a selector.
const FETCHES_OF_ANALYTICS: &str = "{ api: Fetch, topic: orders, client.id: analytics-etl }";
const FETCHES_OF_BILLING: &str = "{ api: Fetch, topic: orders, client.id: billing }";

/// How many fetches of each client the test looks at.
const FETCHES: u64 = 3;

/// The key of an order that holds its ID, and the first order of each of the three partitions of the topic: the
/// template gives an order the ID `order-{{seq}}`, and the first record of a partition has the number of its
/// partition.
const ID: &str = "id";
const FIRST_ORDERS: [&str; 3] = ["order-0", "order-1", "order-2"];

/// How many lines of a consumer the test keeps, so that the first order of every partition is among them, and how
/// long a consumer gets to print them.
const LINES_KEPT: usize = 200_000;
const WITHIN: TimeSpan = TimeSpan::from_secs(120);

#[tokio::test]
async fn the_fetches_of_one_client_wait_and_those_of_another_do_not_and_both_read_the_same_orders() -> anyhow::Result<()>
{
    let mut reader = Example::in_directory(DELAYS_FOR_ONE_CLIENT);
    reader.lines_kept = LINES_KEPT;
    let example = reader.open().await?;
    let gmq = example
        .start("gmq start checkout-test --scenario slow-analytics")
        .await?;
    let control = ControlClient::new(ControlClientConfiguration::new(example.control_plane().into()));
    let checkout = control.environment(CHECKOUT_TEST.parse()?);
    let mut of_analytics = checkout.follow(FETCHES_OF_ANALYTICS).await?;
    let mut of_billing = checkout.follow(FETCHES_OF_BILLING).await?;

    let analytics = example
        .follow("kcat -b localhost:9092 -C -t orders -X client.id=analytics-etl")
        .await?;
    let billing = example
        .follow("kcat -b localhost:9092 -C -t orders -X client.id=billing")
        .await?;
    // The lines among those of a consumer that are the first order of a partition, in the order of the partitions.
    let first_orders = |lines: &[String]| -> Vec<String> {
        let id_of = |line: &String| {
            serde_json::from_str::<Value>(line).ok()?[ID]
                .as_str()
                .map(str::to_owned)
        };
        let of_a_partition = |id: &&str| lines.iter().find(|line| id_of(line).as_deref() == Some(*id)).cloned();
        FIRST_ORDERS.iter().filter_map(of_a_partition).collect()
    };
    let read_every_partition = |lines: &[String]| first_orders(lines).len() == FIRST_ORDERS.len();
    let slow = analytics
        .until("the first order of every partition", read_every_partition, WITHIN)
        .await?;
    let fast = billing
        .until("the first order of every partition", read_every_partition, WITHIN)
        .await?;
    let delayed = of_analytics.wait_for(FETCHES).await?;
    let untouched = of_billing.wait_for(FETCHES).await?;

    // The rule delays the fetches of the one client that its scope names.
    assert!(
        delayed
            .iter()
            .all(|call| call.explanation().applied(SLOW_FOR_ANALYTICS)),
        "{delayed:?}"
    );
    assert!(
        !untouched
            .iter()
            .any(|call| call.explanation().applied(SLOW_FOR_ANALYTICS)),
        "{untouched:?}"
    );
    // A delay changes when an answer arrives, and not what it says.
    assert_eq!(first_orders(&slow), first_orders(&fast));
    example.ran_every_line()?;
    analytics.stop().await;
    billing.stop().await;
    gmq.stop().await;
    Ok(())
}
