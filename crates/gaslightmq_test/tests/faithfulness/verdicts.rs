//! The verdicts of a proxy: a scenario of lies gives the same ones in front of a real cluster and in front of a
//! broker, and a proxy that reaches a broker over TCP gives those of the proxy that holds the broker in its process.
//!
//! These are the two checks of `backends.md` § Staying faithful. The clients are those of
//! `gaslightmq_kafka_client_native`, which know the bootstrap address of a proxy and nothing else: they find the
//! leader, pick their versions and decide what to do with an error from what the cluster behind the proxy answers.
//! Clients that do the same and are told the same lies in front of both backends could not tell the backends apart.

use gaslightmq_control_client::ScenarioToActivate;
use gaslightmq_kafka_client_api::ClientError;
use gaslightmq_kafka_client_native::{KafkaConsumer, KafkaProducer};
use gaslightmq_test::{GaslightMq, scenario, selector, world};
use gaslightmq_test_kafka::KafkaCluster;
use gaslightmq_wire::{Offset, Partition, Record};

/// The topic of the orders, with its one partition.
const ORDERS: &str = "orders";
const ONLY_PARTITION: u32 = 0;

/// When the orders of a test were placed, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

/// The orders that the producer of a test sends, one Produce each, and how often its consumer reads the topic, one
/// Fetch each. The scenario refuses the first Produce and the first Fetch.
const PRODUCES: u64 = 3;
const FETCHES: u64 = 2;

/// What the clients of a test went through behind one proxy.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    /// What the producer was told for each order.
    written: Vec<Result<Offset, ClientError>>,
    /// What the consumer read each time.
    read: Vec<Result<Vec<Record>, ClientError>>,
    /// The verdict of each Produce and of each Fetch that the proxy recorded, in the order of the recording.
    verdicts: Vec<String>,
}

/// The clients of a test, and the scenario that lies to them.
struct OrderClients;

impl OrderClients {
    /// A scenario of lies alone: the first Produce is refused, then the first Fetch, and from then on every call
    /// gets the truth. Neither refusal is one that a client tries again after.
    fn refused_once_each() -> ScenarioToActivate {
        scenario! {
            name: one-refusal-each,
            mode: sequence,
            seed: 7,
            steps: [
                {
                    arm: [{ selector: { api: Produce }, action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED } }],
                    until: { firings: 1 },
                },
                {
                    arm: [{ selector: { api: Fetch }, action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED } }],
                    until: { firings: 1 },
                },
                { title: Recovery },
            ],
        }
        .into()
    }

    /// A producer writes three orders and a consumer reads the topic twice, through the proxy `gaslight`, which
    /// records from its start.
    async fn through(gaslight: &GaslightMq) -> anyhow::Result<Seen> {
        let mut produce_calls = gaslight.follow(selector! { api: Produce }).await?;
        let mut fetch_calls = gaslight.follow(selector! { api: Fetch }).await?;
        let producer = KafkaProducer::from(gaslight.bootstrap());
        let consumer = KafkaConsumer::from(gaslight.bootstrap());

        let mut written = Vec::new();
        for order in ["o-1", "o-2", "o-3"] {
            let placed = Record::new("placed").with_key(order).with_timestamp(PLACED_AT);
            written.push(producer.send(ORDERS, Partition::new(ONLY_PARTITION), &[placed]).await);
        }
        let mut read = Vec::new();
        for _ in 0..FETCHES {
            read.push(
                consumer
                    .fetch(ORDERS, Partition::new(ONLY_PARTITION), Offset::new(0))
                    .await,
            );
        }

        // The proxy hands a call to its recording after it answered the client: the test waits for the calls, and
        // never on the clock.
        produce_calls.wait_for(PRODUCES).await?;
        fetch_calls.wait_for(FETCHES).await?;
        let recording = gaslight.recordings().current().await?;
        recording.stop().await?;
        let recorded = recording.query(selector! { api: [Produce, Fetch] }).await?;
        Ok(Seen {
            written,
            read,
            verdicts: recorded.calls.iter().map(|call| call.verdict().to_string()).collect(),
        })
    }
}

#[tokio::test]
async fn a_scenario_of_lies_gives_the_same_verdicts_in_front_of_kafka_and_in_front_of_a_broker() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    kafka.topics().create(ORDERS).await?;
    let in_front_of_kafka = GaslightMq::proxy_in_front_of(kafka.bootstrap_servers().parse()?)
        .recording_from_the_start()
        .activating(OrderClients::refused_once_each())
        .start()
        .await?;
    let in_front_of_a_broker = GaslightMq::broker()
        .with_world(world! { topics: [{ name: (ORDERS) }] })
        .recording_from_the_start()
        .activating(OrderClients::refused_once_each())
        .start()
        .await?;

    let with_kafka = Box::pin(OrderClients::through(&in_front_of_kafka)).await?;
    let with_a_broker = Box::pin(OrderClients::through(&in_front_of_a_broker)).await?;

    // The scenario lied: the first order and the first read were refused, and nothing after them.
    assert_eq!(
        with_kafka.verdicts.iter().filter(|verdict| *verdict != "pass").count(),
        2
    );
    assert_eq!(with_a_broker, with_kafka);
    in_front_of_kafka.stop().await;
    in_front_of_a_broker.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_proxy_that_reaches_a_broker_over_tcp_gives_the_verdicts_of_the_one_that_holds_it_in_its_process()
-> anyhow::Result<()> {
    // The function-call path: the proxy that lies holds the broker in its own process.
    let in_process = GaslightMq::broker()
        .with_world(world! { topics: [{ name: (ORDERS) }] })
        .recording_from_the_start()
        .activating(OrderClients::refused_once_each())
        .start()
        .await?;
    // The TCP path: the proxy that lies stands in front of the listeners of a broker, whose own proxy has nothing
    // armed and passes every call untouched.
    let truthful = GaslightMq::broker()
        .with_world(world! { topics: [{ name: (ORDERS) }] })
        .start()
        .await?;
    let over_tcp = GaslightMq::proxy_in_front_of(truthful.bootstrap_servers().parse()?)
        .recording_from_the_start()
        .activating(OrderClients::refused_once_each())
        .start()
        .await?;

    let by_function_call = Box::pin(OrderClients::through(&in_process)).await?;
    let by_tcp = Box::pin(OrderClients::through(&over_tcp)).await?;

    assert_eq!(
        by_function_call
            .verdicts
            .iter()
            .filter(|verdict| *verdict != "pass")
            .count(),
        2
    );
    assert_eq!(by_tcp, by_function_call);
    in_process.stop().await;
    over_tcp.stop().await;
    truthful.stop().await;
    Ok(())
}
