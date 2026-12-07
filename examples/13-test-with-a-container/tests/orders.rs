//! The tests of the orders service, with GaslightMQ in a container next to each test.
//!
//! Each test puts a real cluster and the image of GaslightMQ on a network of containers of its own: the container
//! reaches the brokers under the alias of the cluster there, and the service reaches the proxy where the container
//! publishes it. The test arms a rule, written as a rule file writes it or named in the files of the workspace, and
//! asserts what the service did and what the cluster holds. The tests run side by side: each container publishes its
//! ports on free ports of the machine, and each network has a name of its own.
//!
//! The last test starts no cluster and no network: its container is a fake cluster, whose broker node it takes down.

use gaslightmq_control_api::kernel::{BrokerId, Offset as LogOffset};
use gaslightmq_test_kafka::{ContainerNetwork, KafkaCluster, NetworkListener};
use gaslightmq_testcontainers::{GaslightMqContainer, incident, rule, world};
use gaslightmq_wire::Offset;
use orders::{Order, Orders, OrdersConfiguration, PlaceOrderError};

/// The workspace of the tests: the rules in `gaslight/rules/`, which a test arms by name.
const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/gaslight");

/// The rule of the workspace that tells the service a Produce timed out, after the cluster wrote the order.
const LOST_ACKNOWLEDGEMENTS: &str = "order-acknowledgements-get-lost";

/// The port of the first broker for the containers of the network of a test.
const PORT_ON_THE_NETWORK: u16 = 19_092;

/// When the orders of these tests were placed, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

/// A service that reports the first answer it gets, and does not try again.
const NO_RETRIES: u32 = 0;

/// The broker nodes of the fake cluster, which each hold a replica of the partition of the orders.
const BROKER_NODES: u16 = 3;

/// The node that leads the partition of the orders when the World starts, and the one that takes over when it goes
/// down: the node of the next replica.
const FIRST_LEADER: u16 = 1;
const NEXT_LEADER: u16 = 2;

#[tokio::test]
async fn an_order_that_the_cluster_does_not_let_the_service_write_is_not_allowed() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique("orders-test");
    // The containers of the network reach the cluster under this alias.
    let kafka = NetworkListener::unique("kafka", PORT_ON_THE_NETWORK);
    let cluster = KafkaCluster::plaintext()
        .with_network(&network, kafka.clone())
        .start()
        .await?;
    let gaslight = GaslightMqContainer::proxy_in_front_of(kafka.to_string().parse()?)
        .with_network(network.name())
        .start()
        .await?;
    let configuration = OrdersConfiguration::new(gaslight.bootstrap());
    let topic = cluster.topics().create(configuration.topic.as_str()).await?;
    let orders = Orders::new(configuration.clone());
    let order = Order {
        id: "o-1".to_owned(),
        item: "espresso machine".to_owned(),
        placed_at: PLACED_AT,
    };

    // The proxy refuses every Produce, as a cluster does that the service may not write to.
    gaslight
        .rules()
        .arm(rule! {
            selector: { api: Produce },
            action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED },
        })
        .await?;
    let placed = orders.place(&order).await;

    assert_eq!(
        placed,
        Err(PlaceOrderError::NotAllowed {
            topic: configuration.topic.clone()
        })
    );
    // The refusal came before the cluster, so it holds nothing.
    assert_eq!(topic.partition(configuration.partition).records().await?, []);
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn an_order_whose_acknowledgement_got_lost_is_unconfirmed_though_the_cluster_holds_it() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique("orders-test");
    // The containers of the network reach the cluster under this alias.
    let kafka = NetworkListener::unique("kafka", PORT_ON_THE_NETWORK);
    let cluster = KafkaCluster::plaintext()
        .with_network(&network, kafka.clone())
        .start()
        .await?;
    // The files of the workspace are copied into the container, so the rules of the project are there.
    // The cluster writes every order, and the proxy tells the service that the Produce timed out.
    let gaslight = GaslightMqContainer::proxy_in_front_of(kafka.to_string().parse()?)
        .with_network(network.name())
        .with_workspace(WORKSPACE)
        .arming(LOST_ACKNOWLEDGEMENTS)
        .start()
        .await?;
    let mut configuration = OrdersConfiguration::new(gaslight.bootstrap());
    configuration.producer.retries = NO_RETRIES;
    let topic = cluster.topics().create(configuration.topic.as_str()).await?;
    let orders = Orders::new(configuration.clone());
    let order = Order {
        id: "o-1".to_owned(),
        item: "espresso machine".to_owned(),
        placed_at: PLACED_AT,
    };

    let placed = orders.place(&order).await;

    assert!(
        matches!(placed, Err(PlaceOrderError::Unconfirmed { ref order, .. }) if order == "o-1"),
        "{placed:?}"
    );
    // The service was right not to call the order lost: the cluster holds it.
    assert_eq!(
        topic.partition(configuration.partition).records().await?,
        [order.record().with_offset(Offset::new(0))]
    );
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn two_services_side_by_side_each_meet_the_lies_of_their_own_container_alone() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique("orders-test");
    // The containers of the network reach the cluster under this alias.
    let kafka = NetworkListener::unique("kafka", PORT_ON_THE_NETWORK);
    let cluster = KafkaCluster::plaintext()
        .with_network(&network, kafka.clone())
        .start()
        .await?;
    // Two containers in front of one cluster. Each publishes its ports on free ports of the machine.
    let refusing = GaslightMqContainer::proxy_in_front_of(kafka.to_string().parse()?)
        .with_network(network.name())
        .start()
        .await?;
    let truthful = GaslightMqContainer::proxy_in_front_of(kafka.to_string().parse()?)
        .with_network(network.name())
        .start()
        .await?;
    let configuration = OrdersConfiguration::new(refusing.bootstrap());
    let topic = cluster.topics().create(configuration.topic.as_str()).await?;
    // Both services run with the defaults, so they write to the same topic, each through its own proxy.
    let refused_orders = Orders::new(configuration.clone());
    let placed_orders = Orders::new(OrdersConfiguration::new(truthful.bootstrap()));
    let refused = Order {
        id: "o-1".to_owned(),
        item: "espresso machine".to_owned(),
        placed_at: PLACED_AT,
    };
    let placed = Order {
        id: "o-2".to_owned(),
        item: "milk frother".to_owned(),
        placed_at: PLACED_AT,
    };

    // The rule is armed in one container, and the other one knows nothing of it.
    refusing
        .rules()
        .arm(rule! {
            selector: { api: Produce },
            action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED },
        })
        .await?;
    let (first, second) = tokio::join!(refused_orders.place(&refused), placed_orders.place(&placed));

    assert_eq!(
        first,
        Err(PlaceOrderError::NotAllowed {
            topic: configuration.topic.clone()
        })
    );
    assert_eq!(second, Ok(Offset::new(0)));
    assert_eq!(
        topic.partition(configuration.partition).records().await?,
        [placed.record().with_offset(Offset::new(0))]
    );
    refusing.stop().await;
    truthful.stop().await;
    Ok(())
}

#[tokio::test]
async fn an_order_placed_after_the_leader_went_down_is_written_to_the_broker_that_took_over() -> anyhow::Result<()> {
    // A fake cluster, and no Kafka: one broker in the container simulates the three broker nodes of the world, and
    // the container publishes the listener that the proxy in front of it gives each of them.
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: orders, partitions: 1, replication: (BROKER_NODES) }],
        })
        .start()
        .await?;
    let orders = Orders::new(OrdersConfiguration::new(gaslight.bootstrap()));
    let before = Order {
        id: "o-1".to_owned(),
        item: "espresso machine".to_owned(),
        placed_at: PLACED_AT,
    };
    let after = Order {
        id: "o-2".to_owned(),
        item: "milk frother".to_owned(),
        placed_at: PLACED_AT,
    };

    let placed_before = orders.place(&before).await;
    // The node that leads the partition goes down, and the test asks for failover: the next replica takes over.
    gaslight
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (FIRST_LEADER), failover: true })
        .await?;
    let placed_after = orders.place(&after).await;
    let world = gaslight.world().state().await?;

    // The service saw no failure: its producer learned who leads the partition now, and wrote there.
    assert_eq!(placed_before, Ok(Offset::new(0)));
    assert_eq!(placed_after, Ok(Offset::new(1)));
    // The World says what the cluster holds: both orders, in a partition that the next replica leads.
    let [topic] = world.topics.as_slice() else {
        anyhow::bail!(
            "the World holds other topics than the one of the orders: {:?}",
            world.topics
        );
    };
    let [partition] = topic.partitions.as_slice() else {
        anyhow::bail!("the topic of the orders has one partition: {:?}", topic.partitions);
    };
    assert_eq!(partition.leader, Some(BrokerId::from(NEXT_LEADER)));
    assert_eq!(partition.end, LogOffset::from(2));
    gaslight.stop().await;
    Ok(())
}
