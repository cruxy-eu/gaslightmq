//! kcat, which is librdkafka: the client behind most clients that are not Java.

use std::collections::{BTreeMap, BTreeSet};

use gaslightmq_clock::TimeSpan;
use gaslightmq_test_clients::{Kcat, VerifiableProducer};
use gaslightmq_test_kafka::ContainerNetwork;
use gaslightmq_testcontainers::{GaslightMqContainer, incident, world};

/// What the name of the network of a test starts with, and what the hostname of the proxy on that network does.
const CLIENTS_TEST: &str = "clients-test";
const GASLIGHT: &str = "gaslight";

/// The broker nodes of the cluster of a test. The orders have a partition for each of them, and every node holds a
/// replica of every partition, so each node leads one partition when the World starts.
const BROKER_NODES: u16 = 3;
const ORDERS: &str = "orders";
const PARTITIONS: u16 = 3;

/// The node that a test takes down.
const SECOND_NODE: u16 = 2;

/// The records that the producer of a test writes, and the keys that it gives them in turn, so that they spread
/// over the partitions.
const RECORDS: u64 = 300;
const KEYS: u32 = 12;

/// The group of the consumer of a test, and the property that has a member of a group without a commit start at
/// the start of each partition: a consumer of librdkafka starts at the end unless it says so.
const BILLING: &str = "billing";
const FROM_THE_START: &str = "auto.offset.reset=earliest";

/// How long a client gets for each thing that a test waits for.
const WITHIN: TimeSpan = TimeSpan::from_secs(90);

#[tokio::test]
async fn kcat_lists_every_broker_node_under_the_hostname_of_the_proxy_and_the_leader_of_every_partition()
-> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;

    let listed = Kcat::on_network(network.name())
        .run(["-b", &gaslight.bootstrap_servers(), "-L"])
        .await?;

    let lines: Vec<&str> = listed.lines().iter().map(|line| line.trim()).collect();
    assert!(
        lines.contains(&format!("{BROKER_NODES} brokers:").as_str()),
        "{lines:?}"
    );
    // Each node has a listener of its own in the proxy, which names it under its hostname on the network, on a port
    // that no other node has and that is not the one of the bootstrap listener.
    let listeners = listed.listed_brokers();
    assert_eq!(
        listeners.keys().copied().collect::<Vec<_>>(),
        (1..=BROKER_NODES).collect::<Vec<_>>()
    );
    let addresses: BTreeSet<&String> = listeners.values().collect();
    assert_eq!(addresses.len(), listeners.len(), "{listeners:?}");
    assert!(!addresses.contains(&gaslight.bootstrap_servers()), "{listeners:?}");
    for address in addresses {
        assert!(address.starts_with(&format!("{hostname}:")), "{listeners:?}");
    }
    assert!(
        lines.contains(&format!("topic \"{ORDERS}\" with {PARTITIONS} partitions:").as_str()),
        "{lines:?}"
    );
    for partition in 0..PARTITIONS {
        // Each node leads one partition when the World starts, in the order of the partitions.
        let led = format!("partition {partition}, leader {},", partition + 1);
        assert!(lines.iter().any(|line| line.starts_with(&led)), "{led}: {lines:?}");
    }
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn the_nodes_that_stay_up_keep_their_addresses_when_another_one_goes_down() -> anyhow::Result<()> {
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    let kcat = Kcat::on_network(network.name());

    let before = kcat.run(["-b", &gaslight.bootstrap_servers(), "-L"]).await?;
    gaslight
        .world()
        .apply(incident! { incident: broker-goes-down, broker: (SECOND_NODE), failover: true })
        .await?;
    let after = kcat.run(["-b", &gaslight.bootstrap_servers(), "-L"]).await?;

    // A broker of Kafka has one address for as long as it is a broker of its cluster: the node that went down is
    // gone from the metadata, and every other node is where it was, so no client loses a broker that is up.
    let mut still_up = before.listed_brokers();
    assert_eq!(still_up.len(), usize::from(BROKER_NODES), "{before:?}");
    still_up.remove(&SECOND_NODE);
    assert_eq!(after.listed_brokers(), still_up, "{after:?}");
    gaslight.stop().await;
    Ok(())
}

#[tokio::test]
async fn a_consumer_of_librdkafka_joins_a_group_reads_every_partition_and_commits_when_it_leaves() -> anyhow::Result<()>
{
    let network = ContainerNetwork::unique(CLIENTS_TEST);
    let hostname = format!("{GASLIGHT}-{}", network.name());
    let gaslight = GaslightMqContainer::broker()
        .with_world(world! {
            brokers: (BROKER_NODES),
            topics: [{ name: (ORDERS), partitions: (PARTITIONS), replication: (BROKER_NODES) }],
        })
        .reached_on_network(network.name(), &hostname)
        .start()
        .await?;
    let produced = VerifiableProducer::to(ORDERS)
        .at(gaslight.bootstrap_servers())
        .on_network(network.name())
        .with_max_messages(RECORDS)
        .with_repeating_keys(KEYS)
        .start()
        .await?
        .ended(WITHIN)
        .await?;
    let kcat = Kcat::on_network(network.name());

    // A plain consumer reads every partition from its start to its end, and ends there.
    let all = kcat
        .run(["-b", &gaslight.bootstrap_servers(), "-C", "-t", ORDERS, "-e"])
        .await?;
    // A consumer of a group that has committed nothing yet, from the start of each partition, and unbuffered, so
    // that the test sees each record as it is read.
    let member = kcat
        .start([
            "-b",
            &gaslight.bootstrap_servers(),
            "-u",
            "-X",
            FROM_THE_START,
            "-G",
            BILLING,
            ORDERS,
        ])
        .await?;
    let read = member
        .until(
            "every record of the topic",
            |lines| lines.len() as u64 >= RECORDS,
            WITHIN,
        )
        .await?;
    // The consumer commits what it read when it leaves its group.
    member.stop().await;
    let world = gaslight.world().state().await?;

    // The producer wrote the numbers from 0 on, and each consumer read each of them once.
    let numbers = |lines: &[String]| -> anyhow::Result<Vec<u64>> {
        let mut numbers = Vec::new();
        for line in lines {
            numbers.push(line.parse()?);
        }
        numbers.sort_unstable();
        Ok(numbers)
    };
    let written: Vec<u64> = (0..RECORDS).collect();
    assert_eq!(numbers(all.lines())?, written);
    assert_eq!(numbers(&read)?, written);
    let committed: BTreeMap<String, u64> = world
        .groups
        .iter()
        .filter(|group| group.group == BILLING)
        .flat_map(|group| &group.committed)
        .map(|committed| (committed.partition.to_string(), u64::from(committed.offset)))
        .collect();
    let ends: BTreeMap<String, u64> = produced
        .offsets()
        .iter()
        .map(|(partition, offsets)| (partition.to_string(), offsets.len() as u64))
        .collect();
    assert_eq!(committed, ends);
    gaslight.stop().await;
    Ok(())
}
