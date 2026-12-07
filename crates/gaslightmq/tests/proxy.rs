//! A program puts GaslightMQ in front of a real cluster with `gaslightmq::Proxy`: a real client produces through the
//! proxy, and the program arms a rule through the host that the proxy hands out, which refuses the next produce.
//!
//! The cluster is the one of `gaslightmq_test_kafka`, so the tests need Docker.
//! The client is the producer of `gaslightmq_kafka_client_native`, which knows the bootstrap address of the proxy
//! and nothing else. A program listens where it is told: every listener of a test takes a free port of `127.0.0.1`.

use std::net::{IpAddr, Ipv4Addr};

use gaslightmq::Proxy;
use gaslightmq::environment::{BrokerListeners, ListenAddress, Listeners};
use gaslightmq::host::WorldError;
use gaslightmq::journal::ChangeSurface;
use gaslightmq::kernel::{ApiKey, ErrorCode};
use gaslightmq::lie::RefusalLie;
use gaslightmq::rule::Rule;
use gaslightmq::selector::{Condition, Conditions};
use gaslightmq::wire::{Offset, Partition, Record, ResponseError};
use gaslightmq_kafka_client_native::{ClientError, KafkaProducer};
use gaslightmq_test_kafka::{KafkaCluster, NewTopic};

/// The address that the listeners of a test listen on, and that its clients connect to.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port.
const ANY_PORT: u16 = 0;

/// The name of the environment of a proxy that the program does not name: the default of `Proxy`, which is the one
/// of `gmq start --upstream`.
const DEFAULT_NAME_OF_A_PROXY: &str = "proxy";

/// The partition that the client of these tests writes to, and that the tests read in the cluster.
const FIRST_PARTITION: u32 = 0;

/// When the orders of these tests were placed, in milliseconds since 1970.
/// A record with a timestamp of its own reads back as it was written.
const PLACED_AT: i64 = 1_700_000_000_000;

#[tokio::test]
async fn a_client_produces_through_a_proxy_until_a_rule_of_the_host_refuses_it() -> anyhow::Result<()> {
    let cluster = KafkaCluster::plaintext().start().await?;
    let orders = cluster.topics().create(NewTopic::unique("orders")).await?;
    let on_free_ports = Listeners::new(
        ListenAddress::new(LOCALHOST, ANY_PORT),
        BrokerListeners::any_port(LOCALHOST),
        LOCALHOST.into(),
    )?;
    let staging = Proxy::in_front_of(cluster.bootstrap_servers().parse()?)
        .listening_on(on_free_ports)
        .start()
        .await?;
    let producer = KafkaProducer::from(staging.bootstrap());
    let placed = Record::new("placed").with_key("o-1").with_timestamp(PLACED_AT);
    let placed_again = Record::new("placed").with_key("o-2").with_timestamp(PLACED_AT);

    // Nobody armed a rule, so the proxy passes the produce on to the cluster.
    let written = producer
        .send(
            orders.name().as_str(),
            Partition::new(FIRST_PARTITION),
            std::slice::from_ref(&placed),
        )
        .await;
    // The program arms a rule through the host that the proxy hands out: the client may not write to the topic.
    let refuse = Rule::new(
        "refuse-order-producers".parse()?,
        Conditions::from(Condition::is(ApiKey::PRODUCE)),
        RefusalLie::new(ErrorCode::TOPIC_AUTHORIZATION_FAILED),
    );
    staging
        .host()
        .create_live_rule_armed(staging.environment(), refuse, ChangeSurface::Api)
        .await?;
    let refused = producer
        .send(
            orders.name().as_str(),
            Partition::new(FIRST_PARTITION),
            std::slice::from_ref(&placed_again),
        )
        .await;
    // A real cluster holds its own truth: the host has no World to read for it.
    let world = staging.host().world(staging.environment()).await;

    assert_eq!(written, Ok(Offset::new(0)));
    assert_eq!(
        refused,
        Err(ClientError::Refused {
            error: ResponseError::TopicAuthorizationFailed
        })
    );
    // The cluster holds the first record alone: the refused produce never reached it.
    assert_eq!(
        orders.partition(FIRST_PARTITION).records().await?,
        [placed.with_offset(Offset::new(0))]
    );
    assert_eq!(
        world.map(|state| state.clock),
        Err(WorldError::NoBroker {
            environment: staging.environment().clone()
        })
    );
    // The environment is called `proxy` until the program names it, and it is the one that the host runs.
    assert_eq!(staging.environment().as_str(), DEFAULT_NAME_OF_A_PROXY);
    assert_eq!(staging.host().running(), [staging.environment().clone()]);
    // Nobody asked for a control plane, so none listens.
    assert!(staging.control().is_none());

    staging.stop().await;
    Ok(())
}
