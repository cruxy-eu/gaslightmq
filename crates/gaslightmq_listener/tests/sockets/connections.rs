//! Connections and listeners side by side, each with its own number.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use gaslightmq_field::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_listener::prelude::*;
use tokio::net::TcpListener;

use crate::support::{Client, Echo, WhoAmI, listen, on_a_free_port};

/// Every address of the machine, on a free port, and how the address of a client on its own machine starts when
/// it came over IPv4.
const EVERY_ADDRESS: &str = "0.0.0.0:0";
const IPV4_LOOPBACK: &str = "127.0.0.1:";

#[tokio::test]
async fn a_listener_on_port_zero_names_the_port_it_got() {
    let listener = listen(WhoAmI).await;

    assert_ne!(listener.address().port(), 0);
    assert!(listener.address().ip().is_loopback());
    assert_eq!(listener.endpoint(), Endpoint::Bootstrap);
}

#[tokio::test]
async fn a_transport_knows_what_a_session_opens_with() {
    let listener = listen(WhoAmI).await;
    let mut client = Client::connect(listener.address()).await;

    let facts = client.ask(b"who am I").await;

    assert_eq!(facts, format!("#1 from {} to bootstrap", client.address()));
}

#[tokio::test]
async fn two_connections_side_by_side_have_their_own_numbers() {
    let listener = listen(WhoAmI).await;
    let mut first = Client::connect(listener.address()).await;
    let mut second = Client::connect(listener.address()).await;

    // Both connections are open, and each one answers in its own task, in whatever order the clients ask.
    let asked = [
        second.ask(b"who am I").await,
        first.ask(b"who am I").await,
        second.ask(b"who am I").await,
        first.ask(b"who am I").await,
    ];

    let first_facts = format!("#1 from {} to bootstrap", first.address());
    let second_facts = format!("#2 from {} to bootstrap", second.address());
    assert_ne!(first.address(), second.address());
    assert_eq!(
        asked,
        [second_facts.clone(), first_facts.clone(), second_facts, first_facts]
    );
}

#[tokio::test]
async fn a_connection_that_closed_does_not_give_its_number_back() {
    let (echo, mut endings) = Echo::new();
    let listener = listen(echo).await;

    for number in 1..=3 {
        drop(Client::connect(listener.address()).await);
        assert_eq!(endings.next().await.number, ConnectionNumber::new(number));
    }
}

#[tokio::test]
async fn the_listeners_of_one_instance_share_their_numbers_and_their_handler() {
    let numbers = ConnectionNumbers::new();
    let handler = Arc::new(WhoAmI);
    let broker = Endpoint::Broker(BrokerId::from(2));
    let bootstrap = Listener::bind(
        on_a_free_port(Endpoint::Bootstrap),
        numbers.clone(),
        Arc::clone(&handler),
    )
    .await
    .unwrap();
    let second_broker = Listener::bind(on_a_free_port(broker), numbers.clone(), handler)
        .await
        .unwrap();
    assert_ne!(bootstrap.address(), second_broker.address());
    assert_eq!(second_broker.endpoint(), broker);

    // Each client has its answer before the next one connects, so the order of the numbers is the order of the clients.
    let mut first = Client::connect(bootstrap.address()).await;
    let first_facts = first.ask(b"who am I").await;
    let mut second = Client::connect(second_broker.address()).await;
    let second_facts = second.ask(b"who am I").await;
    let mut third = Client::connect(bootstrap.address()).await;
    let third_facts = third.ask(b"who am I").await;

    assert_eq!(first_facts, format!("#1 from {} to bootstrap", first.address()));
    assert_eq!(second_facts, format!("#2 from {} to broker 2", second.address()));
    assert_eq!(third_facts, format!("#3 from {} to bootstrap", third.address()));
    assert_eq!(numbers.assigned(), 3);
}

#[tokio::test]
async fn listeners_with_numbers_of_their_own_count_apart() {
    let one = listen(WhoAmI).await;
    let other = listen(WhoAmI).await;
    let mut client_of_one = Client::connect(one.address()).await;
    let mut client_of_other = Client::connect(other.address()).await;

    assert!(client_of_one.ask(b"who am I").await.starts_with("#1 "));
    assert!(client_of_other.ask(b"who am I").await.starts_with("#1 "));
}

#[tokio::test]
async fn a_listener_on_every_address_takes_a_client_of_either_family_and_names_the_one_of_ipv4_by_its_ipv4_address() {
    let every_address = ListenerConfiguration::new(EVERY_ADDRESS.parse().expect("an address"), Endpoint::Bootstrap);
    let listener = Listener::bind(every_address, ConnectionNumbers::new(), WhoAmI)
        .await
        .expect("a free port takes a listener");
    let port = listener.address().port();
    let mut over_ipv4 = Client::connect(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port)).await;

    let facts = over_ipv4.ask(b"who am I").await;

    // The listener says what it was asked for, with the port that it got.
    assert_eq!(listener.address().ip(), IpAddr::from(Ipv4Addr::UNSPECIFIED));
    assert_eq!(facts, format!("#1 from {} to bootstrap", over_ipv4.address()));
    assert!(over_ipv4.address().to_string().starts_with(IPV4_LOOPBACK), "{facts}");
    // A machine without IPv6 has no `::1` to connect to, and its listener takes IPv4 alone.
    if TcpListener::bind(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0))
        .await
        .is_ok()
    {
        let mut over_ipv6 = Client::connect(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), port)).await;

        assert_eq!(
            over_ipv6.ask(b"who am I").await,
            format!("#2 from {} to bootstrap", over_ipv6.address())
        );
    }
}

#[tokio::test]
async fn a_port_of_every_address_that_another_listener_holds_takes_no_listener() {
    let every_address = ListenerConfiguration::new(EVERY_ADDRESS.parse().expect("an address"), Endpoint::Bootstrap);
    let listener = Listener::bind(every_address, ConnectionNumbers::new(), WhoAmI)
        .await
        .expect("a free port takes a listener");
    let taken = ListenerConfiguration::new(listener.address(), Endpoint::Bootstrap);

    let error = Listener::bind(taken, ConnectionNumbers::new(), WhoAmI)
        .await
        .unwrap_err();

    // The second listener does not settle for the one family that might still be free: it says that the port is
    // taken.
    let ListenerError::CannotListen { address, reason } = &error;
    assert_eq!(*address, listener.address());
    assert!(reason.to_lowercase().contains("in use"), "{reason}");
}

#[tokio::test]
async fn an_address_that_another_listener_holds_takes_no_listener() {
    let listener = listen(WhoAmI).await;
    let taken = ListenerConfiguration::new(listener.address(), Endpoint::Bootstrap);

    let error = Listener::bind(taken, ConnectionNumbers::new(), WhoAmI)
        .await
        .unwrap_err();

    let ListenerError::CannotListen { address, reason } = &error;
    assert_eq!(*address, listener.address());
    assert!(reason.to_lowercase().contains("in use"), "{reason}");
    assert_eq!(
        error.to_string(),
        format!("cannot listen on {}: {reason}", listener.address())
    );
}
