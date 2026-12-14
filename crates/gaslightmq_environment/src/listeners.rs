use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use gaslightmq_kernel::BrokerId;

use crate::address::{ListenAddress, split_port};
use crate::advertised::AdvertisedListeners;
use crate::host::HostName;
use crate::ports::{PortRange, PortRangeError, Taken};

/// Where the brokers of a cluster listen: one listener per broker.
///
/// There are three ways to say it.
///
/// | Way | Says | Example |
/// |---|---|---|
/// | A range | One IP address and a range of ports. The brokers take the ports in the order of their IDs. | `0.0.0.0:19092-19191` |
/// | Any port | One IP address and port 0. Each broker takes a free port that the system picks when its listener opens. | `127.0.0.1:0` |
/// | Pinned | The address of each broker, for ports that are published one by one. | `1` on `0.0.0.0:19092`, `2` on `0.0.0.0:19093` |
///
/// Nobody lists the brokers of a real cluster: the proxy discovers them.
/// [`assign`](Self::assign) then gives each broker its address.
/// Where a broker asks for port 0, nobody knows its port before its listener is open,
/// and the listener says which port it got.
///
/// ```
/// use gaslightmq_environment::prelude::*;
/// use gaslightmq_kernel::prelude::*;
///
/// let listeners: BrokerListeners = "0.0.0.0:19092-19191".parse()?;
///
/// // The cluster has the brokers 1, 2 and 5. Each one takes the next port, in the order of the IDs.
/// let addresses = listeners.assign([5, 1, 2].map(BrokerId::from))?;
/// assert_eq!(addresses[&BrokerId::from(1)], "0.0.0.0:19092".parse().expect("a listen address"));
/// assert_eq!(addresses[&BrokerId::from(2)], "0.0.0.0:19093".parse().expect("a listen address"));
/// assert_eq!(addresses[&BrokerId::from(5)], "0.0.0.0:19094".parse().expect("a listen address"));
///
/// // Any port: every broker the proxy finds, however many and whichever IDs they have, asks for a free port.
/// let listeners: BrokerListeners = "127.0.0.1:0".parse()?;
/// let addresses = listeners.assign([5, 1, 2].map(BrokerId::from))?;
/// assert_eq!(addresses[&BrokerId::from(5)], "127.0.0.1:0".parse().expect("a listen address"));
/// assert_eq!(addresses.len(), 3);
/// # Ok::<(), BrokerListenersError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerListeners(Way);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Way {
    Range { ip: IpAddr, ports: PortRange },
    AnyPort { ip: IpAddr },
    Pinned(BTreeMap<BrokerId, ListenAddress>),
}

/// Port 0: the system picks a free port when the listener opens.
const ANY_PORT: u16 = 0;

impl BrokerListeners {
    /// One listener per broker on `ip`, on the ports of the range in the order of the broker IDs.
    pub fn range(ip: IpAddr, ports: PortRange) -> Self {
        Self(Way::Range { ip, ports })
    }

    /// One listener per broker on `ip`, each on a free port that the system picks when the listener opens.
    ///
    /// Every broker of the cluster gets one, a broker that joins later too, and no broker is named up front.
    /// A broker keeps its listener while it stays in the cluster, whichever brokers join or leave.
    pub fn any_port(ip: IpAddr) -> Self {
        Self(Way::AnyPort { ip })
    }

    /// Each broker on the address it is pinned to.
    ///
    /// # Errors
    ///
    /// - [`BrokerListenersError::NoBroker`] when no broker is pinned.
    /// - [`BrokerListenersError::PinnedTwice`] when one broker has two addresses.
    /// - [`BrokerListenersError::SharedAddress`] when two brokers would listen on the same port of the same address.
    pub fn pinned(brokers: impl IntoIterator<Item = (BrokerId, ListenAddress)>) -> Result<Self, BrokerListenersError> {
        let mut pinned = BTreeMap::new();
        for (broker, address) in brokers {
            if pinned.insert(broker, address).is_some() {
                return Err(BrokerListenersError::PinnedTwice { broker });
            }
        }
        if pinned.is_empty() {
            return Err(BrokerListenersError::NoBroker);
        }
        for (position, (first, address)) in pinned.iter().enumerate() {
            let shares = |(_, other): &(&BrokerId, &ListenAddress)| address.shares(other);
            if let Some((second, _)) = pinned.iter().skip(position + 1).find(shares) {
                return Err(BrokerListenersError::SharedAddress {
                    first: *first,
                    second: *second,
                    address: *address,
                });
            }
        }
        Ok(Self(Way::Pinned(pinned)))
    }

    /// The IP address and the ports, when the listeners are a range.
    pub fn as_range(&self) -> Option<(IpAddr, PortRange)> {
        match &self.0 {
            Way::Range { ip, ports } => Some((*ip, *ports)),
            Way::AnyPort { .. } | Way::Pinned(_) => None,
        }
    }

    /// The IP address, when every broker takes a free port of it.
    pub fn as_any_port(&self) -> Option<IpAddr> {
        match &self.0 {
            Way::AnyPort { ip } => Some(*ip),
            Way::Range { .. } | Way::Pinned(_) => None,
        }
    }

    /// The address of each broker, when the brokers are pinned.
    pub fn as_pinned(&self) -> Option<&BTreeMap<BrokerId, ListenAddress>> {
        match &self.0 {
            Way::Range { .. } | Way::AnyPort { .. } => None,
            Way::Pinned(pinned) => Some(pinned),
        }
    }

    /// The address that each of these brokers listens on.
    ///
    /// The brokers are every broker of the cluster, also the ones that are down: a broker keeps its address while
    /// it is down, as a broker of Kafka does, so whoever opens the listeners asks for all of them, and opens those
    /// of the brokers that are up.
    /// A range gives its ports in the order of the broker IDs,
    /// so a broker keeps its port for as long as the cluster has the same brokers, whichever of them are down.
    /// Any port gives every broker port 0 of its IP address, whatever the set is: the port is the one that the
    /// listener gets when it opens.
    /// Pinned brokers keep their address whatever the set is, and a pin for a broker that is not there is left out.
    ///
    /// # Errors
    ///
    /// - [`BrokerListenersError::TooFewPorts`] when there are more brokers than ports in the range.
    /// - [`BrokerListenersError::NotPinned`] when the brokers are pinned, and one of these has no address.
    pub fn assign(
        &self,
        brokers: impl IntoIterator<Item = BrokerId>,
    ) -> Result<BTreeMap<BrokerId, ListenAddress>, BrokerListenersError> {
        let brokers: BTreeSet<BrokerId> = brokers.into_iter().collect();
        match &self.0 {
            Way::Range { ip, ports } => {
                if brokers.len() > ports.count() {
                    return Err(BrokerListenersError::TooFewPorts {
                        brokers: brokers.len(),
                        ports: *ports,
                    });
                }
                let addresses = ports.ports().map(|port| ListenAddress::new(*ip, port));
                Ok(brokers.into_iter().zip(addresses).collect())
            }
            Way::AnyPort { ip } => {
                let any = ListenAddress::new(*ip, ANY_PORT);
                Ok(brokers.into_iter().map(|broker| (broker, any)).collect())
            }
            Way::Pinned(pinned) => brokers
                .into_iter()
                .map(|broker| match pinned.get(&broker) {
                    Some(address) => Ok((broker, *address)),
                    None => Err(BrokerListenersError::NotPinned { broker }),
                })
                .collect(),
        }
    }

    /// The ports that these listeners can take.
    pub(crate) fn taken(&self) -> Vec<Taken> {
        match &self.0 {
            Way::Range { ip, ports } => vec![Taken::range(*ip, *ports)],
            // A listener on port 0 shares its port with no other listener.
            Way::AnyPort { .. } => Vec::new(),
            Way::Pinned(pinned) => pinned.values().copied().filter_map(Taken::one).collect(),
        }
    }
}

/// Reads a range, such as `0.0.0.0:19092-19191`, or any port, such as `127.0.0.1:0`.
/// An IPv6 address stands in brackets: `[::]:19092-19191`, `[::1]:0`.
impl FromStr for BrokerListeners {
    type Err = BrokerListenersError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let input = || text.to_owned();
        let invalid_address = || BrokerListenersError::InvalidAddress { input: input() };
        let (ip, Some(ports)) = split_port(text) else {
            return Err(invalid_address());
        };
        let ip = match ip.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) {
            Some(inner) => inner.parse::<Ipv6Addr>().map(IpAddr::V6).ok(),
            None => ip.parse::<Ipv4Addr>().map(IpAddr::V4).ok(),
        };
        let ip = ip.ok_or_else(invalid_address)?;
        if ports == ANY_PORT.to_string() {
            return Ok(Self::any_port(ip));
        }
        let ports = ports
            .parse()
            .map_err(|error| BrokerListenersError::InvalidPorts { input: input(), error })?;
        Ok(Self::range(ip, ports))
    }
}

impl TryFrom<&str> for BrokerListeners {
    type Error = BrokerListenersError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        text.parse()
    }
}

/// Writes a range and any port as they are read, and pinned brokers as `1 on 0.0.0.0:19092, 2 on 0.0.0.0:19093`.
impl fmt::Display for BrokerListeners {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Way::AnyPort { ip } => write!(f, "{}", ListenAddress::new(*ip, ANY_PORT)),
            Way::Range {
                ip: IpAddr::V4(ip),
                ports,
            } => write!(f, "{ip}:{ports}"),
            Way::Range {
                ip: IpAddr::V6(ip),
                ports,
            } => write!(f, "[{ip}]:{ports}"),
            Way::Pinned(pinned) => {
                for (position, (broker, address)) in pinned.iter().enumerate() {
                    let separator = if position == 0 { "" } else { ", " };
                    write!(f, "{separator}{broker} on {address}")?;
                }
                Ok(())
            }
        }
    }
}

/// Why broker listeners cannot be, or cannot give a broker its address.
///
/// ```
/// use gaslightmq_environment::prelude::*;
/// use gaslightmq_kernel::prelude::*;
///
/// let listeners: BrokerListeners = "0.0.0.0:19092-19093".parse()?;
/// let error = listeners.assign([1, 2, 3].map(BrokerId::from)).unwrap_err();
/// assert_eq!(error.to_string(), "3 brokers need a port each, and the range 19092-19093 has 2");
/// # Ok::<(), BrokerListenersError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokerListenersError {
    /// The text does not start with an IP address and a colon.
    #[error(
        "broker listeners {input:?} are not an IP address and a range of ports or port 0, \
         such as 0.0.0.0:19092-19191 or 127.0.0.1:0"
    )]
    InvalidAddress { input: String },
    /// What follows the IP address is not a range of ports, and not port 0.
    #[error("broker listeners {input:?}: {error}")]
    InvalidPorts { input: String, error: PortRangeError },
    /// No broker is pinned.
    #[error("broker listeners pin no broker to an address")]
    NoBroker,
    /// One broker is pinned to two addresses.
    #[error("broker {broker} is pinned to two addresses")]
    PinnedTwice { broker: BrokerId },
    /// Two pinned brokers would listen on the same port of the same address.
    #[error("brokers {first} and {second} are both pinned to {address}")]
    SharedAddress {
        first: BrokerId,
        second: BrokerId,
        address: ListenAddress,
    },
    /// The cluster has more brokers than the range has ports.
    #[error("{brokers} brokers need a port each, and the range {ports} has {}", .ports.count())]
    TooFewPorts { brokers: usize, ports: PortRange },
    /// The brokers are pinned, and the cluster has a broker that is not.
    #[error("broker {broker} is not pinned to an address")]
    NotPinned { broker: BrokerId },
}

/// Where an instance listens for Kafka clients, and the host those clients see.
///
/// | Part | Is |
/// |---|---|
/// | [`bootstrap`](Self::bootstrap) | The address clients connect to first. |
/// | [`brokers`](Self::brokers) | One listener per broker of the cluster behind. |
/// | [`advertised_host`](Self::advertised_host) | The host that Metadata names to clients, under which they reach every listener. |
/// | [`advertised_listeners`](Self::advertised_listeners) | The address that Metadata names for a broker listener whose clients reach it under another port: none until someone names one. |
///
/// The bootstrap listener and the broker listeners take different ports.
///
/// ```
/// use gaslightmq_environment::prelude::*;
///
/// let listeners = Listeners::new(
///     "0.0.0.0:9092".parse().expect("a listen address"),
///     "0.0.0.0:19092-19191".parse().expect("broker listeners"),
///     "gaslight.staging".parse().expect("a host name"),
/// )?;
/// assert_eq!(listeners.advertised_host(), &HostName::new("gaslight.staging").expect("a host name"));
///
/// // The bootstrap listener cannot take a port of the brokers.
/// let error = Listeners::new(
///     "0.0.0.0:19092".parse().expect("a listen address"),
///     "0.0.0.0:19092-19191".parse().expect("broker listeners"),
///     "localhost".parse().expect("a host name"),
/// );
/// assert_eq!(
///     error.unwrap_err().to_string(),
///     "the bootstrap listener and a broker listener both listen on 0.0.0.0:19092"
/// );
/// # Ok::<(), ListenersError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(try_from = "crate::serde::ListenersForm", into = "crate::serde::ListenersForm")
)]
pub struct Listeners {
    bootstrap: ListenAddress,
    brokers: BrokerListeners,
    advertise: HostName,
    advertised: AdvertisedListeners,
}

impl Listeners {
    /// Listeners on those addresses, which clients reach under the host `advertise`.
    ///
    /// # Errors
    ///
    /// [`ListenersError::BootstrapAmongBrokers`] when the bootstrap listener takes a port of the broker listeners.
    pub fn new(
        bootstrap: ListenAddress,
        brokers: BrokerListeners,
        advertise: HostName,
    ) -> Result<Self, ListenersError> {
        let of_bootstrap: Vec<Taken> = Taken::one(bootstrap).into_iter().collect();
        if let Some(address) = Taken::first_shared(&of_bootstrap, &brokers.taken()) {
            return Err(ListenersError::BootstrapAmongBrokers { address });
        }
        Ok(Self {
            bootstrap,
            brokers,
            advertise,
            advertised: AdvertisedListeners::none(),
        })
    }

    /// The address clients connect to first.
    pub fn bootstrap(&self) -> ListenAddress {
        self.bootstrap
    }

    /// Where the brokers listen.
    pub fn brokers(&self) -> &BrokerListeners {
        &self.brokers
    }

    /// The host that clients see in Metadata.
    pub fn advertised_host(&self) -> &HostName {
        &self.advertise
    }

    /// The address that Metadata names for each broker listener whose clients reach it under another port, by the
    /// port it listens on: Kafka's `advertised.listeners`.
    pub fn advertised_listeners(&self) -> &AdvertisedListeners {
        &self.advertised
    }

    /// The same listeners, with the broker listeners of `advertised` named under those addresses.
    #[must_use]
    pub fn with_advertised_listeners(mut self, advertised: AdvertisedListeners) -> Self {
        self.advertised = advertised;
        self
    }

    /// The same listeners, which clients reach under another host.
    #[must_use]
    pub fn with_advertised_host(mut self, advertise: HostName) -> Self {
        self.advertise = advertise;
        self
    }

    /// The first address that one of these listeners and one of `other` would both listen on.
    ///
    /// Two environments that one process runs cannot listen on such an address together.
    /// A listener on port zero takes any free port, and shares none.
    ///
    /// ```
    /// use gaslightmq_environment::prelude::*;
    ///
    /// let on = |bootstrap: &str, brokers: &str| {
    ///     let bootstrap = bootstrap.parse().expect("a listen address");
    ///     let brokers = brokers.parse().expect("broker listeners");
    ///     Listeners::new(bootstrap, brokers, "localhost".parse().expect("a host name"))
    ///         .expect("a bootstrap port outside the ports of the brokers")
    /// };
    /// let staging = on("0.0.0.0:9092", "0.0.0.0:19092-19094");
    /// let tests = on("127.0.0.1:29092", "127.0.0.1:19094-19096");
    /// let demo = on("0.0.0.0:39092", "0.0.0.0:39093-39095");
    ///
    /// assert_eq!(staging.shared_listener(&tests), Some("127.0.0.1:19094".parse()?));
    /// assert_eq!(staging.shared_listener(&demo), None);
    /// # Ok::<(), ListenAddressError>(())
    /// ```
    pub fn shared_listener(&self, other: &Listeners) -> Option<ListenAddress> {
        Taken::first_shared(&self.taken(), &other.taken())
    }

    /// The address that one of these listeners and a listener on `address` would both listen on, such as the
    /// address of a built-in schema registry.
    ///
    /// ```
    /// use gaslightmq_environment::prelude::*;
    ///
    /// let staging = Listeners::new(
    ///     "0.0.0.0:9092".parse()?,
    ///     "0.0.0.0:19092-19094".parse().expect("broker listeners"),
    ///     "localhost".parse().expect("a host name"),
    /// )
    /// .expect("a bootstrap port outside the ports of the brokers");
    ///
    /// assert_eq!(staging.shared_with("127.0.0.1:19093".parse()?), Some("127.0.0.1:19093".parse()?));
    /// assert_eq!(staging.shared_with("127.0.0.1:8081".parse()?), None);
    /// # Ok::<(), ListenAddressError>(())
    /// ```
    pub fn shared_with(&self, address: ListenAddress) -> Option<ListenAddress> {
        let other: Vec<Taken> = Taken::one(address).into_iter().collect();
        Taken::first_shared(&self.taken(), &other)
    }

    /// Every port that these listeners can take.
    pub(crate) fn taken(&self) -> Vec<Taken> {
        let mut taken = self.brokers.taken();
        taken.extend(Taken::one(self.bootstrap));
        taken
    }
}

/// Why addresses are not [`Listeners`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListenersError {
    /// The bootstrap listener and a broker listener would listen on the same port of the same address.
    #[error("the bootstrap listener and a broker listener both listen on {address}")]
    BootstrapAmongBrokers { address: ListenAddress },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(text: &str) -> ListenAddress {
        text.parse().unwrap()
    }

    fn range(text: &str) -> BrokerListeners {
        text.parse().unwrap()
    }

    fn brokers<const N: usize>(ids: [u16; N]) -> [BrokerId; N] {
        ids.map(BrokerId::from)
    }

    fn pinned<const N: usize>(pins: [(u16, &str); N]) -> Result<BrokerListeners, BrokerListenersError> {
        BrokerListeners::pinned(pins.map(|(broker, text)| (BrokerId::from(broker), address(text))))
    }

    #[test]
    fn a_range_is_an_ip_address_and_ports() {
        for text in ["0.0.0.0:19092-19191", "127.0.0.1:19092", "[::]:19092-19094"] {
            let listeners = range(text);
            assert_eq!(listeners.to_string(), text);
            assert!(listeners.as_pinned().is_none());
            assert_eq!(BrokerListeners::try_from(text), Ok(listeners));
        }
        assert_eq!(
            range("0.0.0.0:19092-19191").as_range(),
            Some(("0.0.0.0".parse().unwrap(), "19092-19191".parse().unwrap()))
        );
    }

    #[test]
    fn a_text_that_is_no_range_is_an_error() {
        for text in [
            "",
            "19092-19191",
            "localhost:19092",
            "0.0.0.0",
            "[::]",
            "::1:19092",
            "[0.0.0.0]:19092",
        ] {
            assert_eq!(
                text.parse::<BrokerListeners>(),
                Err(BrokerListenersError::InvalidAddress { input: text.to_owned() }),
                "{text:?}"
            );
        }
        let error = "0.0.0.0:19191-19092".parse::<BrokerListeners>().unwrap_err();
        assert_eq!(
            error,
            BrokerListenersError::InvalidPorts {
                input: "0.0.0.0:19191-19092".to_owned(),
                error: PortRangeError::Backwards {
                    first: 19191,
                    last: 19092
                }
            }
        );
        assert_eq!(
            error.to_string(),
            "broker listeners \"0.0.0.0:19191-19092\": port range 19191-19092 ends before it starts"
        );
    }

    #[test]
    fn a_range_gives_its_ports_in_the_order_of_the_broker_ids() {
        let listeners = range("0.0.0.0:19092-19094");

        let assigned = listeners.assign(brokers([7, 1, 3])).unwrap();
        assert_eq!(
            assigned.into_iter().collect::<Vec<_>>(),
            [
                (BrokerId::from(1), address("0.0.0.0:19092")),
                (BrokerId::from(3), address("0.0.0.0:19093")),
                (BrokerId::from(7), address("0.0.0.0:19094")),
            ]
        );
        // A broker that is named twice is one broker.
        assert_eq!(listeners.assign(brokers([1, 1, 1, 1])).unwrap().len(), 1);
        assert!(listeners.assign([]).unwrap().is_empty());
    }

    #[test]
    fn a_broker_that_is_down_keeps_its_port_and_the_brokers_behind_it_keep_theirs() {
        let listeners = range("0.0.0.0:19092-19094");
        let (first, second, third) = (BrokerId::from(1), BrokerId::from(2), BrokerId::from(3));

        // Broker 2 goes down, and comes back. It is a broker of the cluster all along, so the listeners are asked
        // for the same three brokers before, while and after, and whoever opens them leaves out the one of broker 2
        // while it is down.
        let of_the_cluster = listeners.assign(brokers([1, 2, 3])).unwrap();
        assert_eq!(of_the_cluster[&first], address("0.0.0.0:19092"));
        assert_eq!(of_the_cluster[&second], address("0.0.0.0:19093"));
        assert_eq!(of_the_cluster[&third], address("0.0.0.0:19094"));
        // Asked for the brokers that are up alone, a range gives broker 3 the port of broker 2: a client would
        // lose a broker that never went down. That is why nobody asks for those alone.
        let of_the_live_ones = listeners.assign(brokers([1, 3])).unwrap();
        assert_eq!(of_the_live_ones[&third], of_the_cluster[&second]);
    }

    #[test]
    fn a_range_with_fewer_ports_than_brokers_is_an_error() {
        let error = range("0.0.0.0:19092-19094").assign(brokers([1, 2, 3, 4])).unwrap_err();

        assert_eq!(
            error,
            BrokerListenersError::TooFewPorts {
                brokers: 4,
                ports: "19092-19094".parse().unwrap()
            }
        );
        assert_eq!(
            error.to_string(),
            "4 brokers need a port each, and the range 19092-19094 has 3"
        );
    }

    #[test]
    fn any_port_is_an_ip_address_and_port_zero() {
        for (text, ip) in [
            ("127.0.0.1:0", "127.0.0.1"),
            ("0.0.0.0:0", "0.0.0.0"),
            ("[::1]:0", "::1"),
        ] {
            let listeners = range(text);
            assert_eq!(listeners, BrokerListeners::any_port(ip.parse().unwrap()));
            assert_eq!(listeners.as_any_port(), Some(ip.parse().unwrap()));
            assert_eq!(listeners.as_range(), None);
            assert!(listeners.as_pinned().is_none());
            assert_eq!(listeners.to_string(), text);
        }
        // Port 0 stands alone: in a range it is no port.
        assert!(matches!(
            "127.0.0.1:0-5".parse::<BrokerListeners>(),
            Err(BrokerListenersError::InvalidPorts { .. })
        ));
        assert!(matches!(
            "127.0.0.1:00".parse::<BrokerListeners>(),
            Err(BrokerListenersError::InvalidPorts { .. })
        ));
    }

    #[test]
    fn any_port_gives_every_broker_a_free_port_whatever_its_id() {
        let listeners = range("127.0.0.1:0");

        let assigned = listeners.assign(brokers([7, 1, 3])).unwrap();
        assert_eq!(
            assigned.into_iter().collect::<Vec<_>>(),
            [
                (BrokerId::from(1), address("127.0.0.1:0")),
                (BrokerId::from(3), address("127.0.0.1:0")),
                (BrokerId::from(7), address("127.0.0.1:0")),
            ]
        );
        // Broker 1 leaves and broker 9 joins: the others keep what they asked for, so their listeners stay.
        let assigned = listeners.assign(brokers([3, 7, 9])).unwrap();
        assert_eq!(assigned[&BrokerId::from(3)], address("127.0.0.1:0"));
        assert_eq!(assigned[&BrokerId::from(9)], address("127.0.0.1:0"));
        assert!(listeners.assign([]).unwrap().is_empty());
    }

    #[test]
    fn pinned_brokers_keep_their_address() {
        let listeners = pinned([(1, "0.0.0.0:19092"), (2, "0.0.0.0:19093"), (3, "0.0.0.0:19094")]).unwrap();

        assert!(listeners.as_range().is_none());
        assert_eq!(listeners.as_pinned().unwrap().len(), 3);
        assert_eq!(
            listeners.to_string(),
            "1 on 0.0.0.0:19092, 2 on 0.0.0.0:19093, 3 on 0.0.0.0:19094"
        );
        // Broker 2 is gone, and broker 3 keeps its address.
        let assigned = listeners.assign(brokers([3, 1])).unwrap();
        assert_eq!(assigned[&BrokerId::from(1)], address("0.0.0.0:19092"));
        assert_eq!(assigned[&BrokerId::from(3)], address("0.0.0.0:19094"));
        assert_eq!(assigned.len(), 2);
    }

    #[test]
    fn a_broker_without_a_pin_is_an_error() {
        let listeners = pinned([(1, "0.0.0.0:19092")]).unwrap();
        let error = listeners.assign(brokers([1, 4])).unwrap_err();

        assert_eq!(
            error,
            BrokerListenersError::NotPinned {
                broker: BrokerId::from(4)
            }
        );
        assert_eq!(error.to_string(), "broker 4 is not pinned to an address");
    }

    #[test]
    fn pins_that_do_not_hold_together_are_an_error() {
        assert_eq!(pinned([]), Err(BrokerListenersError::NoBroker));
        assert_eq!(
            pinned([(1, "0.0.0.0:19092"), (1, "0.0.0.0:19093")]),
            Err(BrokerListenersError::PinnedTwice {
                broker: BrokerId::from(1)
            })
        );
        let shared = pinned([(1, "0.0.0.0:19092"), (2, "0.0.0.0:19093"), (3, "127.0.0.1:19092")]).unwrap_err();
        assert_eq!(
            shared,
            BrokerListenersError::SharedAddress {
                first: BrokerId::from(1),
                second: BrokerId::from(3),
                address: address("0.0.0.0:19092")
            }
        );
        assert_eq!(shared.to_string(), "brokers 1 and 3 are both pinned to 0.0.0.0:19092");
        // The system picks both ports, so they differ.
        assert!(pinned([(1, "127.0.0.1:0"), (2, "127.0.0.1:0")]).is_ok());
    }

    #[test]
    fn listeners_hold_a_bootstrap_address_broker_listeners_and_a_host() {
        let host = |text: &str| HostName::new(text).unwrap();
        let listeners =
            Listeners::new(address("0.0.0.0:9092"), range("0.0.0.0:19092-19191"), host("localhost")).unwrap();

        assert_eq!(listeners.bootstrap(), address("0.0.0.0:9092"));
        assert_eq!(listeners.brokers(), &range("0.0.0.0:19092-19191"));
        assert_eq!(listeners.advertised_host(), &host("localhost"));

        let elsewhere = listeners.clone().with_advertised_host(host("gaslight.staging"));
        assert_eq!(elsewhere.advertised_host(), &host("gaslight.staging"));
        assert_eq!(elsewhere.bootstrap(), listeners.bootstrap());
    }

    #[test]
    fn the_bootstrap_listener_takes_no_port_of_a_broker() {
        let host = HostName::new("localhost").unwrap();
        let listeners =
            |bootstrap: &str, brokers: BrokerListeners| Listeners::new(address(bootstrap), brokers, host.clone());

        assert_eq!(
            listeners("127.0.0.1:19100", range("0.0.0.0:19092-19191")),
            Err(ListenersError::BootstrapAmongBrokers {
                address: address("127.0.0.1:19100")
            })
        );
        assert_eq!(
            listeners(
                "0.0.0.0:19093",
                pinned([(1, "0.0.0.0:19092"), (2, "0.0.0.0:19093")]).unwrap()
            ),
            Err(ListenersError::BootstrapAmongBrokers {
                address: address("0.0.0.0:19093")
            })
        );
        // Another IP address, or a port that the system picks, is free.
        assert!(listeners("127.0.0.1:19100", range("10.0.4.27:19092-19191")).is_ok());
        assert!(listeners("0.0.0.0:0", range("0.0.0.0:19092-19191")).is_ok());
        assert!(listeners("127.0.0.1:19092", range("127.0.0.1:0")).is_ok());
        assert!(listeners("127.0.0.1:0", range("127.0.0.1:0")).is_ok());
    }
}
