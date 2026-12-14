//! One endpoint on a socket: it accepts connections, and runs each one in a task of its own.

use std::io;
use std::net::{Ipv6Addr, SocketAddr};
use std::sync::Arc;

use gaslightmq_field::{ClientAddress, Endpoint};
use socket2::SockRef;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tracing::{debug, error, warn};

use crate::{ConnectionHandler, ConnectionNumbers, ListenerConfiguration, ListenerError, Transport};

/// One endpoint, open on a socket.
///
/// A listener accepts the connections of Kafka clients on one address.
/// It gives every connection a number and a [`Transport`],
/// and runs its [`ConnectionHandler`] for that connection, in a task of the connection alone.
///
/// One process holds as many listeners as it has endpoints.
/// The listeners of one proxy share their [`ConnectionNumbers`], and usually their handler.
///
/// # Closing
///
/// A listener is open from [`bind`](Self::bind) until someone [closes](Self::close) it or lets go of it.
/// Closing ends the endpoint as a whole:
///
/// - The address refuses new connections.
/// - Every [`Transport`] that is still open tells its handler so:
///   its [`receive`](Transport::receive) returns [`ReceiveError::ListenerClosed`](crate::ReceiveError::ListenerClosed),
///   and a [`send`](Transport::send) that waits for its client gives up with
///   [`SendError::ListenerClosed`](crate::SendError::ListenerClosed).
///   The handler decides what happens to the connection, and it usually closes it.
///
/// Once [`close`](Self::close) returns, a new listener can [bind](Self::bind) to the address.
/// A listener that someone lets go of closes the same way, a moment later, and nobody waits for its handlers.
///
/// # A handler that panics
///
/// Every connection runs in a task of its own, so a panic in a handler ends that task and closes that connection.
/// The listener reports it and goes on, and the other connections do not notice.
/// Every build of this workspace unwinds on a panic, so that holds in a release build too.
#[derive(Debug)]
pub struct Listener {
    address: SocketAddr,
    endpoint: Endpoint,
    /// The listener is open while this lives. Nothing is ever sent through it.
    open: watch::Sender<()>,
    accepting: JoinHandle<()>,
}

impl Listener {
    /// Opens the endpoint of `configuration`, and accepts connections from then on.
    ///
    /// Every connection gets its number from `numbers`, and `handler` runs it.
    /// The listener accepts in a task of the runtime that the caller runs on, and a connection runs there too.
    ///
    /// # Errors
    ///
    /// [`ListenerError::CannotListen`] when the address cannot take a listener:
    /// another socket holds the port, or the address is not one of this machine.
    ///
    /// # Every address of the machine
    ///
    /// The address `0.0.0.0` stands for every address of the machine, as the listener of a Kafka broker that names
    /// no host does: the listener accepts connections over IPv4 and over IPv6. A client that reaches the machine as
    /// `localhost` therefore connects whichever of `127.0.0.1` and `::1` that name gives it first. On a machine
    /// without IPv6 the listener accepts over IPv4 alone. [`address`](Self::address) is `0.0.0.0` with the port
    /// either way, and a client that came over IPv4 has its IPv4 address.
    pub async fn bind<H: ConnectionHandler>(
        configuration: ListenerConfiguration,
        numbers: ConnectionNumbers,
        handler: H,
    ) -> Result<Self, ListenerError> {
        let requested = configuration.address;
        let failed = |error: io::Error| ListenerError::CannotListen {
            address: requested,
            reason: error.to_string(),
        };
        let socket = listen_on(requested).await.map_err(failed)?;
        // The address is the one that the caller asked for, with the port that the socket got: a socket of both
        // families says that it listens on `[::]`.
        let address = SocketAddr::new(requested.ip(), socket.local_addr().map_err(failed)?.port());
        let (open, closing) = watch::channel(());
        let endpoint = configuration.endpoint;
        let accepting = Accepting {
            socket,
            configuration,
            numbers,
            handler: Arc::new(handler),
            closing: ListenerClosing(closing),
            connections: JoinSet::new(),
        };
        Ok(Self {
            address,
            endpoint,
            open,
            accepting: tokio::spawn(accepting.run()),
        })
    }

    /// The address the listener accepts connections on.
    ///
    /// It names the port the system picked, when the configuration asked for port 0.
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// The endpoint the listener stands for.
    pub const fn endpoint(&self) -> Endpoint {
        self.endpoint
    }

    /// Closes the endpoint, and waits until every connection has ended.
    ///
    /// The address refuses connections from here on, and every open [`Transport`] tells its handler that the listener closed.
    /// The call returns once every handler returned, so nothing of the listener is left behind.
    ///
    /// A client cannot hold the call up: a transport of a closed listener waits for its client no longer than
    /// the [`close_timeout`](ListenerConfiguration::close_timeout), and only when its handler [closes](Transport::close) it.
    /// A handler can: one that waits for something else than its transport, and never returns, keeps the call waiting.
    /// A handler must not make the call itself.
    pub async fn close(self) {
        let Self { open, accepting, .. } = self;
        drop(open);
        // The task ends by itself once the listener is closed. It has no result to hand over.
        let _ = accepting.await;
    }
}

/// How many connections wait at most until the listener accepts them: what a socket of the runtime asks the system
/// for when it opens by itself, as every listener on one address does.
const BACKLOG: u32 = 1024;

/// Opens the socket of a listener on `requested`.
///
/// The unspecified IPv4 address stands for every address of the machine, so its socket takes both families where
/// the machine has IPv6, and IPv4 alone where it has none.
///
/// # Errors
///
/// What the system said, when the address takes no listener. A machine without IPv6 is no error, and a port that
/// another socket holds is one: the listener never takes less than it was asked for without saying so.
async fn listen_on(requested: SocketAddr) -> io::Result<TcpListener> {
    // `0.0.0.0` may be written as an IPv6 address that holds it.
    let ip = requested.ip().to_canonical();
    if ip.is_ipv4() && ip.is_unspecified() {
        match socket_of_both_families() {
            BothFamilies::Socket(socket) => match listen_on_every_address(socket, requested.port()) {
                // The machine has the family, and no address of it: IPv6 is switched off.
                Err(error) if error.kind() == io::ErrorKind::AddrNotAvailable => {}
                listening => return listening,
            },
            BothFamilies::NoIpv6 => {}
        }
    }
    TcpListener::bind(requested).await
}

/// A socket that takes connections over IPv6 and over IPv4, or the answer of a machine that has none.
enum BothFamilies {
    Socket(TcpSocket),
    /// The machine opens no socket of IPv6, or none that takes IPv4 too.
    NoIpv6,
}

/// A socket of IPv6 that takes IPv4 too, which is bound to nothing yet.
fn socket_of_both_families() -> BothFamilies {
    let Ok(socket) = TcpSocket::new_v6() else {
        return BothFamilies::NoIpv6;
    };
    // Some systems give a socket of IPv6 that family alone unless it asks for both, and some never give both.
    match SockRef::from(&socket).set_only_v6(false) {
        Ok(()) => BothFamilies::Socket(socket),
        Err(_) => BothFamilies::NoIpv6,
    }
}

/// Listens with `socket` on `port` of every address of the machine.
///
/// # Errors
///
/// What the system said: another socket holds the port, or the machine has no address of IPv6.
fn listen_on_every_address(socket: TcpSocket, port: u16) -> io::Result<TcpListener> {
    // A listener that closed frees its port at once, as a socket that the runtime opens by itself does.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    socket.bind(SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), port))?;
    socket.listen(BACKLOG)
}

/// Tells the task of a listener and every transport when the listener closes.
#[derive(Debug, Clone)]
pub(crate) struct ListenerClosing(watch::Receiver<()>);

impl ListenerClosing {
    /// Waits until the listener closed. Returns at once when it already has.
    ///
    /// Giving up the wait loses nothing.
    pub async fn closed(&mut self) {
        // The channel carries no value. It ends when the listener closes or someone lets go of it.
        while self.0.changed().await.is_ok() {}
    }
}

/// The task of one listener: it accepts connections until the listener closes.
struct Accepting<H> {
    socket: TcpListener,
    configuration: ListenerConfiguration,
    numbers: ConnectionNumbers,
    handler: Arc<H>,
    closing: ListenerClosing,
    /// The tasks of the connections that are open.
    connections: JoinSet<()>,
}

impl<H: ConnectionHandler> Accepting<H> {
    async fn run(mut self) {
        loop {
            tokio::select! {
                biased;
                () = self.closing.closed() => break,
                // A task that ended leaves before the next connection comes in, so the tasks never pile up.
                Some(ended) = self.connections.join_next() => report(self.configuration.endpoint, ended),
                accepted = self.socket.accept() => match accepted {
                    Ok((stream, address)) => self.open(stream, address),
                    Err(error) => match AcceptFailure::of(&error) {
                        // The connection is gone, and the next one is not worse off for it.
                        AcceptFailure::OfOneConnection => {
                            debug!(endpoint = %self.configuration.endpoint, %error, "a connection failed before the listener accepted it");
                        }
                        // Trying again at once would fail again, and keep the task busy with nothing.
                        AcceptFailure::OfTheListener => {
                            warn!(endpoint = %self.configuration.endpoint, %error, "accepting a connection failed");
                            tokio::select! {
                                () = self.closing.closed() => break,
                                () = tokio::time::sleep(self.configuration.accept_retry_backoff.duration()) => {}
                            }
                        }
                    },
                },
            }
        }
        // Letting go of the socket frees the address, so that it refuses connections while the handlers wind down.
        drop(self.socket);
        while let Some(ended) = self.connections.join_next().await {
            report(self.configuration.endpoint, ended);
        }
    }

    /// Runs the handler for a connection that the socket accepted, in a task of its own.
    fn open(&mut self, stream: TcpStream, address: SocketAddr) {
        // A socket of both families names a client that came over IPv4 by an IPv6 address that holds its IPv4 one.
        let address = SocketAddr::new(address.ip().to_canonical(), address.port());
        // A response is small and its client waits for it, so it leaves at once, as with a Kafka broker.
        // A socket that refuses the option still works.
        let _ = stream.set_nodelay(true);
        let transport = Transport::new(
            self.numbers.assign(),
            ClientAddress::new(address),
            stream,
            &self.configuration,
            self.closing.clone(),
        );
        let handler = Arc::clone(&self.handler);
        self.connections.spawn(async move { handler.handle(transport).await });
    }
}

/// What a failed accept says about the accepts that follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcceptFailure {
    /// One connection failed on its way in: its client gave up, or the network lost it.
    /// The listener accepts the next connection at once.
    OfOneConnection,
    /// The listener itself cannot accept: the process has run out of sockets or of memory, or nobody knows why.
    /// The listener waits before it accepts again.
    OfTheListener,
}

impl AcceptFailure {
    /// Reads `error` by its kind.
    ///
    /// The failures of one connection have a kind of their own.
    /// Running out of sockets has none, so every other error is a failure of the listener:
    /// an error that nobody knows makes the listener wait, and never spin.
    fn of(error: &io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::Interrupted
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::TimedOut => Self::OfOneConnection,
            _ => Self::OfTheListener,
        }
    }
}

/// Says so when the handler of a connection panicked. The connection closed with it, and the listener goes on.
fn report(endpoint: Endpoint, ended: Result<(), JoinError>) {
    if let Err(panicked) = ended
        && panicked.is_panic()
    {
        error!(%endpoint, "the handler of a connection panicked, and the connection closed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_that_failed_on_its_way_in_does_not_make_the_listener_wait() {
        for kind in [
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionRefused,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::HostUnreachable,
            io::ErrorKind::Interrupted,
            io::ErrorKind::NetworkDown,
            io::ErrorKind::NetworkUnreachable,
            io::ErrorKind::TimedOut,
        ] {
            assert_eq!(
                AcceptFailure::of(&io::Error::from(kind)),
                AcceptFailure::OfOneConnection,
                "{kind}"
            );
        }
    }

    /// The numbers the system gives its errors are the same on Linux and macOS for these three.
    #[cfg(unix)]
    #[test]
    fn a_process_out_of_sockets_or_memory_makes_the_listener_wait() {
        const OUT_OF_MEMORY: i32 = 12;
        const TOO_MANY_OPEN_FILES_IN_THE_SYSTEM: i32 = 23;
        const TOO_MANY_OPEN_FILES: i32 = 24;

        for code in [OUT_OF_MEMORY, TOO_MANY_OPEN_FILES_IN_THE_SYSTEM, TOO_MANY_OPEN_FILES] {
            let error = io::Error::from_raw_os_error(code);
            assert_eq!(AcceptFailure::of(&error), AcceptFailure::OfTheListener, "{error}");
        }
    }

    #[test]
    fn an_error_that_nobody_knows_makes_the_listener_wait() {
        let error = io::Error::other("something new");

        assert_eq!(AcceptFailure::of(&error), AcceptFailure::OfTheListener);
    }
}
