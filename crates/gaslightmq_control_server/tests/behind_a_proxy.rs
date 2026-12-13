//! The control plane behind a reverse proxy that encrypts: a client reaches the real server over `https` and `wss`.
//!
//! The server encrypts nothing itself. The test starts it, and in front of it an [`EncryptingProxy`] of this file,
//! which takes encrypted connections with a certificate that the test makes when it runs, and carries the bytes to
//! the server and back, as the reverse proxy of a deployment does.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use gaslightmq_control_api::prelude::*;
use gaslightmq_control_client::{CertificateAuthorities, ControlClient, ControlClientConfiguration};
use gaslightmq_control_server::prelude::*;
use gaslightmq_host::{Host, HostConfiguration};
use gaslightmq_lie_api::prelude::*;
use gaslightmq_tls::crypto_provider;
use gaslightmq_workspace::prelude::*;
use rcgen::{CertifiedKey, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

/// The address that the server and the proxy listen on, and that the certificate of the test names.
const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Port 0: the system picks a free port, so the tests run side by side.
const ANY_PORT: u16 = 0;

/// The run of the host of the test, as the snapshot writes it.
const RUN: &str = "4be0643f1d98573b97cdca98a65347dd";

#[tokio::test]
async fn a_client_reaches_the_server_over_https_and_wss_through_a_proxy_that_encrypts() -> anyhow::Result<()> {
    let host = Arc::new(Host::new(
        HostConfiguration::default(),
        MemoryContext::new(),
        Lies::of_every_build(),
        RUN.parse()?,
    ));
    let mut configuration = ControlServerConfiguration::default();
    configuration.listen = SocketAddr::new(LOCALHOST, ANY_PORT);
    let server = ControlServer::start(configuration, Arc::clone(&host)).await?;
    let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_string()])?;
    let proxy = EncryptingProxy::start(&certificate, server.address()).await?;
    let mut configuration = ControlClientConfiguration::new(format!("https://{}", proxy.address).parse()?);
    configuration.authorities = Some(CertificateAuthorities::from_pem(&certificate.cert.pem())?);
    let client = ControlClient::new(configuration);

    let health = client.send(CheckHealth {}).await?;
    let mut stream = client.live_stream().await?;
    let first = stream.next().await?;

    assert_eq!(health, Ok(Health::default()));
    let StreamMessage::Snapshot(state) = first else {
        anyhow::bail!("the stream started with {first:?}, and not with the snapshot");
    };
    assert_eq!(state.run, RUN.parse()?);
    stream.close().await;
    server.stop().await;
    Ok(())
}

/// A reverse proxy that encrypts, in front of a control plane, on a free port of `127.0.0.1`.
///
/// It takes every encrypted connection with the certificate of a test, and carries the bytes to the control plane
/// and back.
struct EncryptingProxy {
    address: SocketAddr,
}

impl EncryptingProxy {
    /// Starts the proxy with `certificate`, in front of the control plane at `control_plane`.
    async fn start(certificate: &CertifiedKey<KeyPair>, control_plane: SocketAddr) -> anyhow::Result<Self> {
        let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der()));
        let configuration = ServerConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![certificate.cert.der().clone()], key)?;
        let acceptor = TlsAcceptor::from(Arc::new(configuration));
        let listener = TcpListener::bind(SocketAddr::new(LOCALHOST, ANY_PORT)).await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut encrypted) = acceptor.accept(connection).await else {
                        return;
                    };
                    let Ok(mut plain) = TcpStream::connect(control_plane).await else {
                        return;
                    };
                    let _ = tokio::io::copy_bidirectional(&mut encrypted, &mut plain).await;
                });
            }
        });
        Ok(Self { address })
    }
}
