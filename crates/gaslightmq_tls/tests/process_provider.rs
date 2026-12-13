//! A crypto provider that the program installed for its whole process wins over the provider of the build.
//!
//! This test binary installs one, so it is a binary of its own: no other test runs beside it with that provider.

use std::sync::Arc;

use gaslightmq_tls::{Authorities, ClientEncryption, crypto_provider};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{NamedGroup, ServerConfig};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// The host that the server of the test listens on, and that its certificate names.
const LOCALHOST: &str = "127.0.0.1";

#[tokio::test]
async fn a_provider_of_the_process_with_x25519_alone_agrees_on_x25519() -> anyhow::Result<()> {
    let of_the_build = crypto_provider();
    let with = |names: &[NamedGroup]| CryptoProvider {
        kx_groups: of_the_build
            .kx_groups
            .iter()
            .filter(|group| names.contains(&group.name()))
            .copied()
            .collect(),
        ..(*of_the_build).clone()
    };
    // The server offers the post-quantum key exchange too, where the build has it, and a client of the provider of
    // the build would take it first.
    let server_provider = with(&[NamedGroup::X25519MLKEM768, NamedGroup::X25519]);
    with(&[NamedGroup::X25519])
        .install_default()
        .map_err(|_| anyhow::anyhow!("nothing else in this binary installs a provider"))?;
    let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der()));
    let server = ServerConfig::builder_with_provider(Arc::new(server_provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![certificate.cert.der().clone()], key)?;
    let listener = TcpListener::bind((LOCALHOST, 0)).await?;
    let address = listener.local_addr()?;
    tokio::spawn(async move {
        if let Ok((connection, _)) = listener.accept().await
            && let Ok(mut encrypted) = TlsAcceptor::from(Arc::new(server)).accept(connection).await
        {
            let mut nothing = [0; 1];
            let _ = encrypted.read(&mut nothing).await;
        }
    });
    let encryption = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);

    let connection = TlsConnector::from(encryption.configuration())
        .connect(ServerName::try_from(LOCALHOST)?, TcpStream::connect(address).await?)
        .await?;

    assert_eq!(
        connection
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .map(SupportedKxGroup::name),
        Some(NamedGroup::X25519)
    );
    Ok(())
}
