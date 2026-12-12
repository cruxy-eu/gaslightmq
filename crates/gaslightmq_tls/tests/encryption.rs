//! What a client trusts, what it says of a certificate that it refused, and which provider the build encrypts with.
//!
//! Every test makes the certificate of its server when it runs: a certificate that signed itself, so a client that
//! names it trusts it. The server takes one connection after another, on a free port of `127.0.0.1`.

use std::net::SocketAddr;
use std::sync::Arc;

use rcgen::{CertifiedKey, KeyPair};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{NamedGroup, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use gaslightmq_tls::{Authorities, AuthoritiesError, ClientEncryption, certificate_refusal, crypto_provider};

/// The host that the servers of the tests listen on, and that their certificates name.
const LOCALHOST: &str = "127.0.0.1";

/// A host that no server of the tests listens on.
const ELSEWHERE: &str = "gaslight.example.com";

mod authorities {
    use super::*;

    #[test]
    fn text_with_one_certificate_reads_and_keeps_its_text() -> anyhow::Result<()> {
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let pem = certificate.cert.pem();

        let authorities = Authorities::from_pem(&pem)?;

        assert_eq!(authorities.as_pem(), pem);
        Ok(())
    }

    #[test]
    fn text_with_several_certificates_reads() -> anyhow::Result<()> {
        let first = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let second = rcgen::generate_simple_self_signed([ELSEWHERE.to_owned()])?;
        let pem = format!("{}{}", first.cert.pem(), second.cert.pem());

        let authorities = Authorities::from_pem(&pem)?;

        assert_eq!(authorities.as_pem(), pem);
        Ok(())
    }

    #[test]
    fn text_without_a_certificate_is_empty() -> anyhow::Result<()> {
        // The key of a certificate is PEM too, and no certificate.
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;

        for text in [
            "",
            "authorities of the machine",
            &certificate.signing_key.serialize_pem(),
        ] {
            assert_eq!(Authorities::from_pem(text), Err(AuthoritiesError::Empty), "{text:?}");
        }
        Ok(())
    }

    #[test]
    fn a_certificate_that_is_cut_off_is_malformed() -> anyhow::Result<()> {
        let pem = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?.cert.pem();
        let cut_off = &pem[..pem.len() / 2];

        let error = Authorities::from_pem(cut_off).expect_err("half a certificate");

        assert!(matches!(error, AuthoritiesError::Malformed { .. }), "{error}");
        Ok(())
    }
}

mod refusal {
    use super::*;

    #[tokio::test]
    async fn a_client_that_trusts_the_certificate_of_the_server_connects() -> anyhow::Result<()> {
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let server = EncryptingServer::start(&certificate, crypto_provider()).await?;
        let encryption = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);

        let connected = server.connect(&encryption, LOCALHOST).await;

        assert!(connected.is_ok(), "{connected:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_certificate_that_no_trusted_authority_signed_is_refused_with_a_reason() -> anyhow::Result<()> {
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let another = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let server = EncryptingServer::start(&certificate, crypto_provider()).await?;
        let encryption = ClientEncryption::trusting(&Authorities::from_pem(&another.cert.pem())?);

        let failure = server
            .connect(&encryption, LOCALHOST)
            .await
            .expect_err("an authority that nobody trusts");

        let refusal = certificate_refusal(&failure);
        assert!(refusal.is_some(), "{failure}");
        Ok(())
    }

    #[tokio::test]
    async fn a_certificate_that_names_another_host_is_refused_with_a_reason() -> anyhow::Result<()> {
        let certificate = rcgen::generate_simple_self_signed([ELSEWHERE.to_owned()])?;
        let server = EncryptingServer::start(&certificate, crypto_provider()).await?;
        let encryption = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);

        let failure = server
            .connect(&encryption, LOCALHOST)
            .await
            .expect_err("a certificate of another host");

        let refusal = certificate_refusal(&failure);
        assert!(refusal.is_some(), "{failure}");
        Ok(())
    }

    #[tokio::test]
    async fn a_server_that_does_not_encrypt_gives_no_reason_of_a_certificate() -> anyhow::Result<()> {
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let encryption = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);
        let listener = TcpListener::bind((LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        // A plain web server, which reads the greeting of the client and answers it in plain text.
        tokio::spawn(async move {
            let Ok((mut connection, _)) = listener.accept().await else {
                return;
            };
            let mut greeting = [0; 512];
            let _ = connection.read(&mut greeting).await;
            let _ = connection
                .write_all(b"HTTP/1.1 400 Bad Request\r\nconnection: close\r\n\r\n")
                .await;
        });

        let failure = TlsConnector::from(encryption.configuration())
            .connect(ServerName::try_from(LOCALHOST)?, TcpStream::connect(address).await?)
            .await
            .expect_err("plain text, and no encryption");

        assert_eq!(certificate_refusal(&failure), None, "{failure}");
        Ok(())
    }
}

mod provider {
    use super::*;

    #[cfg(feature = "rustls-aws-lc-rs")]
    #[tokio::test]
    async fn the_first_key_exchange_is_post_quantum_and_a_connection_agrees_on_it() -> anyhow::Result<()> {
        use rustls::crypto::SupportedKxGroup;

        let provider = crypto_provider();
        let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
        let post_quantum_alone = CryptoProvider {
            kx_groups: provider
                .kx_groups
                .iter()
                .filter(|group| group.name() == NamedGroup::X25519MLKEM768)
                .copied()
                .collect(),
            ..(*provider).clone()
        };
        let server = EncryptingServer::start(&certificate, Arc::new(post_quantum_alone)).await?;
        let encryption = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);

        let connection = server.connect(&encryption, LOCALHOST).await?;

        assert_eq!(
            provider.kx_groups.first().map(|group| group.name()),
            Some(NamedGroup::X25519MLKEM768)
        );
        assert_eq!(
            connection
                .get_ref()
                .1
                .negotiated_key_exchange_group()
                .map(SupportedKxGroup::name),
            Some(NamedGroup::X25519MLKEM768)
        );
        Ok(())
    }

    #[cfg(all(feature = "ring", not(feature = "rustls-aws-lc-rs")))]
    #[test]
    fn no_key_exchange_is_post_quantum_so_no_server_offers_one() {
        let provider = crypto_provider();
        let post_quantum_alone = CryptoProvider {
            kx_groups: provider
                .kx_groups
                .iter()
                .filter(|group| group.name() == NamedGroup::X25519MLKEM768)
                .copied()
                .collect(),
            ..(*provider).clone()
        };

        // A server that offers that key exchange alone offers none, and takes no connection.
        let server =
            ServerConfig::builder_with_provider(Arc::new(post_quantum_alone)).with_safe_default_protocol_versions();

        assert!(
            provider
                .kx_groups
                .iter()
                .all(|group| group.name() != NamedGroup::X25519MLKEM768),
            "{:?}",
            provider.kx_groups
        );
        assert!(server.is_err(), "a server without a key exchange");
    }
}

/// A server that encrypts with a certificate of a test, on a free port of `127.0.0.1`.
///
/// It takes every connection, and holds it open until the client lets go of it.
struct EncryptingServer {
    address: SocketAddr,
}

impl EncryptingServer {
    /// Starts the server with `certificate`, and the key exchanges and ciphers of `provider`.
    async fn start(certificate: &CertifiedKey<KeyPair>, provider: Arc<CryptoProvider>) -> anyhow::Result<Self> {
        let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der()));
        let configuration = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![certificate.cert.der().clone()], key)?;
        let acceptor = TlsAcceptor::from(Arc::new(configuration));
        let listener = TcpListener::bind((LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if let Ok(mut encrypted) = acceptor.accept(connection).await {
                        let mut nothing = [0; 1];
                        let _ = encrypted.read(&mut nothing).await;
                    }
                });
            }
        });
        Ok(Self { address })
    }

    /// Connects to the server with `encryption`, as a client of `host`.
    async fn connect(
        &self,
        encryption: &ClientEncryption,
        host: &'static str,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let name = ServerName::try_from(host).map_err(std::io::Error::other)?;
        TlsConnector::from(encryption.configuration())
            .connect(name, TcpStream::connect(self.address).await?)
            .await
    }
}
