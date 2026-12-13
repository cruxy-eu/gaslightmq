//! `gmq health` of a control plane behind a reverse proxy that encrypts, over `https`.
//!
//! The process runs a proxy in front of a broker, so the tests need no Docker, and its control plane listens on a
//! free port of `127.0.0.1`. In front of it, an [`EncryptingProxy`] of this file takes encrypted connections with a
//! certificate that the test makes when it runs, and carries the bytes to the control plane and back, as the reverse
//! proxy of a deployment does.

use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::Context;
use gaslightmq_tls::crypto_provider;
use rcgen::{CertifiedKey, KeyPair};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{NamedGroup, ServerConfig};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio_rustls::TlsAcceptor;

/// The binary under test.
const GMQ: &str = env!("CARGO_BIN_EXE_gmq");

/// The host that the control plane and the proxy listen on, and that the certificate of a test names.
const LOCALHOST: &str = "127.0.0.1";

/// The variable that names the file of the certificate authorities of the machine, in place of those that the
/// system holds. A file that is not there, with no directory of [`MACHINE_AUTHORITIES_DIRECTORIES`], is a machine
/// that does not hand its authorities out.
const MACHINE_AUTHORITIES: &str = "SSL_CERT_FILE";

/// The variable that names directories of certificate authorities of the machine, read beside the file of
/// [`MACHINE_AUTHORITIES`]. A runner of CI may set it, so a test of a machine without authorities removes it.
const MACHINE_AUTHORITIES_DIRECTORIES: &str = "SSL_CERT_DIR";

/// The address of a file of certificate authorities that no test writes.
const NO_FILE: &str = "no-such-authorities.pem";

/// The variable in which the recipe that runs the tests names the crypto provider that the build must have:
/// `aws-lc-rs` or `ring`.
const EXPECTED_PROVIDER: &str = "EXPECTED_CRYPTO_PROVIDER";

/// The crypto provider that the build encrypts with is the one that the recipe that runs the tests expects.
///
/// `just test` and `just test-ring` name it in the variable [`EXPECTED_PROVIDER`]: `aws-lc-rs` offers the
/// post-quantum key exchange `X25519MLKEM768`, and `ring` does not. A `ring` build that a default feature leaked into
/// fails here. A run outside the recipes names none, and expects none.
#[test]
fn the_build_encrypts_with_the_provider_that_the_run_expects() -> anyhow::Result<()> {
    let post_quantum = match std::env::var(EXPECTED_PROVIDER).as_deref() {
        Ok("aws-lc-rs") => true,
        Ok("ring") => false,
        Ok(other) => anyhow::bail!("{EXPECTED_PROVIDER} names {other:?}, and neither aws-lc-rs nor ring"),
        Err(_) => return Ok(()),
    };

    let groups = crypto_provider().kx_groups.clone();

    assert_eq!(
        groups.iter().any(|group| group.name() == NamedGroup::X25519MLKEM768),
        post_quantum,
        "{groups:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_health_check_over_https_trusts_the_authorities_of_the_file_that_it_names() -> anyhow::Result<()> {
    let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
    let anywhere = tempfile::tempdir()?;
    let (_gmq, control_plane) = start(anywhere.path()).await?;
    let proxy = EncryptingProxy::start(&certificate, control_plane).await?;
    std::fs::write(anywhere.path().join("proxy-ca.pem"), certificate.cert.pem())?;

    // The file is named relative to the directory that the command runs in.
    let trusting = Command::new(GMQ)
        .args(["health", "--control", &proxy.address(), "--control-ca", "proxy-ca.pem"])
        .current_dir(anywhere.path())
        .output()
        .await?;
    let without = Command::new(GMQ)
        .args(["health", "--control", &proxy.address()])
        .output()
        .await?;

    assert!(
        trusting.status.success(),
        "{}",
        String::from_utf8_lossy(&trusting.stderr)
    );
    assert_eq!(String::from_utf8(trusting.stdout)?, "environment \"broker\" runs\n");
    // The authorities of the machine did not sign the certificate.
    assert!(!without.status.success());
    let said = String::from_utf8(without.stderr)?;
    assert!(said.contains("the control plane is not trusted: "), "{said}");
    Ok(())
}

#[tokio::test]
async fn a_machine_that_does_not_hand_its_authorities_out_trusts_nobody_and_an_http_address_reads_none()
-> anyhow::Result<()> {
    let certificate = rcgen::generate_simple_self_signed([LOCALHOST.to_owned()])?;
    let anywhere = tempfile::tempdir()?;
    let (_gmq, control_plane) = start(anywhere.path()).await?;
    let proxy = EncryptingProxy::start(&certificate, control_plane).await?;
    let no_authorities = anywhere.path().join(NO_FILE);

    let encrypted = Command::new(GMQ)
        .args(["health", "--control", &proxy.address()])
        .env(MACHINE_AUTHORITIES, &no_authorities)
        .env_remove(MACHINE_AUTHORITIES_DIRECTORIES)
        .output()
        .await?;
    // An empty variable names no file of authorities, as one that is not set.
    let plain = Command::new(GMQ)
        .args(["health", "--control", &format!("http://{control_plane}")])
        .env("GMQ_CONTROL_CA", "")
        .env(MACHINE_AUTHORITIES, &no_authorities)
        .env_remove(MACHINE_AUTHORITIES_DIRECTORIES)
        .output()
        .await?;

    assert!(!encrypted.status.success());
    let said = String::from_utf8(encrypted.stderr)?;
    assert!(
        said.contains("the control plane is not trusted: the authorities of the machine cannot be read: "),
        "{said}"
    );
    assert!(plain.status.success(), "{}", String::from_utf8_lossy(&plain.stderr));
    assert_eq!(String::from_utf8(plain.stdout)?, "environment \"broker\" runs\n");
    Ok(())
}

#[tokio::test]
async fn a_file_without_a_certificate_holds_no_authorities_and_asks_nothing() -> anyhow::Result<()> {
    let anywhere = tempfile::tempdir()?;
    let file = anywhere.path().join("proxy-ca.pem");
    std::fs::write(&file, "no certificate here\n")?;

    // Nothing listens at the address: the command reads the file before it asks.
    let health = Command::new(GMQ)
        .args(["health", "--control", "https://gaslight.example.com"])
        .arg("--control-ca")
        .arg(&file)
        .output()
        .await?;

    assert!(!health.status.success());
    assert_eq!(
        String::from_utf8(health.stderr)?,
        format!(
            "the file of certificate authorities {}: the text holds no certificate authorities\n",
            file.display()
        )
    );
    Ok(())
}

#[tokio::test]
async fn a_file_that_is_not_there_does_not_read_also_for_an_http_address() -> anyhow::Result<()> {
    let anywhere = tempfile::tempdir()?;

    let reload = Command::new(GMQ)
        .args(["reload", "--control", "http://127.0.0.1:7092"])
        .env("GMQ_CONTROL_CA", NO_FILE)
        .current_dir(anywhere.path())
        .output()
        .await?;

    assert!(!reload.status.success());
    let said = String::from_utf8(reload.stderr)?;
    assert!(
        said.starts_with(&format!(
            "the file of certificate authorities {NO_FILE} cannot be read: "
        )),
        "{said}"
    );
    Ok(())
}

/// Starts `gmq` in front of a broker of the empty World, in `directory`, with every listener on a free port, and
/// returns the process with the address of its control plane once it is ready.
async fn start(directory: &Path) -> anyhow::Result<(Child, SocketAddr)> {
    let mut gmq = Command::new(GMQ)
        .args(["start", "--simulated"])
        .args(["--listen", "127.0.0.1:0", "--brokers", "127.0.0.1:0"])
        .args(["--advertise", LOCALHOST, "--control-listen", "127.0.0.1:0"])
        .current_dir(directory)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(gmq.stdout.take().context("the output of gmq")?).lines();
    let mut control_plane = None;
    while let Some(line) = lines.next_line().await? {
        if let Some(address) = line.strip_prefix("control plane and UI on http://") {
            control_plane = Some(address.parse()?);
        }
        if line.starts_with("ready") {
            // The process prints nothing more, and the test reads no more of it.
            tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
            return Ok((
                gmq,
                control_plane.context("gmq printed where its control plane listens")?,
            ));
        }
    }
    anyhow::bail!("gmq ended before it was ready")
}

/// A reverse proxy that encrypts, in front of a control plane, on a free port of `127.0.0.1`.
///
/// It takes every encrypted connection with the certificate of a test, and carries the bytes to the control plane
/// and back. A client that refuses the certificate ends its connection in the handshake.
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
        let listener = TcpListener::bind((LOCALHOST, 0)).await?;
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

    /// The `https` address of the control plane behind the proxy.
    fn address(&self) -> String {
        format!("https://{}", self.address)
    }
}
