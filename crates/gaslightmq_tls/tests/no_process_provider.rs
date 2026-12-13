//! An encryption needs no crypto provider of the process.
//!
//! This test binary installs no provider, as a program that never thought of one. With both providers on, the library
//! of TLS cannot pick one from its own features, and a configuration that asks it to fails; with one on, it installs
//! that one for the whole process. Either is a client that asked the library in place of the provider of the build.

use gaslightmq_tls::{Authorities, ClientEncryption};
use rustls::crypto::CryptoProvider;

#[test]
fn an_encryption_is_built_without_a_provider_of_the_process_and_installs_none() -> anyhow::Result<()> {
    assert!(
        CryptoProvider::get_default().is_none(),
        "nothing in this binary installs a provider"
    );
    let certificate = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()])?;

    let _trusting = ClientEncryption::trusting(&Authorities::from_pem(&certificate.cert.pem())?);
    let _trusting_nobody = ClientEncryption::trusting_nobody();
    let _trusting_the_machine = ClientEncryption::trusting_the_machine();

    assert!(
        CryptoProvider::get_default().is_none(),
        "an encryption asked the library of TLS for a provider"
    );
    Ok(())
}
