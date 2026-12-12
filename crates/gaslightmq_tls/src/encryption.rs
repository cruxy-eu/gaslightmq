//! What a client encrypts its connections with.

use std::sync::Arc;

use rustls::{ClientConfig, RootCertStore};

use crate::authorities::{Authorities, ClientEncryptionError};
use crate::provider::crypto_provider;

/// What a native client encrypts its connections with: TLS 1.2 and 1.3, the [provider](crypto_provider) of the
/// build, and the checks of a certificate.
///
/// The client takes a certificate that an authority signed which it trusts, that is valid now, and that names the
/// host that it connects to. No setting turns one of these checks off. Whoever ends the encryption picks the lowest
/// version and the ciphers.
///
/// The HTTP client and the WebSocket of a client take the same [configuration](Self::configuration), so both trust
/// the same.
#[derive(Debug, Clone)]
pub struct ClientEncryption {
    configuration: Arc<ClientConfig>,
}

impl ClientEncryption {
    /// Trusts `authorities` alone, and not the authorities of the machine.
    pub fn trusting(authorities: &Authorities) -> Self {
        Self::of(authorities.roots().clone())
    }

    /// Trusts the certificate authorities of the machine, which it reads now.
    ///
    /// A machine that has none hands out none, and the encryption then trusts nobody.
    ///
    /// # Errors
    ///
    /// [`ClientEncryptionError::MachineAuthoritiesUnread`] when the machine does not hand its authorities out.
    pub fn trusting_the_machine() -> Result<Self, ClientEncryptionError> {
        let read = rustls_native_certs::load_native_certs();
        if read.certs.is_empty() && !read.errors.is_empty() {
            let said: Vec<String> = read.errors.iter().map(ToString::to_string).collect();
            return Err(ClientEncryptionError::MachineAuthoritiesUnread {
                reason: said.join("; "),
            });
        }
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(read.certs);
        Ok(Self::of(roots))
    }

    /// Trusts nobody: every certificate is refused.
    ///
    /// It is for a client that does not encrypt, such as one of an `http` address, which needs an encryption all
    /// the same, and for one that could not read the authorities of its machine.
    pub fn trusting_nobody() -> Self {
        Self::of(RootCertStore::empty())
    }

    /// The configuration, as the library of TLS has it.
    pub fn configuration(&self) -> Arc<ClientConfig> {
        Arc::clone(&self.configuration)
    }

    fn of(roots: RootCertStore) -> Self {
        let configuration = ClientConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .expect("the crypto provider of the build or of the process offers TLS 1.2 or 1.3")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self {
            configuration: Arc::new(configuration),
        }
    }
}
