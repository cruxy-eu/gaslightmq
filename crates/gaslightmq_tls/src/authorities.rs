//! The certificate authorities that a client trusts, read from their text, and the errors of the crate.

use std::fmt;

use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

/// The certificates of authorities that a client trusts in place of those of its machine.
///
/// They are read from the text of certificates in PEM: one or several, each between its `BEGIN CERTIFICATE` and
/// `END CERTIFICATE` lines, and whatever else the text holds goes by. A certificate that signed itself is its own
/// authority, so a client trusts it by naming it. Nothing here reads a file.
///
/// The value keeps its text, and two values are the same when their texts are.
#[derive(Clone)]
pub struct Authorities {
    /// The text that the certificates were read from.
    pem: String,
    /// The certificates, as anchors of trust.
    roots: RootCertStore,
}

impl Authorities {
    /// Reads the certificates of authorities that `pem` holds.
    ///
    /// # Errors
    ///
    /// [`AuthoritiesError::Empty`] when the text holds no certificate,
    /// and [`AuthoritiesError::Malformed`] when a certificate does not read.
    pub fn from_pem(pem: &str) -> Result<Self, AuthoritiesError> {
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(pem.as_bytes()) {
            let certificate = certificate.map_err(|error| AuthoritiesError::Malformed {
                reason: error.to_string(),
            })?;
            roots.add(certificate).map_err(|error| AuthoritiesError::Malformed {
                reason: error.to_string(),
            })?;
        }
        if roots.is_empty() {
            return Err(AuthoritiesError::Empty);
        }
        Ok(Self {
            pem: pem.to_owned(),
            roots,
        })
    }

    /// The text that the certificates were read from, as it was.
    pub fn as_pem(&self) -> &str {
        &self.pem
    }

    /// The certificates, as anchors of trust.
    pub(crate) fn roots(&self) -> &RootCertStore {
        &self.roots
    }
}

impl PartialEq for Authorities {
    fn eq(&self, other: &Self) -> bool {
        self.pem == other.pem
    }
}

impl Eq for Authorities {}

impl fmt::Debug for Authorities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The text says which certificates they are, and the anchors read from it say nothing more.
        f.debug_struct("Authorities")
            .field("certificates", &self.roots.len())
            .finish_non_exhaustive()
    }
}

/// Why a text holds no [certificate authorities](Authorities).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthoritiesError {
    /// The text holds no certificate.
    #[error("the text holds no certificate")]
    Empty,
    /// A certificate of the text does not read: it is cut off, or it is no certificate. `reason` says what is wrong.
    #[error("a certificate does not read: {reason}")]
    Malformed { reason: String },
}

/// Why a client has no [encryption](crate::ClientEncryption) that trusts the authorities of its machine.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientEncryptionError {
    /// The machine did not hand its certificate authorities out. `reason` is what the system said.
    #[error("the authorities of the machine cannot be read: {reason}")]
    MachineAuthoritiesUnread { reason: String },
}
