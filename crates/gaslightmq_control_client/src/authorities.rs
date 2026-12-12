//! The certificate authorities that a native client trusts in place of those of its machine.

use gaslightmq_tls::{Authorities, AuthoritiesError};

/// The certificate authorities that a native client trusts in place of those of its machine: the
/// [`authorities`](crate::ControlClientConfiguration::authorities) of its configuration.
///
/// They are made from the text of certificates in PEM, one or several, by whoever configures the client: the client
/// reads no file. A certificate that signed itself is its own authority, so a client trusts it by naming it, as it
/// trusts the authority of a reverse proxy that signs its own certificates.
///
/// The value keeps its text, and [hands it out](Self::as_pem) again.
///
/// ```
/// use gaslightmq_control_client::{CertificateAuthorities, CertificateAuthoritiesError, ControlClientConfiguration};
///
/// # fn configure(pem: &str) -> Result<(), CertificateAuthoritiesError> {
/// let mut configuration = ControlClientConfiguration::new("https://gaslight.example.com".parse().expect("an address"));
/// configuration.authorities = Some(CertificateAuthorities::from_pem(pem)?);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertificateAuthorities {
    authorities: Authorities,
}

impl CertificateAuthorities {
    /// Reads the certificates of authorities that `pem` holds. Whatever else the text holds goes by.
    ///
    /// # Errors
    ///
    /// [`CertificateAuthoritiesError::Empty`] when the text holds no certificate,
    /// and [`CertificateAuthoritiesError::Malformed`] when a certificate does not read.
    pub fn from_pem(pem: &str) -> Result<Self, CertificateAuthoritiesError> {
        let authorities = Authorities::from_pem(pem).map_err(|error| match error {
            AuthoritiesError::Empty => CertificateAuthoritiesError::Empty,
            AuthoritiesError::Malformed { reason } => CertificateAuthoritiesError::Malformed { reason },
        })?;
        Ok(Self { authorities })
    }

    /// The text that the certificates were read from, as it was.
    pub fn as_pem(&self) -> &str {
        self.authorities.as_pem()
    }

    /// The authorities, for the encryption of the client.
    pub(crate) fn authorities(&self) -> &Authorities {
        &self.authorities
    }
}

/// Why a text holds no [certificate authorities](CertificateAuthorities).
///
/// ```
/// use gaslightmq_control_client::{CertificateAuthorities, CertificateAuthoritiesError};
///
/// let error = CertificateAuthorities::from_pem("").expect_err("no certificate");
/// assert_eq!(error, CertificateAuthoritiesError::Empty);
/// assert_eq!(error.to_string(), "the text holds no certificate authorities");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CertificateAuthoritiesError {
    /// The text holds no certificate.
    #[error("the text holds no certificate authorities")]
    Empty,
    /// A certificate of the text does not read: it is cut off, or it is no certificate. `reason` says what is wrong.
    #[error("a certificate authority does not read: {reason}")]
    Malformed { reason: String },
}
