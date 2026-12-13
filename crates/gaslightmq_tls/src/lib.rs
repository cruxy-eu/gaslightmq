//! The encryption of a connection of the control plane, on a native target.
//!
//! A native client of the control plane encrypts an `https` address itself. This crate holds what it encrypts with:
//! the crypto provider of the build, whom the client trusts, and what was wrong with a certificate that it refused.
//! It is internal: the client offers types of its own, and nothing it offers names this crate.
//!
//! | Item | Is |
//! |---|---|
//! | [`crypto_provider`] | The provider of the build, or the one that the process installed. |
//! | [`Authorities`], [`AuthoritiesError`] | The certificates of authorities that a client trusts in place of those of its machine, read from PEM, and why a text holds none. |
//! | [`ClientEncryption`], [`ClientEncryptionError`] | What a client encrypts its connections with, and why the authorities of the machine did not read. |
//! | [`certificate_refusal`] | What was wrong with the certificate of a connection that failed, if that is why it failed. |
//!
//! # The crypto provider
//!
//! A build picks its provider with a feature, one for each library of cryptography:
//!
//! | Feature | Encrypts with |
//! |---|---|
//! | `rustls-aws-lc-rs`, on by default | `aws-lc-rs`, which offers the post-quantum key exchange `X25519MLKEM768` first. |
//! | `ring` | `ring`, which offers no post-quantum key exchange. |
//!
//! Both on is a valid build, and it encrypts with `aws-lc-rs`. None on does not build.
//! A provider that the program installed for its whole process wins over both.

#[cfg(not(any(feature = "rustls-aws-lc-rs", feature = "ring")))]
compile_error!(
    "gaslightmq_tls needs a crypto provider: turn on the feature `rustls-aws-lc-rs`, the default, or `ring`, \
     such as with `--features ring` beside `--no-default-features`"
);

mod authorities;
mod encryption;
mod provider;
mod refusal;

pub use authorities::{Authorities, AuthoritiesError, ClientEncryptionError};
pub use encryption::ClientEncryption;
pub use provider::crypto_provider;
pub use refusal::certificate_refusal;
