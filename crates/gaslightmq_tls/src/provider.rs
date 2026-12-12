//! The crypto provider of the build.

use std::sync::Arc;

use rustls::crypto::CryptoProvider;

/// The crypto provider that every configuration of encryption is built with.
///
/// A provider that the program installed for its whole process wins, so a program that runs GaslightMQ as a part of
/// itself decides. Otherwise it is the provider of the build: `aws-lc-rs` when its feature is on, and `ring` when it
/// is on alone. It never asks the library of TLS to pick one from its own features, which fails with both on.
pub fn crypto_provider() -> Arc<CryptoProvider> {
    CryptoProvider::get_default().cloned().unwrap_or_else(of_the_build)
}

/// The provider of the features of the build.
#[cfg(feature = "rustls-aws-lc-rs")]
fn of_the_build() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// The provider of the features of the build.
#[cfg(all(feature = "ring", not(feature = "rustls-aws-lc-rs")))]
fn of_the_build() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A build without a provider stops at the `compile_error!` of the crate, and this only keeps it to that message.
#[cfg(not(any(feature = "rustls-aws-lc-rs", feature = "ring")))]
fn of_the_build() -> Arc<CryptoProvider> {
    unreachable!("a build without a crypto provider does not compile")
}
