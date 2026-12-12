//! The client of the control plane of a process that runs, which `gmq health` and `gmq reload` ask.

use std::path::PathBuf;

use gaslightmq_control_api::RequestSurface;
use gaslightmq_control_client::{
    CertificateAuthorities, CertificateAuthoritiesError, ControlClient, ControlClientConfiguration,
};

use crate::cli::ControlFlags;

/// The client of the control plane that the flags name, as `gmq` itself.
///
/// It reads the file of certificate authorities that the flags name once, now, also for an `http` address, where
/// nothing uses it. A command turns why the file did not read into an error of its own: `unread` gets the path and
/// what the system said, and `invalid` the path and why the text holds no certificate authorities.
///
/// # Errors
///
/// What `unread` or `invalid` makes, when the flags name a file.
pub(crate) async fn client<E>(
    flags: &ControlFlags,
    unread: impl FnOnce(PathBuf, String) -> E,
    invalid: impl FnOnce(PathBuf, CertificateAuthoritiesError) -> E,
) -> Result<ControlClient, E> {
    let mut configuration = ControlClientConfiguration::new(flags.address());
    configuration.surface = RequestSurface::Cli;
    if let Some(path) = flags.authorities_file() {
        let pem = tokio::fs::read_to_string(path)
            .await
            .map_err(|error| unread(path.to_owned(), error.to_string()))?;
        let authorities = CertificateAuthorities::from_pem(&pem).map_err(|error| invalid(path.to_owned(), error))?;
        configuration.authorities = Some(authorities);
    }
    Ok(ControlClient::new(configuration))
}
