//! `gmq health`: whether every environment that a process was started with runs.

use gaslightmq_control_api::{CheckHealth, Health};

use crate::cli::ControlFlags;
use crate::control;
use crate::error::HealthError;

/// Asks the control plane that the flags name whether every environment that its process was started with runs,
/// as `gmq` itself.
///
/// # Errors
///
/// [`HealthError`] when the file of certificate authorities of the flags does not read, no control plane answered,
/// or an environment of the start does not run.
pub(crate) async fn health(flags: &ControlFlags) -> Result<Health, HealthError> {
    let client = control::client(
        flags,
        |path, reason| HealthError::AuthoritiesUnread { path, reason },
        |path, error| HealthError::InvalidAuthorities { path, error },
    )
    .await?;
    client
        .send(CheckHealth {})
        .await
        .map_err(|error| HealthError::Unanswered { error })?
        .map_err(|error| HealthError::Unhealthy { error })
}
