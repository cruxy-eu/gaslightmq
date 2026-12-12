//! `gmq reload`: a process that runs reads the files of its workspace again.

use gaslightmq_control_api::{ReloadWorkspace, Reloaded};

use crate::cli::ReloadFlags;
use crate::control;
use crate::error::ReloadError;

/// Asks the control plane that the flags name to reload the workspace, as `gmq` itself, and to let go of the edits
/// that wait for a save when the flags say so.
///
/// # Errors
///
/// [`ReloadError`] when the file of certificate authorities of the flags does not read, no control plane answered,
/// or it refused the reload.
pub(crate) async fn reload(flags: &ReloadFlags) -> Result<Reloaded, ReloadError> {
    let client = control::client(
        &flags.control,
        |path, reason| ReloadError::AuthoritiesUnread { path, reason },
        |path, error| ReloadError::InvalidAuthorities { path, error },
    )
    .await?;
    client
        .send(ReloadWorkspace {
            discard_unsaved: flags.discard_unsaved,
        })
        .await
        .map_err(|error| ReloadError::Unanswered { error })?
        .map_err(|error| ReloadError::Refused { error })
}
