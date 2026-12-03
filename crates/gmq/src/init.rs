//! `gmq init`: the layout of a new workspace.

use std::path::PathBuf;

use gaslightmq_workspace_fs::{CreateLayoutError, WorkspaceLayout};

use crate::cli::InitFlags;

/// Creates the layout of a workspace in the directory that the flags name, or in the one that the command runs in,
/// and returns what it made or changed, each with the directory of the workspace in front.
///
/// # Errors
///
/// [`CreateLayoutError`] when the directory is a workspace already, or the system did not write something.
pub(crate) async fn init(flags: &InitFlags) -> Result<Vec<PathBuf>, CreateLayoutError> {
    let directory = flags.directory.clone().unwrap_or_else(|| PathBuf::from("."));
    let made = WorkspaceLayout::in_directory(&directory).create().await?;
    Ok(made.into_iter().map(|below| directory.join(below)).collect())
}
