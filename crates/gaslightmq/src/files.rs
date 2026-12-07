//! The files of the workspace of a process.

use std::path::{Path, PathBuf};

use gaslightmq_workspace_fs::Access;

/// The files of the workspace that a process holds: the directory of the workspace, and whether its stores write back.
///
/// A path is such files with every default, so a start takes `"gaslight"` as well as a value of this type.
///
/// ```
/// use gaslightmq::WorkspaceFiles;
/// use gaslightmq::workspace_fs::Access;
///
/// // A workspace that the process writes as its `gaslight.yaml` says, or with each change.
/// let written = WorkspaceFiles::from("gaslight");
/// assert_eq!(written.access, None);
///
/// // A workspace that CI mounted read-only.
/// let mounted = WorkspaceFiles::in_directory("/workspace").read_only();
/// assert_eq!(mounted.access, Some(Access::ReadOnly));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkspaceFiles {
    /// Ours. Required.
    ///
    /// The directory of the workspace: `--workspace` of `gmq`.
    pub directory: PathBuf,
    /// Ours. Default: none, which is what `write_back` of `gaslight.yaml` says, or a write with each change.
    /// What the program says here wins over the file.
    ///
    /// Whether the stores of the workspace write back to its files, and when: `--read-only` and `--write-back` of
    /// `gmq`. A read-only workspace is read and never written, and its live rules live in memory alone.
    pub access: Option<Access>,
}

impl WorkspaceFiles {
    /// The files of the workspace in `directory`, written back as its `gaslight.yaml` says.
    pub fn in_directory(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            access: None,
        }
    }

    /// The same files, read and never written.
    #[must_use]
    pub fn read_only(self) -> Self {
        self.with_access(Access::ReadOnly)
    }

    /// The same files, written back as `access` says, whatever `gaslight.yaml` says.
    #[must_use]
    pub fn with_access(mut self, access: Access) -> Self {
        self.access = Some(access);
        self
    }
}

impl From<&str> for WorkspaceFiles {
    fn from(directory: &str) -> Self {
        Self::in_directory(directory)
    }
}

impl From<String> for WorkspaceFiles {
    fn from(directory: String) -> Self {
        Self::in_directory(directory)
    }
}

impl From<&Path> for WorkspaceFiles {
    fn from(directory: &Path) -> Self {
        Self::in_directory(directory)
    }
}

impl From<PathBuf> for WorkspaceFiles {
    fn from(directory: PathBuf) -> Self {
        Self::in_directory(directory)
    }
}
