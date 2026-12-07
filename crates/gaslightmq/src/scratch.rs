//! The scratch of the host in the files of a workspace: `.gaslight/scratch/<environment>.yaml`.

use gaslightmq_control_api::environment::EnvironmentName;
use gaslightmq_control_api::rule::Rule;
use gaslightmq_host::{Scratch, ScratchReadError, ScratchWriteError};
use gaslightmq_workspace_fs::ScratchFiles;

/// The scratch files of a workspace that the process may write, as the scratch of its host.
///
/// The facade hands it to the host only for a workspace of files that is not read-only: without a workspace, and
/// with a read-only one, the live rules live in memory alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkspaceScratch {
    files: ScratchFiles,
}

impl WorkspaceScratch {
    /// The scratch of the host in these scratch files.
    pub(crate) fn new(files: ScratchFiles) -> Self {
        Self { files }
    }
}

impl Scratch for WorkspaceScratch {
    async fn read(&self, environment: &EnvironmentName) -> Result<Vec<Rule>, ScratchReadError> {
        self.files.read(environment).await.map_err(|error| ScratchReadError {
            reason: error.to_string(),
        })
    }

    async fn write(&self, environment: &EnvironmentName, rules: &[Rule]) -> Result<(), ScratchWriteError> {
        self.files
            .write(environment, rules)
            .await
            .map_err(|error| ScratchWriteError {
                reason: error.to_string(),
            })
    }
}
