//! `gaslight.yaml`: the settings of a workspace.

use std::path::{Path, PathBuf};

use gaslightmq_environment::WorkspaceSettings;

use crate::FileError;
use crate::{disk, text};

/// The file of the settings of a workspace: `gaslight.yaml` in its directory.
///
/// Whoever puts a process together reads it once, when the process starts, next to the flags and the variables.
/// A workspace without the file names no setting, and neither does a file that holds nothing:
/// every setting is then what a flag, a variable, an environment or the default says.
///
/// ```no_run
/// use gaslightmq_workspace_fs::prelude::*;
///
/// # async fn read() -> Result<(), FileError> {
/// let settings = SettingsFile::in_workspace("gaslight").read().await?;
/// for environment in &settings.environments {
///     println!("starts {environment}");
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsFile {
    directory: PathBuf,
}

impl SettingsFile {
    /// The name of the file, in the directory of the workspace.
    pub const NAME: &str = "gaslight.yaml";

    /// The settings file of the workspace in `directory`.
    pub fn in_workspace(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    /// The directory of the workspace.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Reads the settings, on the blocking pool of the runtime.
    ///
    /// # Errors
    ///
    /// [`FileError`] for `gaslight.yaml` when it is there and does not read: the system could not read it, it is no
    /// UTF-8 text, or a key does not read, with the path of that key. A key that the settings do not have does not
    /// read either.
    pub async fn read(&self) -> Result<WorkspaceSettings, FileError> {
        let directory = self.directory.clone();
        let file = PathBuf::from(Self::NAME);
        let read = tokio::task::spawn_blocking(move || disk::read(&directory, Path::new(Self::NAME)));
        let failed = |reason| FileError {
            file: file.clone(),
            reason,
        };
        let bytes = read
            .await
            .map_err(|stopped| failed(format!("the reading stopped before it ended: {stopped}")))?
            .map_err(failed)?;
        let Some(bytes) = bytes else {
            return Ok(WorkspaceSettings::default());
        };
        let text = String::from_utf8(bytes).map_err(|_| failed("the file is no UTF-8 text".to_owned()))?;
        text::settings(&text).map_err(failed)
    }
}

#[cfg(test)]
mod tests {
    use gaslightmq_definition_api::WriteBack;
    use gaslightmq_environment::{ByteSize, RecordingCodec};

    use super::*;

    #[test]
    fn the_settings_name_their_keys_and_leave_the_rest_to_the_defaults() {
        let settings = text::settings(
            "environments: [staging-proxy, orders-sim]\n\
             seed: 1337\n\
             write_back: on-save\n\
             control:\n  listen: 127.0.0.1:7093\n  presence_grace: 30s\n\
             recordings:\n  directory: captures\n  segment_size: 64MiB\n  compression: none\n\
             traffic:\n  client_topics: 20\n",
        )
        .unwrap();

        assert_eq!(settings.environments, ["staging-proxy", "orders-sim"]);
        assert_eq!(settings.seed, Some(1337));
        assert_eq!(settings.write_back, Some(WriteBack::OnSave));
        assert_eq!(settings.control.listen, Some("127.0.0.1:7093".parse().unwrap()));
        assert_eq!(settings.control.presence_grace, Some("30s".parse().unwrap()));
        assert_eq!(settings.control.ping_interval, None);
        assert_eq!(settings.recordings.directory, Some(PathBuf::from("captures")));
        assert_eq!(settings.recordings.segment_size, Some(ByteSize::new(64 << 20)));
        assert_eq!(settings.recordings.compression, Some(RecordingCodec::None));
        assert_eq!(settings.recordings.block_size, None);
        assert_eq!(settings.traffic.client_topics, Some(20));
    }

    #[test]
    fn a_file_of_comments_names_no_setting() {
        assert_eq!(
            text::settings("# nothing set yet\n\n"),
            Ok(WorkspaceSettings::default())
        );
    }

    #[test]
    fn a_key_that_does_not_read_is_named_with_its_path() {
        let error = text::settings("recordings:\n  queue_size: 256MB\n").unwrap_err();
        assert_eq!(
            error,
            "recordings.queue_size: \"256MB\" has the unit \"MB\", and a size has B, KiB, MiB, GiB or TiB"
        );

        // A key of something that GaslightMQ does not do yet is no typo, and the error says so.
        for (text, key) in [
            ("control:\n  token: { file: secrets/control-token }\n", "control.token"),
            ("world:\n  preview_records: 100\n", "world.preview_records"),
        ] {
            assert_eq!(
                text::settings(text),
                Err(format!(
                    "{key}: this key is not read yet: GaslightMQ does not do what it configures, so leave it out"
                ))
            );
        }
    }

    #[tokio::test]
    async fn a_workspace_without_the_file_names_no_setting() -> anyhow::Result<()> {
        let workspace = tempfile::tempdir()?;

        let settings = SettingsFile::in_workspace(workspace.path()).read().await?;

        assert_eq!(settings, WorkspaceSettings::default());
        Ok(())
    }

    #[tokio::test]
    async fn a_file_that_does_not_read_is_named() -> anyhow::Result<()> {
        let workspace = tempfile::tempdir()?;
        std::fs::write(
            workspace.path().join(SettingsFile::NAME),
            "environments: staging-proxy\n",
        )?;

        let error = SettingsFile::in_workspace(workspace.path()).read().await.unwrap_err();

        assert_eq!(error.file, PathBuf::from("gaslight.yaml"));
        assert!(error.reason.starts_with("environments: "), "{}", error.reason);
        Ok(())
    }
}
