//! The layout of a new workspace: `gaslight.yaml`, the directories of the definitions, and what git ignores.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::SettingsFile;

/// The directories of the definitions that a new workspace starts with, below its directory.
const DEFINITIONS: [&str; 5] = ["environments", "rules", "scenarios", "layouts", "worlds"];

/// The directories of a workspace that git ignores: the secrets, the recordings and what the engine keeps for
/// itself, such as the [scratch files](crate::ScratchFiles).
const IGNORED: [&str; 3] = ["/secrets/", "/recordings/", "/.gaslight/"];

/// The file that tells git what to ignore.
const GITIGNORE: &str = ".gitignore";

/// What `gaslight.yaml` of a new workspace says: nothing yet, and which keys it could name.
const SETTINGS: &str = "\
# The settings of this workspace. Every key is optional, and a key that is not here has its default.
#
# environments: [staging-proxy]   # the environments that `gmq start` starts when it names none
# seed: 1337                      # the seed when no scenario is active
# write_back: each-change         # or on-save: an edit of the UI waits in memory until someone saves
";

/// The layout of a new workspace in a directory: its `gaslight.yaml`, the directories of its definitions, and a
/// `.gitignore` for the directories that git ignores: `secrets/`, `recordings/` and `.gaslight/`.
///
/// It writes no definition. A directory that holds a `gaslight.yaml` is a workspace already, and it changes nothing
/// there. A `.gitignore` that is there keeps its lines, and gets those that it lacks.
///
/// ```no_run
/// use gaslightmq_workspace_fs::prelude::*;
///
/// # async fn created() -> Result<(), CreateLayoutError> {
/// for path in WorkspaceLayout::in_directory("gaslight").create().await? {
///     println!("created {}", path.display());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceLayout {
    directory: PathBuf,
}

impl WorkspaceLayout {
    /// The layout of a new workspace in `directory`, which is made when it is not there.
    pub fn in_directory(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    /// The directory of the workspace.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Makes the layout, on the blocking pool of the runtime, and returns what it made or changed, below the
    /// directory of the workspace, in that order: the directories, `.gitignore`, and `gaslight.yaml` last.
    ///
    /// # Errors
    ///
    /// - [`CreateLayoutError::AlreadyAWorkspace`] when the directory holds a `gaslight.yaml`. Nothing changed.
    /// - [`CreateLayoutError::NotWritten`] when the system did not make a directory or write a file. What came before
    ///   it is there, and `gaslight.yaml` is not, so the command can run again.
    pub async fn create(&self) -> Result<Vec<PathBuf>, CreateLayoutError> {
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || create(&directory))
            .await
            .map_err(|stopped| CreateLayoutError::NotWritten {
                path: self.directory.clone(),
                reason: format!("the writing stopped before it ended: {stopped}"),
            })?
    }
}

/// Why a [`WorkspaceLayout`] was not made.
///
/// ```
/// use gaslightmq_workspace_fs::prelude::*;
///
/// let error = CreateLayoutError::AlreadyAWorkspace { directory: "gaslight".into() };
/// assert_eq!(error.to_string(), "gaslight holds a gaslight.yaml already: it is a workspace");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CreateLayoutError {
    /// The directory holds a `gaslight.yaml`, so it is a workspace already.
    #[error("{} holds a gaslight.yaml already: it is a workspace", .directory.display())]
    AlreadyAWorkspace { directory: PathBuf },
    /// The system did not make a directory or write a file. `reason` is what it said.
    #[error("{} was not written: {reason}", .path.display())]
    NotWritten { path: PathBuf, reason: String },
}

/// Makes the layout in `directory`. Everything here blocks.
fn create(directory: &Path) -> Result<Vec<PathBuf>, CreateLayoutError> {
    let not_written = |path: &Path| {
        let path = path.to_path_buf();
        move |error: io::Error| CreateLayoutError::NotWritten {
            path,
            reason: error.to_string(),
        }
    };
    let settings = directory.join(SettingsFile::NAME);
    if settings.exists() {
        return Err(CreateLayoutError::AlreadyAWorkspace {
            directory: directory.to_path_buf(),
        });
    }
    fs::create_dir_all(directory).map_err(not_written(directory))?;

    let mut made = Vec::new();
    for below in DEFINITIONS {
        let path = directory.join(below);
        if !path.is_dir() {
            fs::create_dir(&path).map_err(not_written(&path))?;
            made.push(PathBuf::from(below));
        }
    }

    let gitignore = directory.join(GITIGNORE);
    let ignored = match fs::read_to_string(&gitignore) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(not_written(&gitignore)(error)),
    };
    let lacking: Vec<&str> = IGNORED
        .into_iter()
        .filter(|line| !ignored.lines().any(|ignored| ignored.trim() == *line))
        .collect();
    if !lacking.is_empty() {
        let mut lines = String::new();
        if !ignored.is_empty() && !ignored.ends_with('\n') {
            lines.push('\n');
        }
        for line in lacking {
            lines.push_str(line);
            lines.push('\n');
        }
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&gitignore)
            .map_err(not_written(&gitignore))?;
        file.write_all(lines.as_bytes()).map_err(not_written(&gitignore))?;
        made.push(PathBuf::from(GITIGNORE));
    }

    // Last, and only when nobody wrote one in between: a directory with `gaslight.yaml` is a workspace.
    let written = fs::OpenOptions::new().write(true).create_new(true).open(&settings);
    let mut file = match written {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return Err(CreateLayoutError::AlreadyAWorkspace {
                directory: directory.to_path_buf(),
            });
        }
        Err(error) => return Err(not_written(&settings)(error)),
    };
    file.write_all(SETTINGS.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(not_written(&settings))?;
    made.push(PathBuf::from(SettingsFile::NAME));
    Ok(made)
}

#[cfg(test)]
mod tests {
    use gaslightmq_environment::WorkspaceSettings;

    use super::*;
    use crate::ScratchFiles;

    #[tokio::test]
    async fn a_new_workspace_has_its_settings_the_directories_of_its_definitions_and_what_git_ignores()
    -> anyhow::Result<()> {
        let parent = tempfile::tempdir()?;
        let directory = parent.path().join("gaslight");

        let made = WorkspaceLayout::in_directory(&directory).create().await?;

        assert_eq!(
            made,
            [
                "environments",
                "rules",
                "scenarios",
                "layouts",
                "worlds",
                ".gitignore",
                "gaslight.yaml"
            ]
            .map(PathBuf::from)
        );
        for below in DEFINITIONS {
            assert!(directory.join(below).is_dir(), "{below}");
        }
        assert_eq!(
            fs::read_to_string(directory.join(".gitignore"))?,
            "/secrets/\n/recordings/\n/.gaslight/\n"
        );
        // The settings name nothing, and every setting has its default.
        let settings = SettingsFile::in_workspace(&directory).read().await?;
        assert_eq!(settings, WorkspaceSettings::default());
        // The scratch files are in a directory that git ignores.
        assert!(ScratchFiles::DIRECTORY.starts_with(".gaslight/"));
        Ok(())
    }

    #[tokio::test]
    async fn a_directory_that_holds_a_gaslight_yaml_is_a_workspace_already_and_stays_as_it_is() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let settings = directory.path().join(SettingsFile::NAME);
        fs::write(&settings, "seed: 1337\n")?;

        let error = WorkspaceLayout::in_directory(directory.path())
            .create()
            .await
            .unwrap_err();

        assert_eq!(
            error,
            CreateLayoutError::AlreadyAWorkspace {
                directory: directory.path().to_path_buf()
            }
        );
        assert_eq!(fs::read_to_string(&settings)?, "seed: 1337\n");
        assert!(!directory.path().join("rules").exists());
        Ok(())
    }

    #[tokio::test]
    async fn a_gitignore_that_is_there_keeps_its_lines_and_gets_those_it_lacks() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let gitignore = directory.path().join(".gitignore");
        fs::write(&gitignore, "target/\n/recordings/")?;
        fs::create_dir(directory.path().join("rules"))?;

        let made = WorkspaceLayout::in_directory(directory.path()).create().await?;

        assert_eq!(
            fs::read_to_string(&gitignore)?,
            "target/\n/recordings/\n/secrets/\n/.gaslight/\n"
        );
        // A directory that was there is not made again.
        assert!(!made.contains(&PathBuf::from("rules")));
        Ok(())
    }
}
