//! The scratch files of a workspace: the definitions of the live rules of each environment, so that a crash does not
//! lose them.

use std::path::{Path, PathBuf};

use gaslightmq_environment::EnvironmentName;
use gaslightmq_rule::Rule;

use crate::document::Document;
use crate::{FileError, disk, text};

/// The scratch files of the workspace in a directory: `.gaslight/scratch/<environment>.yaml`, one for each
/// environment that has live rules.
///
/// A scratch file holds the live rules of its environment as a list, in the one written form that a file in `rules/`
/// holds them in: definitions alone, and no armed state. Git ignores the directory, and the stores of the workspace
/// never read it. A process that may write its workspace writes the file whenever a live rule of the environment
/// changes, and reads it when the environment starts.
///
/// ```no_run
/// use gaslightmq_environment::EnvironmentName;
/// use gaslightmq_workspace_fs::prelude::*;
///
/// # async fn restarted() -> Result<(), FileError> {
/// let scratch = ScratchFiles::in_workspace("gaslight");
/// let orders: EnvironmentName = "orders-sim".parse().expect("an environment name");
/// for rule in scratch.read(&orders).await? {
///     println!("live rule {}", rule.name());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchFiles {
    directory: PathBuf,
}

impl ScratchFiles {
    /// The directory of the scratch files, below the directory of the workspace.
    pub const DIRECTORY: &str = ".gaslight/scratch";

    /// The scratch files of the workspace in `directory`.
    pub fn in_workspace(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }

    /// The directory of the workspace.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// The scratch file of an environment, below the directory of the workspace:
    /// `.gaslight/scratch/orders-sim.yaml`.
    pub fn file_of(environment: &EnvironmentName) -> PathBuf {
        Path::new(Self::DIRECTORY).join(format!("{}.yaml", environment.as_str()))
    }

    /// The scratch file of an environment that did not read, set aside below the directory of the workspace:
    /// `.gaslight/scratch/orders-sim.unreadable.yaml`. No environment name holds a `.`, so it is no scratch file.
    pub fn unreadable_file_of(environment: &EnvironmentName) -> PathBuf {
        Path::new(Self::DIRECTORY).join(format!("{}.unreadable.yaml", environment.as_str()))
    }

    /// The live rules of the scratch file of an environment, in its order, or none when there is no file.
    ///
    /// A file whose text does not read, such as one that someone edited by hand, is set aside as the
    /// [unreadable file](Self::unreadable_file_of) of the environment, in the place of an older one, so that the next
    /// write does not lose the live rules it holds.
    ///
    /// # Errors
    ///
    /// [`FileError`] for the scratch file when it is there and does not read: the system could not read it, or it is
    /// no UTF-8 text, or a rule does not read, with the path of its key. The reason then says where the file went,
    /// or that the system did not set it aside.
    pub async fn read(&self, environment: &EnvironmentName) -> Result<Vec<Rule>, FileError> {
        let directory = self.directory.clone();
        let file = Self::file_of(environment);
        let failed = |reason| FileError {
            file: file.clone(),
            reason,
        };
        let read = {
            let file = file.clone();
            tokio::task::spawn_blocking(move || disk::read(&directory, &file))
        };
        let bytes = read
            .await
            .map_err(|stopped| failed(format!("the reading stopped before it ended: {stopped}")))?
            .map_err(failed)?;
        let Some(bytes) = bytes else {
            return Ok(Vec::new());
        };
        let read = match String::from_utf8(bytes) {
            Ok(text) => text::read::<Rule>(&text).map_err(|errors| errors.join("; ")),
            Err(_) => Err("the file is no UTF-8 text".to_owned()),
        };
        match read {
            Ok(read) => Ok(read.definitions),
            Err(reason) => Err(failed(self.set_aside(environment, reason).await)),
        }
    }

    /// Renames the scratch file of an environment that did not read to its unreadable file, over an older one, and
    /// returns `reason` with where the file went, or why it stayed where it was.
    async fn set_aside(&self, environment: &EnvironmentName, reason: String) -> String {
        let directory = self.directory.clone();
        let file = Self::file_of(environment);
        let aside = Self::unreadable_file_of(environment);
        let renamed = {
            let aside = aside.clone();
            tokio::task::spawn_blocking(move || {
                std::fs::rename(directory.join(&file), directory.join(&aside)).map_err(|error| error.to_string())
            })
        };
        match renamed.await {
            Ok(Ok(())) => format!(
                "{reason}; the file was set aside as {}, and the next change writes a new one",
                aside.display()
            ),
            Ok(Err(refused)) => format!("{reason}; the file was not set aside: {refused}"),
            Err(stopped) => {
                format!("{reason}; the file was not set aside: the renaming stopped before it ended: {stopped}")
            }
        }
    }

    /// Replaces the scratch file of an environment by one that holds `rules`, in their order, in one step.
    /// With no rule, the file goes.
    ///
    /// # Errors
    ///
    /// [`FileError`] for the scratch file when a rule does not write, or the system did not write or remove the file.
    /// The file is then as it was.
    pub async fn write(&self, environment: &EnvironmentName, rules: &[Rule]) -> Result<(), FileError> {
        let file = Self::file_of(environment);
        let failed = |reason| FileError {
            file: file.clone(),
            reason,
        };
        let text = listed(rules).map_err(failed)?;
        let directory = self.directory.clone();
        let written = {
            let file = file.clone();
            tokio::task::spawn_blocking(move || match text {
                Some(text) => disk::replace(&directory, &file, &text),
                None => disk::remove_if_there(&directory, &file),
            })
        };
        written
            .await
            .map_err(|stopped| failed(format!("the writing stopped before it ended: {stopped}")))?
            .map_err(failed)
    }
}

/// The text of a list of rules, each in its one written form, or `None` for no rule.
fn listed(rules: &[Rule]) -> Result<Option<String>, String> {
    if rules.is_empty() {
        return Ok(None);
    }
    let mut listed = String::new();
    for rule in rules {
        let written = text::written(rule)?;
        let document = Document::parse(&listed).map_err(|unreadable| unreadable.reason)?;
        listed = document
            .append(&listed, &written)
            .map_err(|_| "a list in block style never holds a list in flow style".to_owned())?;
    }
    Ok(Some(listed))
}

#[cfg(test)]
mod tests {
    use gaslightmq_clock::TimeSpan;
    use gaslightmq_kernel::prelude::*;
    use gaslightmq_lie::prelude::*;
    use gaslightmq_selector::prelude::*;

    use super::*;

    /// How long the live rule of the tests holds a Produce.
    const HOLD: TimeSpan = TimeSpan::from_millis(20);

    fn orders() -> EnvironmentName {
        "orders-sim".parse().expect("an environment name")
    }

    fn hold_produce() -> Rule {
        Rule::new(
            "hold-produce".parse().expect("a rule name"),
            Conditions::from(Condition::is(ApiKey::PRODUCE)),
            TimingLie::new().with_delay(HOLD),
        )
    }

    fn hold_fetch() -> Rule {
        Rule::new(
            "hold-fetch".parse().expect("a rule name"),
            Conditions::from(Condition::is(ApiKey::FETCH)),
            TimingLie::new().with_delay(HOLD),
        )
    }

    #[tokio::test]
    async fn the_live_rules_of_an_environment_read_back_as_they_were_written() -> anyhow::Result<()> {
        let workspace = tempfile::tempdir()?;
        let scratch = ScratchFiles::in_workspace(workspace.path());
        let rules = [hold_fetch(), hold_produce()];

        scratch.write(&orders(), &rules).await?;

        assert_eq!(scratch.read(&orders()).await?, rules);
        // A list of rules in the form of a file in `rules/`.
        let text = std::fs::read_to_string(workspace.path().join(".gaslight/scratch/orders-sim.yaml"))?;
        assert_eq!(
            text,
            "- name: hold-fetch\n  selector:\n    api: Fetch\n  action:\n    lie: timing\n    delay: 20ms\n\
             - name: hold-produce\n  selector:\n    api: Produce\n  action:\n    lie: timing\n    delay: 20ms\n"
        );
        Ok(())
    }

    #[tokio::test]
    async fn no_live_rule_leaves_no_file() -> anyhow::Result<()> {
        let workspace = tempfile::tempdir()?;
        let scratch = ScratchFiles::in_workspace(workspace.path());
        let file = workspace.path().join(ScratchFiles::file_of(&orders()));

        // An environment that never had a live rule has no file, and writes none.
        scratch.write(&orders(), &[]).await?;
        assert!(!file.exists());
        assert_eq!(scratch.read(&orders()).await?, []);

        // Its last live rule goes, and so does the file.
        scratch.write(&orders(), &[hold_produce()]).await?;
        assert!(file.exists());
        scratch.write(&orders(), &[]).await?;
        assert!(!file.exists());
        Ok(())
    }

    #[tokio::test]
    async fn a_scratch_file_that_does_not_read_is_set_aside_and_no_write_loses_it() -> anyhow::Result<()> {
        let workspace = tempfile::tempdir()?;
        let scratch = ScratchFiles::in_workspace(workspace.path());
        let file = ScratchFiles::file_of(&orders());
        let aside = ScratchFiles::unreadable_file_of(&orders());
        // Someone edited the file by hand, with a typo, and an earlier start set another file aside already.
        let edited = "- name: slow\n  selector: fetches\n  action: { lie: silence }\n  trigger:\n    every: 0\n";
        std::fs::create_dir_all(workspace.path().join(ScratchFiles::DIRECTORY))?;
        std::fs::write(workspace.path().join(&file), edited)?;
        std::fs::write(workspace.path().join(&aside), "- older\n")?;

        let error = scratch.read(&orders()).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            ".gaslight/scratch/orders-sim.yaml: [0].trigger.every: a count is at least one; the file was set aside \
             as .gaslight/scratch/orders-sim.unreadable.yaml, and the next change writes a new one"
        );
        assert_eq!(error.file, file);
        // The next change writes a new file, and the edit stays where it was set aside.
        scratch.write(&orders(), &[hold_produce()]).await?;
        assert_eq!(scratch.read(&orders()).await?, [hold_produce()]);
        assert_eq!(std::fs::read_to_string(workspace.path().join(&aside))?, edited);
        Ok(())
    }
}
