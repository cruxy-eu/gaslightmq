//! A step of a CI file, as the runner of that file runs it on the machine of the test.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use futures::StreamExt;
use serde::Deserialize;
use testcontainers::bollard::Docker;
use testcontainers::bollard::query_parameters::{LogsOptionsBuilder, RemoveContainerOptionsBuilder};
use tokio::process::Command;

/// The shell that runs the script of a step, and its flags: the script ends at the command that fails first, as on
/// the runner of a workflow.
const SHELL: &str = "sh";
const UNTIL_THE_FIRST_FAILURE: [&str; 2] = ["-e", "-c"];

/// The part of a workflow of GitHub Actions that the crate reads: the steps of its jobs, with what each runs.
#[derive(Debug, Deserialize)]
struct Workflow {
    #[serde(default)]
    jobs: BTreeMap<String, Job>,
}

#[derive(Debug, Deserialize)]
struct Job {
    #[serde(default)]
    steps: Vec<Step>,
}

#[derive(Debug, Deserialize)]
struct Step {
    name: Option<String>,
    run: Option<String>,
}

/// One step of a workflow of GitHub Actions that an example hands its reader: its name, and the script that it runs.
///
/// A test runs the script as the file writes it, so the file that a reader copies is the one that was tested.
/// The script runs on the machine of the test, as it runs on the runner of the workflow: what it publishes there,
/// such as the ports of a container, it publishes on the machine of the test.
///
/// ```no_run
/// use gaslightmq_test_clients::WorkflowStep;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), gaslightmq_test_clients::WorkflowStepError> {
/// let step = WorkflowStep::read("ci/github-actions.yaml", "Start the fake cluster and activate the scenario").await?;
/// let fake_cluster = step.start_in(".").await?;
/// // … the tests of the reader run against what the step started …
/// fake_cluster.remove().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowStep {
    name: String,
    script: String,
}

impl WorkflowStep {
    /// Read the step that the workflow in `file` calls `name`.
    ///
    /// # Errors
    ///
    /// [`WorkflowStepError::Unreadable`] when the file is no workflow, and [`WorkflowStepError::NoSuchStep`] when
    /// no job of it has a step of that name that runs a script.
    pub async fn read(file: impl AsRef<Path>, name: &str) -> Result<Self, WorkflowStepError> {
        let file = file.as_ref();
        let unreadable = |reason: String| WorkflowStepError::Unreadable {
            file: file.to_path_buf(),
            reason,
        };
        let text = tokio::fs::read_to_string(file)
            .await
            .map_err(|error| unreadable(error.to_string()))?;
        Self::of(&text, name)
            .map_err(unreadable)?
            .ok_or_else(|| WorkflowStepError::NoSuchStep {
                file: file.to_path_buf(),
                step: name.to_owned(),
            })
    }

    /// The step that the workflow of `text` calls `name`, or `None` when it has no such step that runs a script.
    ///
    /// # Errors
    ///
    /// Why the text is no workflow.
    fn of(text: &str, name: &str) -> Result<Option<Self>, String> {
        let workflow: Workflow = serde_saphyr::from_str(text).map_err(|error| error.to_string())?;
        Ok(workflow
            .jobs
            .into_values()
            .flat_map(|job| job.steps)
            .filter(|step| step.name.as_deref() == Some(name))
            .find_map(|step| step.run)
            .map(|script| Self {
                name: name.to_owned(),
                script,
            }))
    }

    /// The name of the step.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The script that the step runs, as the file writes it.
    pub fn script(&self) -> &str {
        &self.script
    }

    /// Run the script of a step that starts a container and leaves it running, with `directory` as the directory
    /// that the runner checked the repository out into, and return that container.
    ///
    /// Such a step ends with the ID of its container as the last line that it prints, which is how the test knows
    /// what the step started.
    ///
    /// # Errors
    ///
    /// [`WorkflowStepError::Failed`] when the script did not run, or failed: it holds what the script wrote.
    pub async fn start_in(&self, directory: impl AsRef<Path>) -> Result<StartedByAStep, WorkflowStepError> {
        let failed = |status: String, said: String| WorkflowStepError::Failed {
            step: self.name.clone(),
            status,
            said,
        };
        let ran = Command::new(SHELL)
            .args(UNTIL_THE_FIRST_FAILURE)
            .arg(&self.script)
            .current_dir(directory)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| failed("no start".to_owned(), error.to_string()))?;
        let printed = String::from_utf8_lossy(&ran.stdout);
        if !ran.status.success() {
            let said = format!("{}{printed}", String::from_utf8_lossy(&ran.stderr));
            return Err(failed(ran.status.to_string(), said.trim().to_owned()));
        }
        match printed.lines().map(str::trim).rfind(|line| !line.is_empty()) {
            Some(container) => Ok(StartedByAStep {
                container: Some(container.to_owned()),
            }),
            None => Err(failed(
                ran.status.to_string(),
                "it printed no ID of a container that it started".to_owned(),
            )),
        }
    }
}

/// The container that a [`WorkflowStep`] started and left running.
///
/// It is removed once the test [removes](Self::remove) it or lets go of it, and nothing else is: the test knows the
/// container by the ID that the step printed, and by no name that another container of the machine could have.
#[derive(Debug)]
pub struct StartedByAStep {
    /// The ID of the container, until it is removed.
    container: Option<String>,
}

impl StartedByAStep {
    /// What the container wrote so far, for a test that says why what it started does not answer.
    pub async fn log(&self) -> String {
        let (Some(container), Ok(docker)) = (&self.container, Docker::connect_with_defaults()) else {
            return String::new();
        };
        let everything = LogsOptionsBuilder::new().stdout(true).stderr(true).build();
        let mut written = docker.logs(container, Some(everything));
        let mut log = String::new();
        // A log that cannot be read any further is as long as it gets.
        while let Some(Ok(piece)) = written.next().await {
            log.push_str(&piece.to_string());
        }
        log
    }

    /// Remove the container, and wait until it is gone.
    pub async fn remove(mut self) {
        if let Some(container) = self.container.take() {
            remove(&container).await;
        }
    }
}

/// Remove the container `container` with what it wrote. A container that is gone already leaves nothing to remove.
async fn remove(container: &str) {
    if let Ok(docker) = Docker::connect_with_defaults() {
        let by_force = RemoveContainerOptionsBuilder::new().force(true).v(true).build();
        let _ = docker.remove_container(container, Some(by_force)).await;
    }
}

/// A test that fails lets go of the container without removing it, and nothing waits in a drop: a thread of its own
/// removes the container, and the drop returns once it did.
impl Drop for StartedByAStep {
    fn drop(&mut self) {
        let Some(container) = self.container.take() else {
            return;
        };
        let removing = std::thread::spawn(move || {
            if let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() {
                runtime.block_on(remove(&container));
            }
        });
        let _ = removing.join();
    }
}

/// Why a [`WorkflowStep`] was not read, or did not run.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowStepError {
    /// The file is no workflow that the crate reads. `reason` says why.
    #[error("the workflow in {} cannot be read: {reason}", .file.display())]
    Unreadable { file: PathBuf, reason: String },
    /// No job of the workflow has a step of that name that runs a script.
    #[error("the workflow in {} has no step `{step}` that runs a script", .file.display())]
    NoSuchStep { file: PathBuf, step: String },
    /// The script of the step did not run, or failed. `status` is how it ended, and `said` what it wrote.
    #[error("the step `{step}` ended with {status}: {said}")]
    Failed { step: String, status: String, said: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A workflow as an example hands it to its reader, with a step that uses an action and one that runs a script.
    const WORKFLOW: &str = "\
name: consumer against a flaky cluster

on: [pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Start the fake cluster
        run: |
          docker run -d --name gaslightmq \\
            example/gaslightmq:latest start orders-sim

      - name: Run the consumer tests
        run: cargo test --test consumer
";

    /// The names of its steps that run a script, and of a step that it does not have.
    const START: &str = "Start the fake cluster";
    const TESTS: &str = "Run the consumer tests";
    const DEPLOY: &str = "Deploy";

    #[test]
    fn a_step_is_read_by_its_name_with_its_script_as_the_file_writes_it() {
        let start = WorkflowStep::of(WORKFLOW, START).unwrap().unwrap();
        let tests = WorkflowStep::of(WORKFLOW, TESTS).unwrap().unwrap();

        assert_eq!(start.name(), START);
        assert_eq!(
            start.script(),
            "docker run -d --name gaslightmq \\\n  example/gaslightmq:latest start orders-sim\n"
        );
        assert_eq!(tests.script(), "cargo test --test consumer");
    }

    #[test]
    fn a_workflow_has_no_step_that_it_does_not_name() {
        assert_eq!(WorkflowStep::of(WORKFLOW, DEPLOY), Ok(None));
    }

    #[test]
    fn a_text_that_is_no_workflow_does_not_read() {
        assert!(WorkflowStep::of("jobs: [test", START).is_err());
    }
}
