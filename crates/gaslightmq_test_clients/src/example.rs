//! An example of the repository, as its reader runs it: the lines of its README, on a machine of the reader's own.

use std::net::SocketAddr;
use std::path::Path;

use gaslightmq_clock::TimeSpan;

use crate::readme::{GMQ, arguments_of_gmq, lines_to_run};
use crate::runtime::{Container, Joins, Keeps, Program, Start};
use crate::{ContainerImage, ExampleConfiguration, ExampleError, Following, Printed, ProgramError};

/// The README of an example, in its directory.
const README: &str = "README.md";

/// What the container that stands for the machine of the reader is for, in its name.
const MACHINE: &str = "machine";

/// Where the control plane and the UI of `gmq` listen: `control.listen` of an example that names it, and the port
/// that the image names for every address of its container.
const CONTROL_PLANE_PORT: u16 = 7092;

/// Where the files of the example are in the container of `gmq`, which runs there, as its reader changed into the
/// directory of the example.
const DIRECTORY_IN_THE_CONTAINER: &str = "/example";

/// The user that `gmq` runs as: the files of the example that its container gets belong to it, so the process
/// writes its recordings and its scratch file there. The image itself runs as nobody.
const OWNER_OF_THE_FILES: &str = "0:0";

/// What `gmq` prints last once it runs.
const READY: &str = "ready";

/// What a start waits for.
const IT_IS_READY: &str = "it said that it is ready";

/// An example of the repository, as its reader runs it.
///
/// The README of an example tells its reader to change into its directory and to run a few lines: `gmq`, and
/// clients such as `kcat` and `curl` that reach it on `localhost`. A test runs the same lines, as they are written:
/// a line that the README does not hold is an [error](ExampleError::NotInTheReadme), so a README and its test cannot
/// say different things.
///
/// The example opens a machine for its reader: the programs of the lines run in containers that share one
/// `localhost`, which is nobody else's, so every example has the ports that its files name, and the tests of the
/// examples run side by side. `gmq` runs from the image of GaslightMQ, in a copy of the directory of the example.
/// Every other program runs from the [image of kcat](ContainerImage::kcat), which holds `kcat`, `curl` and a shell.
///
/// The test reaches the [control plane](Self::control_plane) of `gmq` from outside, as the reader opens the UI.
///
/// ```no_run
/// use gaslightmq_test_clients::Example;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), gaslightmq_test_clients::ExampleError> {
/// let example = Example::in_directory("examples/01-fixed-records").open().await?;
/// let gmq = example.start("gmq start --simulated --world payments-world").await?;
///
/// let consumer = example.run("kcat -b localhost:9092 -C -t payments.settled -e").await?;
/// assert_eq!(consumer.lines().len(), 3);
///
/// gmq.stop().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Example {
    configuration: ExampleConfiguration,
    /// The image that `gmq` runs from.
    gaslightmq: ContainerImage,
    /// The lines that the README tells its reader to run.
    lines: Vec<String>,
    /// The machine of the reader: the programs of the lines run on its network.
    machine: Container,
    control_plane: SocketAddr,
}

impl ExampleConfiguration {
    /// Read the README of the example, and open a machine for its reader.
    ///
    /// # Errors
    ///
    /// [`ExampleError`] when the README does not read, the environment names no image, or the machine does not
    /// start.
    pub async fn open(self) -> Result<Example, ExampleError> {
        let readme = tokio::fs::read_to_string(self.directory.join(README))
            .await
            .map_err(|error| ExampleError::ReadmeUnreadable {
                directory: self.directory.clone(),
                reason: error.to_string(),
            })?;
        let gaslightmq = match &self.gaslightmq {
            Some(image) => image.clone(),
            None => image_of_the_environment()?,
        };
        let program_failed = |error| ExampleError::ProgramFailed { error };
        let machine = Container::idle(&self.tools, MACHINE, self.network.as_deref(), &[CONTROL_PLANE_PORT])
            .map_err(program_failed)?;
        let control_plane = machine.published(CONTROL_PLANE_PORT).map_err(program_failed)?;
        Ok(Example {
            configuration: self,
            gaslightmq,
            lines: lines_to_run(&readme),
            machine,
            control_plane,
        })
    }
}

/// The image that the environment variable names, or the release of this crate when it names none.
fn image_of_the_environment() -> Result<ContainerImage, ExampleError> {
    match std::env::var_os(ContainerImage::GASLIGHTMQ_VARIABLE) {
        Some(named) => named
            .to_string_lossy()
            .parse()
            .map_err(|error| ExampleError::InvalidImage { error }),
        None => Ok(ContainerImage::gaslightmq()),
    }
}

impl Example {
    /// The example in `directory`, with every default. [`open`](ExampleConfiguration::open) opens it, and the test
    /// changes what it wants to first.
    pub fn in_directory(directory: impl Into<std::path::PathBuf>) -> ExampleConfiguration {
        ExampleConfiguration::in_directory(directory)
    }

    /// What the example opened with.
    pub fn configuration(&self) -> &ExampleConfiguration {
        &self.configuration
    }

    /// The directory of the example.
    pub fn directory(&self) -> &Path {
        &self.configuration.directory
    }

    /// Where the test reaches the control plane and the UI of `gmq`: what the reader opens as
    /// `http://localhost:7092`, on the machine of the test.
    pub fn control_plane(&self) -> SocketAddr {
        self.control_plane
    }

    /// Start `gmq` as `line` of the README says, and return once it said that it is ready.
    ///
    /// # Errors
    ///
    /// [`ExampleError::NotInTheReadme`] when the README does not hold the line, [`ExampleError::OtherProgram`] when
    /// the line does not run `gmq`, and [`ExampleError::ProgramFailed`] when `gmq` did not get ready within the
    /// [start timeout](ExampleConfiguration::start_timeout): the error holds what it wrote.
    pub async fn start(&self, line: &str) -> Result<Gmq, ExampleError> {
        self.told_by_the_readme(line)?;
        let arguments = arguments_of_gmq(line).ok_or_else(|| ExampleError::OtherProgram {
            line: line.to_owned(),
            expected: GMQ.to_owned(),
        })?;
        let program_failed = |error| ExampleError::ProgramFailed { error };
        let program = Program::start(Start {
            image: &self.gaslightmq,
            role: GMQ,
            program: line,
            joins: Joins::Machine(&self.machine),
            user: Some(OWNER_OF_THE_FILES),
            directory: Some((&self.configuration.directory, DIRECTORY_IN_THE_CONTAINER)),
            entrypoint: None,
            arguments: &arguments,
            keeps: self.keeps(),
        })
        .map_err(program_failed)?;
        let within = self.configuration.start_timeout;
        let ready = |lines: &[String], _| lines.iter().any(|line| line.starts_with(READY));
        match program.writes(ready, within).await {
            Ok(()) => Ok(Gmq {
                program,
                stop_timeout: self.configuration.stop_timeout,
            }),
            Err(stalled) => Err(program_failed(program.stalled(stalled, IT_IS_READY, within))),
        }
    }

    /// Run `line` of the README until its program ends, and return what it printed.
    ///
    /// # Errors
    ///
    /// [`ExampleError::NotInTheReadme`] when the README does not hold the line, [`ExampleError::OtherProgram`] when
    /// the line runs `gmq`, and [`ExampleError::ProgramFailed`] when the program failed, or did not end within the
    /// [run timeout](ExampleConfiguration::run_timeout).
    pub async fn run(&self, line: &str) -> Result<Printed, ExampleError> {
        let program = self.program_of(line)?;
        Printed::by(program, self.configuration.run_timeout)
            .await
            .map_err(|error| ExampleError::ProgramFailed { error })
    }

    /// Start `line` of the README, whose program does not end by itself, such as a consumer that waits for more
    /// records.
    ///
    /// The program runs on the machine of the reader until that machine is gone, also after the test stopped
    /// following it.
    ///
    /// # Errors
    ///
    /// [`ExampleError::NotInTheReadme`] when the README does not hold the line, [`ExampleError::OtherProgram`] when
    /// the line runs `gmq`, and [`ExampleError::ProgramFailed`] when the program did not start.
    pub fn follow(&self, line: &str) -> Result<Following, ExampleError> {
        let program = self.program_of(line)?;
        Ok(Following::of(program, self.configuration.stop_timeout))
    }

    /// The program of a line that does not run `gmq`, on the machine of the reader.
    fn program_of(&self, line: &str) -> Result<Program, ExampleError> {
        self.told_by_the_readme(line)?;
        if arguments_of_gmq(line).is_some() {
            return Err(ExampleError::OtherProgram {
                line: line.to_owned(),
                expected: format!("a client of {GMQ}"),
            });
        }
        self.machine
            .execute(line, self.keeps())
            .map_err(|error| ExampleError::ProgramFailed { error })
    }

    /// Whether the README tells its reader to run `line`.
    fn told_by_the_readme(&self, line: &str) -> Result<(), ExampleError> {
        if self.lines.iter().any(|told| told == line) {
            Ok(())
        } else {
            Err(ExampleError::NotInTheReadme {
                directory: self.configuration.directory.clone(),
                line: line.to_owned(),
            })
        }
    }

    fn keeps(&self) -> Keeps {
        Keeps {
            lines: self.configuration.lines_kept,
            log_lines: self.configuration.log_lines_in_errors,
        }
    }
}

/// The `gmq` of an example, which runs: `gmq start` until the test [stops](Self::stop) it, and `gmq run` until its
/// scenario [ended](Self::ended).
#[derive(Debug)]
pub struct Gmq {
    program: Program,
    stop_timeout: TimeSpan,
}

impl Gmq {
    /// The lines that `gmq` printed so far: its run, what it holds, each environment with where it listens, and
    /// `ready` once it runs.
    pub fn lines(&self) -> Vec<String> {
        self.program.lines()
    }

    /// Wait until `gmq` ended by itself, as `gmq run` does once its scenario ended, for at most `within`, and return
    /// every line it printed.
    ///
    /// # Errors
    ///
    /// [`ProgramError::TimedOut`] when it still ran after `within`, and [`ProgramError::Failed`] when it ended with
    /// a failure.
    pub async fn ended(self, within: TimeSpan) -> Result<Printed, ProgramError> {
        Printed::by(self.program, within).await
    }

    /// Stop `gmq`, as Ctrl-C does, and wait until it is gone.
    pub async fn stop(mut self) {
        // The test is done with the process, so how it ends is nothing that the test asked about.
        let _ = self.program.stop(self.stop_timeout).await;
    }
}
