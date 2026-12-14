//! Why a program of a test did not do what the test asked of it, and why an example did not open or run a line.

use std::path::PathBuf;

use gaslightmq_clock::TimeSpan;

use crate::image::{ContainerImage, ContainerImageError};

/// Why a program that a test runs in a container did not do what the test asked of it: kcat, a tool of Kafka, or
/// `gmq`.
///
/// Every message is complete, so a test writes `?` and reads one line. `program` is the command line as the test
/// gave it, and `said` holds the last lines that the program wrote, when it wrote any.
///
/// ```
/// use gaslightmq_test_clients::ProgramError;
///
/// let error = ProgramError::Failed {
///     program: "kcat -b localhost:9092 -L".to_owned(),
///     status: "exit status: 1".to_owned(),
///     said: "% ERROR: Failed to acquire metadata: Local: Broker transport failure".to_owned(),
/// };
/// assert_eq!(
///     error.to_string(),
///     "`kcat -b localhost:9092 -L` ended with exit status: 1, and said:\n\
///      % ERROR: Failed to acquire metadata: Local: Broker transport failure"
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProgramError {
    /// The machine runs no containers, so whoever runs the test sets the machine up. `reason` says what is missing.
    #[error("the machine runs no containers: {reason}")]
    NoContainerRuntime { reason: String },
    /// The container of the program never ran: the machine does not hold its image and could not pull it, or it
    /// refused the container. `reason` is what the machine said.
    #[error("`{program}` did not start: {reason}")]
    NotStarted { program: String, reason: String },
    /// The program ended, and said that it failed. `status` is how it ended.
    #[error("`{program}` ended with {status}{}", and_said(.said))]
    Failed {
        program: String,
        status: String,
        said: String,
    },
    /// The program ended before it got to what the test waited for, which `before` names.
    #[error("`{program}` ended before {before}{}", and_said(.said))]
    EndedEarly {
        program: String,
        before: String,
        said: String,
    },
    /// The program did not get to what the test waited for within the time that the test gave it. `before` names what
    /// the test waited for.
    #[error("`{program}` ran for {} ms without {before}{}", .waited.as_millis(), and_said(.said))]
    TimedOut {
        program: String,
        before: String,
        waited: TimeSpan,
        said: String,
    },
    /// The program wrote a line that is not what it writes: a tool of Kafka whose event does not read. `reason` says
    /// why.
    #[error("`{program}` wrote a line that does not read: {reason}: {line}")]
    Unreadable {
        program: String,
        line: String,
        reason: String,
    },
}

/// What a message adds for what a program said: nothing when it said nothing.
fn and_said(said: &str) -> String {
    if said.is_empty() {
        String::new()
    } else {
        format!(", and said:\n{said}")
    }
}

/// Why an [`Example`](crate::Example) did not open, or did not run a line.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExampleError {
    /// The environment variable [`GASLIGHTMQ_IMAGE`](ContainerImage::GASLIGHTMQ_VARIABLE) names no image.
    /// `error` says why.
    #[error("environment variable {}: {error}", ContainerImage::GASLIGHTMQ_VARIABLE)]
    InvalidImage { error: ContainerImageError },
    /// The image of GaslightMQ does not say where its control plane listens, in the variable that `variable`
    /// names, so the test does not reach the control plane of the example.
    #[error("the image {image} does not say in {variable} where its control plane listens")]
    NoControlPlane { image: ContainerImage, variable: String },
    /// The README of the example could not be read. `reason` says why.
    #[error("the README of the example in {} cannot be read: {reason}", .directory.display())]
    ReadmeUnreadable { directory: PathBuf, reason: String },
    /// The README of the example does not tell its reader to run this line, so the test and the README say different
    /// things: one of them changes.
    #[error(
        "the README of the example in {} does not tell its reader to run `{line}`",
        .directory.display()
    )]
    NotInTheReadme { directory: PathBuf, line: String },
    /// The README of the example tells its reader to run these lines, and the test ran none of them, so the test
    /// no longer covers the README: it runs them too.
    #[error(
        "the test of the example in {} did not run these lines of its README: {}",
        .directory.display(),
        .lines.join("; ")
    )]
    LinesNotRun { directory: PathBuf, lines: Vec<String> },
    /// The line runs another program than the call is for: [`start`](crate::Example::start) starts `gmq`, and
    /// [`run`](crate::Example::run) and [`follow`](crate::Example::follow) run every other line.
    #[error("`{line}` does not run {expected}")]
    OtherProgram { line: String, expected: String },
    /// A program of the example did not do what the test asked of it.
    #[error("{error}")]
    ProgramFailed { error: ProgramError },
}
