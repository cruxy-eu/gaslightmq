//! Fetching Kafka's definitions of its protocol at a tag, into the copy that the repository holds.
//!
//! `cargo xtask --refresh-kafka 4.4.0` downloads the source of that tag of Apache Kafka, and replaces the
//! [copy](crate::kafka_definitions) with the files of that version: the request and the response of every API that a
//! broker answers, the two Java files that the check reads, and the checksum of each. A pull request that moves to
//! another Kafka then shows what changed in the protocol as a diff, and `cargo xtask kafka-parity` says what the
//! codec and the broker lack of it.
//!
//! The copy leaves out what no check reads: the messages that only controllers answer, the headers, and the records
//! that Kafka writes into its own logs.
//!
//! It needs `curl` and `tar`, and the network.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::kafka_definitions::{
    API_KEYS, BROKER_LISTENER, CHECKSUMS, DEFINITIONS, ERRORS, MESSAGES, checksum, files, message_of,
};

/// Where a tag of Apache Kafka is downloaded from: the archive of its source.
const ARCHIVE: &str = "https://github.com/apache/kafka/archive/refs/tags";

/// Where the source of Kafka holds its message definitions, and the two Java files.
const MESSAGES_IN_KAFKA: &str = "clients/src/main/resources/common/message";
const PROTOCOL_IN_KAFKA: &str = "clients/src/main/java/org/apache/kafka/common/protocol";

/// Why the definitions were not fetched.
#[derive(Debug, thiserror::Error)]
pub enum RefreshError {
    /// The text is no tag of a release of Kafka.
    #[error("`{tag}` is no version of Kafka: a version is digits and dots, as 4.4.0")]
    NoVersion { tag: String },
    /// A command that the refresh runs did not start, or failed.
    #[error("{command}: {reason}")]
    CommandFailed { command: String, reason: String },
    /// A file or a directory could not be read or written.
    #[error("{path}: {reason}")]
    NotWritten { path: String, reason: String },
    /// The source of that tag does not hold what the copy is made of.
    #[error("the source of Kafka {tag} is not as expected: {reason}")]
    Unexpected { tag: String, reason: String },
}

/// Replace the definitions below the workspace root `root` with those of the tag `tag` of Kafka, and say what the
/// copy holds now.
pub fn refresh(root: &Path, tag: &str) -> Result<String, RefreshError> {
    if tag.is_empty() || !tag.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.') {
        return Err(RefreshError::NoVersion { tag: tag.to_owned() });
    }
    let scratch = std::env::temp_dir().join(format!("gaslightmq-kafka-{tag}-{}", std::process::id()));
    let fetched = fetch(&scratch, tag).and_then(|source| replace(root, tag, &source));
    // The scratch directory goes whatever happened: it holds the source of Kafka, and nothing of the workspace.
    let _ = std::fs::remove_dir_all(&scratch);
    fetched
}

/// Download the source of `tag` into `scratch`, and unpack what the copy is made of. Returns the root of the source.
fn fetch(scratch: &Path, tag: &str) -> Result<PathBuf, RefreshError> {
    std::fs::create_dir_all(scratch).map_err(|error| not_written(scratch, &error))?;
    let archive = scratch.join("kafka.tar.gz");
    let source = format!("kafka-{tag}");
    run(Command::new("curl")
        .args(["--fail", "--silent", "--show-error", "--location", "--output"])
        .arg(&archive)
        .arg(format!("{ARCHIVE}/{tag}.tar.gz")))?;
    run(Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(scratch)
        .arg(format!("{source}/{MESSAGES_IN_KAFKA}"))
        .arg(format!("{source}/{PROTOCOL_IN_KAFKA}/{ERRORS}"))
        .arg(format!("{source}/{PROTOCOL_IN_KAFKA}/{API_KEYS}")))?;
    Ok(scratch.join(source))
}

/// Put the files of `source`, the source of Kafka `tag`, in the place of the copy below `root`.
fn replace(root: &Path, tag: &str, source: &Path) -> Result<String, RefreshError> {
    let unexpected = |reason: String| RefreshError::Unexpected {
        tag: tag.to_owned(),
        reason,
    };
    // The request and the response of every API that a broker answers, by the key of the API.
    let mut requests = BTreeMap::new();
    let mut responses = BTreeMap::new();
    let messages = source.join(MESSAGES_IN_KAFKA);
    for entry in std::fs::read_dir(&messages).map_err(|error| not_written(&messages, &error))? {
        let path = entry.map_err(|error| not_written(&messages, &error))?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let text = std::fs::read_to_string(&path).map_err(|error| not_written(&path, &error))?;
        let message = message_of(&text).map_err(|reason| unexpected(format!("{}: {reason}", path.display())))?;
        match (message.kind.as_str(), message.api_key) {
            ("request", Some(key)) if message.listeners.iter().any(|listener| listener == BROKER_LISTENER) => {
                requests.insert(key, path);
            }
            ("response", Some(key)) => {
                responses.insert(key, path);
            }
            _ => {}
        }
    }
    if requests.is_empty() {
        return Err(unexpected("no request that a broker answers".to_owned()));
    }

    let copy = root.join(DEFINITIONS);
    for entry in std::fs::read_dir(&copy).map_err(|error| not_written(&copy, &error))? {
        let path = entry.map_err(|error| not_written(&copy, &error))?.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path).map_err(|error| not_written(&path, &error))?;
        }
    }
    let version = copy.join(tag);
    std::fs::create_dir_all(version.join(MESSAGES)).map_err(|error| not_written(&version, &error))?;
    let place = |from: &Path, to: PathBuf| {
        std::fs::copy(from, &to)
            .map(|_| ())
            .map_err(|error| not_written(&to, &error))
    };
    for (key, request) in &requests {
        let response = responses
            .get(key)
            .ok_or_else(|| unexpected(format!("{} has no response", request.display())))?;
        for file in [request, response] {
            let name = file.file_name().unwrap_or_default();
            place(file, version.join(MESSAGES).join(name))?;
        }
    }
    for file in [ERRORS, API_KEYS] {
        place(&source.join(PROTOCOL_IN_KAFKA).join(file), version.join(file))?;
    }

    let held = files(&version).map_err(|error| unexpected(error.to_string()))?;
    let mut sums = String::new();
    for file in &held {
        let path = version.join(file);
        let bytes = std::fs::read(&path).map_err(|error| not_written(&path, &error))?;
        let _ = writeln!(sums, "{}  {file}", checksum(&bytes));
    }
    let list = version.join(CHECKSUMS);
    std::fs::write(&list, sums).map_err(|error| not_written(&list, &error))?;
    Ok(format!(
        "{DEFINITIONS}/{tag} holds the definitions of the {} APIs that a broker of Kafka {tag} answers: {} files",
        requests.len(),
        held.len()
    ))
}

/// Run `command`, and fail with what it wrote when it did not succeed.
fn run(command: &mut Command) -> Result<(), RefreshError> {
    let shown = format!("{command:?}");
    let failed = |reason: String| RefreshError::CommandFailed {
        command: shown.clone(),
        reason,
    };
    let output = command.output().map_err(|error| failed(error.to_string()))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(failed(String::from_utf8_lossy(&output.stderr).trim().to_owned()))
    }
}

fn not_written(path: &Path, error: &std::io::Error) -> RefreshError {
    RefreshError::NotWritten {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}
