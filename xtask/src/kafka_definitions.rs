//! Kafka's own definitions of its protocol, as the source of Kafka holds them.
//!
//! Kafka defines every message of its protocol in a JSON file, and generates its Java code from those files. The
//! workspace keeps a copy of them in [`DEFINITIONS`], of the version of Kafka that its tests run against, beside two
//! Java files that say what the JSON does not: the error codes, and the lowest version of Produce that a broker
//! advertises. `xtask/kafka/README.md` says where the copy comes from and how to replace it.
//!
//! This module reads the copy, and [`kafka_parity`](crate::kafka_parity) holds the codec and the broker to it.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

/// The directory of the definitions, relative to the workspace root. It holds one directory, named after the version
/// of Kafka that the definitions are of.
pub const DEFINITIONS: &str = "xtask/kafka";

/// The directory of the message definitions inside the directory of a version.
pub(crate) const MESSAGES: &str = "message";

/// The Java file with the error codes, and the one with the versions that a broker advertises.
pub(crate) const ERRORS: &str = "Errors.java";
pub(crate) const API_KEYS: &str = "ApiKeys.java";

/// The constant of `ApiKeys.java` that holds the lowest version of Produce that a broker advertises.
const PRODUCE_ADVERTISED_FROM: &str = "PRODUCE_API_VERSIONS_RESPONSE_MIN_VERSION";

/// The file with the SHA-256 of every file of the definitions, inside the directory of a version, in the form that
/// `shasum -a 256 -c` reads: the checksum, two spaces, and the path from that directory.
pub const CHECKSUMS: &str = "SHA256SUMS";

/// The listener of a broker, among the `listeners` of a request.
pub(crate) const BROKER_LISTENER: &str = "broker";

/// The definitions of one version of Kafka.
pub struct Definitions {
    /// The version of Kafka: `4.4.0`.
    pub version: String,
    /// Every API that a broker answers, by its key.
    pub apis: BTreeMap<i16, ApiDefinition>,
    /// The lowest version of Produce that a broker advertises, which is lower than the lowest that it speaks.
    pub produce_advertised_from: i16,
    /// Every error of the protocol: its code, and its name as Kafka writes it, such as `UNKNOWN_TOPIC_OR_PARTITION`.
    pub errors: BTreeMap<i16, String>,
}

/// One API that a broker answers: its request and its response.
pub struct ApiDefinition {
    /// The name of the API: `ListOffsets`.
    pub name: String,
    pub request: MessageDefinition,
    pub response: MessageDefinition,
}

impl ApiDefinition {
    /// The versions that a broker of this Kafka advertises: the versions of the request, without the latest one
    /// while it is unstable, and for Produce from the lower version that the Java code names.
    pub fn advertised(&self, produce_advertised_from: i16) -> (i16, i16) {
        let versions = self.request.valid_versions;
        let max = if self.request.latest_version_unstable {
            versions.max - 1
        } else {
            versions.max
        };
        let min = if self.name == "Produce" {
            produce_advertised_from
        } else {
            versions.min
        };
        (min, max)
    }

    /// The versions that a broker of this Kafka speaks: the versions of the request, without the latest one while it
    /// is unstable.
    pub fn spoken(&self) -> std::ops::RangeInclusive<i16> {
        let (_, max) = self.advertised(self.request.valid_versions.min);
        self.request.valid_versions.min..=max
    }
}

/// One message, as its JSON file defines it.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageDefinition {
    /// The key of its API. A message that is no request and no response has none.
    pub api_key: Option<i16>,
    /// What it is: `request`, `response`, `header` or `data`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Who answers it: `broker`, `controller` or both. Only a request says.
    #[serde(default)]
    pub listeners: Vec<String>,
    /// Its name: `ListOffsetsRequest`.
    pub name: String,
    /// The versions that it exists in.
    pub valid_versions: Versions,
    /// The versions whose strings, arrays and bytes are compact, and whose structures end with tagged fields.
    #[serde(default)]
    pub flexible_versions: Versions,
    /// Whether its latest version is not final yet, so no broker advertises it.
    #[serde(default)]
    pub latest_version_unstable: bool,
    #[serde(default)]
    pub fields: Vec<FieldDefinition>,
    /// The structures that several of its fields share, by their names.
    #[serde(default)]
    pub common_structs: Vec<StructDefinition>,
}

/// A structure that several fields of a message share.
#[derive(Debug, Clone, Deserialize)]
pub struct StructDefinition {
    pub name: String,
    pub fields: Vec<FieldDefinition>,
}

/// One field of a message or of a structure.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldDefinition {
    pub name: String,
    /// Its type: a primitive such as `int32`, the name of a structure, or an array of either, as `[]int32`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The versions that have the field.
    pub versions: Versions,
    /// The versions in which the field may be null.
    #[serde(default)]
    pub nullable_versions: Versions,
    /// The versions in which the field is a tagged field, and its tag there.
    #[serde(default)]
    pub tagged_versions: Versions,
    pub tag: Option<u32>,
    /// Its default, as the file writes it: a number, a boolean or text.
    pub default: Option<serde_json::Value>,
    /// The fields of its structure, when the field defines one.
    #[serde(default)]
    pub fields: Vec<FieldDefinition>,
}

/// A range of versions, as a definition writes it: `0+`, `3-5`, `7` or `none`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct Versions {
    pub min: i16,
    pub max: i16,
}

impl Versions {
    /// No version.
    const NONE: Versions = Versions { min: 0, max: -1 };

    pub fn contains(self, version: i16) -> bool {
        self.min <= version && version <= self.max
    }
}

impl Default for Versions {
    fn default() -> Self {
        Self::NONE
    }
}

impl TryFrom<String> for Versions {
    type Error = String;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        let number = |part: &str| {
            part.parse::<i16>()
                .map_err(|_| format!("`{text}` is no range of versions"))
        };
        if text == "none" {
            Ok(Self::NONE)
        } else if let Some(min) = text.strip_suffix('+') {
            Ok(Self {
                min: number(min)?,
                max: i16::MAX,
            })
        } else if let Some((min, max)) = text.split_once('-') {
            Ok(Self {
                min: number(min)?,
                max: number(max)?,
            })
        } else {
            let only = number(&text)?;
            Ok(Self { min: only, max: only })
        }
    }
}

/// Why the definitions could not be read.
#[derive(Debug, thiserror::Error)]
pub enum DefinitionsError {
    /// The directory of the definitions holds no directory of a version, or more than one.
    #[error("{DEFINITIONS} holds the definitions of {found} versions of Kafka, and the check reads those of one")]
    NotOneVersion { found: usize },
    /// A file or a directory could not be read.
    #[error("{path}: {reason}")]
    Unreadable { path: String, reason: String },
    /// A file does not hold what the check reads from it.
    #[error("{path}: {reason}")]
    Unexpected { path: String, reason: String },
}

impl Definitions {
    /// Read the definitions below the workspace root `root`.
    pub fn load(root: &Path) -> Result<Self, DefinitionsError> {
        let (version, directory) = version_directory(root)?;

        let mut requests = BTreeMap::new();
        let mut responses = BTreeMap::new();
        for file in entries(&directory.join(MESSAGES))? {
            // A definition is a JSON file, whatever else the directory holds.
            if Path::new(&file).extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let path = directory.join(MESSAGES).join(&file);
            let message = message_of(&read(&path)?).map_err(|reason| DefinitionsError::Unexpected {
                path: path.display().to_string(),
                reason,
            })?;
            match (message.kind.as_str(), message.api_key) {
                ("request", Some(key)) if message.listeners.iter().any(|listener| listener == BROKER_LISTENER) => {
                    requests.insert(key, message);
                }
                ("response", Some(key)) => {
                    responses.insert(key, message);
                }
                _ => {}
            }
        }
        let mut apis = BTreeMap::new();
        for (key, request) in requests {
            let Some(response) = responses.remove(&key) else {
                return Err(DefinitionsError::Unexpected {
                    path: directory.join(MESSAGES).display().to_string(),
                    reason: format!("{} has no response", request.name),
                });
            };
            let name = request.name.trim_end_matches("Request").to_owned();
            apis.insert(
                key,
                ApiDefinition {
                    name,
                    request,
                    response,
                },
            );
        }

        let api_keys = directory.join(API_KEYS);
        let produce_advertised_from =
            constant_of(&read(&api_keys)?, PRODUCE_ADVERTISED_FROM).ok_or_else(|| DefinitionsError::Unexpected {
                path: api_keys.display().to_string(),
                reason: format!("no constant {PRODUCE_ADVERTISED_FROM} with a number"),
            })?;
        let errors_file = directory.join(ERRORS);
        let errors = errors_of(&read(&errors_file)?);
        if errors.is_empty() {
            return Err(DefinitionsError::Unexpected {
                path: errors_file.display().to_string(),
                reason: "no error with a code".to_owned(),
            });
        }
        Ok(Self {
            version,
            apis,
            produce_advertised_from,
            errors,
        })
    }
}

/// The directory of the one version that the definitions are of, and the name of that version.
fn version_directory(root: &Path) -> Result<(String, std::path::PathBuf), DefinitionsError> {
    let versions = entries(&root.join(DEFINITIONS))?
        .into_iter()
        .filter(|entry| root.join(DEFINITIONS).join(entry).is_dir())
        .collect::<Vec<_>>();
    let [version] = versions.as_slice() else {
        return Err(DefinitionsError::NotOneVersion { found: versions.len() });
    };
    Ok((version.clone(), root.join(DEFINITIONS).join(version)))
}

/// The files of the definitions, as paths from the directory of their version, in their order: the two Java files
/// and every message.
pub(crate) fn files(directory: &Path) -> Result<Vec<String>, DefinitionsError> {
    let mut files: Vec<String> = entries(&directory.join(MESSAGES))?
        .into_iter()
        .map(|file| format!("{MESSAGES}/{file}"))
        .collect();
    files.extend([API_KEYS.to_owned(), ERRORS.to_owned()]);
    files.sort();
    Ok(files)
}

/// The SHA-256 of `bytes`, as `shasum` writes it.
pub(crate) fn checksum(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    use sha2::Digest as _;
    sha2::Sha256::digest(bytes).iter().fold(String::new(), |mut sum, byte| {
        let _ = write!(sum, "{byte:02x}");
        sum
    })
}

/// Where the files of the definitions are not the ones that [`CHECKSUMS`] lists: a file that changed, one that the
/// list does not have, and one that the list has and the directory does not. One line each.
pub fn changed_files(root: &Path) -> Result<Vec<String>, DefinitionsError> {
    let (_, directory) = version_directory(root)?;
    let listed: BTreeMap<String, String> = read(&directory.join(CHECKSUMS))?
        .lines()
        .filter_map(|line| line.split_once("  "))
        .map(|(sum, file)| (file.to_owned(), sum.to_owned()))
        .collect();
    let mut changed = Vec::new();
    let held = files(&directory)?;
    for file in &held {
        let bytes = std::fs::read(directory.join(file)).map_err(|error| DefinitionsError::Unreadable {
            path: directory.join(file).display().to_string(),
            reason: error.to_string(),
        })?;
        match listed.get(file) {
            Some(sum) if *sum == checksum(&bytes) => {}
            Some(_) => changed.push(format!(
                "{DEFINITIONS}: {file} is not the file that {CHECKSUMS} lists: it changed since it was fetched"
            )),
            None => changed.push(format!("{DEFINITIONS}: {CHECKSUMS} does not list {file}")),
        }
    }
    for file in listed.keys().filter(|file| !held.contains(file)) {
        changed.push(format!("{DEFINITIONS}: {CHECKSUMS} lists {file}, which is not there"));
    }
    Ok(changed)
}

/// The names of what a directory holds, in their order.
fn entries(directory: &Path) -> Result<Vec<String>, DefinitionsError> {
    let unreadable = |error: std::io::Error| DefinitionsError::Unreadable {
        path: directory.display().to_string(),
        reason: error.to_string(),
    };
    let mut names = Vec::new();
    for entry in std::fs::read_dir(directory).map_err(unreadable)? {
        names.push(entry.map_err(unreadable)?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

fn read(path: &Path) -> Result<String, DefinitionsError> {
    std::fs::read_to_string(path).map_err(|error| DefinitionsError::Unreadable {
        path: path.display().to_string(),
        reason: error.to_string(),
    })
}

/// The message that the text of a definition file defines.
///
/// A definition file is JSON with comments: every line that starts with `//` is one, and no other line holds one.
pub(crate) fn message_of(text: &str) -> Result<MessageDefinition, String> {
    let json: String = text
        .lines()
        .map(|line| if line.trim_start().starts_with("//") { "" } else { line })
        .collect::<Vec<_>>()
        .join("\n");
    serde_json::from_str(&json).map_err(|error| error.to_string())
}

/// The number that Java code gives the constant `name`: 0 of `public static final short NAME = 0;`.
fn constant_of(java: &str, name: &str) -> Option<i16> {
    java.lines().find_map(|line| {
        let (declared, value) = line.split_once('=')?;
        if declared.split_whitespace().next_back()? != name {
            return None;
        }
        value.trim().trim_end_matches(';').trim().parse().ok()
    })
}

/// The errors that `Errors.java` lists, by their codes: every line of the form `NAME(code, …`.
fn errors_of(java: &str) -> BTreeMap<i16, String> {
    java.lines()
        .filter_map(|line| {
            let (name, rest) = line.trim().split_once('(')?;
            let is_a_name = !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_');
            let (code, _) = rest.split_once(',')?;
            is_a_name.then_some((code.trim().parse().ok()?, name.to_owned()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checksum_is_the_sha_256_that_shasum_writes() {
        assert_eq!(
            checksum(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn a_range_of_versions_reads_as_kafka_writes_it() {
        let versions = |text: &str| Versions::try_from(text.to_owned());

        assert_eq!(versions("0+"), Ok(Versions { min: 0, max: i16::MAX }));
        assert_eq!(versions("3-5"), Ok(Versions { min: 3, max: 5 }));
        assert_eq!(versions("7"), Ok(Versions { min: 7, max: 7 }));
        assert!(!versions("none").is_ok_and(|none| none.contains(0)));
        assert_eq!(versions("soon"), Err("`soon` is no range of versions".to_owned()));
    }

    #[test]
    fn a_definition_reads_past_its_comments() {
        let text = r#"
// Licensed to the Apache Software Foundation (ASF).
{
  "apiKey": 2,
  "type": "request",
  "listeners": ["broker"],
  "name": "ListOffsetsRequest",
  // Version 11 enables listing offsets by earliest pending upload offset (KIP-1023)
  "validVersions": "1-11",
  "flexibleVersions": "6+",
  "latestVersionUnstable": false,
  "fields": [
    { "name": "ReplicaId", "type": "int32", "versions": "0+", "entityType": "brokerId",
      "about": "See https://kafka.apache.org // not a comment" }
  ]
}"#;

        let message = message_of(text).unwrap();

        assert_eq!(message.name, "ListOffsetsRequest");
        assert_eq!(message.valid_versions, Versions { min: 1, max: 11 });
        assert!(message.flexible_versions.contains(6) && !message.flexible_versions.contains(5));
        assert_eq!(message.fields[0].kind, "int32");
    }

    #[test]
    fn a_broker_advertises_no_unstable_version_and_produce_from_the_version_that_the_java_code_names() {
        let api = |name: &str, versions: &str, unstable: bool| {
            let message = |kind: &str| MessageDefinition {
                api_key: Some(0),
                kind: kind.to_owned(),
                listeners: vec![BROKER_LISTENER.to_owned()],
                name: format!("{name}{kind}"),
                valid_versions: Versions::try_from(versions.to_owned()).unwrap(),
                flexible_versions: Versions::NONE,
                latest_version_unstable: unstable,
                fields: Vec::new(),
                common_structs: Vec::new(),
            };
            ApiDefinition {
                name: name.to_owned(),
                request: message("request"),
                response: message("response"),
            }
        };

        assert_eq!(api("Fetch", "4-18", false).advertised(0), (4, 18));
        assert_eq!(api("InitProducerId", "0-6", true).advertised(0), (0, 5));
        assert_eq!(api("Produce", "3-13", false).advertised(0), (0, 13));
        assert_eq!(api("Produce", "3-13", false).spoken(), 3..=13);
    }

    #[test]
    fn the_java_files_tell_the_errors_and_the_lowest_advertised_version_of_produce() {
        let api_keys = "    public static final short PRODUCE_API_VERSIONS_RESPONSE_MIN_VERSION = 0;\n";
        let errors = "public enum Errors {\n    UNKNOWN_SERVER_ERROR(-1, \"The server experienced an unexpected error\", \
                      UnknownServerException::new),\n    NONE(0, null, message -> null),\n    \
                      GROUP_DELETION_FAILED(134, \"DeleteGroups could not complete\", \
                      GroupDeletionFailedException::new);\n    private final short code;\n}\n";

        assert_eq!(constant_of(api_keys, PRODUCE_ADVERTISED_FROM), Some(0));
        assert_eq!(
            errors_of(errors),
            BTreeMap::from([
                (-1, "UNKNOWN_SERVER_ERROR".to_owned()),
                (0, "NONE".to_owned()),
                (134, "GROUP_DELETION_FAILED".to_owned()),
            ])
        );
    }
}
