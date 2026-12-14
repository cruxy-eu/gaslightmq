//! The check that the codec and the broker follow Kafka's own definitions of its protocol.
//!
//! The broker imitates one version of Kafka: the one that the tests of the workspace run a real cluster of. The tests
//! that send the same requests to both cannot see a fault of the codec, because both sides share it. This check
//! reads the [definitions](crate::kafka_definitions) that Kafka generates its own code from, and fails when:
//!
//! - the definitions are of another version of Kafka than the image of `gaslightmq_test_kafka`;
//! - the broker advertises other versions of an API than a broker of that Kafka does, asked in this process with an
//!   `ApiVersions` request;
//! - an API that a broker of Kafka answers is neither spoken by the broker nor on the list of what it leaves out,
//!   [`NOT_SPOKEN`], each with its reason;
//! - the codec does not read and write back, byte for byte, a [sample](crate::kafka_sample) of a request or of a
//!   response of a spoken API, at a version that Kafka advertises: the codec lacks a field or a tagged field of that
//!   version, reads fields in another order, or does not have the version at all;
//! - the codec puts another version of the header in front of a request or a response than the definition says;
//! - the codec does not know an error code of Kafka, or knows it under another name.
//!
//! The codec is generated from an older Kafka than the one the tests run. What it lacks until it catches up stands
//! in [`CODEC_BEHIND`] and [`ERRORS_BEHIND`], each with what it is. The check fails for an entry that is no longer
//! needed, so the lists only shrink.
//!
//! What the check does not catch:
//!
//! - What a broker does with a request: its errors, its defaults and its timing. The tests that hold the broker
//!   against a real cluster see those.
//! - A field that the codec reads and writes back under the wrong name or as the wrong type of the same encoding.
//! - The record batches inside Produce and Fetch, which the definitions treat as bytes.
//! - Whether an error can be retried: the Java code says that with the class of an exception.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use bytes::{Bytes, BytesMut};
use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_field::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{self, ApiVersionsRequest, ApiVersionsResponse};
use gaslightmq_wire::protocol::{Decodable, Encodable, Request as KafkaRequest};
use gaslightmq_wire::{ApiKey, Request, ResponseError};
use gaslightmq_world::World;

use crate::kafka_definitions::{ApiDefinition, Definitions, DefinitionsError, MessageDefinition};
use crate::kafka_sample::sample;

/// The file that names the version of Kafka that the tests run, relative to the workspace root, and the start of the
/// line that names it there.
const IMAGE: &str = "crates/gaslightmq_test_kafka/src/image.rs";
const IMAGE_TAG: &str = "pub const TAG: &'static str = \"";

/// The version of `ApiVersions` that the check asks the broker at: every client of Kafka 4 reads it.
const API_VERSIONS_ASKED_AT: i16 = 3;

/// The APIs that a broker of Kafka answers and the broker does not speak, by the reason for each.
///
/// `backends.md` § What the broker speaks is the specification: the broker advertises what it speaks, and nothing
/// else, so a client reads from `ApiVersions` that the rest is not there.
const NOT_SPOKEN: [(&str, &[&str]); 11] = [
    (
        "transactions come with `sim_txn`",
        &[
            "AddPartitionsToTxn",
            "AddOffsetsToTxn",
            "EndTxn",
            "WriteTxnMarkers",
            "TxnOffsetCommit",
            "DescribeProducers",
            "DescribeTransactions",
            "ListTransactions",
        ],
    ),
    (
        "the listeners speak plain Kafka, without SASL and without tokens",
        &[
            "SaslHandshake",
            "SaslAuthenticate",
            "CreateDelegationToken",
            "RenewDelegationToken",
            "ExpireDelegationToken",
            "DescribeDelegationToken",
            "DescribeUserScramCredentials",
            "AlterUserScramCredentials",
        ],
    ),
    (
        "ACLs come with `sim_acl`",
        &["DescribeAcls", "CreateAcls", "DeleteAcls"],
    ),
    (
        "no client changes a configuration: the world definition sets it",
        &["AlterConfigs", "IncrementalAlterConfigs", "ListConfigResources"],
    ),
    (
        "the broker has no quotas",
        &["DescribeClientQuotas", "AlterClientQuotas"],
    ),
    (
        "the broker has no share groups",
        &[
            "ShareGroupHeartbeat",
            "ShareGroupDescribe",
            "ShareFetch",
            "ShareAcknowledge",
            "InitializeShareGroupState",
            "ReadShareGroupState",
            "WriteShareGroupState",
            "DeleteShareGroupState",
            "ReadShareGroupStateSummary",
            "DescribeShareGroupOffsets",
            "AlterShareGroupOffsets",
            "DeleteShareGroupOffsets",
        ],
    ),
    (
        "the broker has no streams groups",
        &[
            "StreamsGroupHeartbeat",
            "StreamsGroupDescribe",
            "StreamsGroupTopologyDescriptionUpdate",
        ],
    ),
    (
        "the broker takes no client telemetry",
        &["GetTelemetrySubscriptions", "PushTelemetry"],
    ),
    (
        "the World places the replicas, and an incident moves them",
        &[
            "AlterReplicaLogDirs",
            "DescribeLogDirs",
            "ElectLeaders",
            "AlterPartitionReassignments",
            "ListPartitionReassignments",
        ],
    ),
    (
        "a simulated cluster has no controllers to administer",
        &[
            "DescribeQuorum",
            "UpdateFeatures",
            "UnregisterBroker",
            "AddRaftVoter",
            "RemoveRaftVoter",
            "UnregisterController",
        ],
    ),
    ("no client deletes a committed offset yet", &["OffsetDelete"]),
];

/// A version of a spoken API that a broker of Kafka advertises, and that the codec does not read and write yet.
struct Behind {
    /// The API: `ListOffsets`.
    api: &'static str,
    /// The version that the codec lacks.
    version: i16,
    /// What that version brought.
    brought: &'static str,
}

/// What the codec lacks of the Kafka that the tests run: it is generated from the definitions of Kafka 4.1.0.
///
/// The broker cannot speak these versions, so it advertises the versions below them.
const CODEC_BEHIND: [Behind; 5] = [
    Behind {
        api: "ApiVersions",
        version: 5,
        brought: "the cluster ID and the node ID that a client expects, and REBOOTSTRAP_REQUIRED (KIP-1242)",
    },
    Behind {
        api: "ListOffsets",
        version: 11,
        brought: "the earliest offset that waits for its upload to tiered storage (KIP-1023)",
    },
    Behind {
        api: "OffsetCommit",
        version: 10,
        brought: "topic IDs in place of topic names (KIP-848)",
    },
    Behind {
        api: "OffsetFetch",
        version: 10,
        brought: "topic IDs in place of topic names (KIP-848)",
    },
    Behind {
        api: "DeleteGroups",
        version: 3,
        brought: "an error message for each group",
    },
];

/// The error codes of the Kafka that the tests run that the codec does not know yet, for the same reason.
const ERRORS_BEHIND: [i16; 3] = [134, 135, 136];

/// Why the check could not look.
#[derive(Debug, thiserror::Error)]
pub enum ParityError {
    /// The definitions of Kafka do not read.
    #[error("the definitions of Kafka do not read: {error}")]
    Definitions { error: DefinitionsError },
    /// The file that names the version of Kafka of the tests does not read, or names none.
    #[error("{IMAGE}: {reason}")]
    NoImageVersion { reason: String },
    /// The broker did not answer the `ApiVersions` of the check.
    #[error("the broker did not tell its versions: {reason}")]
    NoVersions { reason: String },
}

/// Everything in which the codec and the broker do not follow the definitions of Kafka, one line each.
pub fn violations(root: &Path) -> Result<Vec<String>, ParityError> {
    let definitions = Definitions::load(root).map_err(|error| ParityError::Definitions { error })?;
    let mut violations = Vec::new();

    let tested = version_of_the_tests(root)?;
    if tested != definitions.version {
        violations.push(format!(
            "the tests run Kafka {tested}, and the definitions are those of Kafka {}",
            definitions.version
        ));
    }
    let advertised = advertised_by_the_broker()?;
    violations.extend(in_the_versions(&definitions, &advertised));
    violations.extend(in_the_lists(&definitions, &advertised));
    for (key, api) in &definitions.apis {
        if advertised.contains_key(key) {
            violations.extend(in_the_codec(*key, api));
        }
    }
    violations.extend(in_the_errors(&definitions));
    Ok(violations)
}

/// The version of Kafka that the image of the tests has.
fn version_of_the_tests(root: &Path) -> Result<String, ParityError> {
    let text = std::fs::read_to_string(root.join(IMAGE)).map_err(|error| ParityError::NoImageVersion {
        reason: error.to_string(),
    })?;
    text.lines()
        .find_map(|line| line.trim().strip_prefix(IMAGE_TAG)?.strip_suffix("\";"))
        .map(str::to_owned)
        .ok_or_else(|| ParityError::NoImageVersion {
            reason: format!("no line `{IMAGE_TAG}…\";` names the version of Kafka"),
        })
}

/// What the broker advertises, by the key of the API: the lowest and the highest version. The check starts a broker
/// in this process, on the empty World, and asks it as a client does.
fn advertised_by_the_broker() -> Result<BTreeMap<i16, (i16, i16)>, ParityError> {
    let no_versions = |reason: String| ParityError::NoVersions { reason };
    let mut broker = Broker::start(
        World::empty(ClusterId::from_bytes([0; 16])),
        BrokerConfiguration::default(),
    );
    let asked = ApiVersionsRequest::default()
        .with_client_software_name("gaslightmq-checks".into())
        .with_client_software_version("1".into());
    let request = Request::new(API_VERSIONS_ASKED_AT, 1, Some("gaslightmq-checks"), &asked)
        .map_err(|e| no_versions(e.to_string()))?;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        CallId::FIRST,
        ConnectionNumber::new(1),
        Endpoint::Bootstrap,
        request,
    )));
    for output in &outputs {
        if let Output::Answer {
            answer: BackendAnswer::Truth(truth),
            ..
        } = output
        {
            let told: ApiVersionsResponse = truth.response().body().map_err(|e| no_versions(e.to_string()))?;
            return Ok(told
                .api_keys
                .iter()
                .map(|api| (api.api_key, (api.min_version, api.max_version)))
                .collect());
        }
    }
    Err(no_versions(format!("it answered {outputs:?}")))
}

/// The versions of `api` that [`CODEC_BEHIND`] lists.
fn behind(api: &str) -> impl Iterator<Item = &'static Behind> {
    CODEC_BEHIND.iter().filter(move |behind| behind.api == api)
}

/// Where the broker advertises other versions of a spoken API than a broker of Kafka does.
///
/// A version that the codec lacks is one that the broker cannot advertise: Kafka's highest version stands back by
/// the versions of [`CODEC_BEHIND`] at its end.
fn in_the_versions(definitions: &Definitions, advertised: &BTreeMap<i16, (i16, i16)>) -> Vec<String> {
    let mut violations = Vec::new();
    for (key, (min, max)) in advertised {
        let Some(api) = definitions.apis.get(key) else {
            violations.push(format!(
                "the broker advertises the API with the key {key}, which no broker of Kafka {} answers",
                definitions.version
            ));
            continue;
        };
        let (kafka_min, kafka_max) = api.advertised(definitions.produce_advertised_from);
        let mut within_the_codec = kafka_max;
        while behind(&api.name).any(|behind| behind.version == within_the_codec) {
            within_the_codec -= 1;
        }
        if (*min, *max) != (kafka_min, within_the_codec) {
            let mut violation = format!(
                "the broker advertises {} v{min} to v{max}, and a broker of Kafka {} advertises v{kafka_min} to \
                 v{kafka_max}",
                api.name, definitions.version
            );
            if within_the_codec != kafka_max {
                let _ = write!(violation, ", of which the codec writes up to v{within_the_codec}");
            }
            violations.push(violation);
        }
    }
    violations
}

/// Where [`NOT_SPOKEN`] does not say what the broker leaves out: an API that is on neither side, on both, or that
/// Kafka does not have.
fn in_the_lists(definitions: &Definitions, advertised: &BTreeMap<i16, (i16, i16)>) -> Vec<String> {
    let mut violations = Vec::new();
    let left_out: Vec<&str> = NOT_SPOKEN.iter().flat_map(|(_, apis)| apis.iter().copied()).collect();
    for (key, api) in &definitions.apis {
        match (advertised.contains_key(key), left_out.contains(&api.name.as_str())) {
            (false, false) => violations.push(format!(
                "a broker of Kafka {} answers {}, which the broker does not speak and NOT_SPOKEN does not list",
                definitions.version, api.name
            )),
            (true, true) => violations.push(format!("the broker speaks {}, and NOT_SPOKEN still lists it", api.name)),
            (true, false) | (false, true) => {}
        }
    }
    for name in left_out {
        if !definitions.apis.values().any(|api| api.name == name) {
            violations.push(format!(
                "NOT_SPOKEN lists {name}, which no broker of Kafka {} answers",
                definitions.version
            ));
        }
    }
    violations
}

/// Where the codec does not read and write the messages of a spoken API as Kafka defines them, at the versions that
/// a broker of Kafka speaks, and where [`CODEC_BEHIND`] lists a version that the codec has caught up with.
fn in_the_codec(key: i16, api: &ApiDefinition) -> Vec<String> {
    let mut violations = Vec::new();
    let Ok(known) = ApiKey::try_from(key) else {
        return vec![format!(
            "the codec does not know {}, the API with the key {key}",
            api.name
        )];
    };
    // The versions of Produce below the lowest one that Kafka speaks are advertised and nothing else: no definition
    // describes them, so the codec has nothing to read there.
    for version in api.spoken() {
        let Some(mut faults) = in_the_messages(known, api, version) else {
            return vec![format!(
                "the broker speaks {}, and the check has no messages of the codec to hold against its definition: \
                 `in_the_messages` names them",
                api.name
            )];
        };
        faults.extend(in_the_headers(known, api, version));
        let listed = behind(&api.name).find(|behind| behind.version == version);
        match (listed, faults.is_empty()) {
            (None, _) => violations.extend(faults),
            (Some(_), false) => {}
            (Some(behind), true) => violations.push(format!(
                "CODEC_BEHIND lists {} v{version} ({}), and the codec reads and writes it now: the broker can \
                 speak it",
                api.name, behind.brought
            )),
        }
    }
    for listed in behind(&api.name) {
        if !api.spoken().contains(&listed.version) {
            violations.push(format!(
                "CODEC_BEHIND lists {} v{}, which no broker of Kafka speaks",
                api.name, listed.version
            ));
        }
    }
    violations
}

/// What is wrong with how the codec reads and writes a sample of the request and of the response of `api` at
/// `version`. `None` for an API whose messages the check does not name.
fn in_the_messages(key: ApiKey, api: &ApiDefinition, version: i16) -> Option<Vec<String>> {
    /// The faults of the request `R` and of its response.
    fn of<R>(api: &ApiDefinition, version: i16) -> Vec<String>
    where
        R: KafkaRequest + std::fmt::Debug,
        R::Response: std::fmt::Debug,
    {
        [
            in_the_message::<R>(&api.request, version),
            in_the_message::<R::Response>(&api.response, version),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
    Some(match key {
        ApiKey::Produce => of::<messages::ProduceRequest>(api, version),
        ApiKey::Fetch => of::<messages::FetchRequest>(api, version),
        ApiKey::ListOffsets => of::<messages::ListOffsetsRequest>(api, version),
        ApiKey::Metadata => of::<messages::MetadataRequest>(api, version),
        ApiKey::OffsetCommit => of::<messages::OffsetCommitRequest>(api, version),
        ApiKey::OffsetFetch => of::<messages::OffsetFetchRequest>(api, version),
        ApiKey::FindCoordinator => of::<messages::FindCoordinatorRequest>(api, version),
        ApiKey::JoinGroup => of::<messages::JoinGroupRequest>(api, version),
        ApiKey::Heartbeat => of::<messages::HeartbeatRequest>(api, version),
        ApiKey::LeaveGroup => of::<messages::LeaveGroupRequest>(api, version),
        ApiKey::SyncGroup => of::<messages::SyncGroupRequest>(api, version),
        ApiKey::DescribeGroups => of::<messages::DescribeGroupsRequest>(api, version),
        ApiKey::ListGroups => of::<messages::ListGroupsRequest>(api, version),
        ApiKey::ApiVersions => of::<messages::ApiVersionsRequest>(api, version),
        ApiKey::CreateTopics => of::<messages::CreateTopicsRequest>(api, version),
        ApiKey::DeleteTopics => of::<messages::DeleteTopicsRequest>(api, version),
        ApiKey::DeleteRecords => of::<messages::DeleteRecordsRequest>(api, version),
        ApiKey::InitProducerId => of::<messages::InitProducerIdRequest>(api, version),
        ApiKey::OffsetForLeaderEpoch => of::<messages::OffsetForLeaderEpochRequest>(api, version),
        ApiKey::DescribeConfigs => of::<messages::DescribeConfigsRequest>(api, version),
        ApiKey::CreatePartitions => of::<messages::CreatePartitionsRequest>(api, version),
        ApiKey::DeleteGroups => of::<messages::DeleteGroupsRequest>(api, version),
        ApiKey::DescribeCluster => of::<messages::DescribeClusterRequest>(api, version),
        ApiKey::ConsumerGroupHeartbeat => of::<messages::ConsumerGroupHeartbeatRequest>(api, version),
        ApiKey::ConsumerGroupDescribe => of::<messages::ConsumerGroupDescribeRequest>(api, version),
        ApiKey::DescribeTopicPartitions => of::<messages::DescribeTopicPartitionsRequest>(api, version),
        _ => return None,
    })
}

/// What is wrong with how the codec reads and writes, as the message `M`, a sample of `message` at `version`, if
/// anything.
fn in_the_message<M>(message: &MessageDefinition, version: i16) -> Option<String>
where
    M: Decodable + Encodable + std::fmt::Debug,
{
    let name = &message.name;
    let written = match sample(message, version) {
        Ok(written) => Bytes::from(written),
        Err(error) => return Some(format!("{name} v{version}: no sample of it: {error}")),
    };
    let mut rest = written.clone();
    let read = match M::decode(&mut rest, version) {
        Ok(read) => read,
        Err(error) => {
            return Some(format!(
                "{name} v{version}: the codec does not read what Kafka defines: {error}"
            ));
        }
    };
    if !rest.is_empty() {
        return Some(format!(
            "{name} v{version}: the codec leaves {} bytes of what Kafka defines unread",
            rest.len()
        ));
    }
    // The codec keeps a tagged field that it does not know as bytes, and writes them back as they were.
    if let Some(unknown) = unknown_tagged_field(&format!("{read:?}")) {
        return Some(format!(
            "{name} v{version}: the codec does not know a tagged field that Kafka defines: {unknown}"
        ));
    }
    let mut back = BytesMut::new();
    if let Err(error) = read.encode(&mut back, version) {
        return Some(format!(
            "{name} v{version}: the codec does not write back what it read: {error}"
        ));
    }
    (back != written).then(|| {
        format!(
            "{name} v{version}: the codec writes back other bytes than it read: it lacks a field, or reads one as \
             another"
        )
    })
}

/// The first tagged field that the codec kept without knowing it, in the `{:?}` of a message that it read: the tag
/// and the bytes of `unknown_tagged_fields: {5: b"…"}`.
fn unknown_tagged_field(shown: &str) -> Option<String> {
    const KEPT: &str = "unknown_tagged_fields: {";
    shown.match_indices(KEPT).find_map(|(at, _)| {
        let kept = &shown[at + KEPT.len()..];
        let end = kept.find('}')?;
        (end > 0).then(|| kept[..end].to_owned())
    })
}

/// What is wrong with the versions of the headers that the codec puts in front of a request and a response of `api`
/// at `version`, if anything.
///
/// A flexible version has the header with tagged fields: version 2 of the request header and version 1 of the
/// response header, and the versions below them otherwise. The response to `ApiVersions` always has version 0 of the
/// header, so that a client reads it whatever the broker knows.
fn in_the_headers(key: ApiKey, api: &ApiDefinition, version: i16) -> Option<String> {
    let request = if api.request.flexible_versions.contains(version) {
        2
    } else {
        1
    };
    let response = match (key, api.response.flexible_versions.contains(version)) {
        (ApiKey::ApiVersions, _) | (_, false) => 0,
        (_, true) => 1,
    };
    let codec = (
        key.request_header_version(version),
        key.response_header_version(version),
    );
    (codec != (request, response)).then(|| {
        format!(
            "{} v{version}: the codec writes the headers at v{} and v{}, and Kafka defines v{request} and v{response}",
            api.name, codec.0, codec.1
        )
    })
}

/// Where the codec does not know an error of Kafka, or knows it under another name, and where [`ERRORS_BEHIND`]
/// lists a code that the codec has caught up with or that Kafka does not have.
fn in_the_errors(definitions: &Definitions) -> Vec<String> {
    let mut violations = Vec::new();
    for (code, name) in &definitions.errors {
        // Code 0 is no error, and the codec has no value for it.
        if *code == 0 {
            continue;
        }
        let known = ResponseError::try_from_code(*code).filter(|error| !matches!(error, ResponseError::Unknown(_)));
        let listed = ERRORS_BEHIND.contains(code);
        match (known, listed) {
            (None, false) => violations.push(format!(
                "the codec does not know the error {name} ({code}) of Kafka {}",
                definitions.version
            )),
            (None, true) => {}
            (Some(_), true) => violations.push(format!("ERRORS_BEHIND lists {code}, and the codec knows {name} now")),
            (Some(error), false) => {
                let codec = format!("{error:?}");
                if codec != camel_case(name) {
                    violations.push(format!(
                        "the codec knows the error {code} as {codec}, and Kafka {} as {name}",
                        definitions.version
                    ));
                }
            }
        }
    }
    for code in ERRORS_BEHIND {
        if !definitions.errors.contains_key(&code) {
            violations.push(format!(
                "ERRORS_BEHIND lists {code}, which is no error of Kafka {}",
                definitions.version
            ));
        }
    }
    violations
}

/// A name of Kafka's Java code as the codec writes it: `UnknownTopicOrPartition` of `UNKNOWN_TOPIC_OR_PARTITION`.
fn camel_case(name: &str) -> String {
    name.split('_')
        .map(|word| {
            let mut letters = word.chars();
            let first = letters.next().map(|first| first.to_ascii_uppercase());
            first
                .into_iter()
                .chain(letters.map(|letter| letter.to_ascii_lowercase()))
                .collect::<String>()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_of_kafka_reads_as_the_codec_writes_it() {
        assert_eq!(camel_case("UNKNOWN_TOPIC_OR_PARTITION"), "UnknownTopicOrPartition");
        assert_eq!(camel_case("NONE"), "None");
        assert_eq!(camel_case("SASL_AUTHENTICATION_FAILED"), "SaslAuthenticationFailed");
    }

    #[test]
    fn a_tagged_field_that_the_codec_kept_without_knowing_it_shows_in_what_it_read() {
        let known = "FetchRequest { max_wait_ms: 1, unknown_tagged_fields: {} }";
        let kept = "FetchRequest { topics: [FetchTopic { unknown_tagged_fields: {} }], unknown_tagged_fields: {2: b\"\\x01\"} }";

        assert_eq!(unknown_tagged_field(known), None);
        assert_eq!(unknown_tagged_field(kept).as_deref(), Some("2: b\"\\x01\""));
    }

    #[test]
    fn every_api_is_left_out_for_one_reason() {
        let mut left_out: Vec<&str> = NOT_SPOKEN.iter().flat_map(|(_, apis)| apis.iter().copied()).collect();
        let listed = left_out.len();
        left_out.sort_unstable();
        left_out.dedup();

        assert_eq!(left_out.len(), listed);
    }
}
