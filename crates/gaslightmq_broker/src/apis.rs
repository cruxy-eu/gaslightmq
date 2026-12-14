//! The APIs that the broker speaks, with the versions it advertises, and its answer to `ApiVersions`.

use gaslightmq_wire::messages::api_versions_response::ApiVersion;
use gaslightmq_wire::messages::{self, ApiKey, ApiVersionsRequest, ApiVersionsResponse};
use gaslightmq_wire::protocol::{Message, Request as KafkaRequest, VersionRange};
use gaslightmq_wire::{Api, Request, Response, ResponseError};

use crate::answer::Unanswered;

/// The part of the broker that answers an API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Part {
    /// The cluster and its topics: the broker answers itself.
    Cluster,
    /// The log: Produce, Fetch and the rest of what reads and writes records.
    Log,
    /// Groups, of the classic protocol, of the consumer protocol or of both.
    Groups,
}

/// An API that the broker speaks: the versions that a broker of the Kafka of this workspace advertises, and the part
/// of the broker that answers it.
struct Spoken {
    key: ApiKey,
    /// The lowest and the highest version that a broker of Kafka advertises.
    kafka: (i16, i16),
    part: Part,
}

/// The lowest version of Produce that a broker of Kafka advertises, which is not the lowest that it speaks.
///
/// Kafka 4.0 removed Produce v0 to v2, and still advertises them: a client library that reads a minimum above 0
/// takes the broker for one that is too new for it (KAFKA-18659). A Produce at one of those versions ends the
/// connection, as every request at a version that the broker does not speak.
const PRODUCE_ADVERTISED_FROM: i16 = 0;

/// What a broker of Kafka 4.4 speaks for each API that the broker speaks.
///
/// The broker speaks the versions that both Kafka and its codec have: Kafka 4.4 speaks some that the codec cannot
/// write yet, such as `ApiVersions` v5.
const SPOKEN: [Spoken; 26] = [
    spoken(ApiKey::ApiVersions, 0, 5, Part::Cluster),
    spoken(ApiKey::Metadata, 0, 13, Part::Cluster),
    spoken(ApiKey::DescribeCluster, 0, 2, Part::Cluster),
    spoken(ApiKey::DescribeTopicPartitions, 0, 0, Part::Cluster),
    spoken(ApiKey::FindCoordinator, 0, 6, Part::Cluster),
    spoken(ApiKey::CreateTopics, 2, 7, Part::Cluster),
    spoken(ApiKey::DeleteTopics, 1, 6, Part::Cluster),
    spoken(ApiKey::CreatePartitions, 0, 3, Part::Cluster),
    spoken(ApiKey::DescribeConfigs, 1, 4, Part::Cluster),
    spoken(ApiKey::Produce, 3, 13, Part::Log),
    spoken(ApiKey::Fetch, 4, 18, Part::Log),
    spoken(ApiKey::ListOffsets, 1, 11, Part::Log),
    spoken(ApiKey::OffsetForLeaderEpoch, 2, 4, Part::Log),
    spoken(ApiKey::DeleteRecords, 0, 2, Part::Log),
    spoken(ApiKey::InitProducerId, 0, 5, Part::Log),
    spoken(ApiKey::JoinGroup, 0, 9, Part::Groups),
    spoken(ApiKey::SyncGroup, 0, 5, Part::Groups),
    spoken(ApiKey::Heartbeat, 0, 4, Part::Groups),
    spoken(ApiKey::LeaveGroup, 0, 5, Part::Groups),
    spoken(ApiKey::ConsumerGroupHeartbeat, 0, 1, Part::Groups),
    spoken(ApiKey::ConsumerGroupDescribe, 0, 1, Part::Groups),
    spoken(ApiKey::OffsetCommit, 2, 10, Part::Groups),
    spoken(ApiKey::OffsetFetch, 1, 10, Part::Groups),
    spoken(ApiKey::DescribeGroups, 0, 6, Part::Groups),
    spoken(ApiKey::ListGroups, 0, 5, Part::Groups),
    spoken(ApiKey::DeleteGroups, 0, 3, Part::Groups),
];

const fn spoken(key: ApiKey, min: i16, max: i16, part: Part) -> Spoken {
    Spoken {
        key,
        kafka: (min, max),
        part,
    }
}

impl Spoken {
    /// The versions that the broker speaks, or `None` when Kafka and the codec have none in common.
    fn answered(&self) -> Option<(i16, i16)> {
        let codec = codec_versions(self.key);
        let min = self.kafka.0.max(codec.min);
        let max = self.kafka.1.min(codec.max);
        (min <= max).then_some((min, max))
    }

    /// The versions that the broker advertises: those that it speaks, and for Produce the ones below them that
    /// Kafka advertises without speaking them.
    fn advertised(&self) -> Option<(i16, i16)> {
        let (min, max) = self.answered()?;
        match self.key {
            ApiKey::Produce => Some((PRODUCE_ADVERTISED_FROM, max)),
            _ => Some((min, max)),
        }
    }
}

/// The versions of an API that the codec reads and writes: those of its request and of its response.
///
/// The codec's table of API keys names versions that its messages cannot write yet, such as `OffsetCommit` v10,
/// so the broker asks the messages themselves.
fn codec_versions(key: ApiKey) -> VersionRange {
    fn both<R: KafkaRequest>() -> VersionRange {
        R::VERSIONS.intersect(&<R::Response as Message>::VERSIONS)
    }
    match key {
        ApiKey::Produce => both::<messages::ProduceRequest>(),
        ApiKey::Fetch => both::<messages::FetchRequest>(),
        ApiKey::ListOffsets => both::<messages::ListOffsetsRequest>(),
        ApiKey::Metadata => both::<messages::MetadataRequest>(),
        ApiKey::OffsetCommit => both::<messages::OffsetCommitRequest>(),
        ApiKey::OffsetFetch => both::<messages::OffsetFetchRequest>(),
        ApiKey::FindCoordinator => both::<messages::FindCoordinatorRequest>(),
        ApiKey::JoinGroup => both::<messages::JoinGroupRequest>(),
        ApiKey::Heartbeat => both::<messages::HeartbeatRequest>(),
        ApiKey::LeaveGroup => both::<messages::LeaveGroupRequest>(),
        ApiKey::SyncGroup => both::<messages::SyncGroupRequest>(),
        ApiKey::DescribeGroups => both::<messages::DescribeGroupsRequest>(),
        ApiKey::ListGroups => both::<messages::ListGroupsRequest>(),
        ApiKey::ApiVersions => both::<messages::ApiVersionsRequest>(),
        ApiKey::CreateTopics => both::<messages::CreateTopicsRequest>(),
        ApiKey::DeleteTopics => both::<messages::DeleteTopicsRequest>(),
        ApiKey::DeleteRecords => both::<messages::DeleteRecordsRequest>(),
        ApiKey::InitProducerId => both::<messages::InitProducerIdRequest>(),
        ApiKey::OffsetForLeaderEpoch => both::<messages::OffsetForLeaderEpochRequest>(),
        ApiKey::DescribeConfigs => both::<messages::DescribeConfigsRequest>(),
        ApiKey::CreatePartitions => both::<messages::CreatePartitionsRequest>(),
        ApiKey::DeleteGroups => both::<messages::DeleteGroupsRequest>(),
        ApiKey::DescribeCluster => both::<messages::DescribeClusterRequest>(),
        ApiKey::ConsumerGroupHeartbeat => both::<messages::ConsumerGroupHeartbeatRequest>(),
        ApiKey::ConsumerGroupDescribe => both::<messages::ConsumerGroupDescribeRequest>(),
        ApiKey::DescribeTopicPartitions => both::<messages::DescribeTopicPartitionsRequest>(),
        other => other.valid_versions(),
    }
}

/// The APIs that the broker speaks, in the order of their keys, with the versions that it advertises.
fn advertised() -> Vec<ApiVersion> {
    let mut versions: Vec<ApiVersion> = SPOKEN
        .iter()
        .filter_map(|spoken| {
            let (min, max) = spoken.advertised()?;
            Some(
                ApiVersion::default()
                    .with_api_key(spoken.key as i16)
                    .with_min_version(min)
                    .with_max_version(max),
            )
        })
        .collect();
    versions.sort_by_key(|version| version.api_key);
    versions
}

/// The part of the broker that answers this API at this version, or `None` when the broker does not speak it.
pub(crate) fn part_of(api: Api) -> Option<Part> {
    let key = api.known()?;
    let spoken = SPOKEN.iter().find(|spoken| spoken.key == key)?;
    let (min, max) = spoken.answered()?;
    (min..=max).contains(&api.version).then_some(spoken.part)
}

/// The answer to `ApiVersions`.
///
/// A version that the broker does not know is answered with `UNSUPPORTED_VERSION` and the versions of `ApiVersions`
/// that it knows, at version 0, which every client reads. A client that names its software in a way that Kafka does not take is
/// answered with `INVALID_REQUEST`.
pub(crate) fn api_versions(request: &Request) -> Result<Response, Unanswered> {
    let api = request.api();
    let own = SPOKEN.iter().find(|spoken| spoken.key == ApiKey::ApiVersions);
    let Some((min, max)) = own.and_then(Spoken::answered) else {
        return Err(Unanswered::NotBuilt {
            reason: "the codec writes no version of ApiVersions that Kafka advertises".to_owned(),
        });
    };
    if !(min..=max).contains(&api.version) {
        // Kafka names one API in this answer: `ApiVersions` itself, which is all that the client needs to ask again.
        let own_versions = advertised()
            .into_iter()
            .filter(|advertised| advertised.api_key == ApiKey::ApiVersions as i16)
            .collect();
        let body = ApiVersionsResponse::default()
            .with_error_code(ResponseError::UnsupportedVersion.code())
            .with_api_keys(own_versions);
        return Response::new(Api::new(ApiKey::ApiVersions, 0), request.correlation_id(), &body)
            .map_err(Unanswered::not_built);
    }
    let asked: ApiVersionsRequest = request.body().map_err(Unanswered::closed)?;
    let valid = |text: &str| {
        let bytes = text.as_bytes();
        let edge = |byte: &u8| byte.is_ascii_alphanumeric();
        let inner = |byte: &u8| byte.is_ascii_alphanumeric() || *byte == b'-' || *byte == b'.';
        bytes.first().is_some_and(edge) && bytes.last().is_some_and(edge) && bytes.iter().all(inner)
    };
    let invalid = api.version >= 3 && !(valid(&asked.client_software_name) && valid(&asked.client_software_version));
    let body = if invalid {
        ApiVersionsResponse::default().with_error_code(ResponseError::InvalidRequest.code())
    } else {
        ApiVersionsResponse::default().with_api_keys(advertised())
    }
    .with_finalized_features_epoch(-1);
    request.response(&body).map_err(Unanswered::not_built)
}
