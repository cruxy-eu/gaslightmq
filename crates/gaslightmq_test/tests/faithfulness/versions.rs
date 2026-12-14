//! What the broker advertises, and what it does with a version that it does not know.

use gaslightmq_test::GaslightMq;
use gaslightmq_test_kafka::KafkaCluster;
use gaslightmq_wire::messages::{ApiVersionsRequest, ApiVersionsResponse, MetadataRequest};

use crate::both::{Both, Each};
use crate::requests::{ApiVersions, Metadata};

/// The client library that asks, and its version, as a client of Kafka names itself.
const CLIENT_SOFTWARE: &str = "gaslightmq-test";
const CLIENT_SOFTWARE_VERSION: &str = "1.0.0";

/// A name of a client library that Kafka does not take: it holds a space.
const NO_NAME_OF_SOFTWARE: &str = "not a name";

/// A version that no API of Kafka has reached.
const VERSION_FROM_THE_FUTURE: i16 = 99;

/// What Kafka advertises, cut down to the APIs that the broker advertises.
///
/// The broker advertises what it speaks, and nothing else: no transactions, no SASL, no quotas. For every API that it
/// does advertise, the versions are those of Kafka, and so is the rest of the answer.
fn of_the_apis_that_the_broker_speaks(told: &Each<ApiVersionsResponse>) -> ApiVersionsResponse {
    let mut kafka = told.kafka.clone();
    kafka.api_keys.retain(|api| {
        told.gaslight
            .api_keys
            .iter()
            .any(|spoken| spoken.api_key == api.api_key)
    });
    kafka
}

#[tokio::test]
#[ignore = "PR C: the codec lacks ApiVersions v5, ListOffsets v11, OffsetCommit v10, OffsetFetch v10 and DeleteGroups v3, so the broker does not advertise them"]
async fn the_broker_advertises_the_versions_of_kafka_for_every_api_that_it_speaks() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<ApiVersionsRequest>()? {
        let asked = ApiVersions::asked_by(version, CLIENT_SOFTWARE, CLIENT_SOFTWARE_VERSION);
        let told = both.hear(version, &asked).await?;

        anyhow::ensure!(!told.gaslight.api_keys.is_empty(), "the broker advertises no API");
        both.compare(
            &format!("ApiVersions v{version}, for the APIs that the broker speaks"),
            Each {
                kafka: &of_the_apis_that_the_broker_speaks(&told),
                gaslight: &told.gaslight,
            },
        );
    }

    both.agree()
}

#[tokio::test]
async fn a_client_whose_software_has_no_name_that_kafka_takes_is_told_so() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<ApiVersionsRequest>()? {
        if version >= ApiVersions::NAMES_THE_CLIENT {
            both.ask(
                version,
                &ApiVersions::asked_by(version, NO_NAME_OF_SOFTWARE, CLIENT_SOFTWARE_VERSION),
            )
            .await;
        }
    }

    both.agree()
}

#[tokio::test]
#[ignore = "PR C: the codec lacks ApiVersions v5, so the broker names v4 as its highest"]
async fn a_client_from_the_future_learns_the_versions_from_the_answer_to_the_one_it_asked_at() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let asked = ApiVersions::asked_by(ApiVersions::NAMES_THE_CLIENT, CLIENT_SOFTWARE, CLIENT_SOFTWARE_VERSION);

    // Both answer `UNSUPPORTED_VERSION` with the versions of `ApiVersions` that they know, at version 0, which every
    // client reads.
    let told = both.hear_at_unknown_version(VERSION_FROM_THE_FUTURE, &asked).await?;
    both.compare(
        "ApiVersions of a version from the future, for the APIs that the broker speaks",
        Each {
            kafka: &of_the_apis_that_the_broker_speaks(&told),
            gaslight: &told.gaslight,
        },
    );

    both.agree()
}

#[tokio::test]
async fn a_request_of_a_version_that_kafka_does_not_know_ends_the_connection() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest = *both.versions_of::<MetadataRequest>()?.end();

    let told = both
        .ask_at_unknown_version(VERSION_FROM_THE_FUTURE, &Metadata::of_every_topic(latest))
        .await;

    anyhow::ensure!(
        told.kafka.is_none(),
        "Kafka answered a Metadata of a version from the future: {:?}",
        told.kafka
    );
    both.agree()
}
