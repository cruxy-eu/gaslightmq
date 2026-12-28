//! A real cluster and a broker of GaslightMQ, asked the same.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::{Debug, Write as _};
use std::net::SocketAddr;
use std::ops::RangeInclusive;

use gaslightmq_control_api::clock::TimeSpan;
use gaslightmq_test_kafka::{Answer, BrokerRequests, KafkaClusterError};
use gaslightmq_wire::messages::api_versions_response::ApiVersion;
use gaslightmq_wire::messages::{
    ApiVersionsRequest, ApiVersionsResponse, ConsumerGroupDescribeResponse, DeleteGroupsResponse, DeleteTopicsResponse,
    DescribeConfigsResponse, DescribeGroupsResponse, FetchRequest, FetchResponse, ListGroupsResponse, MetadataRequest,
    MetadataResponse, OffsetFetchResponse, ProduceResponse,
};
use gaslightmq_wire::protocol::{Message, Request as KafkaRequest, StrBytes};
use gaslightmq_wire::{Api, RecordBatches, ResponseError};

use crate::requests::{DescribeGroups, Fetch, FindCoordinator, InitProducerId, KnownTopic, Metadata};

/// The version of `ApiVersions` at which a test learns what Kafka advertises: the first one that every client of
/// Kafka 4 sends.
const API_VERSIONS_TO_LEARN_FROM: i16 = 3;

/// The version of Metadata at which a test learns the brokers of a cluster, and whether a cluster knows a topic.
const METADATA_TO_LEARN_FROM: i16 = 12;

/// The version of `FindCoordinator` at which a test learns whether a cluster has a coordinator for a group.
const FIND_COORDINATOR_TO_LEARN_FROM: i16 = 4;

/// The versions of `DescribeGroups` and of `InitProducerId` at which a test learns whether a cluster is ready for a
/// group, and for a producer.
const DESCRIBE_GROUPS_TO_LEARN_FROM: i16 = 5;
const INIT_PRODUCER_ID_TO_LEARN_FROM: i16 = 4;

/// What a coordinator answers while it is not ready for a group yet.
const NOT_READY_YET: [ResponseError; 3] = [
    ResponseError::NotCoordinator,
    ResponseError::CoordinatorLoadInProgress,
    ResponseError::CoordinatorNotAvailable,
];

/// How long a cluster gets until each of its brokers knows a topic that it just created, or forgot one that it just
/// deleted: Kafka's `default.api.timeout.ms`.
const DEFAULT_API_TIMEOUT: TimeSpan = TimeSpan::from_secs(60);

/// How long the broker of GaslightMQ gets to settle what a real cluster takes its time over: it settles at once.
const NO_WAIT: TimeSpan = TimeSpan::from_millis(0);

/// How long a test waits before it asks a cluster again whether it settled: Kafka's `retry.backoff.ms`.
const RETRY_BACKOFF: TimeSpan = TimeSpan::from_millis(100);

/// How many characters of a request a deviation shows.
const SHOWN_OF_A_REQUEST: usize = 400;

/// How many lines that both answers share a deviation shows around a line that differs.
const CONTEXT_OF_A_DIFFERENCE: usize = 2;

/// The kind of the IDs that a coordinator makes up for the members of its groups.
const MEMBER: &str = "member";

/// The length of the ID of a member of the consumer protocol: a UUID as Kafka writes one, `Z2FzbGlnaHRtcS10ZXN0MQ`.
const KAFKA_UUID_LEN: usize = 22;

/// What two clusters that agree may still answer differently, by the name of the field that holds it:
/// where they are, what they made up, and when.
const DIFFERS: [(&str, Differs); 11] = [
    ("host", Differs::Address),
    ("port", Differs::Address),
    ("client_host", Differs::Address),
    ("cluster_id", Differs::MadeUp("cluster")),
    ("producer_id", Differs::MadeUp("producer")),
    ("member_id", Differs::MadeUp(MEMBER)),
    // The leader of a classic group, in the answer to `JoinGroup`: a member ID.
    ("leader", Differs::MadeUp(MEMBER)),
    // A real cluster names any of its live brokers as the controller, and another one each time.
    ("controller_id", Differs::AnyBroker),
    // The offset of the metadata log at which the features of a cluster were last finalized.
    ("finalized_features_epoch", Differs::Moment),
    // When a broker appended a batch to a topic that keeps the time of the append.
    ("log_append_time_ms", Differs::Moment),
    // The bytes of the record batches: [`Cluster::told`] shows them decoded, below the answer.
    ("records", Differs::ShownDecoded),
];

/// Why the value of a field may differ between two clusters that agree.
#[derive(Debug, Clone, Copy)]
enum Differs {
    /// Where a broker or a client is.
    Address,
    /// An ID that the cluster made up. The same ID gets the same number wherever a cluster names it, so two clusters
    /// still have to agree on which answers name the same thing.
    MadeUp(&'static str),
    /// A broker of the cluster, whichever.
    AnyBroker,
    /// An instant, or a count of what happened in the cluster before the test.
    Moment,
    /// Bytes that the answer shows decoded elsewhere.
    ShownDecoded,
}

/// What each of the two clusters has: an answer, an ID, a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Each<T> {
    /// What the real cluster has.
    pub kafka: T,
    /// What the broker of GaslightMQ has.
    pub gaslight: T,
}

impl<T: Clone> Each<T> {
    /// The same for both clusters.
    pub fn same(value: T) -> Self {
        Self {
            kafka: value.clone(),
            gaslight: value,
        }
    }
}

impl<T> Each<T> {
    /// What `change` makes of the two.
    pub fn map<U>(self, change: impl Fn(T) -> U) -> Each<U> {
        Each {
            kafka: change(self.kafka),
            gaslight: change(self.gaslight),
        }
    }

    /// The two, by reference.
    pub fn as_ref(&self) -> Each<&T> {
        Each {
            kafka: &self.kafka,
            gaslight: &self.gaslight,
        }
    }

    /// What each cluster has of two things: of this one, and of `other`. For a request that names two things that
    /// each cluster made up, such as a member and the ID of a topic.
    pub fn zip<U>(self, other: Each<U>) -> Each<(T, U)> {
        Each {
            kafka: (self.kafka, other.kafka),
            gaslight: (self.gaslight, other.gaslight),
        }
    }
}

impl<T> Each<Option<T>> {
    /// The two, when both are there.
    ///
    /// # Errors
    ///
    /// When a cluster did not answer `what`.
    pub fn both(self, what: &str) -> anyhow::Result<Each<T>> {
        match (self.kafka, self.gaslight) {
            (Some(kafka), Some(gaslight)) => Ok(Each { kafka, gaslight }),
            (None, _) => anyhow::bail!("Kafka did not answer {what}"),
            (_, None) => anyhow::bail!("the broker did not answer {what}"),
        }
    }
}

/// The answers of both clusters to a request that a test [began](Both::begin), and did not wait for.
pub struct Waiting<T>(tokio::task::JoinHandle<anyhow::Result<Each<T>>>);

impl<T> Waiting<T> {
    /// The answers, once both clusters gave theirs.
    ///
    /// # Errors
    ///
    /// When a cluster closed the connection, or did not answer.
    pub async fn answered(self) -> anyhow::Result<Each<T>> {
        self.0.await?
    }
}

/// A real cluster and a broker of GaslightMQ that a test asks the same, one request at a time.
///
/// [`ask`](Self::ask) sends a request to both and holds their answers against each other. An answer of the broker
/// that differs from the one of Kafka is a deviation, apart from what [`DIFFERS`] names: addresses, IDs and times.
/// A test asks everything that it has to ask, and then [`agree`](Self::agree) fails it with every deviation, so one
/// run tells them all.
pub struct Both {
    kafka: Cluster,
    gaslight: Cluster,
    /// What a broker of Kafka advertises, by the key of the API.
    advertised: BTreeMap<i16, ApiVersion>,
    deviations: Vec<String>,
}

/// One of the two clusters.
struct Cluster {
    /// The broker that the requests go to.
    asked: BrokerRequests,
    /// Where each broker of the cluster listens, by its node ID.
    brokers: BTreeMap<i32, SocketAddr>,
    /// The IDs that the cluster made up, each with the number of its first appearance among those of its kind.
    made_up: BTreeMap<(&'static str, String), usize>,
}

impl Both {
    /// A real cluster with a broker at `kafka`, and a broker of GaslightMQ at `gaslight`.
    ///
    /// # Errors
    ///
    /// When one of the two does not tell its brokers, or Kafka does not tell its versions.
    pub async fn between(kafka: SocketAddr, gaslight: SocketAddr) -> anyhow::Result<Self> {
        let kafka = Cluster::at(kafka).await?;
        let gaslight = Cluster::at(gaslight).await?;
        let versions = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("gaslightmq-test"))
            .with_client_software_version(StrBytes::from_static_str("1"));
        let Answer::Response(versions) = kafka.asked.ask(API_VERSIONS_TO_LEARN_FROM, &versions).await? else {
            anyhow::bail!("Kafka closed the connection of an ApiVersions v{API_VERSIONS_TO_LEARN_FROM}");
        };
        Ok(Self {
            kafka,
            gaslight,
            advertised: advertised_by(&versions),
            deviations: Vec::new(),
        })
    }

    /// The versions of the API of `R` that a broker of Kafka advertises and the codec writes, lowest first.
    ///
    /// # Errors
    ///
    /// When Kafka advertises no such API, or no version of it that the codec writes.
    pub fn versions_of<R: KafkaRequest>(&self) -> anyhow::Result<RangeInclusive<i16>> {
        let api = Api::of::<R>(0);
        let Some(advertised) = self.advertised.get(&R::KEY) else {
            anyhow::bail!("Kafka does not advertise {api}");
        };
        let codec = R::VERSIONS.intersect(&<R::Response as Message>::VERSIONS);
        let versions = advertised.min_version.max(codec.min)..=advertised.max_version.min(codec.max);
        anyhow::ensure!(
            !versions.is_empty(),
            "the codec writes no version of {api} that Kafka advertises"
        );
        Ok(versions)
    }

    /// From now on, ask the broker with this node ID, in both clusters.
    ///
    /// # Errors
    ///
    /// When one of the clusters has no such broker.
    pub fn turn_to(&mut self, broker: i32) -> anyhow::Result<()> {
        self.turn_each_to(Each::same(broker))
    }

    /// From now on, ask the broker of each cluster that `brokers` names for it: the two clusters do not give the
    /// same group to the same coordinator.
    ///
    /// # Errors
    ///
    /// When one of the clusters has no such broker.
    pub fn turn_each_to(&mut self, brokers: Each<i32>) -> anyhow::Result<()> {
        for (name, cluster, broker) in [
            ("Kafka", &mut self.kafka, brokers.kafka),
            ("the broker", &mut self.gaslight, brokers.gaslight),
        ] {
            let Some(address) = cluster.brokers.get(&broker) else {
                anyhow::bail!("{name} has no broker {broker}: it has {:?}", cluster.brokers.keys());
            };
            cluster.asked = BrokerRequests::to(*address);
        }
        Ok(())
    }

    /// Send both clusters `request` at `version`, and hold their answers against each other.
    ///
    /// `None` for a cluster that closed the connection, or did not answer.
    pub async fn ask<R>(&mut self, version: i16, request: &R) -> Each<Option<R::Response>>
    where
        R: KafkaRequest + Debug,
        R::Response: Debug + Clone + 'static,
    {
        self.ask_each(
            version,
            Each {
                kafka: request,
                gaslight: request,
            },
        )
        .await
    }

    /// Send each cluster its request at `version`, and hold their answers against each other.
    ///
    /// The two requests ask the same, and name what each cluster made up: the ID of a topic, of a member or of a
    /// producer.
    pub async fn ask_each<R>(&mut self, version: i16, requests: Each<&R>) -> Each<Option<R::Response>>
    where
        R: KafkaRequest + Debug,
        R::Response: Debug + Clone + 'static,
    {
        let (kafka, gaslight) = tokio::join!(
            self.kafka.asked.ask(version, requests.kafka),
            self.gaslight.asked.ask(version, requests.gaslight),
        );
        self.hold_against(Api::of::<R>(version), requests.kafka, kafka, gaslight)
    }

    /// Send each cluster the request that `write` writes for what the cluster has in `each`, at `version`, and hold
    /// their answers against each other.
    pub async fn ask_with<T, R>(
        &mut self,
        version: i16,
        each: &Each<T>,
        write: impl Fn(&T) -> R,
    ) -> Each<Option<R::Response>>
    where
        R: KafkaRequest + Debug,
        R::Response: Debug + Clone + 'static,
    {
        let requests = each.as_ref().map(write);
        self.ask_each(version, requests.as_ref()).await
    }

    /// As [`ask_with`](Self::ask_with), and `order` puts each answer in an order before the two are held against
    /// each other.
    ///
    /// A cluster lists its groups, and the members of a group, in no order, and names what it made up: `order` gets
    /// what the cluster has in `each` to tell which is which.
    pub async fn ask_in_order<T, R>(
        &mut self,
        version: i16,
        each: &Each<T>,
        write: impl Fn(&T) -> R,
        order: impl Fn(&T, &mut R::Response),
    ) -> Each<Option<R::Response>>
    where
        R: KafkaRequest + Debug,
        R::Response: Debug + Clone + 'static,
    {
        let requests = each.as_ref().map(write);
        let (mut kafka, mut gaslight) = tokio::join!(
            self.kafka.asked.ask(version, &requests.kafka),
            self.gaslight.asked.ask(version, &requests.gaslight),
        );
        if let Ok(Answer::Response(told)) = &mut kafka {
            order(&each.kafka, told);
        }
        if let Ok(Answer::Response(told)) = &mut gaslight {
            order(&each.gaslight, told);
        }
        self.hold_against(Api::of::<R>(version), &requests.kafka, kafka, gaslight)
    }

    /// Send each cluster its request at `version`, and do not wait for the answers: a `JoinGroup` is answered when
    /// the other members of its group have joined again.
    pub fn begin<R>(&self, version: i16, requests: Each<R>) -> Waiting<R::Response>
    where
        R: KafkaRequest + Send + Sync + 'static,
        R::Response: Send + 'static,
    {
        let (kafka, gaslight) = (self.kafka.asked, self.gaslight.asked);
        let api = Api::of::<R>(version);
        Waiting(tokio::spawn(async move {
            let (kafka, gaslight) = tokio::join!(
                kafka.ask(version, &requests.kafka),
                gaslight.ask(version, &requests.gaslight),
            );
            let (Answer::Response(kafka), Answer::Response(gaslight)) = (kafka?, gaslight?) else {
                anyhow::bail!("a cluster closed the connection of a {api}");
            };
            Ok(Each { kafka, gaslight })
        }))
    }

    /// The version of the API of `R` that a client sends which speaks `version` of another API: `version`, or the
    /// version of `R` that is closest to it.
    ///
    /// # Errors
    ///
    /// When Kafka advertises no such API, or no version of it that the codec writes.
    pub fn version_beside<R: KafkaRequest>(&self, version: i16) -> anyhow::Result<i16> {
        let versions = self.versions_of::<R>()?;
        Ok(version.clamp(*versions.start(), *versions.end()))
    }

    /// The topic `name`, as each cluster knows it.
    ///
    /// # Errors
    ///
    /// When a cluster does not describe the topic.
    pub async fn topic(&self, name: &str) -> anyhow::Result<Each<KnownTopic>> {
        let metadata = self
            .hear(
                METADATA_TO_LEARN_FROM,
                &Metadata::of_topics(METADATA_TO_LEARN_FROM, &[name]),
            )
            .await?;
        Ok(Each {
            kafka: KnownTopic::described_in(&metadata.kafka, name)?,
            gaslight: KnownTopic::described_in(&metadata.gaslight, name)?,
        })
    }

    /// Send both clusters `request` at `version`, and hand their answers over without holding them against each
    /// other.
    ///
    /// For a test that [compares](Self::compare) a part of the answers, or puts them in an order first: a cluster
    /// lists its topics and its groups in no order. And for what sets the two clusters up alike.
    ///
    /// # Errors
    ///
    /// When a cluster closed the connection, or did not answer.
    pub async fn hear<R>(&self, version: i16, request: &R) -> anyhow::Result<Each<R::Response>>
    where
        R: KafkaRequest,
    {
        self.hear_each(
            version,
            Each {
                kafka: request,
                gaslight: request,
            },
        )
        .await
    }

    /// Send each cluster its request at `version`, and hand their answers over without holding them against each
    /// other.
    ///
    /// # Errors
    ///
    /// When a cluster closed the connection, or did not answer.
    pub async fn hear_each<R>(&self, version: i16, requests: Each<&R>) -> anyhow::Result<Each<R::Response>>
    where
        R: KafkaRequest,
    {
        let api = Api::of::<R>(version);
        let (kafka, gaslight) = tokio::join!(
            self.kafka.asked.ask(version, requests.kafka),
            self.gaslight.asked.ask(version, requests.gaslight),
        );
        let (Answer::Response(kafka), Answer::Response(gaslight)) = (kafka?, gaslight?) else {
            anyhow::bail!("a cluster closed the connection of a {api}");
        };
        Ok(Each { kafka, gaslight })
    }

    /// Send both clusters `request` as a client that is newer than them does: announced at `version`, which no
    /// broker of this Kafka knows. Their answers are held against each other.
    pub async fn ask_at_unknown_version<R>(&mut self, version: i16, request: &R) -> Each<Option<R::Response>>
    where
        R: KafkaRequest + Debug,
        R::Response: Debug + Clone + 'static,
    {
        let (kafka, gaslight) = tokio::join!(
            self.kafka.asked.ask_at_unknown_version(version, request),
            self.gaslight.asked.ask_at_unknown_version(version, request),
        );
        self.hold_against(Api::of::<R>(version), request, kafka, gaslight)
    }

    /// Send both clusters `request` as a client that is newer than them does, and hand their answers over without
    /// holding them against each other.
    ///
    /// # Errors
    ///
    /// When a cluster closed the connection, or did not answer.
    pub async fn hear_at_unknown_version<R>(&self, version: i16, request: &R) -> anyhow::Result<Each<R::Response>>
    where
        R: KafkaRequest,
    {
        let api = Api::of::<R>(version);
        let (kafka, gaslight) = tokio::join!(
            self.kafka.asked.ask_at_unknown_version(version, request),
            self.gaslight.asked.ask_at_unknown_version(version, request),
        );
        let (Answer::Response(kafka), Answer::Response(gaslight)) = (kafka?, gaslight?) else {
            anyhow::bail!("a cluster closed the connection of a {api}");
        };
        Ok(Each { kafka, gaslight })
    }

    /// Hold what the broker told against what Kafka told, about `what`.
    ///
    /// For a test that compares a part of two answers, such as the versions of the APIs that the broker speaks.
    pub fn compare<T: Debug + Clone + 'static>(&mut self, what: &str, told: Each<&T>) {
        let kafka = self.kafka.told(told.kafka);
        let gaslight = self.gaslight.told(told.gaslight);
        self.note(what, &kafka, &gaslight);
    }

    /// Wait until every broker of the real cluster knows `topic` with `partitions` partitions, and a leader for each.
    ///
    /// A real cluster answers that it created a topic, or added partitions to it, before each of its brokers has
    /// heard of it. The broker of GaslightMQ knows at once, and a broker of it that does not is a deviation.
    ///
    /// # Errors
    ///
    /// When the real cluster does not get there within Kafka's `default.api.timeout.ms`.
    pub async fn wait_for_topic(&mut self, topic: &str, partitions: usize) -> anyhow::Result<()> {
        self.kafka
            .wait_until(topic, Some(partitions), DEFAULT_API_TIMEOUT)
            .await?;
        if let Err(unsettled) = self.gaslight.wait_until(topic, Some(partitions), NO_WAIT).await {
            self.deviations.push(format!(
                "Kafka has topic {topic} with {partitions} partitions, and the broker does not: {unsettled}"
            ));
        }
        Ok(())
    }

    /// Wait until no broker of the real cluster knows `topic` any more. The broker of GaslightMQ knows at once, and
    /// a broker of it that still has the topic is a deviation.
    ///
    /// # Errors
    ///
    /// When the real cluster does not get there within Kafka's `default.api.timeout.ms`.
    pub async fn wait_until_gone(&mut self, topic: &str) -> anyhow::Result<()> {
        self.kafka.wait_until(topic, None, DEFAULT_API_TIMEOUT).await?;
        if let Err(unsettled) = self.gaslight.wait_until(topic, None, NO_WAIT).await {
            self.deviations.push(format!(
                "Kafka has no topic {topic} any more, and the broker does: {unsettled}"
            ));
        }
        Ok(())
    }

    /// Wait until every replica of `partition` of `topic` in the real cluster knows that the log is committed up to
    /// `end`.
    ///
    /// A follower of a real cluster has the records before the leader answers a producer that waits for all of them,
    /// and learns that they are committed with its next fetch from the leader. The broker of GaslightMQ has no such
    /// delay to wait for.
    ///
    /// # Errors
    ///
    /// When the cluster does not get there within Kafka's `default.api.timeout.ms`.
    pub async fn wait_until_replicated(
        &self,
        topic: &Each<KnownTopic>,
        partition: i32,
        end: i64,
    ) -> anyhow::Result<()> {
        let version = *self.versions_of::<FetchRequest>()?.end();
        let from_the_end = Fetch::from(&topic.kafka, &[partition], end);
        let deadline = tokio::time::Instant::now() + DEFAULT_API_TIMEOUT.duration();
        loop {
            let mut caught_up = true;
            for address in self.kafka.brokers.values() {
                let answer = BrokerRequests::to(*address).ask(version, &from_the_end).await?;
                // A broker without a replica of the partition answers with an error, and has nothing to catch up on.
                caught_up &= answer.response().is_some_and(|fetched| {
                    fetched
                        .responses
                        .iter()
                        .flat_map(|topic| &topic.partitions)
                        .all(|partition| partition.error_code != 0 || partition.high_watermark >= end)
                });
            }
            if caught_up {
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "the replicas of {} partition {partition} did not catch up to {end} within {} ms",
                topic.kafka.name(),
                DEFAULT_API_TIMEOUT.as_millis()
            );
            tokio::time::sleep(RETRY_BACKOFF.duration()).await;
        }
    }

    /// Wait until the real cluster has a coordinator for `group`.
    ///
    /// A real cluster creates the topic of its group coordinators when the first client asks for one, and has no
    /// coordinator until then. The broker of GaslightMQ has one at once, and one that does not is a deviation.
    ///
    /// # Errors
    ///
    /// When the real cluster does not get there within Kafka's `default.api.timeout.ms`.
    pub async fn wait_for_coordinator(&mut self, group: &str) -> anyhow::Result<()> {
        self.kafka.wait_for_coordinator(group, DEFAULT_API_TIMEOUT).await?;
        if let Err(unsettled) = self.gaslight.wait_for_coordinator(group, NO_WAIT).await {
            self.deviations.push(format!(
                "Kafka has a coordinator for group {group}, and the broker does not: {unsettled}"
            ));
        }
        Ok(())
    }

    /// Wait until the real cluster hands out producer IDs.
    ///
    /// A broker of a real cluster gets its first block of producer IDs from the controller when the first producer
    /// asks for one, and answers that it still loads until it has the block. The broker of GaslightMQ hands them
    /// out at once, and one that does not is a deviation.
    ///
    /// # Errors
    ///
    /// When the real cluster does not get there within Kafka's `default.api.timeout.ms`.
    pub async fn wait_for_producer_ids(&mut self) -> anyhow::Result<()> {
        self.kafka.wait_for_producer_ids(DEFAULT_API_TIMEOUT).await?;
        if let Err(unsettled) = self.gaslight.wait_for_producer_ids(NO_WAIT).await {
            self.deviations.push(format!(
                "Kafka hands out producer IDs, and the broker does not: {unsettled}"
            ));
        }
        Ok(())
    }

    /// The test passes when the broker answered everything as Kafka did.
    ///
    /// # Errors
    ///
    /// Every deviation, each with the request and with the lines of the two answers that differ.
    pub fn agree(mut self) -> anyhow::Result<()> {
        let deviations = std::mem::take(&mut self.deviations);
        if deviations.is_empty() {
            return Ok(());
        }
        anyhow::bail!("{}", Self::report(&deviations))
    }

    /// What a failed test says about `deviations`.
    fn report(deviations: &[String]) -> String {
        format!(
            "the broker deviates from Kafka in {} answers.\n\
             A line with `K` is what Kafka answered, and a line with `G` what the broker answered.\n\n{}",
            deviations.len(),
            deviations.join("\n\n")
        )
    }

    /// Note the deviation between the two answers to `request`, when there is one, and hand the answers back.
    fn hold_against<R, T>(
        &mut self,
        api: Api,
        request: &R,
        kafka: Result<Answer<T>, KafkaClusterError>,
        gaslight: Result<Answer<T>, KafkaClusterError>,
    ) -> Each<Option<T>>
    where
        R: Debug,
        T: Debug + Clone + 'static,
    {
        let mut request = format!("{request:?}");
        if let Some((end, _)) = request.char_indices().nth(SHOWN_OF_A_REQUEST) {
            request.truncate(end);
            request.push('…');
        }
        let told_by_kafka = self.kafka.outcome(&kafka);
        let told_by_gaslight = self.gaslight.outcome(&gaslight);
        if kafka.is_err() {
            // Kafka answers or closes the connection. Anything else is a request that the test could not send, and
            // the broker may have failed the same way: that is no agreement.
            self.deviations.push(format!(
                "{api}: {request}\n  the test has nothing of Kafka to compare with: {told_by_kafka}"
            ));
        }
        self.note(&format!("{api}: {request}"), &told_by_kafka, &told_by_gaslight);
        Each {
            kafka: kafka.ok().and_then(Answer::response),
            gaslight: gaslight.ok().and_then(Answer::response),
        }
    }

    fn note(&mut self, what: &str, kafka: &str, gaslight: &str) {
        if kafka != gaslight {
            self.deviations.push(format!("{what}\n{}", difference(kafka, gaslight)));
        }
    }
}

/// A test that ends before it asked whether both [agree](Both::agree) still tells the deviations that it found.
impl Drop for Both {
    #[expect(clippy::print_stderr, reason = "a test that fails tells why on the terminal")]
    fn drop(&mut self) {
        if !self.deviations.is_empty() {
            eprintln!("{}", Self::report(&self.deviations));
        }
    }
}

impl Cluster {
    /// The cluster with a broker at `bootstrap`, and where each of its brokers listens.
    async fn at(bootstrap: SocketAddr) -> anyhow::Result<Self> {
        let asked = BrokerRequests::to(bootstrap);
        let no_topic = MetadataRequest::default().with_topics(Some(Vec::new()));
        let Answer::Response(metadata) = asked.ask(METADATA_TO_LEARN_FROM, &no_topic).await? else {
            anyhow::bail!("{bootstrap} closed the connection of a Metadata v{METADATA_TO_LEARN_FROM}");
        };
        let mut brokers = BTreeMap::new();
        for broker in &metadata.brokers {
            let port = u16::try_from(broker.port)?;
            let Some(address) = tokio::net::lookup_host((broker.host.as_str(), port)).await?.next() else {
                anyhow::bail!(
                    "broker {} of {bootstrap} has no address at {}",
                    broker.node_id.0,
                    broker.host
                );
            };
            brokers.insert(broker.node_id.0, address);
        }
        Ok(Self {
            asked,
            brokers,
            made_up: BTreeMap::new(),
        })
    }

    /// Wait until every broker knows `topic` with that many partitions and a leader for each, or, for `None`, until
    /// no broker knows the topic any more.
    async fn wait_until(&self, topic: &str, partitions: Option<usize>, within: TimeSpan) -> anyhow::Result<()> {
        let named = Metadata::of_topics(METADATA_TO_LEARN_FROM, &[topic]);
        let deadline = tokio::time::Instant::now() + within.duration();
        loop {
            let mut settled = true;
            for address in self.brokers.values() {
                let answer = BrokerRequests::to(*address).ask(METADATA_TO_LEARN_FROM, &named).await?;
                settled &= answer.response().is_some_and(|metadata| knows(&metadata, partitions));
            }
            if settled {
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "the cluster of {} did not settle topic {topic} within {} ms",
                self.asked.address(),
                within.as_millis()
            );
            tokio::time::sleep(RETRY_BACKOFF.duration()).await;
        }
    }

    /// Wait until the cluster names a coordinator for `group`.
    async fn wait_for_coordinator(&self, group: &str, within: TimeSpan) -> anyhow::Result<()> {
        let find = FindCoordinator::of_groups(FIND_COORDINATOR_TO_LEARN_FROM, &[group]);
        let describe = DescribeGroups::of(&[group]);
        let deadline = tokio::time::Instant::now() + within.duration();
        loop {
            // The cluster names a coordinator once the topic of the coordinators exists, and that node takes the
            // group a moment later: until then it answers that it does not coordinate it, or that it still loads.
            let found = self.asked.ask(FIND_COORDINATOR_TO_LEARN_FROM, &find).await?.response();
            let coordinator = found
                .as_ref()
                .and_then(|found| found.coordinators.first())
                .filter(|coordinator| coordinator.error_code == 0)
                .and_then(|coordinator| self.brokers.get(&coordinator.node_id.0));
            if let Some(coordinator) = coordinator {
                let described = BrokerRequests::to(*coordinator)
                    .ask(DESCRIBE_GROUPS_TO_LEARN_FROM, &describe)
                    .await?
                    .response();
                let ready = described.is_some_and(|described| {
                    described
                        .groups
                        .iter()
                        .all(|group| !NOT_READY_YET.map(|error| error.code()).contains(&group.error_code))
                });
                if ready {
                    return Ok(());
                }
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "the cluster of {} has no coordinator for group {group} after {} ms",
                self.asked.address(),
                within.as_millis()
            );
            tokio::time::sleep(RETRY_BACKOFF.duration()).await;
        }
    }

    /// Wait until the cluster hands out producer IDs.
    async fn wait_for_producer_ids(&self, within: TimeSpan) -> anyhow::Result<()> {
        let asked = InitProducerId::of_a_new_producer();
        let deadline = tokio::time::Instant::now() + within.duration();
        loop {
            let answer = self.asked.ask(INIT_PRODUCER_ID_TO_LEARN_FROM, &asked).await?;
            if answer.response().is_some_and(|told| told.error_code == 0) {
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "the cluster of {} hands out no producer ID after {} ms",
                self.asked.address(),
                within.as_millis()
            );
            tokio::time::sleep(RETRY_BACKOFF.duration()).await;
        }
    }

    /// What the cluster did with a request, as text, without what [`DIFFERS`].
    fn outcome<T: Debug + Clone + 'static>(&mut self, outcome: &Result<Answer<T>, KafkaClusterError>) -> String {
        match outcome {
            Ok(Answer::Response(response)) => self.told(response),
            Ok(Answer::ConnectionClosed) => "the connection closed without an answer".to_owned(),
            // The message of the error names the address, and the reason does not.
            Err(KafkaClusterError::Unanswered { reason, .. }) => format!("no answer: {reason}"),
            Err(other) => format!("no answer: {other}"),
        }
    }

    /// What the cluster answered, as text, one field on a line, without what [`DIFFERS`].
    ///
    /// The record batches of a Fetch follow the answer, decoded: every record with its offset, its timestamp, its
    /// producer and its sequence number.
    fn told<T: Debug + Clone + 'static>(&mut self, answer: &T) -> String {
        let answer = &in_one_order(answer);
        let mut text = format!("{answer:#?}\n");
        let any: &dyn Any = answer;
        if let Some(fetched) = any.downcast_ref::<FetchResponse>() {
            for topic in &fetched.responses {
                for partition in &topic.partitions {
                    let Some(records) = &partition.records else { continue };
                    let _ = match RecordBatches::decode(records) {
                        Ok(batches) => writeln!(
                            text,
                            "records of {:?} {} partition {}: {batches:#?}",
                            topic.topic, topic.topic_id, partition.partition_index
                        ),
                        Err(error) => writeln!(
                            text,
                            "records of {:?} {} partition {}: {error}",
                            topic.topic, topic.topic_id, partition.partition_index
                        ),
                    };
                }
            }
        }
        self.without_what_differs(&text)
    }

    /// `text`, the `{:#?}` of an answer, with a placeholder for every value that [`DIFFERS`].
    fn without_what_differs(&mut self, text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut lines = text.lines();
        while let Some(line) = lines.next() {
            let indent = line.len() - line.trim_start().len();
            let field = line
                .trim_start()
                .split_once(": ")
                .filter(|(name, _)| is_field_name(name));
            let differs = field.and_then(|(name, _)| DIFFERS.iter().find(|(field, _)| *field == name));
            let (Some((name, first)), Some((_, differs))) = (field, differs) else {
                let line = self.without_uuids(line, "id");
                let _ = writeln!(out, "{}", self.without_members_named_before(&line));
                continue;
            };
            // A value that takes several lines ends on the first line that is as far left as its field.
            let mut value = first.to_owned();
            if !first.ends_with(',') {
                for rest in lines.by_ref() {
                    value.push_str(rest.trim());
                    if rest.len() - rest.trim_start().len() <= indent {
                        break;
                    }
                }
            }
            let _ = writeln!(out, "{}{name}: {}", &line[..indent], self.placeholder(*differs, &value));
        }
        out
    }

    /// What stands for `value`, the text of a value that differs for the reason `differs`.
    fn placeholder(&mut self, differs: Differs, value: &str) -> String {
        let leaf = leaf_of(value);
        // A field that holds nothing says so in both clusters.
        if ["None", "\"\"", "-1"].contains(&leaf.as_str()) {
            return leaf;
        }
        match differs {
            Differs::Address => "<an address>".to_owned(),
            Differs::Moment => "<a moment>".to_owned(),
            Differs::ShownDecoded => "<decoded below>".to_owned(),
            Differs::AnyBroker => match leaf.parse::<i32>() {
                Ok(broker) if self.brokers.contains_key(&broker) => "<a broker of the cluster>".to_owned(),
                _ => leaf,
            },
            Differs::MadeUp(kind) => {
                // A member ID of the classic protocol is the client ID and a UUID: the client ID stays.
                let with_numbers = self.without_uuids(&leaf, kind);
                if with_numbers == leaf {
                    format!("<{kind} {}>", self.number_of(kind, &leaf))
                } else {
                    with_numbers
                }
            }
        }
    }

    /// `line` with a placeholder for every UUID in it, but the one of all zeroes, which is no ID.
    fn without_uuids(&mut self, line: &str, kind: &'static str) -> String {
        let mut out = String::with_capacity(line.len());
        let mut rest = line;
        while !rest.is_empty() {
            match rest.get(..UUID_LEN).filter(|start| is_uuid(start)) {
                Some(uuid) if uuid.bytes().any(|byte| byte != b'0' && byte != b'-') => {
                    let _ = write!(out, "<{kind} {}>", self.number_of(kind, uuid));
                    rest = &rest[UUID_LEN..];
                }
                _ => {
                    let mut characters = rest.chars();
                    out.extend(characters.next());
                    rest = characters.as_str();
                }
            }
        }
        out
    }

    /// `line` with the placeholder of every member that the cluster named before by an ID of the consumer protocol.
    ///
    /// A coordinator writes the ID of a member into the words of an error, and before a consumer brings its own ID
    /// the coordinator makes it up.
    fn without_members_named_before(&self, line: &str) -> String {
        let mut out = line.to_owned();
        for ((kind, id), number) in &self.made_up {
            let id = id.trim_matches('"');
            if *kind == MEMBER && id.len() == KAFKA_UUID_LEN && out.contains(id) {
                out = out.replace(id, &format!("<{MEMBER} {number}>"));
            }
        }
        out
    }

    /// The number of the ID `id` among those of its `kind`: 1 for the first that the cluster named.
    fn number_of(&mut self, kind: &'static str, id: &str) -> usize {
        let next = self.made_up.keys().filter(|(known, _)| *known == kind).count() + 1;
        *self.made_up.entry((kind, id.to_owned())).or_insert(next)
    }
}

/// `answer` with what a broker of Kafka answers in no order put in one.
///
/// A broker keeps its topics, its groups and its properties in tables without an order, and answers some requests in
/// the order of those tables: no client reads anything from it. They come by their names here, the brokers of a
/// cluster by their IDs, the features of a cluster by their names, and the partitions that a Produce wrote by their
/// numbers.
fn in_one_order<T: Clone + 'static>(answer: &T) -> T {
    let mut ordered = answer.clone();
    let any: &mut dyn Any = &mut ordered;
    if let Some(told) = any.downcast_mut::<MetadataResponse>() {
        told.brokers.sort_by_key(|broker| broker.node_id.0);
        told.topics.sort_by(|a, b| a.name.as_deref().cmp(&b.name.as_deref()));
    } else if let Some(told) = any.downcast_mut::<ApiVersionsResponse>() {
        told.supported_features
            .sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
        told.finalized_features
            .sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
    } else if let Some(told) = any.downcast_mut::<ProduceResponse>() {
        told.responses.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
        for topic in &mut told.responses {
            topic.partition_responses.sort_by_key(|partition| partition.index);
        }
    } else if let Some(told) = any.downcast_mut::<DeleteTopicsResponse>() {
        told.responses.sort_by(|a, b| a.name.as_deref().cmp(&b.name.as_deref()));
    } else if let Some(told) = any.downcast_mut::<DeleteGroupsResponse>() {
        told.results
            .sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    } else if let Some(told) = any.downcast_mut::<DescribeGroupsResponse>() {
        told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    } else if let Some(told) = any.downcast_mut::<ConsumerGroupDescribeResponse>() {
        told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    } else if let Some(told) = any.downcast_mut::<ListGroupsResponse>() {
        told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    } else if let Some(told) = any.downcast_mut::<OffsetFetchResponse>() {
        told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str()));
    } else if let Some(told) = any.downcast_mut::<DescribeConfigsResponse>() {
        for resource in &mut told.results {
            resource.configs.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
        }
    }
    ordered
}

/// The length of a UUID as text: `01234567-89ab-cdef-0123-456789abcdef`.
const UUID_LEN: usize = 36;

/// Whether `text` is a UUID, of exactly [`UUID_LEN`] characters.
fn is_uuid(text: &str) -> bool {
    text.len() == UUID_LEN
        && text.bytes().enumerate().all(|(at, byte)| match at {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

/// Whether `name` is the name of a field, as `{:#?}` writes it in front of a value.
fn is_field_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// The innermost value of `value`, the text of a value that `{:#?}` wrote: `7` of `Some(ProducerId(7,),),`.
fn leaf_of(value: &str) -> String {
    let mut leaf = value.trim().trim_end_matches(',');
    while let Some(inner) = leaf.strip_suffix(')').and_then(|open| open.split_once('(')) {
        // A string may hold a bracket of its own.
        if inner.0.contains('"') {
            break;
        }
        leaf = inner.1.trim().trim_end_matches(',');
    }
    leaf.to_owned()
}

/// What a broker advertises in `versions`, by the key of the API.
fn advertised_by(versions: &ApiVersionsResponse) -> BTreeMap<i16, ApiVersion> {
    versions.api_keys.iter().map(|api| (api.api_key, api.clone())).collect()
}

/// Whether `metadata` of one topic says that the broker knows it with `partitions` partitions and a leader for each;
/// or, for `None`, that the broker does not know it.
fn knows(metadata: &MetadataResponse, partitions: Option<usize>) -> bool {
    let Some(topic) = metadata.topics.first() else {
        return partitions.is_none();
    };
    match partitions {
        Some(partitions) => {
            topic.error_code == 0
                && topic.partitions.len() == partitions
                && topic
                    .partitions
                    .iter()
                    .all(|partition| partition.error_code == 0 && partition.leader_id.0 >= 0)
        }
        None => topic.error_code == ResponseError::UnknownTopicOrPartition.code(),
    }
}

/// The lines of the two answers that differ, each with the lines around it that both share.
fn difference(kafka: &str, gaslight: &str) -> String {
    let kafka: Vec<&str> = kafka.lines().collect();
    let gaslight: Vec<&str> = gaslight.lines().collect();
    // The length of the longest run of lines that both share, from each pair of positions on.
    let mut shared = vec![vec![0usize; gaslight.len() + 1]; kafka.len() + 1];
    for k in (0..kafka.len()).rev() {
        for g in (0..gaslight.len()).rev() {
            shared[k][g] = if kafka[k] == gaslight[g] {
                shared[k + 1][g + 1] + 1
            } else {
                shared[k + 1][g].max(shared[k][g + 1])
            };
        }
    }
    // Every line with whom it is of: `K` for Kafka alone, `G` for the broker alone, and a space for both.
    let mut marked: Vec<(char, &str)> = Vec::new();
    let (mut k, mut g) = (0, 0);
    while k < kafka.len() || g < gaslight.len() {
        if k < kafka.len() && g < gaslight.len() && kafka[k] == gaslight[g] {
            marked.push((' ', kafka[k]));
            k += 1;
            g += 1;
        } else if g == gaslight.len() || (k < kafka.len() && shared[k + 1][g] >= shared[k][g + 1]) {
            marked.push(('K', kafka[k]));
            k += 1;
        } else {
            marked.push(('G', gaslight[g]));
            g += 1;
        }
    }
    let mut out = String::new();
    let mut last_shown = None;
    for (at, (whose, line)) in marked.iter().enumerate() {
        let near_a_difference = marked
            .iter()
            .enumerate()
            .any(|(other, (whose, _))| *whose != ' ' && other.abs_diff(at) <= CONTEXT_OF_A_DIFFERENCE);
        if !near_a_difference {
            continue;
        }
        if last_shown.is_some_and(|last| last + 1 != at) {
            out.push_str("    …\n");
        }
        let _ = writeln!(out, "  {whose} {line}");
        last_shown = Some(at);
    }
    out
}
