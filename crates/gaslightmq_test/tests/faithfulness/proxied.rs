//! A proxy in front of a real cluster, and a client that names a topic by its ID alone.
//!
//! From version 10, `OffsetCommit` and `OffsetFetch` name a topic by the ID that the cluster gave it. A rule names
//! a topic by its name, so the proxy has to know which topic an ID stands for: it learns that from the Metadata
//! answers that pass through it.

use gaslightmq_test::{GaslightMq, rule};
use gaslightmq_test_kafka::{Answer, BrokerRequests, KafkaCluster};
use gaslightmq_wire::ResponseError;
use gaslightmq_wire::messages::{OffsetCommitResponse, OffsetFetchResponse};

use crate::requests::{ClassicMember, FindCoordinator, KnownTopic, Metadata, OffsetCommit, OffsetFetch};

/// The topic of the orders, and its one partition.
const ORDERS: &str = "orders";
const ONLY_PARTITION: i32 = 0;

/// The group of the consumer, which commits its offsets without joining a group.
const BILLING: &str = "billing";

/// The offset that the consumer commits.
const READ_UP_TO: i64 = 7;

/// The versions that the client of the test speaks: Metadata and `FindCoordinator` as every client of Kafka 4 does,
/// and the offsets by the ID of their topic.
const METADATA: i16 = 12;
const FIND_COORDINATOR: i16 = 4;
const OFFSETS_BY_TOPIC_ID: i16 = 10;

/// How often the test asks a real cluster again while its group coordinator is not ready, and how long it waits
/// between two tries.
const TRIES: u32 = 300;
const BETWEEN_TWO_TRIES: std::time::Duration = std::time::Duration::from_millis(100);

/// What a coordinator answers while it is not ready for a group yet.
const NOT_READY_YET: [ResponseError; 3] = [
    ResponseError::NotCoordinator,
    ResponseError::CoordinatorLoadInProgress,
    ResponseError::CoordinatorNotAvailable,
];

/// The consumer of the test, as it talks to one address.
struct Consumer {
    requests: BrokerRequests,
}

impl Consumer {
    /// Find the coordinator of the group, as a client does before it commits, and try again until the real cluster
    /// names one.
    ///
    /// A real cluster creates the topic of its group coordinators when the first client looks for a coordinator.
    /// Until then no broker of it coordinates a group, however often a client commits.
    async fn find_coordinator(&self) -> anyhow::Result<()> {
        let find = FindCoordinator::of_groups(FIND_COORDINATOR, &[BILLING]);
        for _ in 0..TRIES {
            let Answer::Response(told) = self.requests.ask(FIND_COORDINATOR, &find).await? else {
                anyhow::bail!("the connection of a FindCoordinator closed without an answer");
            };
            let found = !told.coordinators.is_empty()
                && told.coordinators.iter().all(|coordinator| coordinator.error_code == 0);
            if found {
                return Ok(());
            }
            tokio::time::sleep(BETWEEN_TWO_TRIES).await;
        }
        anyhow::bail!("the cluster never named a coordinator for group {BILLING}")
    }

    /// Commit [`READ_UP_TO`] for the orders, named by their ID, and try again while the coordinator of the real
    /// cluster is not ready.
    async fn commit(&self, orders: &KnownTopic) -> anyhow::Result<OffsetCommitResponse> {
        let commit = OffsetCommit::by_id(
            OFFSETS_BY_TOPIC_ID,
            &ClassicMember::new_to(BILLING),
            orders,
            ONLY_PARTITION,
            READ_UP_TO,
            "",
        );
        for _ in 0..TRIES {
            let Answer::Response(told) = self.requests.ask(OFFSETS_BY_TOPIC_ID, &commit).await? else {
                anyhow::bail!("the connection of an OffsetCommit closed without an answer");
            };
            let not_ready = told
                .topics
                .iter()
                .flat_map(|topic| &topic.partitions)
                .any(|partition| NOT_READY_YET.map(|error| error.code()).contains(&partition.error_code));
            if !not_ready {
                return Ok(told);
            }
            tokio::time::sleep(BETWEEN_TWO_TRIES).await;
        }
        anyhow::bail!("the coordinator of group {BILLING} never got ready for an OffsetCommit")
    }

    /// The offset that the group committed for the orders, named by their ID, once the coordinator is ready.
    async fn committed(&self, orders: &KnownTopic) -> anyhow::Result<OffsetFetchResponse> {
        let fetch = OffsetFetch::by_id(OFFSETS_BY_TOPIC_ID, &[BILLING], orders, &[ONLY_PARTITION]);
        for _ in 0..TRIES {
            let Answer::Response(told) = self.requests.ask(OFFSETS_BY_TOPIC_ID, &fetch).await? else {
                anyhow::bail!("the connection of an OffsetFetch closed without an answer");
            };
            let not_ready = told
                .groups
                .iter()
                .any(|group| NOT_READY_YET.map(|error| error.code()).contains(&group.error_code));
            if !not_ready {
                return Ok(told);
            }
            tokio::time::sleep(BETWEEN_TWO_TRIES).await;
        }
        anyhow::bail!("the coordinator of group {BILLING} never got ready for an OffsetFetch")
    }
}

#[tokio::test]
async fn a_rule_on_a_topic_refuses_the_offset_commit_that_names_the_topic_by_its_id() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    kafka.topics().create(ORDERS).await?;
    let gaslight = GaslightMq::proxy_in_front_of(kafka.bootstrap_servers().parse()?)
        .start()
        .await?;
    let through_the_proxy = Consumer {
        requests: BrokerRequests::to(gaslight.bootstrap()),
    };
    let straight_to_kafka = Consumer {
        requests: BrokerRequests::to(kafka.brokers()[0].address()),
    };
    // The client learns the ID of the orders from Metadata, and the proxy that it passes through learns it too.
    let Answer::Response(metadata) = through_the_proxy
        .requests
        .ask(METADATA, &Metadata::of_topics(METADATA, &[ORDERS]))
        .await?
    else {
        anyhow::bail!("the connection of a Metadata closed without an answer");
    };
    let orders = KnownTopic::described_in(&metadata, ORDERS)?;
    through_the_proxy.find_coordinator().await?;

    // The rule names the topic by its name, and the commit names it by its ID.
    let no_commits_of_orders = gaslight
        .rules()
        .arm(rule! {
            selector: { api: OffsetCommit, topic: (ORDERS) },
            action: { lie: refusal, error: TOPIC_AUTHORIZATION_FAILED },
        })
        .await?;
    let refused = through_the_proxy.commit(&orders).await?;
    let after_the_refusal = straight_to_kafka.committed(&orders).await?;
    no_commits_of_orders.disarm().await?;
    let taken = through_the_proxy.commit(&orders).await?;
    let after_the_commit = straight_to_kafka.committed(&orders).await?;

    // The refusal names the topic as the request did, by its ID, and the cluster never saw the commit.
    assert_eq!(refused.topics.len(), 1, "{refused:?}");
    assert_eq!(refused.topics[0].topic_id.to_string(), orders.id());
    assert_eq!(
        refused.topics[0].partitions[0].error_code,
        ResponseError::TopicAuthorizationFailed.code()
    );
    assert_eq!(after_the_refusal.groups[0].topics[0].partitions[0].committed_offset, -1);
    // Without the rule, the same commit reaches the cluster.
    assert_eq!(taken.topics[0].partitions[0].error_code, 0, "{taken:?}");
    assert_eq!(
        after_the_commit.groups[0].topics[0].partitions[0].committed_offset,
        READ_UP_TO
    );
    gaslight.stop().await;
    Ok(())
}
