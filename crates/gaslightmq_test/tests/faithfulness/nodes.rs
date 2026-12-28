//! What each node of a cluster of several brokers answers: for a partition that it leads, for one that it does not,
//! and for a group that another node coordinates.

use gaslightmq_test::{GaslightMq, world};
use gaslightmq_test_kafka::KafkaCluster;
use gaslightmq_wire::messages::{
    ConsumerGroupHeartbeatRequest, CreateTopicsRequest, DeleteRecordsRequest, DescribeGroupsRequest, FetchRequest,
    FindCoordinatorRequest, HeartbeatRequest, JoinGroupRequest, ListOffsetsRequest, MetadataRequest,
    OffsetCommitRequest, OffsetFetchRequest, OffsetForLeaderEpochRequest, ProduceRequest,
};
use gaslightmq_wire::{Record, RecordBatch};

use crate::both::{Both, Each};
use crate::requests::{
    ClassicMember, ConsumerGroupHeartbeat, ConsumerMember, CreateTopics, DeleteRecords, DescribeGroups, Fetch,
    FindCoordinator, Heartbeat, JoinGroup, ListOffsets, Metadata, OffsetCommit, OffsetFetch, OffsetForLeaderEpoch,
    Produce,
};

/// Kafka's property of a broker that lets a request create a topic.
const AUTO_CREATE_TOPICS: &str = "auto.create.topics.enable";

/// The brokers of each cluster.
const BROKERS: u8 = 3;
const EVERY_BROKER: [i32; 3] = [1, 2, 3];

/// The topic of the orders: every broker holds a replica of each of its three partitions, and leads one of them.
const ORDERS: &str = "orders";
const REPLICAS_OF_THE_ORDERS: [&[i32]; 3] = [&[1, 2, 3], &[2, 3, 1], &[3, 1, 2]];
/// The partition of the orders that the first broker leads, and that broker.
const LED_BY_THE_FIRST_BROKER: i32 = 0;
const LEADER_OF_THE_ORDERS: i32 = 1;

/// The topic of the payments: its one partition has its one replica on the second broker.
const PAYMENTS: &str = "payments";
const REPLICAS_OF_THE_PAYMENTS: [&[i32]; 1] = [&[2]];
const ONLY_PARTITION: i32 = 0;

/// The group of the tests, and the member ID of a consumer of the consumer protocol.
const ANALYTICS: &str = "analytics-etl";
const OWN_MEMBER_ID: &str = "Z2FzbGlnaHRtcS10ZXN0MQ";

/// When the order of a test was placed, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;

/// The start of a log, and the first leader epoch of a partition.
const START: i64 = 0;
const FIRST_LEADER_EPOCH: i32 = 0;

/// An offset that a consumer commits.
const READ_UP_TO: i64 = 1;

#[tokio::test]
#[ignore = "PR B: from v11 a follower of Kafka serves the Fetch of a consumer; configs PR: the properties in the answer to CreateTopics"]
async fn every_node_answers_for_the_partitions_that_it_leads_and_refuses_the_others_as_in_kafka() -> anyhow::Result<()>
{
    let kafka = KafkaCluster::plaintext()
        .with_brokers(BROKERS)
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! { brokers: (BROKERS), configs: { auto.create.topics.enable: false } })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    // Both clusters put the replicas where the test says, so the same node leads the same partition in both.
    let create = *both.versions_of::<CreateTopicsRequest>()?.end();
    both.ask(
        create,
        &CreateTopics::of(vec![
            CreateTopics::topic_on(ORDERS, &REPLICAS_OF_THE_ORDERS),
            CreateTopics::topic_on(PAYMENTS, &REPLICAS_OF_THE_PAYMENTS),
        ]),
    )
    .await;
    both.wait_for_topic(ORDERS, REPLICAS_OF_THE_ORDERS.len()).await?;
    both.wait_for_topic(PAYMENTS, REPLICAS_OF_THE_PAYMENTS.len()).await?;
    let orders = both.topic(ORDERS).await?;
    let payments = both.topic(PAYMENTS).await?;
    let placed = RecordBatch::new(vec![Record::new("placed").with_key("o-1").with_timestamp(PLACED_AT)]).encode()?;
    let metadata = *both.versions_of::<MetadataRequest>()?.end();
    let list_offsets = *both.versions_of::<ListOffsetsRequest>()?.end();
    let epochs = *both.versions_of::<OffsetForLeaderEpochRequest>()?.end();
    let delete_records = *both.versions_of::<DeleteRecordsRequest>()?.end();

    let mut written = 0;
    for broker in EVERY_BROKER {
        both.turn_to(broker)?;
        // Every node describes the whole cluster. A cluster lists its brokers in no order: they come by their IDs.
        both.ask_in_order(
            metadata,
            &Each::same(()),
            |()| Metadata::of_topics(metadata, &[ORDERS, PAYMENTS]),
            |(), told| told.brokers.sort_by_key(|broker| broker.node_id.0),
        )
        .await;
        // The first broker writes the partition that it leads, and the others send the producer to it.
        for version in both.versions_of::<ProduceRequest>()? {
            let told = both
                .ask_with(version, &orders, |orders| {
                    Produce::to(
                        orders,
                        &[LED_BY_THE_FIRST_BROKER],
                        &placed,
                        Produce::ALL_IN_SYNC_REPLICAS,
                    )
                })
                .await;
            if broker == LEADER_OF_THE_ORDERS && told.kafka.is_some() {
                written += 1;
            }
            // The payments are on the second broker alone: the others hold no replica of them.
            both.ask_with(version, &payments, |payments| {
                Produce::to(payments, &[ONLY_PARTITION], &placed, Produce::ALL_IN_SYNC_REPLICAS)
            })
            .await;
        }
    }

    both.wait_until_replicated(&orders, LED_BY_THE_FIRST_BROKER, written)
        .await?;
    for broker in EVERY_BROKER {
        both.turn_to(broker)?;
        // What a consumer reads from the leader of a partition, from a follower, and from a broker without a replica.
        for version in both.versions_of::<FetchRequest>()? {
            both.ask_with(version, &orders, |orders| {
                Fetch::from(orders, &[LED_BY_THE_FIRST_BROKER], START)
            })
            .await;
            both.ask_with(version, &payments, |payments| {
                Fetch::from(payments, &[ONLY_PARTITION], START)
            })
            .await;
        }
        for (topic, partition) in [(ORDERS, LED_BY_THE_FIRST_BROKER), (PAYMENTS, ONLY_PARTITION)] {
            both.ask(list_offsets, &ListOffsets::at(topic, partition, ListOffsets::LATEST))
                .await;
            both.ask(epochs, &OffsetForLeaderEpoch::of(topic, partition, FIRST_LEADER_EPOCH))
                .await;
            both.ask(delete_records, &DeleteRecords::before(topic, partition, START))
                .await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn a_node_that_does_not_coordinate_a_group_says_so_as_in_kafka() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().with_brokers(BROKERS).start().await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! { brokers: (BROKERS) })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(ANALYTICS).await?;
    // Both clusters have the orders: a broker of Kafka refuses a commit for a topic that it does not have before it
    // looks for the coordinator of the group.
    let create = *both.versions_of::<CreateTopicsRequest>()?.end();
    both.hear(
        create,
        &CreateTopics::of(vec![CreateTopics::topic_on(ORDERS, &REPLICAS_OF_THE_ORDERS)]),
    )
    .await?;
    both.wait_for_topic(ORDERS, REPLICAS_OF_THE_ORDERS.len()).await?;
    let orders = both.topic(ORDERS).await?;
    let find = *both.versions_of::<FindCoordinatorRequest>()?.end();
    let join = *both.versions_of::<JoinGroupRequest>()?.end();
    let heartbeat = *both.versions_of::<HeartbeatRequest>()?.end();
    let commit = *both.versions_of::<OffsetCommitRequest>()?.end();
    let fetch = *both.versions_of::<OffsetFetchRequest>()?.end();
    let describe = *both.versions_of::<DescribeGroupsRequest>()?.end();
    let consumer_heartbeat = *both.versions_of::<ConsumerGroupHeartbeatRequest>()?.end();

    // Each cluster gives the group to a node of its own choice, and every node of it names that one.
    let found = both.hear(find, &FindCoordinator::of_groups(find, &[ANALYTICS])).await?;
    let coordinator = found.as_ref().map(|found| found.coordinators[0].node_id.0);
    for broker in EVERY_BROKER {
        both.turn_to(broker)?;
        let told = both.hear(find, &FindCoordinator::of_groups(find, &[ANALYTICS])).await?;
        anyhow::ensure!(
            told.as_ref().map(|told| told.coordinators[0].node_id.0) == coordinator,
            "broker {broker} names another coordinator than {coordinator:?}: {told:?}"
        );
    }

    // A node of each cluster that does not coordinate the group refuses everything about it.
    let another = coordinator.map(|coordinator| {
        EVERY_BROKER
            .into_iter()
            .find(|broker| *broker != coordinator)
            .unwrap_or(coordinator)
    });
    both.turn_each_to(another)?;
    let member = ClassicMember::new_to(ANALYTICS);
    both.ask(join, &JoinGroup::of(&member, &[ORDERS])).await;
    both.ask(heartbeat, &Heartbeat::of(&member.known_as("nobody", 1))).await;
    both.ask_with(commit, &orders, |orders| {
        OffsetCommit::of(commit, &member, orders, LED_BY_THE_FIRST_BROKER, READ_UP_TO, "")
    })
    .await;
    both.ask_with(fetch, &orders, |orders| {
        OffsetFetch::of(fetch, &[ANALYTICS], orders, &[LED_BY_THE_FIRST_BROKER])
    })
    .await;
    both.ask(describe, &DescribeGroups::of(&[ANALYTICS])).await;
    both.ask(
        consumer_heartbeat,
        &ConsumerGroupHeartbeat::joining(&ConsumerMember::joining(ANALYTICS, OWN_MEMBER_ID), &[ORDERS]),
    )
    .await;

    both.agree()
}
