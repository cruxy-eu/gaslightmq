//! The consumer group protocol.

use std::time::Duration;

use gaslightmq_test::{GaslightMq, world};
use gaslightmq_test_kafka::{KafkaCluster, NewTopic};
use gaslightmq_wire::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, DeleteGroupsRequest, DescribeGroupsRequest, ListGroupsRequest, OffsetCommitRequest,
    OffsetFetchRequest,
};

use crate::both::{Both, Each};
use crate::requests::{
    ConsumerGroupDescribe, ConsumerGroupHeartbeat, ConsumerMember, DeleteGroups, DescribeGroups, ListGroups,
    OffsetCommit, OffsetFetch,
};

/// The topic of the orders, its partitions, and the first of them.
const ORDERS: &str = "orders";
const ORDERS_PARTITIONS: u32 = 3;
const EVERY_PARTITION: [i32; 3] = [0, 1, 2];
const FIRST_PARTITION: i32 = 0;

/// A topic that neither cluster has.
const NO_SUCH_TOPIC: &str = "no-such-topic";

/// A group that neither cluster has.
const NO_SUCH_GROUP: &str = "no-such-group";

/// The ID that a consumer makes up for itself, from the version on in which it does: a UUID as Kafka writes one.
const OWN_MEMBER_ID: &str = "Z2FzbGlnaHRtcS10ZXN0MQ";
/// The ID that a second consumer of the same group makes up for itself.
const OWN_SECOND_MEMBER_ID: &str = "Z2FzbGlnaHRtcS10ZXN0Mg";
/// The ID of a consumer that leaves it to the coordinator to make one up.
const MADE_UP_BY_THE_COORDINATOR: &str = "";

/// A topic that two members share evenly, so that no assignor has a partition over to give to one of them.
const PAYMENTS: &str = "payments";
const PAYMENTS_PARTITIONS: u32 = 4;

/// `group.consumer.assignment.interval.ms` of a broker that sets none: how long after it computed a target
/// assignment a group computes the next one.
const ASSIGNMENT_INTERVAL: Duration = Duration::from_secs(1);

/// The assignors that a broker of Kafka has for its consumer groups, and one that it does not have.
const UNIFORM_ASSIGNOR: &str = "uniform";
const RANGE_ASSIGNOR: &str = "range";
const NO_SUCH_ASSIGNOR: &str = "no-such-assignor";

/// Text that is no regular expression.
const NO_REGULAR_EXPRESSION: &str = "orders(";

/// The offset that a member commits, and what it notes beside it.
const READ_UP_TO: i64 = 3;
const NOTE: &str = "read by the test";

/// The type of the groups that a list asks for.
const CONSUMER: &str = "consumer";

/// The two clusters of a test of consumer groups: a real one, and a World with the same topic.
struct SameOrders;

impl SameOrders {
    /// A real cluster with the orders, and a broker of GaslightMQ whose World starts with them.
    async fn start() -> anyhow::Result<(KafkaCluster, GaslightMq)> {
        let kafka = KafkaCluster::plaintext().start().await?;
        kafka
            .topics()
            .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
            .await?;
        let gaslight = GaslightMq::broker()
            .with_world(world! {
                topics: [{ name: (ORDERS), partitions: (ORDERS_PARTITIONS) }],
            })
            .start()
            .await?;
        Ok((kafka, gaslight))
    }
}

/// A consumer of the consumer protocol, as a client of one version is one.
struct Consumer;

impl Consumer {
    /// A consumer that is about to join `group`: from [`ConsumerGroupHeartbeat::BRINGS_ITS_OWN_ID`] on it brings its
    /// own ID, and before that the coordinator makes one up.
    fn new_to(version: i16, group: &str) -> ConsumerMember {
        if version >= ConsumerGroupHeartbeat::BRINGS_ITS_OWN_ID {
            ConsumerMember::joining(group, OWN_MEMBER_ID)
        } else {
            ConsumerMember::joining(group, "")
        }
    }

    /// `member` with the ID and at the epoch that the answers to its heartbeat name.
    fn as_told(member: &ConsumerMember, told: &Each<ConsumerGroupHeartbeatResponse>) -> Each<ConsumerMember> {
        told.as_ref().map(|told| {
            let id = told.member_id.as_ref().map_or(member.id.as_str(), |id| id.as_str());
            member.known_as(id, told.member_epoch)
        })
    }
}

#[tokio::test]
async fn a_consumer_joins_heartbeats_and_leaves_a_consumer_group_as_in_kafka_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let describe_classic = *both.versions_of::<DescribeGroupsRequest>()?.end();
    let list = *both.versions_of::<ListGroupsRequest>()?.end();
    let commit = *both.versions_of::<OffsetCommitRequest>()?.end();
    let fetch = *both.versions_of::<OffsetFetchRequest>()?.end();
    let delete = *both.versions_of::<DeleteGroupsRequest>()?.end();
    let orders = both.topic(ORDERS).await?;

    for version in both.versions_of::<ConsumerGroupHeartbeatRequest>()? {
        let describe = both.version_beside::<ConsumerGroupDescribeRequest>(version)?;
        let group = format!("consuming-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let new = Consumer::new_to(version, &group);

        // The first heartbeat joins the group, and its answer assigns every partition to its only member.
        let told = both
            .ask(version, &ConsumerGroupHeartbeat::joining(&new, &[ORDERS]))
            .await
            .both("the heartbeat that joins a consumer group")?;
        let member = Consumer::as_told(&new, &told);
        // The next ones say that nothing changed, and are told the same.
        both.ask_with(version, &member, ConsumerGroupHeartbeat::of).await;
        both.ask_with(version, &member, ConsumerGroupHeartbeat::of).await;

        both.ask(describe, &ConsumerGroupDescribe::of(&[&group, NO_SUCH_GROUP]))
            .await;
        both.ask(describe, &ConsumerGroupDescribe::of_groups_with_operations(&[&group]))
            .await;
        // What the APIs of the classic protocol say about a group of the consumer protocol.
        both.ask(describe_classic, &DescribeGroups::of(&[&group])).await;
        both.ask_in_order(
            list,
            &Each::same(()),
            |()| ListGroups::of_types(&[CONSUMER]),
            |(), told| told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str())),
        )
        .await;

        // A member commits at its epoch, and at no other.
        let committing = member.as_ref().zip(orders.as_ref());
        both.ask_with(commit, &committing, |(member, orders)| {
            OffsetCommit::of(commit, &member.committing(), orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(commit, &committing, |(member, orders)| {
            OffsetCommit::of(
                commit,
                &member.at_an_epoch_from_the_future().committing(),
                orders,
                FIRST_PARTITION,
                READ_UP_TO,
                NOTE,
            )
        })
        .await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;

        // What a coordinator refuses of a member: an epoch that it did not give, and a member that it does not have.
        both.ask_with(version, &member, |member| {
            ConsumerGroupHeartbeat::of(&member.at_an_epoch_from_the_future())
        })
        .await;
        both.ask_with(version, &member, |member| {
            ConsumerGroupHeartbeat::of(&member.unknown_to_the_group())
        })
        .await;
        // A group with a member is not deleted.
        both.ask(delete, &DeleteGroups::of(&[&group])).await;

        both.ask_with(version, &member, |member| ConsumerGroupHeartbeat::of(&member.leaving()))
            .await;
        // The member is gone, and its group is empty, with the offset that it committed.
        both.ask_with(version, &member, ConsumerGroupHeartbeat::of).await;
        both.ask(describe, &ConsumerGroupDescribe::of(&[&group])).await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask(delete, &DeleteGroups::of(&[&group])).await;
        both.ask(describe, &ConsumerGroupDescribe::of(&[&group])).await;
    }

    both.agree()
}

/// Puts the members of each group that `told` describes in one order: those that have partitions before those that
/// have none. A coordinator tells the members of a group in no order.
fn members_with_partitions_first(told: &mut ConsumerGroupDescribeResponse) {
    for group in &mut told.groups {
        group
            .members
            .sort_by_key(|member| member.assignment.topic_partitions.is_empty());
    }
}

#[tokio::test]
async fn a_second_consumer_waits_for_the_next_target_assignment_as_in_kafka_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    kafka
        .topics()
        .create(NewTopic::named(PAYMENTS).with_partitions(PAYMENTS_PARTITIONS))
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            topics: [{ name: (PAYMENTS), partitions: (PAYMENTS_PARTITIONS) }],
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;

    for version in both.versions_of::<ConsumerGroupHeartbeatRequest>()? {
        let describe = both.version_beside::<ConsumerGroupDescribeRequest>(version)?;
        let second_id = if version >= ConsumerGroupHeartbeat::BRINGS_ITS_OWN_ID {
            OWN_SECOND_MEMBER_ID
        } else {
            MADE_UP_BY_THE_COORDINATOR
        };
        let joined_within = format!("joined-within-the-interval-at-v{version}");
        let joined_after = format!("joined-after-the-interval-at-v{version}");
        both.wait_for_coordinator(&joined_within).await?;
        both.wait_for_coordinator(&joined_after).await?;

        // The first member of each group joins: its coordinator computes a target assignment at once, and the next
        // one no sooner than the interval after it.
        both.ask(
            version,
            &ConsumerGroupHeartbeat::joining(&Consumer::new_to(version, &joined_within), &[PAYMENTS]),
        )
        .await;
        both.ask(
            version,
            &ConsumerGroupHeartbeat::joining(&Consumer::new_to(version, &joined_after), &[PAYMENTS]),
        )
        .await;

        // A second member that joins within the interval takes the epoch of the target assignment that is there, and
        // no partition. Its group has the epoch of two members and the target assignment of one: it is `Assigning`.
        let new = ConsumerMember::joining(&joined_within, second_id);
        let told = both
            .ask(version, &ConsumerGroupHeartbeat::joining(&new, &[PAYMENTS]))
            .await
            .both("the heartbeat with which a second member joins within the interval")?;
        let waiting = Consumer::as_told(&new, &told);
        both.ask_in_order(
            describe,
            &Each::same(()),
            |()| ConsumerGroupDescribe::of(&[&joined_within]),
            |(), told| members_with_partitions_first(told),
        )
        .await;

        tokio::time::sleep(ASSIGNMENT_INTERVAL).await;

        // A second member that joins after the interval takes the epoch of the target assignment of two members, and
        // waits for the partitions that the first one still has. Its group is `Reconciling`.
        both.ask(
            version,
            &ConsumerGroupHeartbeat::joining(&ConsumerMember::joining(&joined_after, second_id), &[PAYMENTS]),
        )
        .await;
        both.ask_in_order(
            describe,
            &Each::same(()),
            |()| ConsumerGroupDescribe::of(&[&joined_after]),
            |(), told| members_with_partitions_first(told),
        )
        .await;

        // The first heartbeat after the interval makes the other group compute its target assignment too: the member
        // that waited takes its epoch.
        both.ask_with(version, &waiting, ConsumerGroupHeartbeat::of).await;
        both.ask_in_order(
            describe,
            &Each::same(()),
            |()| ConsumerGroupDescribe::of(&[&joined_within]),
            |(), told| members_with_partitions_first(told),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
async fn a_coordinator_refuses_a_heartbeat_as_kafka_does_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;

    for version in both.versions_of::<ConsumerGroupHeartbeatRequest>()? {
        let group = format!("refusing-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let new = Consumer::new_to(version, &group);

        // A heartbeat that joins says everything about its member, and names a group.
        both.ask(version, &ConsumerGroupHeartbeat::of(&new)).await;
        both.ask(
            version,
            &ConsumerGroupHeartbeat::joining(&Consumer::new_to(version, ""), &[ORDERS]),
        )
        .await;
        both.ask(
            version,
            &ConsumerGroupHeartbeat::joining_with_assignor(&new, &[ORDERS], NO_SUCH_ASSIGNOR),
        )
        .await;
        if version >= ConsumerGroupHeartbeat::BRINGS_ITS_OWN_ID {
            // A consumer of this version brings its ID, and a regular expression that is one.
            both.ask(
                version,
                &ConsumerGroupHeartbeat::joining(&ConsumerMember::joining(&group, ""), &[ORDERS]),
            )
            .await;
            both.ask(
                version,
                &ConsumerGroupHeartbeat::joining_with_regex(&new, NO_REGULAR_EXPRESSION),
            )
            .await;
        }
        // Nobody is a member of a group that does not exist.
        both.ask(version, &ConsumerGroupHeartbeat::of(&new.known_as("nobody", 1)))
            .await;
        both.ask(
            version,
            &ConsumerGroupHeartbeat::of(&new.known_as("nobody", 1).leaving()),
        )
        .await;

        // A member that asks for an assignor that the broker has gets it, and one that subscribes to a topic that the
        // cluster does not have is assigned nothing.
        for (assignor, topic) in [
            (UNIFORM_ASSIGNOR, ORDERS),
            (RANGE_ASSIGNOR, ORDERS),
            (UNIFORM_ASSIGNOR, NO_SUCH_TOPIC),
        ] {
            let group = format!("with-{assignor}-on-{topic}-at-v{version}");
            both.wait_for_coordinator(&group).await?;
            let new = Consumer::new_to(version, &group);
            let told = both
                .ask(
                    version,
                    &ConsumerGroupHeartbeat::joining_with_assignor(&new, &[topic], assignor),
                )
                .await
                .both("the heartbeat that joins a consumer group")?;
            let member = Consumer::as_told(&new, &told);
            both.ask_with(version, &member, |member| ConsumerGroupHeartbeat::of(&member.leaving()))
                .await;
        }
    }

    both.agree()
}
