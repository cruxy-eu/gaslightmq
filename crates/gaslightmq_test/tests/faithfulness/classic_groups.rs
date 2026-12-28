//! The classic group protocol, and the offsets that a group commits.

use gaslightmq_test::{GaslightMq, world};
use gaslightmq_test_kafka::{KafkaCluster, NewTopic};
use gaslightmq_wire::ResponseError;
use gaslightmq_wire::messages::{
    CreateTopicsRequest, DeleteGroupsRequest, DeleteTopicsRequest, DescribeGroupsRequest, FindCoordinatorRequest,
    HeartbeatRequest, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, ListGroupsRequest, OffsetCommitRequest,
    OffsetFetchRequest, SyncGroupRequest,
};

use crate::both::{Both, Each};
use crate::requests::{
    ClassicMember, CreateTopics, DeleteGroups, DeleteTopics, DescribeGroups, FindCoordinator, Heartbeat, JoinGroup,
    LeaveGroup, ListGroups, OffsetCommit, OffsetFetch, SyncGroup,
};

/// The topic of the orders, its partitions, and one that it does not have.
const ORDERS: &str = "orders";
const ORDERS_PARTITIONS: u32 = 3;
const EVERY_PARTITION: [i32; 3] = [0, 1, 2];
const FIRST_PARTITION: i32 = 0;
const SECOND_PARTITION: i32 = 1;
const NO_SUCH_PARTITION: i32 = 9;

/// The topic of the refunds, which a test creates beside the orders, with one partition.
const REFUNDS: &str = "refunds";

/// A topic that both clusters had, and deleted before the test asks about it.
const DELETED: &str = "deleted";

/// A group that neither cluster has.
const NO_SUCH_GROUP: &str = "no-such-group";

/// The group of two consumers, and the partitions of the orders that its leader gives to itself and to the other.
const SHARED: &str = "shared";
const OF_THE_LEADER: [i32; 2] = [0, 1];
const OF_THE_OTHER: [i32; 1] = [2];

/// The group of a consumer that commits its offsets without joining a group.
const STANDALONE: &str = "standalone";

/// The empty group ID, under which a client from before groups keeps its offsets.
const NO_GROUP: &str = "";

/// The offset that a consumer commits, what it notes beside it, and the next offset that it commits.
const READ_UP_TO: i64 = 3;
const NOTE: &str = "read by the test";
const READ_FURTHER: i64 = 4;

/// The states and the type of the groups that a list asks for.
const STABLE: &str = "Stable";
const EMPTY: &str = "Empty";
const CLASSIC: &str = "classic";
const CONSUMER: &str = "consumer";

/// A protocol type that no consumer has, and an assignor that the members of a group of consumers did not propose.
const CONNECT: &str = "connect";
const ROUND_ROBIN_ASSIGNOR: &str = "roundrobin";

/// How often a test asks a coordinator whether a rebalance began, and how long it waits between two tries.
const TRIES: u32 = 100;
const BETWEEN_TWO_TRIES: std::time::Duration = std::time::Duration::from_millis(50);

/// The two clusters of a test of groups: a real one, and a World with the same topic.
struct SameOrders;

impl SameOrders {
    /// A real cluster with the orders, and a broker of GaslightMQ whose World starts with them. Both take the first
    /// member of a group at once: the real cluster sets `group.initial.rebalance.delay.ms` to 0 itself.
    async fn start() -> anyhow::Result<(KafkaCluster, GaslightMq)> {
        let kafka = KafkaCluster::plaintext().start().await?;
        kafka
            .topics()
            .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
            .await?;
        let gaslight = GaslightMq::broker()
            .with_world(world! {
                configs: { group.initial.rebalance.delay.ms: 0 },
                topics: [{ name: (ORDERS), partitions: (ORDERS_PARTITIONS) }],
            })
            .start()
            .await?;
        Ok((kafka, gaslight))
    }
}

/// A consumer of the orders that joins a group of the classic protocol, in both clusters.
struct Consumer;

impl Consumer {
    /// `member` joins its group in both clusters, as a client of `version` does: a client from
    /// [`JoinGroup::GETS_ITS_ID_FIRST`] on is handed its ID first, and joins again with it. The member comes back as
    /// each cluster knows it.
    async fn join(both: &mut Both, version: i16, member: &Each<ClassicMember>) -> anyhow::Result<Each<ClassicMember>> {
        let mut member = member.clone();
        if version >= JoinGroup::GETS_ITS_ID_FIRST && member.kafka.id.is_empty() {
            let told = both
                .ask_with(version, &member, |member| JoinGroup::of(member, &[ORDERS]))
                .await
                .both("the first JoinGroup of a member")?;
            member = Self::as_told(&member, &told);
        }
        let told = both
            .ask_with(version, &member, |member| JoinGroup::of(member, &[ORDERS]))
            .await
            .both("the JoinGroup of a member")?;
        Ok(Self::as_told(&member, &told))
    }

    /// `member` with the ID and in the generation that the answers to its `JoinGroup` name.
    fn as_told(member: &Each<ClassicMember>, told: &Each<JoinGroupResponse>) -> Each<ClassicMember> {
        Each {
            kafka: member
                .kafka
                .known_as(told.kafka.member_id.as_str(), told.kafka.generation_id),
            gaslight: member
                .gaslight
                .known_as(told.gaslight.member_id.as_str(), told.gaslight.generation_id),
        }
    }
}

#[tokio::test]
async fn a_consumer_joins_commits_and_leaves_as_in_kafka_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(SHARED).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let orders = both.topic(ORDERS).await?;

    for version in both.versions_of::<JoinGroupRequest>()? {
        // What a client that joins at this version speaks beside it.
        let sync = both.version_beside::<SyncGroupRequest>(version)?;
        let heartbeat = both.version_beside::<HeartbeatRequest>(version)?;
        let leave = both.version_beside::<LeaveGroupRequest>(version)?;
        let describe = both.version_beside::<DescribeGroupsRequest>(version)?;
        let commit = both.version_beside::<OffsetCommitRequest>(version)?;
        let fetch = both.version_beside::<OffsetFetchRequest>(version)?;
        let delete = both.version_beside::<DeleteGroupsRequest>(version)?;
        let group = format!("joined-at-v{version}");
        both.wait_for_coordinator(&group).await?;

        let member = Consumer::join(&mut both, version, &Each::same(ClassicMember::new_to(&group))).await?;
        // The only member leads its group, and gives every partition to itself.
        both.ask_with(sync, &member, |member| {
            SyncGroup::of_the_leader(sync, member, ORDERS, &[(member, &EVERY_PARTITION)])
        })
        .await;
        both.ask_with(heartbeat, &member, Heartbeat::of).await;
        both.ask(describe, &DescribeGroups::of(&[&group, NO_SUCH_GROUP])).await;
        if describe >= DescribeGroups::ASKS_FOR_OPERATIONS {
            both.ask(describe, &DescribeGroups::of_groups_with_operations(&[&group]))
                .await;
        }

        both.ask_with(commit, &member.as_ref().zip(orders.as_ref()), |(member, orders)| {
            OffsetCommit::of(commit, member, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        if fetch >= OffsetFetch::ASKS_FOR_EVERY_TOPIC {
            both.ask(fetch, &OffsetFetch::of_every_topic(fetch, &group)).await;
        }

        // What a coordinator refuses of a member: a generation that the group is not in, and a member that it does
        // not have.
        let elsewhere = member.as_ref().map(ClassicMember::in_another_generation);
        let stranger = member.as_ref().map(ClassicMember::unknown_to_the_group);
        for wrong in [&elsewhere, &stranger] {
            both.ask_with(heartbeat, wrong, Heartbeat::of).await;
            both.ask_with(sync, wrong, |wrong| SyncGroup::of(sync, wrong)).await;
            both.ask_with(commit, &wrong.as_ref().zip(orders.as_ref()), |(wrong, orders)| {
                OffsetCommit::of(commit, wrong, orders, FIRST_PARTITION, READ_FURTHER, NOTE)
            })
            .await;
        }
        both.ask_with(version, &stranger, |stranger| JoinGroup::of(stranger, &[ORDERS]))
            .await;
        both.ask_with(leave, &stranger, |stranger| LeaveGroup::of(leave, stranger))
            .await;
        // A group with a member is not deleted.
        both.ask(delete, &DeleteGroups::of(&[&group])).await;

        both.ask_with(leave, &member, |member| LeaveGroup::of(leave, member))
            .await;
        // The member is gone, and its group is empty, with the offset that it committed.
        both.ask_with(heartbeat, &member, Heartbeat::of).await;
        both.ask(describe, &DescribeGroups::of(&[&group])).await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask(delete, &DeleteGroups::of(&[&group, NO_SUCH_GROUP])).await;
        // The group is gone, and so are its offsets.
        both.ask(describe, &DescribeGroups::of(&[&group])).await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask(delete, &DeleteGroups::of(&[&group])).await;
    }

    both.agree()
}

#[tokio::test]
async fn a_coordinator_refuses_a_member_as_kafka_does_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(SHARED).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;

    for version in both.versions_of::<JoinGroupRequest>()? {
        let heartbeat = both.version_beside::<HeartbeatRequest>(version)?;
        let sync = both.version_beside::<SyncGroupRequest>(version)?;
        let leave = both.version_beside::<LeaveGroupRequest>(version)?;
        let group = format!("refusing-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let new = ClassicMember::new_to(&group);

        // Nobody joins a group without a name, or with a session that the broker does not allow.
        both.ask(version, &JoinGroup::of(&ClassicMember::new_to(""), &[ORDERS]))
            .await;
        both.ask(
            version,
            &JoinGroup::with(
                &new,
                JoinGroup::CONSUMER,
                JoinGroup::RANGE_ASSIGNOR,
                &[ORDERS],
                JoinGroup::TOO_SHORT_A_SESSION_MS,
            ),
        )
        .await;
        // Nobody is a member of a group that does not exist.
        let nobody = new.known_as("nobody", 1);
        both.ask(heartbeat, &Heartbeat::of(&nobody)).await;
        both.ask(sync, &SyncGroup::of(sync, &nobody)).await;
        both.ask(leave, &LeaveGroup::of(leave, &nobody)).await;
        both.ask(version, &JoinGroup::of(&nobody, &[ORDERS])).await;

        // A group of consumers that proposed the range assignor takes no member of another protocol type, and none
        // that proposes another assignor alone.
        let member = Consumer::join(&mut both, version, &Each::same(new.clone())).await?;
        for (protocol_type, protocol) in [
            (CONNECT, JoinGroup::RANGE_ASSIGNOR),
            (JoinGroup::CONSUMER, ROUND_ROBIN_ASSIGNOR),
        ] {
            both.ask(
                version,
                &JoinGroup::with(&new, protocol_type, protocol, &[ORDERS], JoinGroup::SESSION_TIMEOUT_MS),
            )
            .await;
        }
        both.ask_with(leave, &member, |member| LeaveGroup::of(leave, member))
            .await;
    }

    both.agree()
}

#[tokio::test]
async fn a_second_consumer_makes_the_group_rebalance_as_in_kafka() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(SHARED).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let join = *both.versions_of::<JoinGroupRequest>()?.end();
    let sync = *both.versions_of::<SyncGroupRequest>()?.end();
    let heartbeat = *both.versions_of::<HeartbeatRequest>()?.end();
    let leave = *both.versions_of::<LeaveGroupRequest>()?.end();
    let describe = *both.versions_of::<DescribeGroupsRequest>()?.end();

    // The first consumer has the group to itself.
    let first = Consumer::join(&mut both, join, &Each::same(ClassicMember::new_to(SHARED))).await?;
    both.ask_with(sync, &first, |first| {
        SyncGroup::of_the_leader(sync, first, ORDERS, &[(first, &EVERY_PARTITION)])
    })
    .await;

    // The second one gets its ID, and joins with it: its `JoinGroup` waits until the first one has joined again.
    let second = both
        .ask(join, &JoinGroup::of(&ClassicMember::new_to(SHARED), &[ORDERS]))
        .await
        .both("the first JoinGroup of the second consumer")?;
    let second = Consumer::as_told(&Each::same(ClassicMember::new_to(SHARED)), &second);
    let joining = both.begin(join, second.as_ref().map(|second| JoinGroup::of(second, &[ORDERS])));

    // The first consumer learns of the rebalance from its heartbeat, once the coordinator took the `JoinGroup`.
    let rebalancing = ResponseError::RebalanceInProgress.code();
    let mut tries = 0;
    loop {
        let told = both
            .hear_each(heartbeat, first.as_ref().map(Heartbeat::of).as_ref())
            .await?;
        if told.kafka.error_code == rebalancing && told.gaslight.error_code == rebalancing {
            break;
        }
        tries += 1;
        anyhow::ensure!(tries < TRIES, "no rebalance began: {told:?}");
        tokio::time::sleep(BETWEEN_TWO_TRIES).await;
    }
    both.ask_with(heartbeat, &first, Heartbeat::of).await;

    // It joins again and still leads, in the next generation, with both members to assign to. A coordinator lists
    // the members in no order: the leader comes first here.
    let rejoined = both
        .ask_in_order(
            join,
            &first,
            |first| JoinGroup::of(first, &[ORDERS]),
            |first, told| {
                told.members.sort_by_key(|member| member.member_id.as_str() != first.id);
            },
        )
        .await
        .both("the JoinGroup of the leader")?;
    let first = Consumer::as_told(&first, &rejoined);
    let joined = joining.answered().await?;
    both.compare(
        "the JoinGroup of the second consumer, which waited for the first",
        joined.as_ref(),
    );
    let second = Consumer::as_told(&second, &joined);

    // The leader hands over both assignments, and each member gets its own.
    let members = Each {
        kafka: (first.kafka.clone(), second.kafka.clone()),
        gaslight: (first.gaslight.clone(), second.gaslight.clone()),
    };
    both.ask_with(sync, &members, |(first, second)| {
        SyncGroup::of_the_leader(sync, first, ORDERS, &[(first, &OF_THE_LEADER), (second, &OF_THE_OTHER)])
    })
    .await;
    both.ask_with(sync, &second, |second| SyncGroup::of(sync, second)).await;
    both.ask_with(heartbeat, &second, Heartbeat::of).await;
    both.ask_in_order(
        describe,
        &first,
        |_| DescribeGroups::of(&[SHARED]),
        |first, told| {
            for group in &mut told.groups {
                group
                    .members
                    .sort_by_key(|member| member.member_id.as_str() != first.id);
            }
        },
    )
    .await;

    // The second consumer leaves, and the first one is alone again after one more rebalance.
    both.ask_with(leave, &second, |second| LeaveGroup::of(leave, second))
        .await;
    both.ask_with(heartbeat, &first, Heartbeat::of).await;
    let alone = Consumer::join(&mut both, join, &first).await?;
    both.ask_with(sync, &alone, |alone| {
        SyncGroup::of_the_leader(sync, alone, ORDERS, &[(alone, &EVERY_PARTITION)])
    })
    .await;
    both.ask(describe, &DescribeGroups::of(&[SHARED])).await;

    both.agree()
}

#[tokio::test]
async fn groups_are_listed_as_kafka_lists_them_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(SHARED).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let join = *both.versions_of::<JoinGroupRequest>()?.end();
    let sync = *both.versions_of::<SyncGroupRequest>()?.end();
    let commit = *both.versions_of::<OffsetCommitRequest>()?.end();
    let orders = both.topic(ORDERS).await?;

    // A group with a member, and one that only holds an offset.
    let member = Consumer::join(&mut both, join, &Each::same(ClassicMember::new_to(SHARED))).await?;
    both.ask_with(sync, &member, |member| {
        SyncGroup::of_the_leader(sync, member, ORDERS, &[(member, &EVERY_PARTITION)])
    })
    .await;
    both.ask_with(commit, &orders, |orders| {
        OffsetCommit::of(
            commit,
            &ClassicMember::new_to(STANDALONE),
            orders,
            FIRST_PARTITION,
            READ_UP_TO,
            NOTE,
        )
    })
    .await;

    // A coordinator lists its groups in no order: they come by their names here.
    let nothing = Each::same(());
    for version in both.versions_of::<ListGroupsRequest>()? {
        let mut asked = vec![ListGroups::of_every_group()];
        if version >= ListGroups::NAMES_STATES {
            asked.push(ListGroups::in_states(&[STABLE]));
            asked.push(ListGroups::in_states(&[EMPTY]));
            asked.push(ListGroups::in_states(&[STABLE, EMPTY]));
            asked.push(ListGroups::in_states(&["NoSuchState"]));
        }
        if version >= ListGroups::NAMES_TYPES {
            asked.push(ListGroups::of_types(&[CLASSIC]));
            asked.push(ListGroups::of_types(&[CONSUMER]));
            asked.push(ListGroups::of_types(&["no-such-type"]));
        }
        for list in asked {
            both.ask_in_order(
                version,
                &nothing,
                |()| list.clone(),
                |(), told| told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str())),
            )
            .await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn a_consumer_without_a_group_commits_and_fetches_offsets_as_in_kafka_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let orders = both.topic(ORDERS).await?;
    // A topic that both clusters had and deleted: neither its name nor its ID names a topic any more.
    let create = *both.versions_of::<CreateTopicsRequest>()?.end();
    let delete = *both.versions_of::<DeleteTopicsRequest>()?.end();
    both.hear(create, &CreateTopics::of(vec![CreateTopics::topic(DELETED, 1, 1)]))
        .await?;
    both.wait_for_topic(DELETED, 1).await?;
    let deleted = both.topic(DELETED).await?;
    both.hear(delete, &DeleteTopics::named(delete, &[DELETED])).await?;
    both.wait_until_gone(DELETED).await?;
    let too_much = "x".repeat(OffsetCommit::TOO_MUCH_METADATA);

    for version in both.versions_of::<OffsetCommitRequest>()? {
        let fetch = both.version_beside::<OffsetFetchRequest>(version)?;
        let group = format!("standalone-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let consumer = ClassicMember::new_to(&group);

        // Nothing is committed yet.
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, FIRST_PARTITION, READ_FURTHER, "")
        })
        .await;
        // An offset for a partition and for a topic that the cluster does not have, and a note that is too long.
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, NO_SUCH_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(version, &deleted, |deleted| {
            OffsetCommit::of(version, &consumer, deleted, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, FIRST_PARTITION, READ_UP_TO, &too_much)
        })
        .await;
        let of_no_group = ClassicMember::new_to(NO_GROUP);
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &of_no_group, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        // A consumer that claims to be a member of a group that has none.
        let nobody = consumer.known_as("nobody", 1);
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &nobody, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
    }

    for version in both.versions_of::<OffsetFetchRequest>()? {
        let commit = both.version_beside::<OffsetCommitRequest>(version)?;
        let group = format!("standalone-at-v{commit}");
        both.ask_with(version, &orders, |orders| {
            OffsetFetch::of(version, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetFetch::of(version, &[&group], orders, &[NO_SUCH_PARTITION])
        })
        .await;
        both.ask_with(version, &deleted, |deleted| {
            OffsetFetch::of(version, &[&group], deleted, &[FIRST_PARTITION])
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetFetch::of(version, &[NO_SUCH_GROUP], orders, &EVERY_PARTITION)
        })
        .await;
        if version >= OffsetFetch::ASKS_FOR_EVERY_TOPIC {
            both.ask(version, &OffsetFetch::of_every_topic(version, &group)).await;
            both.ask(version, &OffsetFetch::of_every_topic(version, NO_SUCH_GROUP))
                .await;
        }
        if version >= OffsetFetch::WAITS_FOR_STABLE_OFFSETS {
            both.ask(version, &OffsetFetch::of_stable_offsets(version, &group))
                .await;
        }
        if version >= OffsetFetch::OF_SEVERAL_GROUPS {
            both.ask_with(version, &orders, |orders| {
                OffsetFetch::of(version, &[&group, NO_SUCH_GROUP], orders, &EVERY_PARTITION)
            })
            .await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn the_group_of_the_empty_group_id_is_found_described_listed_and_deleted_as_in_kafka() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(NO_SUCH_GROUP).await?;
    let orders = both.topic(ORDERS).await?;
    let find = *both.versions_of::<FindCoordinatorRequest>()?.end();
    let describe = *both.versions_of::<DescribeGroupsRequest>()?.end();
    let list = *both.versions_of::<ListGroupsRequest>()?.end();
    let delete = *both.versions_of::<DeleteGroupsRequest>()?.end();
    let commit = *both.versions_of::<OffsetCommitRequest>()?.end();
    let fetch = *both.versions_of::<OffsetFetchRequest>()?.end();
    let nothing = Each::same(());

    // It has a coordinator as every group has, and is not there until a client commits an offset under it.
    both.ask(find, &FindCoordinator::of_groups(find, &[NO_GROUP])).await;
    both.ask(describe, &DescribeGroups::of(&[NO_GROUP])).await;
    both.ask(delete, &DeleteGroups::of(&[NO_GROUP])).await;
    both.ask_in_order(
        list,
        &nothing,
        |()| ListGroups::of_every_group(),
        |(), told| told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str())),
    )
    .await;

    // With an offset it is an empty group without a protocol, among the groups that a coordinator lists.
    let of_no_group = ClassicMember::new_to(NO_GROUP);
    both.ask_with(commit, &orders, |orders| {
        OffsetCommit::of(commit, &of_no_group, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
    })
    .await;
    both.ask(describe, &DescribeGroups::of(&[NO_GROUP])).await;
    both.ask_in_order(
        list,
        &nothing,
        |()| ListGroups::of_every_group(),
        |(), told| told.groups.sort_by(|a, b| a.group_id.as_str().cmp(b.group_id.as_str())),
    )
    .await;

    // It goes with its offset, as a group without members does.
    both.ask(delete, &DeleteGroups::of(&[NO_GROUP])).await;
    both.ask(describe, &DescribeGroups::of(&[NO_GROUP])).await;
    both.ask_with(fetch, &orders, |orders| {
        OffsetFetch::of(fetch, &[NO_GROUP], orders, &EVERY_PARTITION)
    })
    .await;

    both.agree()
}

#[tokio::test]
async fn offsets_are_committed_and_fetched_by_the_id_of_a_topic_as_in_kafka() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    let orders = both.topic(ORDERS).await?;
    // A topic that both clusters had and deleted: its ID names no topic any more.
    let create = *both.versions_of::<CreateTopicsRequest>()?.end();
    let delete = *both.versions_of::<DeleteTopicsRequest>()?.end();
    both.hear(create, &CreateTopics::of(vec![CreateTopics::topic(DELETED, 1, 1)]))
        .await?;
    both.wait_for_topic(DELETED, 1).await?;
    let deleted = both.topic(DELETED).await?;
    both.hear(delete, &DeleteTopics::named(delete, &[DELETED])).await?;
    both.wait_until_gone(DELETED).await?;

    for version in both.versions_of::<OffsetCommitRequest>()? {
        if version < OffsetCommit::NAMES_A_TOPIC_BY_ID {
            continue;
        }
        let fetch = both.version_beside::<OffsetFetchRequest>(version)?;
        let group = format!("by-id-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let consumer = ClassicMember::new_to(&group);

        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            OffsetCommit::of(version, &consumer, orders, NO_SUCH_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        // The ID of the deleted topic is one that no topic has.
        both.ask_with(version, &deleted, |deleted| {
            OffsetCommit::of(version, &consumer, deleted, FIRST_PARTITION, READ_UP_TO, NOTE)
        })
        .await;
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask_with(fetch, &deleted, |deleted| {
            OffsetFetch::of(fetch, &[&group], deleted, &[FIRST_PARTITION])
        })
        .await;
        both.ask(fetch, &OffsetFetch::of_every_topic(fetch, &group)).await;
    }

    both.agree()
}

#[tokio::test]
async fn a_commit_of_several_topics_is_answered_in_the_order_of_kafka_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameOrders::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(STANDALONE).await?;
    // The refunds beside the orders, and a topic that both clusters had and deleted: neither its name nor its ID names
    // a topic any more.
    let create = *both.versions_of::<CreateTopicsRequest>()?.end();
    let delete = *both.versions_of::<DeleteTopicsRequest>()?.end();
    both.hear(
        create,
        &CreateTopics::of(vec![
            CreateTopics::topic(REFUNDS, 1, 1),
            CreateTopics::topic(DELETED, 1, 1),
        ]),
    )
    .await?;
    both.wait_for_topic(REFUNDS, 1).await?;
    both.wait_for_topic(DELETED, 1).await?;
    let deleted = both.topic(DELETED).await?;
    both.hear(delete, &DeleteTopics::named(delete, &[DELETED])).await?;
    both.wait_until_gone(DELETED).await?;
    let orders = both.topic(ORDERS).await?;
    let refunds = both.topic(REFUNDS).await?;
    let topics = orders.as_ref().zip(refunds.as_ref()).zip(deleted.as_ref());

    for version in both.versions_of::<OffsetCommitRequest>()? {
        let fetch = both.version_beside::<OffsetFetchRequest>(version)?;
        let group = format!("several-at-v{version}");
        both.wait_for_coordinator(&group).await?;
        let consumer = ClassicMember::new_to(&group);

        // Some partitions are refused and some are committed, in every topic and in between.
        both.ask_with(version, &topics, |((orders, refunds), deleted)| {
            OffsetCommit::of_several(
                version,
                &consumer,
                &[
                    (orders, &[FIRST_PARTITION, NO_SUCH_PARTITION, SECOND_PARTITION]),
                    (deleted, &[FIRST_PARTITION]),
                    (refunds, &[NO_SUCH_PARTITION, FIRST_PARTITION]),
                ],
                READ_UP_TO,
                NOTE,
            )
        })
        .await;
        // A topic that the request names twice, with nothing refused, and then with a partition refused.
        both.ask_with(version, &topics, |((orders, _), _)| {
            OffsetCommit::of_several(
                version,
                &consumer,
                &[(orders, &[FIRST_PARTITION]), (orders, &[SECOND_PARTITION])],
                READ_FURTHER,
                NOTE,
            )
        })
        .await;
        both.ask_with(version, &topics, |((orders, refunds), _)| {
            OffsetCommit::of_several(
                version,
                &consumer,
                &[
                    (orders, &[FIRST_PARTITION]),
                    (refunds, &[FIRST_PARTITION]),
                    (orders, &[SECOND_PARTITION, NO_SUCH_PARTITION]),
                ],
                READ_UP_TO,
                NOTE,
            )
        })
        .await;
        // Everything is refused, and the same of a member that the group does not have: the coordinator is not
        // asked, so it does not refuse the member.
        for consumer in [&consumer, &consumer.known_as("nobody", 1)] {
            both.ask_with(version, &topics, |((orders, _), deleted)| {
                OffsetCommit::of_several(
                    version,
                    consumer,
                    &[(orders, &[NO_SUCH_PARTITION]), (deleted, &[FIRST_PARTITION])],
                    READ_UP_TO,
                    NOTE,
                )
            })
            .await;
        }
        // A topic without a partition: one that the cluster has, and one that it does not have.
        both.ask_with(version, &topics, |((orders, _), deleted)| {
            OffsetCommit::of_several(version, &consumer, &[(orders, &[]), (deleted, &[])], READ_UP_TO, NOTE)
        })
        .await;
        // What the group committed after all of it.
        both.ask_with(fetch, &orders, |orders| {
            OffsetFetch::of(fetch, &[&group], orders, &EVERY_PARTITION)
        })
        .await;
        both.ask_with(fetch, &refunds, |refunds| {
            OffsetFetch::of(fetch, &[&group], refunds, &[FIRST_PARTITION])
        })
        .await;
    }

    both.agree()
}
