//! What each incident does to the World: the World before, the incident, and the World after.
//!
//! Each table starts from one World, brings it to the state before with incidents, and applies one more.
//! An incident that cannot happen leaves the World as it was.

use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_clock::{Instant, UtcInstant};
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_world::{
    ClassicGroup, ClassicGroupState, ClassicMember, ClusterId, ConsumerGroup, ConsumerMember, EpochStart, GroupEpoch,
    GroupMembers, ImpossibleIncident, NodeState, Stretch, TopicRecords, TopicStart, World, WorldStart,
};

const CLUSTER: ClusterId = ClusterId::new([7; 16]);

/// Three nodes; `orders` with three partitions of three replicas, where broker 1 leads `orders/0`, 2 leads `orders/1`
/// and 3 leads `orders/2`; `clicks` with two partitions of one replica and ten existing virtual records, five in each;
/// and the group `payments`, which Kafka's hash gives to broker 3.
fn three_nodes() -> anyhow::Result<World> {
    let three = NonZeroU32::new(3).ok_or_else(|| anyhow::anyhow!("three replicas"))?;
    let orders = TopicStart::new("orders".parse()?, TopicId::new([1; 16])?)
        .with_partitions(PartitionCount::new(3)?)
        .with_replication(three);
    let clicks = TopicStart::new("clicks".parse()?, TopicId::new([2; 16])?)
        .with_partitions(PartitionCount::new(2)?)
        .with_records(TopicRecords::Virtual { existing: 10 });
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(orders)
        .with_topic(clicks)
        .with_group("payments".parse()?);
    Ok(World::new(start)?)
}

fn apply_all(world: &mut World, incidents: &[Incident]) -> Result<(), ImpossibleIncident> {
    for incident in incidents {
        world.apply(incident.clone(), Instant::ZERO)?;
    }
    Ok(())
}

/// The leader and the leader epoch of each partition of `orders`, from `orders/0` on.
fn leaders_of_orders(world: &World) -> anyhow::Result<Vec<(Option<BrokerId>, LeaderEpoch)>> {
    let orders = world
        .topic(&"orders".parse()?)
        .ok_or_else(|| anyhow::anyhow!("orders"))?;
    Ok(orders
        .partitions()
        .iter()
        .map(|partition| (partition.leader(), partition.leader_epoch()))
        .collect())
}

/// Apply `incident` to a World brought to its state with `before`, and assert that it cannot happen, with `message`,
/// and that the World stayed as it was.
fn assert_impossible(case: &str, before: &[Incident], incident: Incident, message: &str) -> anyhow::Result<()> {
    let mut world = three_nodes()?;
    apply_all(&mut world, before)?;
    let unchanged = world.clone();

    let applied = world.apply(incident, Instant::ZERO);

    assert_eq!(
        applied.map_err(|error| error.to_string()),
        Err(message.to_owned()),
        "{case}"
    );
    assert_eq!(world, unchanged, "{case}: the World stays as it was");
    Ok(())
}

#[test]
fn leader_moves_to_the_named_broker_or_the_first_live_in_sync_replica() -> anyhow::Result<()> {
    let [b2, b3] = [2, 3].map(BrokerId::from);
    let orders_0: TopicPartition = "orders/0".parse()?;
    let unresponsive_2 = Incident::BrokerGoesUnresponsive { broker: b2 };

    // The incidents before, the move, and the leader of `orders/0` after, under the epoch 1.
    let cases = [
        ("to the named broker", vec![], Some(b2), b2),
        ("to the first in-sync replica that does not lead", vec![], None, b2),
        ("past an unresponsive replica", vec![unresponsive_2], None, b3),
    ];

    for (case, before, to, leader) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;

        let moved = world.apply(
            Incident::LeaderMoves {
                partition: orders_0.clone(),
                to,
            },
            Instant::ZERO,
        )?;

        assert_eq!(moved.consequences(), [], "{case}");
        let partition = world.partition(&orders_0).ok_or_else(|| anyhow::anyhow!("orders/0"))?;
        assert_eq!(partition.leader(), Some(leader), "{case}");
        assert_eq!(partition.leader_epoch(), LeaderEpoch::from(1), "{case}");
    }
    Ok(())
}

#[test]
fn leader_moves_cannot_happen_without_a_live_replica_to_lead() -> anyhow::Result<()> {
    let [b2, b3, b9] = [2, 3, 9].map(BrokerId::from);
    let orders_0: TopicPartition = "orders/0".parse()?;
    let down = |broker| Incident::BrokerGoesDown {
        broker,
        failover: false,
    };

    let cases = [
        (
            "never to an unresponsive replica",
            vec![Incident::BrokerGoesUnresponsive { broker: b2 }],
            orders_0.clone(),
            Some(b2),
            "leader-moves cannot happen: broker 2 is no live replica of orders/0",
        ),
        (
            "never to a replica that is down",
            vec![down(b2)],
            orders_0.clone(),
            Some(b2),
            "leader-moves cannot happen: broker 2 is no live replica of orders/0",
        ),
        (
            "never to a node that holds no replica",
            vec![],
            "clicks/1".parse()?,
            Some(b3),
            "leader-moves cannot happen: broker 3 is no live replica of clicks/1",
        ),
        (
            "nowhere when no other replica is live",
            vec![down(b2), down(b3)],
            orders_0.clone(),
            None,
            "leader-moves cannot happen: orders/0 has no other in-sync replica that is live",
        ),
        (
            "never to a broker that the cluster does not have",
            vec![],
            orders_0.clone(),
            Some(b9),
            "leader-moves cannot happen: the cluster has no broker 9",
        ),
        (
            "never in a partition that the topic does not have",
            vec![],
            "orders/7".parse()?,
            None,
            "leader-moves cannot happen: topic orders has no partition 7",
        ),
    ];

    for (case, before, partition, to, message) in cases {
        assert_impossible(case, &before, Incident::LeaderMoves { partition, to }, message)?;
    }
    Ok(())
}

#[test]
fn a_broker_that_goes_down_leaves_its_partitions_without_a_leader() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let mut world = three_nodes()?;

    let applied = world.apply(
        Incident::BrokerGoesDown {
            broker: b3,
            failover: false,
        },
        Instant::ZERO,
    )?;

    assert_eq!(
        applied.consequences(),
        [
            Consequence::Leaderless {
                partition: "orders/2".parse()?
            },
            Consequence::CoordinatorUnavailable {
                coordinator: GroupId::new("payments")?.into()
            },
        ]
    );
    assert_eq!(world.node(b3).map(gaslightmq_world::Node::state), Some(NodeState::Down));
    assert_eq!(
        leaders_of_orders(&world)?,
        [
            (Some(b1), LeaderEpoch::from(0)),
            (Some(b2), LeaderEpoch::from(0)),
            (None, LeaderEpoch::from(1)),
        ]
    );
    let orders_2 = world
        .partition(&"orders/2".parse()?)
        .ok_or_else(|| anyhow::anyhow!("orders/2"))?;
    assert_eq!(orders_2.replicas(), [b3, b1, b2]);
    assert_eq!(orders_2.in_sync_replicas(), [b1, b2]);
    // The group keeps its coordinator, which answers nobody while it is down.
    let payments = world
        .group(&"payments".parse()?)
        .ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(payments.coordinator(), b3);
    Ok(())
}

#[test]
fn a_broker_that_goes_down_with_failover_hands_over_its_partitions_and_groups() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let mut world = three_nodes()?;

    let applied = world.apply(
        Incident::BrokerGoesDown {
            broker: b3,
            failover: true,
        },
        Instant::ZERO,
    )?;

    assert_eq!(
        applied.consequences(),
        [
            Consequence::Incident(Incident::LeaderMoves {
                partition: "orders/2".parse()?,
                to: None
            }),
            Consequence::Incident(Incident::CoordinatorMoves {
                coordinator: GroupId::new("payments")?.into(),
                to: None
            }),
        ]
    );
    // `orders/2` has the replicas 3, 1 and 2, so broker 1 takes over, under the epoch 1.
    assert_eq!(
        leaders_of_orders(&world)?,
        [
            (Some(b1), LeaderEpoch::from(0)),
            (Some(b2), LeaderEpoch::from(0)),
            (Some(b1), LeaderEpoch::from(1)),
        ]
    );
    // The next live node after broker 3, going round, is broker 1.
    let payments = world
        .group(&"payments".parse()?)
        .ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(payments.coordinator(), b1);
    Ok(())
}

#[test]
fn a_broker_goes_down_unless_it_is_down_or_its_failover_finds_nobody() -> anyhow::Result<()> {
    let [b1, b2, b3, b9] = [1, 2, 3, 9].map(BrokerId::from);
    let down = |broker, failover| Incident::BrokerGoesDown { broker, failover };

    let cases = [
        (
            "a broker that is down already",
            vec![down(b2, false)],
            down(b2, false),
            "broker-goes-down cannot happen: broker 2 is down already",
        ),
        (
            "a failover without another live replica: nothing changes, not even the node",
            vec![down(b1, false), down(b2, false)],
            down(b3, true),
            "broker-goes-down cannot happen: orders/2 has no other in-sync replica that is live",
        ),
        (
            "a broker that the cluster does not have",
            vec![],
            down(b9, false),
            "broker-goes-down cannot happen: the cluster has no broker 9",
        ),
    ];

    for (case, before, incident, message) in cases {
        assert_impossible(case, &before, incident, message)?;
    }
    Ok(())
}

#[test]
fn an_unresponsive_broker_keeps_its_partitions_and_its_groups() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let mut world = three_nodes()?;

    let applied = world.apply(Incident::BrokerGoesUnresponsive { broker: b3 }, Instant::ZERO)?;

    assert_eq!(applied.consequences(), []);
    let node = world.node(b3).ok_or_else(|| anyhow::anyhow!("broker 3"))?;
    assert_eq!(node.state(), NodeState::Unresponsive);
    assert_eq!(node.endpoint(), gaslightmq_world::EndpointState::Open);
    assert_eq!(
        leaders_of_orders(&world)?,
        [
            (Some(b1), LeaderEpoch::from(0)),
            (Some(b2), LeaderEpoch::from(0)),
            (Some(b3), LeaderEpoch::from(0)),
        ]
    );
    let orders_2 = world
        .partition(&"orders/2".parse()?)
        .ok_or_else(|| anyhow::anyhow!("orders/2"))?;
    assert_eq!(orders_2.in_sync_replicas(), [b3, b1, b2]);
    let payments = world
        .group(&"payments".parse()?)
        .ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(payments.coordinator(), b3);
    Ok(())
}

#[test]
fn only_a_live_broker_goes_unresponsive() -> anyhow::Result<()> {
    let b2 = BrokerId::from(2);
    let unresponsive = Incident::BrokerGoesUnresponsive { broker: b2 };
    let cases = [
        (
            "an unresponsive broker",
            vec![unresponsive.clone()],
            "broker-goes-unresponsive cannot happen: broker 2 is unresponsive already",
        ),
        (
            "a broker that is down",
            vec![Incident::BrokerGoesDown {
                broker: b2,
                failover: false,
            }],
            "broker-goes-unresponsive cannot happen: broker 2 is down",
        ),
    ];

    for (case, before, message) in cases {
        assert_impossible(case, &before, unresponsive.clone(), message)?;
    }
    Ok(())
}

#[test]
fn a_broker_that_comes_back_is_in_sync_again_and_leads_nothing_new() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let back = Incident::BrokerComesBack { broker: b2 };
    let down = Incident::BrokerGoesDown {
        broker: b2,
        failover: false,
    };

    // The incidents before, and the leaders of `orders` after broker 2 comes back.
    let cases = [
        (
            "after it was down: its partition stays without a leader",
            vec![down.clone()],
            [
                (Some(b1), LeaderEpoch::from(0)),
                (None, LeaderEpoch::from(1)),
                (Some(b3), LeaderEpoch::from(0)),
            ],
        ),
        (
            "after its partition moved: the leader stays where it is",
            vec![
                down,
                Incident::LeaderMoves {
                    partition: "orders/1".parse()?,
                    to: Some(b3),
                },
            ],
            [
                (Some(b1), LeaderEpoch::from(0)),
                (Some(b3), LeaderEpoch::from(2)),
                (Some(b3), LeaderEpoch::from(0)),
            ],
        ),
        (
            "after it was unresponsive",
            vec![Incident::BrokerGoesUnresponsive { broker: b2 }],
            [
                (Some(b1), LeaderEpoch::from(0)),
                (Some(b2), LeaderEpoch::from(0)),
                (Some(b3), LeaderEpoch::from(0)),
            ],
        ),
    ];

    for (case, before, leaders) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;

        world.apply(back.clone(), Instant::ZERO)?;

        assert_eq!(
            world.node(b2).map(gaslightmq_world::Node::state),
            Some(NodeState::Live),
            "{case}"
        );
        assert_eq!(leaders_of_orders(&world)?, leaders, "{case}");
        let orders_1 = world
            .partition(&"orders/1".parse()?)
            .ok_or_else(|| anyhow::anyhow!("orders/1"))?;
        assert_eq!(
            orders_1.in_sync_replicas(),
            [b2, b3, b1],
            "{case}: in the order of the replicas"
        );
    }

    assert_impossible(
        "a live broker",
        &[],
        back,
        "broker-comes-back cannot happen: broker 2 is live",
    )
}

#[test]
fn a_rebalance_asks_classic_members_to_join_again_and_bumps_the_epoch_of_the_consumer_protocol() -> anyhow::Result<()> {
    let payments: GroupId = "payments".parse()?;
    let member: MemberId = "consumer-1".parse()?;
    let classic_members = [(member.clone(), ClassicMember::default())].into();
    let consumer_members = [(member, ConsumerMember::default())].into();

    // The members before, and the members after.
    let cases = [
        (
            "classic",
            GroupMembers::Classic(ClassicGroup {
                members: classic_members,
                ..ClassicGroup::default()
            }),
            ClassicGroupState::PreparingRebalance,
            GroupEpoch(0),
        ),
        (
            "consumer",
            GroupMembers::Consumer(ConsumerGroup {
                epoch: GroupEpoch(4),
                members: consumer_members,
            }),
            ClassicGroupState::Stable,
            GroupEpoch(5),
        ),
    ];
    let cases = cases.map(|(case, before, state, epoch)| {
        let after = match before.clone() {
            GroupMembers::Classic(group) => GroupMembers::Classic(ClassicGroup { state, ..group }),
            GroupMembers::Consumer(group) => GroupMembers::Consumer(ConsumerGroup { epoch, ..group }),
        };
        (case, before, after)
    });

    for (case, before, after) in cases {
        let mut world = three_nodes()?;
        *world.group_named(&payments).members_mut() = Some(before);

        world.apply(
            Incident::Rebalance {
                group: payments.clone(),
            },
            Instant::ZERO,
        )?;

        let group = world.group(&payments).ok_or_else(|| anyhow::anyhow!("payments"))?;
        assert_eq!(group.members(), Some(&after), "{case}");
    }

    assert_impossible(
        "a group without a member",
        &[],
        Incident::Rebalance { group: payments },
        "rebalance cannot happen: group payments has no member",
    )?;
    assert_impossible(
        "a group that the cluster does not have",
        &[],
        Incident::Rebalance {
            group: "billing".parse()?,
        },
        "rebalance cannot happen: the cluster has no group billing",
    )
}

#[test]
fn a_coordinator_moves_to_the_named_broker_or_the_next_live_node() -> anyhow::Result<()> {
    let [b1, b2] = [1, 2].map(BrokerId::from);
    let payments: GroupId = "payments".parse()?;

    // The incidents before, where the coordinator of `payments` moves, and where it is after. It starts on broker 3.
    let cases = [
        ("to the named broker", vec![], Some(b2), b2),
        ("to the next node, going round after the highest ID", vec![], None, b1),
        (
            "past a node that is down",
            vec![Incident::BrokerGoesDown {
                broker: b1,
                failover: false,
            }],
            None,
            b2,
        ),
        (
            "away from a coordinator that is down",
            vec![Incident::BrokerGoesDown {
                broker: BrokerId::from(3),
                failover: false,
            }],
            None,
            b1,
        ),
    ];

    for (case, before, to, coordinator) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;

        world.apply(
            Incident::CoordinatorMoves {
                coordinator: payments.clone().into(),
                to,
            },
            Instant::ZERO,
        )?;

        let group = world.group(&payments).ok_or_else(|| anyhow::anyhow!("payments"))?;
        assert_eq!(group.coordinator(), coordinator, "{case}");
    }
    Ok(())
}

#[test]
fn a_coordinator_moves_only_to_a_live_node() -> anyhow::Result<()> {
    let [b1, b2] = [1, 2].map(BrokerId::from);
    let payments: Coordinator = GroupId::new("payments")?.into();
    let down = |broker| Incident::BrokerGoesDown {
        broker,
        failover: false,
    };

    let cases = [
        (
            "to a named broker that is down",
            vec![down(b1)],
            payments.clone(),
            Some(b1),
            "coordinator-moves cannot happen: broker 1 is not live",
        ),
        (
            "when no other node is live",
            vec![down(b1), down(b2)],
            payments,
            None,
            "coordinator-moves cannot happen: no node other than broker 3 is live",
        ),
        (
            "for a group that the cluster does not have",
            vec![],
            GroupId::new("billing")?.into(),
            None,
            "coordinator-moves cannot happen: the cluster has no group billing",
        ),
        (
            "for a transactional producer",
            vec![],
            TransactionalId::new("payments-tx-1")?.into(),
            None,
            "coordinator-moves cannot happen: the cluster has no transactional ID payments-tx-1: \
             a World has no transactions in the first version",
        ),
    ];

    for (case, before, coordinator, to, message) in cases {
        assert_impossible(case, &before, Incident::CoordinatorMoves { coordinator, to }, message)?;
    }
    Ok(())
}

#[test]
fn added_partitions_are_empty_with_their_replicas_placed_as_at_the_start() -> anyhow::Result<()> {
    let [b1, b2, b3] = [1, 2, 3].map(BrokerId::from);
    let orders: TopicName = "orders".parse()?;
    let added = Incident::PartitionAdded {
        topic: orders.clone(),
        count: PartitionCount::new(2)?,
    };

    // The incidents before, and the replicas, in-sync replicas and leader of `orders/3` and `orders/4` after.
    let cases = [
        (
            "every node live",
            vec![],
            [
                ([b1, b2, b3], vec![b1, b2, b3], Some(b1)),
                ([b2, b3, b1], vec![b2, b3, b1], Some(b2)),
            ],
        ),
        (
            "broker 1 down: it holds a replica that is not in sync",
            vec![Incident::BrokerGoesDown {
                broker: b1,
                failover: false,
            }],
            [
                ([b1, b2, b3], vec![b2, b3], Some(b2)),
                ([b2, b3, b1], vec![b2, b3], Some(b2)),
            ],
        ),
    ];

    for (case, before, expected) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;

        world.apply(added.clone(), Instant::ZERO)?;

        let topic = world.topic(&orders).ok_or_else(|| anyhow::anyhow!("orders"))?;
        assert_eq!(topic.partitions().len(), 5, "{case}");
        for (partition, (replicas, in_sync, leader)) in topic.partitions()[3..].iter().zip(expected) {
            assert_eq!(partition.replicas(), replicas, "{case}");
            assert_eq!(partition.in_sync_replicas(), in_sync, "{case}");
            assert_eq!(partition.leader(), leader, "{case}");
            assert_eq!(partition.leader_epoch(), LeaderEpoch::from(0), "{case}");
            assert_eq!(partition.log().high_watermark(), Offset::ZERO, "{case}");
            assert!(!partition.log().has_virtual_records(), "{case}");
        }
    }

    assert_impossible(
        "to a topic that the cluster does not have",
        &[],
        Incident::PartitionAdded {
            topic: "billing".parse()?,
            count: PartitionCount::ONE,
        },
        "partition-added cannot happen: the cluster has no topic billing",
    )
}

#[test]
fn a_deleted_topic_takes_its_committed_offsets_and_producer_sequences_along() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let payments: GroupId = "payments".parse()?;
    let orders_0: TopicPartition = "orders/0".parse()?;
    let clicks_0: TopicPartition = "clicks/0".parse()?;
    let mut world = three_nodes()?;
    let producer = world
        .producers_mut()
        .init()
        .ok_or_else(|| anyhow::anyhow!("a producer ID"))?;
    for partition in [&orders_0, &clicks_0] {
        world
            .group_named(&payments)
            .committed_mut()
            .insert(partition.clone(), Offset::from(3));
        if let Some(producer) = world.producers_mut().get_mut(producer) {
            producer.sequences_mut().insert(partition.clone(), 7);
        }
    }

    world.apply(Incident::TopicDeleted { topic: orders.clone() }, Instant::ZERO)?;

    assert!(world.topic(&orders).is_none());
    let group = world.group(&payments).ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(group.committed(), &[(clicks_0.clone(), Offset::from(3))].into());
    let sequences = world
        .producers()
        .get(producer)
        .map(|producer| producer.sequences().clone());
    assert_eq!(sequences, Some([(clicks_0, 7)].into()));

    assert_impossible(
        "a topic that the cluster does not have",
        &[],
        Incident::TopicDeleted {
            topic: "billing".parse()?,
        },
        "topic-deleted cannot happen: the cluster has no topic billing",
    )
}

#[test]
fn appended_records_are_the_next_arriving_records_at_the_time_of_the_incident() -> anyhow::Result<()> {
    let clicks_0: TopicPartition = "clicks/0".parse()?;
    let mut world = three_nodes()?;
    let now = Instant::ZERO + Duration::from_millis(1_500);

    world.apply(
        Incident::RecordsAppended {
            partition: clicks_0.clone(),
            count: RecordCount::new(3)?,
        },
        now,
    )?;

    // Five existing records, and the first three arriving ones, all at once, 1.5 seconds after the start.
    let log = world
        .partition(&clicks_0)
        .ok_or_else(|| anyhow::anyhow!("clicks/0"))?
        .log();
    assert_eq!(log.high_watermark(), Offset::from(8));
    assert_eq!(log.arrived(), Some(3));
    assert_eq!(
        log.stretches(),
        [
            Stretch::Existing { records: 5 },
            Stretch::Arriving {
                base_offset: Offset::from(5),
                first: 0,
                records: 3,
                at: Some(UtcInstant::new(1_767_225_601_500)?),
            },
        ]
    );
    Ok(())
}

#[test]
fn records_are_appended_only_where_virtual_records_come_from() -> anyhow::Result<()> {
    let added = Incident::PartitionAdded {
        topic: "clicks".parse()?,
        count: PartitionCount::ONE,
    };
    let appended = |partition: &str| -> anyhow::Result<Incident> {
        Ok(Incident::RecordsAppended {
            partition: partition.parse()?,
            count: RecordCount::ONE,
        })
    };

    let cases = [
        (
            "a topic without a template and without a schema",
            vec![],
            appended("orders/0")?,
            "records-appended cannot happen: topic orders has no template and no schema",
        ),
        (
            "a partition that an incident added",
            vec![added],
            appended("clicks/2")?,
            "records-appended cannot happen: clicks/2 was added by an incident, and has no virtual records",
        ),
        (
            "a partition that the topic does not have",
            vec![],
            appended("clicks/2")?,
            "records-appended cannot happen: topic clicks has no partition 2",
        ),
    ];

    for (case, before, incident, message) in cases {
        assert_impossible(case, &before, incident, message)?;
    }
    Ok(())
}

#[test]
fn expired_records_move_the_log_start_within_the_log() -> anyhow::Result<()> {
    let clicks_0: TopicPartition = "clicks/0".parse()?;
    let expired = |to: u32| Incident::RecordsExpired {
        partition: clicks_0.clone(),
        to: Offset::from(to),
    };

    // The incidents before, the new log start, and the stretches after.
    let cases = [
        (
            "into the existing records",
            vec![],
            3,
            vec![Stretch::Existing { records: 5 }],
        ),
        ("to the end", vec![], 5, vec![]),
        (
            "to where it starts",
            vec![expired(2)],
            2,
            vec![Stretch::Existing { records: 5 }],
        ),
    ];

    for (case, before, to, stretches) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;

        world.apply(expired(to), Instant::ZERO)?;

        let log = world
            .partition(&clicks_0)
            .ok_or_else(|| anyhow::anyhow!("clicks/0"))?
            .log();
        assert_eq!(log.log_start(), Offset::from(to), "{case}");
        assert_eq!(log.high_watermark(), Offset::from(5), "{case}");
        assert_eq!(log.stretches(), stretches, "{case}");
    }

    let cases = [
        (
            "behind the end",
            vec![],
            6,
            "records-expired cannot happen: offset 6 lies outside the log of clicks/0, from 0 to 5",
        ),
        (
            "before the log start",
            vec![expired(3)],
            2,
            "records-expired cannot happen: offset 2 lies outside the log of clicks/0, from 3 to 5",
        ),
    ];
    for (case, before, to, message) in cases {
        assert_impossible(case, &before, expired(to), message)?;
    }
    Ok(())
}

#[test]
fn a_truncated_log_ends_at_the_offset_under_the_next_leader_epoch() -> anyhow::Result<()> {
    let clicks_0: TopicPartition = "clicks/0".parse()?;
    let truncated = |to: u32| Incident::LogTruncated {
        partition: clicks_0.clone(),
        to: Offset::from(to),
    };
    let appended = Incident::RecordsAppended {
        partition: clicks_0.clone(),
        count: RecordCount::new(3)?,
    };
    let at = Some(UtcInstant::new(1_767_225_600_000)?);

    // The incidents before, the new end, and the stretches and leader epochs after.
    let cases = [
        (
            "into the existing records",
            vec![],
            2,
            vec![Stretch::Existing { records: 2 }],
            vec![(0, 0), (1, 2)],
        ),
        (
            "into the arriving records",
            vec![appended.clone()],
            6,
            vec![
                Stretch::Existing { records: 5 },
                Stretch::Arriving {
                    base_offset: Offset::from(5),
                    first: 0,
                    records: 1,
                    at,
                },
            ],
            vec![(0, 0), (1, 6)],
        ),
        (
            "to where it starts: the epoch that starts there gives way",
            vec![truncated(0)],
            0,
            vec![],
            vec![(2, 0)],
        ),
    ];

    for (case, before, to, stretches, epochs) in cases {
        let mut world = three_nodes()?;
        apply_all(&mut world, &before)?;
        let epoch = world
            .partition(&clicks_0)
            .map(gaslightmq_world::Partition::leader_epoch);

        world.apply(truncated(to), Instant::ZERO)?;

        let partition = world.partition(&clicks_0).ok_or_else(|| anyhow::anyhow!("clicks/0"))?;
        assert_eq!(partition.log().high_watermark(), Offset::from(to), "{case}");
        assert_eq!(partition.log().stretches(), stretches, "{case}");
        assert_eq!(
            epoch.and_then(LeaderEpoch::checked_next),
            Some(partition.leader_epoch()),
            "{case}"
        );
        let starts: Vec<_> = epochs
            .into_iter()
            .map(|(epoch, start_offset): (u16, u32)| EpochStart {
                epoch: LeaderEpoch::from(epoch),
                start_offset: Offset::from(start_offset),
            })
            .collect();
        assert_eq!(partition.leader_epochs(), starts, "{case}");
    }

    // The arriving records that come next take the offsets from the new end on, and keep counting.
    let mut world = three_nodes()?;
    apply_all(&mut world, &[appended.clone(), truncated(6), appended])?;
    let log = world
        .partition(&clicks_0)
        .ok_or_else(|| anyhow::anyhow!("clicks/0"))?
        .log();
    assert_eq!(log.high_watermark(), Offset::from(9));
    assert_eq!(
        log.stretches().last(),
        Some(&Stretch::Arriving {
            base_offset: Offset::from(6),
            first: 3,
            records: 3,
            at,
        })
    );

    assert_impossible(
        "behind the end",
        &[],
        truncated(6),
        "log-truncated cannot happen: offset 6 lies outside the log of clicks/0, from 0 to 5",
    )
}

#[test]
fn a_committed_offset_reset_sets_the_offset_of_the_group() -> anyhow::Result<()> {
    let payments: GroupId = "payments".parse()?;
    let orders_0: TopicPartition = "orders/0".parse()?;
    let mut world = three_nodes()?;
    world
        .group_named(&payments)
        .committed_mut()
        .insert(orders_0.clone(), Offset::from(90));

    world.apply(
        Incident::CommittedOffsetReset {
            group: payments.clone(),
            partition: orders_0.clone(),
            to: Offset::from(42),
        },
        Instant::ZERO,
    )?;

    let group = world.group(&payments).ok_or_else(|| anyhow::anyhow!("payments"))?;
    assert_eq!(group.committed(), &[(orders_0.clone(), Offset::from(42))].into());

    let cases = [
        (
            "a group that the cluster does not have",
            "billing".parse()?,
            orders_0,
            "committed-offset-reset cannot happen: the cluster has no group billing",
        ),
        (
            "a partition that the cluster does not have",
            payments,
            "orders/7".parse()?,
            "committed-offset-reset cannot happen: topic orders has no partition 7",
        ),
    ];
    for (case, group, partition, message) in cases {
        let reset = Incident::CommittedOffsetReset {
            group,
            partition,
            to: Offset::ZERO,
        };
        assert_impossible(case, &[], reset, message)?;
    }
    Ok(())
}

#[test]
fn a_producer_is_never_fenced_before_transactions_arrive() -> anyhow::Result<()> {
    assert_impossible(
        "any transactional ID",
        &[],
        Incident::ProducerFenced {
            transactional_id: "payments-tx-1".parse()?,
        },
        "producer-fenced cannot happen: a World has no transactions in the first version",
    )
}
