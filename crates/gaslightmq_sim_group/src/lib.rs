//! Group coordination of a simulated cluster, against its [World](gaslightmq_world::World).
//!
//! A [`GroupCoordinator`] answers what a client asks about a consumer group, as the coordinators of a broker of
//! Kafka do: where the group is coordinated, joining it and leaving it, the assignments of a generation or an epoch,
//! the heartbeats of its members, the offsets that it commits, and deleting it.
//! The members, the generations and epochs, the assignments and the committed offsets live in the World,
//! and the coordinator keeps what only lasts while a broker runs: the calls that wait, and the deadlines.
//!
//! | Type | Is |
//! |---|---|
//! | [`GroupCoordinator`] | The coordinators of every node of a simulated cluster. |
//! | [`Arrived`] | Where and when a request arrived. |
//! | [`Handled`], [`Reply`], [`Wait`], [`WaitsFor`] | What a request that can wait gets: an answer now, or what it waits for and until when. |
//! | [`Settled`], [`Answer`] | What a step settled besides the request at hand: the answers to calls that waited. |
//! | [`Answered`] | What a request that never waits gets: its answer, and what it settled. |
//!
//! Both protocols are there. The classic protocol has `JoinGroup`, `SyncGroup`, `Heartbeat` and `LeaveGroup`,
//! the consumer protocol `ConsumerGroupHeartbeat` and `ConsumerGroupDescribe`, and both share `OffsetCommit`,
//! `OffsetFetch`, `DescribeGroups`, `ListGroups` and `DeleteGroups`.
//!
//! # The consumer protocol
//!
//! A member of the consumer protocol never waits: every heartbeat is answered at once.
//! The coordinator computes the target assignment of the group with the assignor that the members ask for,
//! `uniform` or `range` of `group.consumer.assignors`, and each member moves toward its target with its heartbeats:
//! it gives up partitions before it takes the next epoch, and takes a partition once no other member has it.
//! A member whose session ends, or that does not give up its partitions within its rebalance timeout, is fenced
//! when [`advance_to`](GroupCoordinator::advance_to) passes that instant.
//!
//! # Migration between the protocols
//!
//! A group without members takes a member of either protocol, and becomes a group of that protocol.
//! A group with members migrates as `group.consumer.migration.policy` allows, Kafka's default `bidirectional` both
//! ways:
//!
//! - **Upgrade.** A member of the consumer protocol that joins a classic group of consumers makes it a group of the
//!   consumer protocol. Each classic member keeps its generation as its epoch, and the partitions that the consumer
//!   protocol embedded in its last assignment. The calls that wait for the classic rebalance hear
//!   `REBALANCE_IN_PROGRESS`.
//! - **Classic members in a group of the consumer protocol.** Their `JoinGroup`, `SyncGroup`, `Heartbeat` and
//!   `LeaveGroup` are translated, as Kafka translates them: a join is answered at once with the member's epoch as
//!   the generation, a sync with its partitions in the consumer protocol, and a heartbeat tells it to join again when
//!   it has partitions to give up or to take.
//! - **Downgrade.** When the last member of the consumer protocol leaves, and only classic members stay, the group
//!   becomes classic again, in the generation of its epoch, and rebalances.
//!
//! Where the policy allows no upgrade, a classic group with members refuses a member of the consumer protocol,
//! whose `ConsumerGroupHeartbeat` hears `GROUP_ID_NOT_FOUND`. A classic member joins a group of the consumer
//! protocol with members whatever the policy, as in Kafka.
//!
//! A member that subscribes with a regular expression subscribes to every topic whose whole name it matches, as
//! Kafka matches with RE2/J. This crate matches with the same syntax of RE2, with one difference that the coordinator
//! knows of: RE2/J takes `\Q...\E` for literal text and this does not, so such an expression is
//! `INVALID_REGULAR_EXPRESSION` here. Classes such as `\d` match Unicode here and ASCII in RE2/J, which makes no
//! difference on topic names, whose characters are ASCII.
//!
//! # A call that waits
//!
//! A `JoinGroup` waits for the other members of its group, and a `SyncGroup` for the assignment of the leader.
//! The coordinator keeps such a call as Kafka does, by its group and its member,
//! and answers it in a later step as an [`Answer`] for that group and member: when another request ends the wait,
//! or when [`advance_to`](GroupCoordinator::advance_to) passes its deadline.
//! [`waits_until`](GroupCoordinator::waits_until) says when the next deadline comes.
//!
//! ```
//! use bytes::Bytes;
//! use gaslightmq_clock::{Duration, Instant};
//! use gaslightmq_kernel::prelude::*;
//! use gaslightmq_sim_group::{Answer, Arrived, GroupCoordinator, Reply};
//! use gaslightmq_wire::messages::join_group_request::JoinGroupRequestProtocol;
//! use gaslightmq_wire::messages::{GroupId as WireGroupId, JoinGroupRequest};
//! use gaslightmq_wire::protocol::StrBytes;
//! use gaslightmq_world::World;
//!
//! let mut world = World::empty(ClusterId::from_bytes([7; 16]));
//! let mut coordinator = GroupCoordinator::new();
//! let join = JoinGroupRequest::default()
//!     .with_group_id(WireGroupId(StrBytes::from_static_str("payments")))
//!     .with_session_timeout_ms(10_000)
//!     .with_rebalance_timeout_ms(30_000)
//!     .with_protocol_type(StrBytes::from_static_str("consumer"))
//!     .with_protocols(vec![
//!         JoinGroupRequestProtocol::default()
//!             .with_name(StrBytes::from_static_str("range"))
//!             .with_metadata(Bytes::from_static(b"orders")),
//!     ]);
//! let arrived = Arrived { node: BrokerId::from(1), version: 9, client: None, host: None, at: Instant::ZERO };
//!
//! // From version 4, a member learns its member ID first.
//! let handled = coordinator.join(&mut world, &arrived, &join);
//! let Reply::Now(response) = handled.reply else { panic!("a member ID is required") };
//! assert_eq!(response.error_code, ErrorCode::MEMBER_ID_REQUIRED.value());
//!
//! // With it, the first member waits for others, for `group.initial.rebalance.delay.ms`.
//! let member = MemberId::new(response.member_id.as_str()).expect("a member ID");
//! let join = join.with_member_id(response.member_id);
//! let handled = coordinator.join(&mut world, &arrived, &join);
//! let Reply::Waits(wait) = handled.reply else { panic!("the first member waits") };
//! assert_eq!(wait.member, member);
//! assert_eq!(coordinator.waits_until(), Some(Instant::ZERO + Duration::from_secs(3)));
//!
//! // Then the wait ends, and the member gets its answer.
//! let settled = coordinator.advance_to(&mut world, Instant::ZERO + Duration::from_secs(3));
//! let [Answer::Join { member: joined, response, .. }] = settled.answers.as_slice() else { panic!("one answer") };
//! assert_eq!(joined, &member);
//! assert_eq!(response.generation_id, 1);
//! ```
//!
//! # The duties of the broker
//!
//! Whoever drives the coordinator, the broker, does four things that the coordinator cannot see for itself.
//!
//! - **It calls [`incident_applied`](GroupCoordinator::incident_applied) after every incident** that it applies to
//!   the World, with the instant of the incident. That is how a waiting call learns that its coordinator moved
//!   (`NOT_COORDINATOR`), how the sessions of a group stop while its coordinator is down and start again when it is
//!   back, and how a "rebalance" incident starts the wait for the members of the classic protocol to join again.
//!   A group of the consumer protocol takes the epoch of a rebalance with the next heartbeat of a member.
//! - **It advances the coordinator before it hands over a request of a later instant**, with
//!   [`advance_to`](GroupCoordinator::advance_to), and asks [`waits_until`](GroupCoordinator::waits_until) when to
//!   advance next.
//! - **It keeps the calls.** A [`Wait`] names the member whose call waits, and an [`Answer`] names a group and a
//!   member, so the broker knows which call of that member it answers. A member waits with one `JoinGroup` and one
//!   `SyncGroup` at most, so a later one takes the place of an earlier one.
//! - **It says when a call is gone**, with [`forget`](GroupCoordinator::forget), when the engine drops it or its
//!   connection closes. The member stays in its group until it leaves or its session ends.
//!
//! # No IO
//!
//! The crate is sans-IO: no async code, no IO, no clock and no randomness.
//! The member IDs that the coordinator makes up follow from the IDs it made up before,
//! so the same requests at the same instants give the same answers.

mod answer;
mod arrived;
mod assignor;
mod classic_members;
mod consumer;
mod consumer_describe;
mod consumer_heartbeat;
mod coordination;
mod coordinator;
mod delete;
mod describe;
mod embedded;
mod heartbeat;
mod join;
mod leave;
mod member_id;
mod migration;
mod offsets;
mod reconcile;
mod response;
mod sync;

pub use answer::{Answer, Answered, Handled, Reply, Settled, Wait, WaitsFor};
pub use arrived::Arrived;
pub use coordinator::GroupCoordinator;
