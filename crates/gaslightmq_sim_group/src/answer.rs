//! What a request gets, now or later.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{JoinGroupResponse, SyncGroupResponse};
use gaslightmq_world::Generation;

/// What a request that can wait gets: its reply, and what the request settled for other calls.
#[derive(Debug, Clone, PartialEq)]
pub struct Handled<R> {
    /// The answer to the request, or what it waits for.
    pub reply: Reply<R>,
    /// The answers to other calls that the request ended the wait of.
    pub settled: Settled,
}

/// The answer to a request, now or later.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply<R> {
    /// The answer, now.
    Now(R),
    /// No answer yet. The answer comes as an [`Answer`] of a later step, for the group and the member of the request.
    Waits(Wait),
}

/// What a call waits for, the member whose call it is, and the instant at which it ends at the latest, as far as the
/// coordinator knows now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wait {
    pub waits_for: WaitsFor,
    /// The member whose call waits: the [`Answer`] of a later step names it.
    /// A `JoinGroup` without a member ID waits as the member that the coordinator made for it.
    pub member: MemberId,
    pub until: Instant,
}

/// What a call waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitsFor {
    /// A `JoinGroup` waits for the other members of the group to join, for the next generation.
    Members { group: GroupId },
    /// A `SyncGroup` waits for the leader to assign the partitions of the generation.
    Assignment { group: GroupId, generation: Generation },
}

/// What a step settled besides the request at hand.
#[derive(Debug, Clone, PartialEq)]
pub struct Settled {
    /// The answers to calls that waited, in the order in which they ended.
    pub answers: Vec<Answer>,
    /// Whether the members of a group changed, its generation, its state or its assignments.
    pub groups_changed: bool,
}

impl Settled {
    /// Nothing settled.
    pub fn nothing() -> Self {
        Self {
            answers: Vec::new(),
            groups_changed: false,
        }
    }
}

impl Default for Settled {
    fn default() -> Self {
        Self::nothing()
    }
}

/// The answer to a `JoinGroup` or a `SyncGroup` that waited, for the member of the group that sent it.
///
/// A member waits with one `JoinGroup` and one `SyncGroup` at most, as in Kafka: whoever keeps the calls knows
/// which call of the member the answer belongs to.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    Join {
        group: GroupId,
        member: MemberId,
        response: JoinGroupResponse,
    },
    Sync {
        group: GroupId,
        member: MemberId,
        response: SyncGroupResponse,
    },
}

/// What a request that never waits gets: its answer, and what it settled for other calls.
///
/// A `LeaveGroup` ends the calls of the members who left, a `ConsumerGroupHeartbeat` and a `DeleteGroups` change
/// the groups.
#[derive(Debug, Clone, PartialEq)]
pub struct Answered<R> {
    pub response: R,
    pub settled: Settled,
}
