//! What a request gets, now or later.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{JoinGroupResponse, LeaveGroupResponse, SyncGroupResponse};
use gaslightmq_world::Generation;

/// What a request that can wait gets: its reply, and what the request settled for other calls.
#[derive(Debug, Clone, PartialEq)]
pub struct Handled<C, R> {
    /// The answer to the request, or what it waits for.
    pub reply: Reply<R>,
    /// The answers to other calls that the request ended the wait of.
    pub settled: Settled<C>,
}

/// The answer to a request, now or later.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply<R> {
    /// The answer, now.
    Now(R),
    /// No answer yet. The answer comes as an [`Answer`] of a later step, under the call of the request.
    Waits(Wait),
}

/// What a call waits for, and the instant at which it ends at the latest, as far as the coordinator knows now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wait {
    pub waits_for: WaitsFor,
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
pub struct Settled<C> {
    /// The answers to calls that waited, in the order in which they ended.
    pub answers: Vec<Answer<C>>,
    /// Whether the members of a group changed, its generation, its state or its assignments.
    pub groups_changed: bool,
}

impl<C> Settled<C> {
    /// Nothing settled.
    pub fn nothing() -> Self {
        Self {
            answers: Vec::new(),
            groups_changed: false,
        }
    }
}

impl<C> Default for Settled<C> {
    fn default() -> Self {
        Self::nothing()
    }
}

/// The answer to a call that waited.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer<C> {
    Join { call: C, response: JoinGroupResponse },
    Sync { call: C, response: SyncGroupResponse },
}

impl<C> Answer<C> {
    /// The call that the answer belongs to.
    pub fn call(&self) -> &C {
        match self {
            Self::Join { call, .. } | Self::Sync { call, .. } => call,
        }
    }
}

/// What a `LeaveGroup` gets: its answer, and the answers to other calls that the members who left ended.
#[derive(Debug, Clone, PartialEq)]
pub struct Left<C> {
    pub response: LeaveGroupResponse,
    pub settled: Settled<C>,
}
