//! The cluster as a whole: its ID and its broker nodes.

use gaslightmq_kernel::prelude::*;

/// The state of a broker node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeState {
    /// The node answers.
    Live,
    /// The node takes requests and never answers. It keeps its partitions and its groups.
    Unresponsive,
    /// The node is gone: its endpoint is closed, and it is in sync for no partition.
    Down,
}

/// Whether the endpoint of a node accepts connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndpointState {
    /// The endpoint accepts connections: its node is live or unresponsive.
    Open,
    /// The endpoint accepts none: its node is down.
    Closed,
}

/// One broker node of the simulated cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    id: BrokerId,
    state: NodeState,
}

impl Node {
    pub(crate) fn live(id: BrokerId) -> Self {
        Self {
            id,
            state: NodeState::Live,
        }
    }

    /// The node ID.
    pub fn id(&self) -> BrokerId {
        self.id
    }

    /// Whether the node is live, unresponsive or down.
    pub fn state(&self) -> NodeState {
        self.state
    }

    /// Whether the node answers.
    pub fn is_live(&self) -> bool {
        self.state == NodeState::Live
    }

    /// Whether the node is down.
    pub fn is_down(&self) -> bool {
        self.state == NodeState::Down
    }

    /// The state of the node's endpoint, which follows from the state of the node.
    pub fn endpoint(&self) -> EndpointState {
        match self.state {
            NodeState::Live | NodeState::Unresponsive => EndpointState::Open,
            NodeState::Down => EndpointState::Closed,
        }
    }

    pub(crate) fn set_state(&mut self, state: NodeState) {
        self.state = state;
    }
}
