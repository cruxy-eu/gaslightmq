//! The cluster as a whole: its ID and its broker nodes.

use std::fmt::{self, Write as _};

use gaslightmq_kernel::prelude::*;

/// The ID of a cluster, as `DescribeCluster` and Metadata answer it.
///
/// It is sixteen bytes, as a UUID, and Kafka writes it as URL-safe base64 without padding.
/// The World of a definition derives it from the seed and the name of the world.
///
/// ```
/// use gaslightmq_world::ClusterId;
///
/// let id = ClusterId::new([
///     0xbd, 0x74, 0x06, 0xca, 0xa1, 0x29, 0x47, 0x47, 0x8c, 0x5a, 0xe7, 0x5d, 0xb4, 0xf6, 0x20, 0x23,
/// ]);
/// assert_eq!(id.to_string(), "vXQGyqEpR0eMWuddtPYgIw");
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClusterId([u8; 16]);

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

impl ClusterId {
    /// The cluster ID of these sixteen bytes.
    pub const fn new(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The sixteen bytes of the ID.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

/// Writes the ID as Kafka does: 22 characters of URL-safe base64.
impl fmt::Display for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for chunk in self.0.chunks(3) {
            let mut bits = 0u32;
            for index in 0..3 {
                bits = bits << 8 | u32::from(chunk.get(index).copied().unwrap_or(0));
            }
            // Three bytes give four characters, and the last byte gives two.
            for index in 0..=chunk.len() {
                let sextet = (bits >> (18 - 6 * index)) & 0b11_1111;
                f.write_char(char::from(ALPHABET[sextet as usize]))?;
            }
        }
        Ok(())
    }
}

impl fmt::Debug for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ClusterId({self})")
    }
}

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
