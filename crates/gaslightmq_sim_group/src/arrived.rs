//! Where and when a request of a group arrived.

use gaslightmq_clock::Instant;
use gaslightmq_field::ClientHost;
use gaslightmq_kernel::prelude::*;

/// Where and when a request arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrived {
    /// The node whose endpoint the request arrived on. A node that does not coordinate the group answers `NOT_COORDINATOR`.
    pub node: BrokerId,
    /// The version of the API of the request. The answer has the fields and the errors of that version.
    pub version: i16,
    /// The client ID of the header of the request, which starts the member ID that a new member gets.
    pub client: Option<ClientId>,
    /// The host of the client, which `DescribeGroups` tells of each member. `None` while the broker does not know it.
    pub host: Option<ClientHost>,
    /// The instant at which the request arrived, on the clock of the World.
    pub at: Instant,
}
