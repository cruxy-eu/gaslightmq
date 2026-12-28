//! The broker: one simulated cluster as a state machine.
//!
//! What happened goes in, and what should happen comes out.
//! The task that drives the broker reports the one and performs the other, and a test drives it with plain function
//! calls.
//!
//! | Type | Is |
//! |---|---|
//! | [`Broker`] | The state machine: the World, the virtual clock, the endpoints of the nodes and the calls that wait. |
//! | [`Input`] | What happened: a connection that opened, a request, a call that nobody waits for any more, a connection that closed. |
//! | [`Output`], [`Outputs`] | What should happen: an answer, the endpoints after a change, a change of the World. |
//! | [`BrokerAddress`] | Where clients reach the listener of an endpoint: a host and a port. |
//! | [`BrokerConfiguration`] | The properties of a broker of Kafka that its World does not hold. |
//! | [`LogRecord`] | A record of a log, for whoever reads the World without being a client. |
//!
//! | Error | Says |
//! |---|---|
//! | [`BrokerAddressError`] | Why a host and a port are no [`BrokerAddress`]. |
//! | [`AddressRejection`] | Why the broker does not send clients to the listener of an endpoint. |
//!
//! An incident that cannot happen is rejected with the [`IncidentRejection`](gaslightmq_backend::IncidentRejection)
//! of the backend contract, and a call without an answer ends with its
//! [`BackendFailure`](gaslightmq_backend::BackendFailure).
//!
//! # What the broker answers itself
//!
//! It answers what a client asks about the cluster and its topics: `ApiVersions`, Metadata, `DescribeCluster`,
//! `DescribeTopicPartitions`, `FindCoordinator`, `CreateTopics`, `DeleteTopics`, `CreatePartitions` and
//! `DescribeConfigs`. It advertises the versions of the Kafka of this workspace that its codec writes.
//!
//! # What the broker routes
//!
//! It routes the requests of the log to [`ClusterLog`](gaslightmq_sim_log::ClusterLog): Produce, Fetch,
//! `ListOffsets`, `OffsetForLeaderEpoch`, `DeleteRecords` and `InitProducerId`. It routes those of the groups of both
//! protocols to [`GroupCoordinator`](gaslightmq_sim_group::GroupCoordinator): `JoinGroup`, `SyncGroup`, `Heartbeat`,
//! `LeaveGroup`, `ConsumerGroupHeartbeat`, `ConsumerGroupDescribe`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`,
//! `ListGroups` and `DeleteGroups`.
//!
//! A call that waits is answered in a later step, under its call ID:
//!
//! - **A Fetch** that finds fewer bytes than its minimum waits, for its maximum wait at most.
//!   A Produce that appends to one of its partitions, a `DeleteRecords` or an incident asks for its records again,
//!   the clock wakes it at the tick at which virtual records arrive in one of its partitions, and answers it when its
//!   wait ends. The virtual topics of the World come with [`Broker::with_virtual_topic`], and the virtual records
//!   that arrived by an incident lie before what it adds. A Fetch that a node which no longer leads answers names the new
//!   leader, and from version 16 its endpoint at the listener of the node.
//! - **A `JoinGroup` or a `SyncGroup`** waits for the other members of its group. The broker keeps the latest call
//!   of each member: an earlier call that the member waited with is dropped without an answer, as Kafka drops it.
//!   The coordinators of the groups wait for their next deadline on the clock of the broker, so a session ends when
//!   the clock steps past it, with no real wait.
//! - **A call that nobody waits for any more** is forgotten, and so are the calls of a connection that closed.
//!   A node that went unresponsive answers none of the calls that it took.
//!
//! # A request and its answer
//!
//! ```
//! use gaslightmq_backend::prelude::*;
//! use gaslightmq_broker::prelude::*;
//! use gaslightmq_call::CallId;
//! use gaslightmq_field::prelude::*;
//! use gaslightmq_kernel::prelude::*;
//! use gaslightmq_wire::Request;
//! use gaslightmq_wire::messages::{MetadataRequest, MetadataResponse};
//! use gaslightmq_world::World;
//!
//! let mut broker = Broker::start(World::empty(ClusterId::from_bytes([7; 16])), BrokerConfiguration::default());
//! let node = Endpoint::Broker(BrokerId::from(1));
//! broker.listens(node, BrokerAddress::new("localhost", 19092)?).expect("broker 1 listens");
//!
//! let metadata = Request::new(12, 1, Some("orders"), &MetadataRequest::default()).expect("a Metadata v12");
//! let call = CallId::FIRST;
//! let outputs = broker.handle(Input::Request(BackendRequest::new(call, ConnectionNumber::new(1), node, metadata)));
//!
//! let [Output::Answer { answer: BackendAnswer::Truth(truth), .. }] = outputs.as_slice() else {
//!     unreachable!("the broker answers at once")
//! };
//! let cluster: MetadataResponse = truth.response().body().expect("a Metadata response");
//! assert_eq!(cluster.brokers[0].port, 19092);
//! # Ok::<(), BrokerAddressError>(())
//! ```
//!
//! # Reading the World without being a client
//!
//! Whoever shows the World reads it between the calls of its clients: [`Broker::world_now`] is the World at the
//! instant of the clock, with the virtual records that arrived by then in its logs, and [`Broker::records`] reads the
//! records of a partition from an offset on, as a consumer would. Neither is a call: no node is asked, nothing
//! waits, and no output follows.
//!
//! # No IO
//!
//! The crate is sans-IO: no async code, no IO, no system clock and no randomness.
//! Time passes only when [`Broker::advance_to`] says so.

mod address;
mod answer;
mod apis;
mod broker;
mod cluster;
mod configs;
mod configuration;
mod group_documentation;
mod groups;
mod kafka_properties;
mod kafka_property;
mod log;
mod read;
mod timers;
mod topics;

pub use address::{AddressRejection, BrokerAddress, BrokerAddressError};
pub use broker::{Broker, Input, Output, Outputs};
pub use configuration::BrokerConfiguration;
pub use read::LogRecord;

/// Every type of the crate, to import with one `use`.
pub mod prelude {
    #[doc(no_inline)]
    pub use crate::{
        AddressRejection, Broker, BrokerAddress, BrokerAddressError, BrokerConfiguration, Input, LogRecord, Output,
        Outputs,
    };
}
