//! The log of a simulated cluster, against the World: Produce, Fetch, `ListOffsets`, `OffsetForLeaderEpoch`,
//! `DeleteRecords` and `InitProducerId`, with the sequence numbers of idempotent producers.
//!
//! | Type | Is |
//! |---|---|
//! | [`ClusterLog`] | The calls of the log, each a request of Kafka in and its response out, against a [`World`]. |
//! | [`Asked`] | Which node a request arrived at, at which version of its API, and when. |
//! | [`Fetched`], [`FetchWait`] | What a Fetch gets: its response, or a wait, with what it waits for and until when. |
//!
//! A call takes the body of a request as Kafka's messages have it, and returns the body of its response.
//! Whoever drives the log reads the request and writes the response, at the version of the request.
//! An answer that Kafka gives with an error code is a response with that code: no call has an error of its own.
//!
//! # A Fetch can wait
//!
//! A Fetch that finds fewer bytes than its minimum waits, for its maximum wait at most, as on a broker of Kafka.
//! [`ClusterLog::fetch`] then returns a [`FetchWait`]: the partitions whose records it waits for, and the instant
//! at which its wait ends. The caller keeps it and [asks again](ClusterLog::fetch_again) when one of those partitions
//! changed, or when the wait ends. At its end, a Fetch gets its response, whatever it finds.
//!
//! ```
//! use bytes::Bytes;
//! use gaslightmq_clock::{Duration, Instant};
//! use gaslightmq_kernel::prelude::*;
//! use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
//! use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
//! use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
//! use gaslightmq_wire::messages::{FetchRequest, ProduceRequest};
//! use gaslightmq_wire::protocol::StrBytes;
//! use gaslightmq_wire::{Record, RecordBatch};
//! use gaslightmq_world::{TopicStart, World, WorldStart};
//!
//! let orders = TopicName::new("orders").expect("a topic name");
//! let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
//!     .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16]).expect("a topic ID")));
//! let mut world = World::new(start).expect("a World");
//! let log = ClusterLog::new();
//! let broker = BrokerId::from(1);
//! let wire_name = || StrBytes::from_string(orders.to_string()).into();
//!
//! // A consumer at the end of orders/0 waits for half a second.
//! let fetch = FetchRequest::default()
//!     .with_max_wait_ms(500)
//!     .with_min_bytes(1)
//!     .with_topics(vec![FetchTopic::default().with_topic(wire_name()).with_partitions(vec![
//!         FetchPartition::default().with_partition(0).with_fetch_offset(0).with_partition_max_bytes(1 << 20),
//!     ])]);
//! let Fetched::Waits(wait) = log.fetch(&world, Asked { node: broker, version: 12, at: Instant::ZERO }, fetch) else {
//!     unreachable!("orders/0 is empty")
//! };
//! assert_eq!(wait.until(), Instant::ZERO + Duration::from_millis(500));
//!
//! // A producer appends a record a little later, and the consumer gets it.
//! let records: Bytes = RecordBatch::new(vec![Record::new("order 1")]).encode().expect("a batch");
//! let produce = ProduceRequest::default().with_acks(-1).with_topic_data(vec![TopicProduceData::default()
//!     .with_name(wire_name())
//!     .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(records))])]);
//! let later = Instant::ZERO + Duration::from_millis(100);
//! let produced = log.produce(&mut world, Asked { node: broker, version: 11, at: later }, &produce);
//! assert_eq!(produced.responses[0].partition_responses[0].base_offset, 0);
//!
//! let Fetched::Answer(fetched) = log.fetch_again(&world, wait, later) else { unreachable!("orders/0 has a record") };
//! let records = fetched.responses[0].partitions[0].records.clone().unwrap_or_default();
//! assert_eq!(RecordBatch::decode_all(&records)?[0].records[0].value, Some(Bytes::from("order 1")));
//! # Ok::<(), gaslightmq_wire::DecodeError>(())
//! ```
//!
//! # Records
//!
//! The log keeps a batch as the client sent it, with the offset that it got and the leader epoch that it was written
//! under, and with the time of the append for a topic that keeps it.
//! Before it appends, it checks what a broker of Kafka checks: one batch of the current format, the leader,
//! the in-sync replicas against `min.insync.replicas` for a Produce that asks for all of them,
//! the size against `max.message.bytes`, the checksum, and the sequence numbers of an idempotent producer.
//! A retry of one of the last batches of a producer is answered with the offset that the batch got the first time,
//! as Kafka answers it, and is not appended again.
//!
//! This version reads the batches that the World stores. Virtual records come next:
//! a Fetch stops at the first virtual record that it meets.
//!
//! # No IO
//!
//! The crate is sans-IO: no async code, no IO, no clock and no randomness.
//! The same calls on the same World at the same instants give the same responses.

mod batch;
mod delete_records;
mod fetch;
mod leader_epoch;
mod list_offsets;
mod partition;
mod produce;
mod producer_id;

pub use fetch::{FetchWait, Fetched};

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::{
    DeleteRecordsRequest, DeleteRecordsResponse, FetchRequest, InitProducerIdRequest, InitProducerIdResponse,
    ListOffsetsRequest, ListOffsetsResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse, ProduceRequest,
    ProduceResponse,
};
use gaslightmq_world::World;

/// Which node a request arrived at, at which version of its API, and when, on the clock of the World.
///
/// A request is answered by the node that it arrived at: a node that does not lead a partition answers for it with
/// `NOT_LEADER_OR_FOLLOWER`. The version decides which fields the request and its response have,
/// such as a topic named by its ID in a Fetch from version 13 on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Asked {
    /// The node whose endpoint the request arrived on.
    pub node: BrokerId,
    /// The version of the API of the request.
    pub version: i16,
    /// The instant at which the node takes the request.
    pub at: Instant,
}

/// The calls of the log of a simulated cluster, against a [`World`].
///
/// Each call takes the request of a client and answers it as a broker of Kafka does, from the World and onto it:
/// a Produce appends to the log of a partition, and a Fetch reads from it.
/// A Produce with `acks=0` gets a response too, which nobody sends: a client that asks for no response gets none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterLog {}

impl ClusterLog {
    /// The log of a cluster whose records are the batches that its World stores.
    pub fn new() -> Self {
        Self {}
    }

    /// Append the batch of each partition of a Produce to its log.
    pub fn produce(&self, world: &mut World, asked: Asked, request: &ProduceRequest) -> ProduceResponse {
        produce::produce(world, asked, request)
    }

    /// Read the records of a Fetch, or wait for them.
    ///
    /// The Fetch is answered at once when it finds its minimum of bytes, when a partition is answered with an error,
    /// and when it waits for no time. Otherwise it waits, and the caller [asks again](Self::fetch_again).
    pub fn fetch(&self, world: &World, asked: Asked, request: FetchRequest) -> Fetched {
        fetch::fetch(world, asked, request)
    }

    /// Ask again for the records of a Fetch that waits, at `now`.
    ///
    /// It is answered as [`fetch`](Self::fetch) answers it, and at the end of its wait whatever it finds.
    /// Until then, it waits on, until the same instant.
    pub fn fetch_again(&self, world: &World, wait: FetchWait, now: Instant) -> Fetched {
        fetch::fetch_again(world, wait, now)
    }

    /// Find the offsets that a `ListOffsets` asks for: the log start, the end, or the first offset at a time.
    pub fn list_offsets(&self, world: &World, asked: Asked, request: &ListOffsetsRequest) -> ListOffsetsResponse {
        list_offsets::list_offsets(world, asked, request)
    }

    /// Find where each leader epoch that an `OffsetForLeaderEpoch` names ends in the log.
    pub fn offset_for_leader_epoch(
        &self,
        world: &World,
        asked: Asked,
        request: &OffsetForLeaderEpochRequest,
    ) -> OffsetForLeaderEpochResponse {
        leader_epoch::offset_for_leader_epoch(world, asked, request)
    }

    /// Move the log start of each partition of a `DeleteRecords` to the offset that it names.
    pub fn delete_records(
        &self,
        world: &mut World,
        asked: Asked,
        request: &DeleteRecordsRequest,
    ) -> DeleteRecordsResponse {
        delete_records::delete_records(world, asked, request)
    }

    /// Give an idempotent producer its ID, with the epoch 0.
    ///
    /// A transactional producer is answered with `UNSUPPORTED_VERSION`: the cluster has no transactions.
    pub fn init_producer_id(&self, world: &mut World, request: &InitProducerIdRequest) -> InitProducerIdResponse {
        producer_id::init_producer_id(world, request)
    }
}
