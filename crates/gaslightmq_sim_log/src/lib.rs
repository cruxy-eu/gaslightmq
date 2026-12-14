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
//! let Fetched::Waits(wait) = log.fetch(&mut world, Asked { node: broker, version: 12, at: Instant::ZERO }, fetch) else {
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
//! let Fetched::Answer(fetched) = log.fetch_again(&mut world, wait, later) else { unreachable!("orders/0 has a record") };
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
//! A topic whose `min.insync.replicas` is above the replicas of a partition asks for all of those, and for no more.
//! A retry of one of the last batches of a producer is answered with the offset that the batch got the first time
//! and with its highest timestamp, as Kafka answers it, and is not appended again.
//! A batch that the log refuses is answered with the start of the log beside the error, as Kafka answers every
//! refusal of an append but those of a batch that is too large or corrupt.
//!
//! Virtual records lie in the log as the World places them: the existing ones from offset 0, and the arriving ones
//! after every batch that is there when they arrive. Their batches are stable: an existing batch starts at a multiple of
//! its size, and the arriving records of one tick of the clock of the World form one batch, which is there at the
//! next tick. A Fetch at the end of a partition with arriving records [wakes](FetchWait::wakes_at) at that tick.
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
mod records;

pub use fetch::{FetchWait, Fetched};

use bytes::Bytes;
use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::VirtualTopic;
use gaslightmq_wire::messages::{
    DeleteRecordsRequest, DeleteRecordsResponse, FetchRequest, InitProducerIdRequest, InitProducerIdResponse,
    ListOffsetsRequest, ListOffsetsResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse, ProduceRequest,
    ProduceResponse,
};
use gaslightmq_world::World;

use crate::records::VirtualTopics;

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
///
/// The log holds the [virtual topics](VirtualTopic) of its World, which make the virtual records that the World
/// places in its logs. Every call first brings the arriving records into the logs, up to the instant that it is asked
/// at, so the World changes with the clock as each call sees it, and with no call between.
#[derive(Debug, Clone, Default)]
pub struct ClusterLog {
    topics: VirtualTopics,
}

impl ClusterLog {
    /// The log of a cluster whose records are the batches that its World stores, and no virtual records.
    pub fn new() -> Self {
        Self::default()
    }

    /// The log makes the virtual records of `topic`, which the World places in the logs of its partitions.
    ///
    /// A topic of the World whose records are virtual and that the log has no virtual topic for is read up to its
    /// first virtual record.
    #[must_use]
    pub fn with_virtual_topic(mut self, topic: VirtualTopic) -> Self {
        self.topics.insert(topic);
        self
    }

    /// Bring the virtual records that arrived by `now` into the logs of the World: the batches that are there at the
    /// last tick of the clock of the World.
    ///
    /// Every call of the log does this first. Whoever changes the World otherwise, as an incident does, does it
    /// before, so that records that arrived by then lie before what the incident adds.
    pub fn arrive(&self, world: &mut World, now: Instant) {
        self.topics.arrive(world, now);
    }

    /// Append the batch of each partition of a Produce to its log, after the virtual records that arrived by then.
    pub fn produce(&self, world: &mut World, asked: Asked, request: &ProduceRequest) -> ProduceResponse {
        self.topics.arrive(world, asked.at);
        produce::produce(world, asked, request)
    }

    /// Read the records of a Fetch, or wait for them.
    ///
    /// The Fetch is answered at once when it finds its minimum of bytes, when a partition is answered with an error,
    /// and when it waits for no time. Otherwise it waits, and the caller [asks again](Self::fetch_again).
    pub fn fetch(&self, world: &mut World, asked: Asked, request: FetchRequest) -> Fetched {
        self.topics.arrive(world, asked.at);
        fetch::fetch(&self.topics, world, asked, request)
    }

    /// Ask again for the records of a Fetch that waits, at `now`.
    ///
    /// It is answered as [`fetch`](Self::fetch) answers it, and at the end of its wait whatever it finds.
    /// Until then, it waits on, until the same instant.
    pub fn fetch_again(&self, world: &mut World, wait: FetchWait, now: Instant) -> Fetched {
        self.topics.arrive(world, now);
        fetch::fetch_again(&self.topics, world, wait, now)
    }

    /// The whole batch that holds the record at `offset` of a partition, as a Fetch answers with it, at `now`.
    ///
    /// It is for whoever reads a log without being a client: no node is asked, so a partition without a leader reads
    /// too, and nothing waits. A record that is gone has no batch, and the read moves on to the first batch after
    /// it. The batch is empty when the log holds no record at `offset` or after it.
    ///
    /// `None` for a partition that the World does not have, and for a log that cannot be read there: virtual records
    /// that cannot be made, which a Fetch answers with `KAFKA_STORAGE_ERROR`.
    pub fn batch_at(
        &self,
        world: &mut World,
        partition: &TopicPartition,
        offset: Offset,
        now: Instant,
    ) -> Option<Bytes> {
        /// No more than the one batch that a read always takes.
        const ONE_BATCH: usize = 0;

        self.topics.arrive(world, now);
        self.topics
            .records(world, partition)?
            .read(offset, ONE_BATCH, true)
            .ok()
    }

    /// Find the offsets that a `ListOffsets` asks for: the log start, the end, or the first offset at a time.
    pub fn list_offsets(&self, world: &mut World, asked: Asked, request: &ListOffsetsRequest) -> ListOffsetsResponse {
        self.topics.arrive(world, asked.at);
        list_offsets::list_offsets(&self.topics, world, asked, request)
    }

    /// Find where each leader epoch that an `OffsetForLeaderEpoch` names ends in the log.
    pub fn offset_for_leader_epoch(
        &self,
        world: &mut World,
        asked: Asked,
        request: &OffsetForLeaderEpochRequest,
    ) -> OffsetForLeaderEpochResponse {
        self.topics.arrive(world, asked.at);
        leader_epoch::offset_for_leader_epoch(world, asked, request)
    }

    /// Move the log start of each partition of a `DeleteRecords` to the offset that it names.
    pub fn delete_records(
        &self,
        world: &mut World,
        asked: Asked,
        request: &DeleteRecordsRequest,
    ) -> DeleteRecordsResponse {
        self.topics.arrive(world, asked.at);
        delete_records::delete_records(world, asked, request)
    }

    /// Give an idempotent producer its ID, with the epoch 0.
    ///
    /// A transactional producer is answered with `UNSUPPORTED_VERSION`: the cluster has no transactions.
    pub fn init_producer_id(&self, world: &mut World, request: &InitProducerIdRequest) -> InitProducerIdResponse {
        producer_id::init_producer_id(world, request)
    }
}
