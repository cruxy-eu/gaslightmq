//! The requests of a client about one partition, as the tests send them to the log.

use bytes::Bytes;
use gaslightmq_kernel::prelude::*;
use gaslightmq_wire::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use gaslightmq_wire::messages::offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{
    DeleteRecordsRequest, FetchRequest, ListOffsetsRequest, OffsetForLeaderEpochRequest, ProduceRequest,
};
use gaslightmq_wire::protocol::StrBytes;

/// The `acks` of a producer that waits for every in-sync replica, the default of Kafka's producer.
pub const ALL_IN_SYNC: i16 = -1;
/// What a Fetch takes at most, in the whole response and from one partition: as much as a test ever reads.
pub const ONE_MEBIBYTE: i32 = 1 << 20;

/// The requests that a client sends about a partition, each as Kafka's clients write it.
pub trait PartitionRequests {
    /// A Produce of `records` to the partition, which waits for every in-sync replica.
    fn produce(&self, records: Bytes) -> ProduceRequest;

    /// A Produce of `records` to the partition, which waits for the replicas that `acks` says.
    fn produce_with_acks(&self, acks: i16, records: Bytes) -> ProduceRequest;

    /// A Fetch from `offset` on that names the topic, as a Fetch before version 13 does.
    /// It waits for no records, and knows no leader epoch.
    fn fetch_at(&self, offset: i64) -> FetchRequest;

    /// A Fetch from `offset` on that names the topic by its ID, as a Fetch from version 13 on does.
    fn fetch_by_id_at(&self, id: TopicId, offset: i64) -> FetchRequest;

    /// A `ListOffsets` with one question for each of `timestamps`, which knows no leader epoch.
    fn list_offsets(&self, timestamps: &[i64]) -> ListOffsetsRequest;

    /// An `OffsetForLeaderEpoch` with one question for each leader epoch, each with the current epoch that the
    /// client knows: `(epoch, current)`.
    fn offset_for_leader_epoch(&self, epochs: &[(i32, i32)]) -> OffsetForLeaderEpochRequest;

    /// A `DeleteRecords` of the records before `offset`.
    fn delete_records_before(&self, offset: i64) -> DeleteRecordsRequest;
}

impl PartitionRequests for TopicPartition {
    fn produce(&self, records: Bytes) -> ProduceRequest {
        self.produce_with_acks(ALL_IN_SYNC, records)
    }

    fn produce_with_acks(&self, acks: i16, records: Bytes) -> ProduceRequest {
        let partition = PartitionProduceData::default()
            .with_index(partition_index(self))
            .with_records(Some(records));
        let topic = TopicProduceData::default()
            .with_name(topic_name(self).into())
            .with_partition_data(vec![partition]);
        ProduceRequest::default().with_acks(acks).with_topic_data(vec![topic])
    }

    fn fetch_at(&self, offset: i64) -> FetchRequest {
        fetch(FetchTopic::default().with_topic(topic_name(self).into()), self, offset)
    }

    fn fetch_by_id_at(&self, id: TopicId, offset: i64) -> FetchRequest {
        let id = id.as_bytes().to_vec().try_into().expect("16 bytes are a topic ID");
        fetch(FetchTopic::default().with_topic_id(id), self, offset)
    }

    fn list_offsets(&self, timestamps: &[i64]) -> ListOffsetsRequest {
        let partitions = timestamps
            .iter()
            .map(|timestamp| {
                ListOffsetsPartition::default()
                    .with_partition_index(partition_index(self))
                    .with_timestamp(*timestamp)
            })
            .collect();
        let topic = ListOffsetsTopic::default()
            .with_name(topic_name(self).into())
            .with_partitions(partitions);
        ListOffsetsRequest::default().with_topics(vec![topic])
    }

    fn offset_for_leader_epoch(&self, epochs: &[(i32, i32)]) -> OffsetForLeaderEpochRequest {
        let partitions = epochs
            .iter()
            .map(|(epoch, current)| {
                OffsetForLeaderPartition::default()
                    .with_partition(partition_index(self))
                    .with_leader_epoch(*epoch)
                    .with_current_leader_epoch(*current)
            })
            .collect();
        let topic = OffsetForLeaderTopic::default()
            .with_topic(topic_name(self).into())
            .with_partitions(partitions);
        OffsetForLeaderEpochRequest::default().with_topics(vec![topic])
    }

    fn delete_records_before(&self, offset: i64) -> DeleteRecordsRequest {
        let partition = DeleteRecordsPartition::default()
            .with_partition_index(partition_index(self))
            .with_offset(offset);
        let topic = DeleteRecordsTopic::default()
            .with_name(topic_name(self).into())
            .with_partitions(vec![partition]);
        DeleteRecordsRequest::default().with_topics(vec![topic])
    }
}

fn fetch(topic: FetchTopic, partition: &TopicPartition, offset: i64) -> FetchRequest {
    let partition = FetchPartition::default()
        .with_partition(partition_index(partition))
        .with_fetch_offset(offset)
        .with_partition_max_bytes(ONE_MEBIBYTE);
    FetchRequest::default()
        .with_max_bytes(ONE_MEBIBYTE)
        .with_topics(vec![topic.with_partitions(vec![partition])])
}

fn topic_name(partition: &TopicPartition) -> StrBytes {
    StrBytes::from_string(partition.topic().to_string())
}

fn partition_index(partition: &TopicPartition) -> i32 {
    i32::from(partition.partition())
}
