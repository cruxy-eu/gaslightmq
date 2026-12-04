//! The same calls on the same World at the same instants give the same responses, byte for byte.

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{
    DeleteRecordsRequest, FetchRequest, InitProducerIdRequest, ListOffsetsRequest, ProduceRequest,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Api, Record, RecordBatch, Response};
use gaslightmq_world::{TimestampType, TopicConfigs, TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LIST_OFFSETS_V9: i16 = 9;
const DELETE_RECORDS_V2: i16 = 2;
const INIT_PRODUCER_ID_V5: i16 = 5;
const ALL_IN_SYNC: i16 = -1;
const ONE_MEBIBYTE: i32 = 1 << 20;
const EARLIEST: i64 = -2;

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the test runs every call of the log twice, and compares the bytes of their responses"
)]
fn the_same_calls_at_the_same_instants_give_the_same_bytes() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let correlation_id = 7;

    let mut runs: Vec<Vec<Bytes>> = Vec::new();
    for _ in 0..2 {
        let append_time = TopicConfigs {
            message_timestamp_type: TimestampType::LogAppendTime,
            ..TopicConfigs::default()
        };
        let mut world = World::new(
            WorldStart::new(ClusterId::from_bytes([7; 16]))
                .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?).with_configs(append_time)),
        )?;
        let mut responses = Vec::new();

        let initialised = log.init_producer_id(
            &mut world,
            &InitProducerIdRequest::default().with_transactional_id(None),
        );
        responses.push(
            Response::new(
                Api::of::<InitProducerIdRequest>(INIT_PRODUCER_ID_V5),
                correlation_id,
                &initialised,
            )?
            .frame()
            .to_bytes(),
        );

        for second in 1..=3 {
            let at = Instant::ZERO + Duration::from_secs(second);
            let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(StrBytes::from_string(orders.to_string()).into())
                    .with_partition_data(vec![PartitionProduceData::default().with_index(0).with_records(Some(
                        RecordBatch::new(vec![Record::new(format!("order {second}"))]).encode()?,
                    ))]),
            ]);
            let produced = log.produce(
                &mut world,
                Asked {
                    node: broker,
                    version: PRODUCE_V11,
                    at,
                },
                &produce,
            );
            responses.push(
                Response::new(Api::of::<ProduceRequest>(PRODUCE_V11), correlation_id, &produced)?
                    .frame()
                    .to_bytes(),
            );
        }

        let later = Instant::ZERO + Duration::from_secs(4);
        let delete = DeleteRecordsRequest::default().with_topics(vec![
            DeleteRecordsTopic::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partitions(vec![
                    DeleteRecordsPartition::default().with_partition_index(0).with_offset(1),
                ]),
        ]);
        let deleted = log.delete_records(
            &mut world,
            Asked {
                node: broker,
                version: DELETE_RECORDS_V2,
                at: later,
            },
            &delete,
        );
        responses.push(
            Response::new(
                Api::of::<DeleteRecordsRequest>(DELETE_RECORDS_V2),
                correlation_id,
                &deleted,
            )?
            .frame()
            .to_bytes(),
        );

        let list = ListOffsetsRequest::default().with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partitions(vec![
                    ListOffsetsPartition::default()
                        .with_partition_index(0)
                        .with_timestamp(EARLIEST),
                ]),
        ]);
        let listed = log.list_offsets(
            &world,
            Asked {
                node: broker,
                version: LIST_OFFSETS_V9,
                at: later,
            },
            &list,
        );
        responses.push(
            Response::new(Api::of::<ListOffsetsRequest>(LIST_OFFSETS_V9), correlation_id, &listed)?
                .frame()
                .to_bytes(),
        );

        let fetch = FetchRequest::default().with_max_bytes(ONE_MEBIBYTE).with_topics(vec![
            FetchTopic::default()
                .with_topic(StrBytes::from_string(orders.to_string()).into())
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(1)
                        .with_partition_max_bytes(ONE_MEBIBYTE),
                ]),
        ]);
        let Fetched::Answer(fetched) = log.fetch(
            &world,
            Asked {
                node: broker,
                version: FETCH_V12,
                at: later,
            },
            fetch,
        ) else {
            anyhow::bail!("a Fetch that waits for no time does not wait");
        };
        responses.push(
            Response::new(Api::of::<FetchRequest>(FETCH_V12), correlation_id, &fetched)?
                .frame()
                .to_bytes(),
        );

        runs.push(responses);
    }

    assert_eq!(runs[0], runs[1]);
    Ok(())
}
