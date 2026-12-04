//! The same calls on the same World at the same instants give the same responses, byte for byte.

use bytes::Bytes;
use gaslightmq_clock::{Duration, Instant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog, Fetched};
use gaslightmq_wire::messages::{
    DeleteRecordsRequest, FetchRequest, InitProducerIdRequest, ListOffsetsRequest, ProduceRequest,
};
use gaslightmq_wire::{Api, Record, RecordBatch, Response};
use gaslightmq_world::{TimestampType, TopicConfigs, TopicStart, World, WorldStart};

use crate::support::PartitionRequests;

const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
const LIST_OFFSETS_V9: i16 = 9;
const DELETE_RECORDS_V2: i16 = 2;
const INIT_PRODUCER_ID_V5: i16 = 5;
const EARLIEST: i64 = -2;
const CORRELATION_ID: i32 = 7;

#[test]
fn the_same_calls_at_the_same_instants_give_the_same_bytes() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let log = ClusterLog::new();
    let append_time = TopicConfigs {
        message_timestamp_type: TimestampType::LogAppendTime,
        ..TopicConfigs::default()
    };
    let start = WorldStart::new(ClusterId::from_bytes([7; 16]))
        .with_topic(TopicStart::new(orders, TopicId::new([1; 16])?).with_configs(append_time));

    let mut runs: Vec<Vec<Bytes>> = Vec::new();
    for _ in 0..2 {
        let mut world = World::new(start.clone())?;
        let mut responses = Vec::new();

        let idempotent = InitProducerIdRequest::default().with_transactional_id(None);
        let initialised = log.init_producer_id(&mut world, &idempotent);
        let api = Api::of::<InitProducerIdRequest>(INIT_PRODUCER_ID_V5);
        responses.push(Response::new(api, CORRELATION_ID, &initialised)?.frame().to_bytes());

        for second in 1..=3 {
            let order = RecordBatch::new(vec![Record::new(format!("order {second}"))]).encode()?;
            let asked = Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO + Duration::from_secs(second),
            };
            let produced = log.produce(&mut world, asked, &orders_0.produce(order));
            let api = Api::of::<ProduceRequest>(PRODUCE_V11);
            responses.push(Response::new(api, CORRELATION_ID, &produced)?.frame().to_bytes());
        }

        let later = Instant::ZERO + Duration::from_secs(4);
        let asked = Asked {
            node: broker,
            version: DELETE_RECORDS_V2,
            at: later,
        };
        let deleted = log.delete_records(&mut world, asked, &orders_0.delete_records_before(1));
        let api = Api::of::<DeleteRecordsRequest>(DELETE_RECORDS_V2);
        responses.push(Response::new(api, CORRELATION_ID, &deleted)?.frame().to_bytes());

        let asked = Asked {
            node: broker,
            version: LIST_OFFSETS_V9,
            at: later,
        };
        let listed = log.list_offsets(&mut world, asked, &orders_0.list_offsets(&[EARLIEST]));
        let api = Api::of::<ListOffsetsRequest>(LIST_OFFSETS_V9);
        responses.push(Response::new(api, CORRELATION_ID, &listed)?.frame().to_bytes());

        let asked = Asked {
            node: broker,
            version: FETCH_V12,
            at: later,
        };
        let Fetched::Answer(fetched) = log.fetch(&mut world, asked, orders_0.fetch_at(1)) else {
            anyhow::bail!("a Fetch that waits for no time does not wait");
        };
        let api = Api::of::<FetchRequest>(FETCH_V12);
        responses.push(Response::new(api, CORRELATION_ID, &fetched)?.frame().to_bytes());

        runs.push(responses);
    }

    assert_eq!(runs[0], runs[1]);
    Ok(())
}
