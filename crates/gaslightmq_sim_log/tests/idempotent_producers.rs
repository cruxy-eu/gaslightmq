//! Idempotent producers: their IDs, and the sequence numbers that tell a retry from a new batch and a gap from both.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{InitProducerIdRequest, ProduceRequest};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

const PRODUCE_V11: i16 = 11;
const ALL_IN_SYNC: i16 = -1;
const UNSUPPORTED_VERSION: i16 = ErrorCode::UNSUPPORTED_VERSION.value();
const NO_PRODUCER_ID: i64 = -1;
const NO_OFFSET: i64 = -1;

#[test]
fn sequence_numbers_tell_a_retry_from_a_new_batch_and_from_a_gap() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16]))
            .with_topic(TopicStart::new(orders.clone(), TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let producer = log
        .init_producer_id(
            &mut world,
            &InitProducerIdRequest::default().with_transactional_id(None),
        )
        .producer_id
        .0;
    let (first_epoch, bumped_epoch) = (0, 1);
    let unknown_producer = producer + 99;
    let two_orders = RecordBatch::new(vec![Record::new("order 1"), Record::new("order 2")]);

    let cases = [
        ("the first batch", producer, first_epoch, 0, None, 0),
        (
            "a retry of it, which keeps its offset",
            producer,
            first_epoch,
            0,
            None,
            0,
        ),
        (
            "a gap after it",
            producer,
            first_epoch,
            5,
            Some(ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER),
            NO_OFFSET,
        ),
        ("the next batch", producer, first_epoch, 2, None, 2),
        (
            "a new epoch that does not start at 0",
            producer,
            bumped_epoch,
            3,
            Some(ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER),
            NO_OFFSET,
        ),
        ("a new epoch from 0", producer, bumped_epoch, 0, None, 4),
        (
            "the old epoch again",
            producer,
            first_epoch,
            4,
            Some(ErrorCode::INVALID_PRODUCER_EPOCH),
            NO_OFFSET,
        ),
        (
            "a producer that the World never gave an ID",
            unknown_producer,
            first_epoch,
            0,
            Some(ErrorCode::UNKNOWN_PRODUCER_ID),
            NO_OFFSET,
        ),
    ];
    for (case, producer, epoch, first_sequence, expected_error, expected_offset) in cases {
        let produce = ProduceRequest::default().with_acks(ALL_IN_SYNC).with_topic_data(vec![
            TopicProduceData::default()
                .with_name(StrBytes::from_string(orders.to_string()).into())
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(two_orders.encode_idempotent(producer, epoch, first_sequence)?)),
                ]),
        ]);
        let answer = log.produce(
            &mut world,
            Asked {
                node: broker,
                version: PRODUCE_V11,
                at: Instant::ZERO,
            },
            &produce,
        );
        let partition = &answer.responses[0].partition_responses[0];
        assert_eq!(
            (partition.error_code, partition.base_offset),
            (ErrorCode::to_wire(expected_error), expected_offset),
            "{case}"
        );
    }
    // Three batches of two records each are in the log: the retry is not.
    assert_eq!(
        world
            .partition(&orders_0)
            .map(|partition| partition.log().high_watermark()),
        Some(Offset::from(6))
    );
    Ok(())
}

#[test]
fn each_idempotent_producer_gets_the_next_id_and_a_transactional_one_gets_none() {
    let mut world = World::empty(ClusterId::from_bytes([7; 16]));
    let log = ClusterLog::new();

    let idempotent = InitProducerIdRequest::default().with_transactional_id(None);
    let first = log.init_producer_id(&mut world, &idempotent);
    let second = log.init_producer_id(&mut world, &idempotent);
    assert_eq!((first.error_code, first.producer_id.0, first.producer_epoch), (0, 0, 0));
    assert_eq!(
        (second.error_code, second.producer_id.0, second.producer_epoch),
        (0, 1, 0)
    );

    let transactional =
        InitProducerIdRequest::default().with_transactional_id(Some(StrBytes::from_static_str("payments-tx-1").into()));
    let refused = log.init_producer_id(&mut world, &transactional);
    assert_eq!(
        (refused.error_code, refused.producer_id.0),
        (UNSUPPORTED_VERSION, NO_PRODUCER_ID)
    );
    assert_eq!(world.producers().iter().count(), 2);
}
