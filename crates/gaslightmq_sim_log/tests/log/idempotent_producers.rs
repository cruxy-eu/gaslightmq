//! Idempotent producers: their IDs, and the sequence numbers that tell a retry from a new batch and a gap from both.

use gaslightmq_clock::Instant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_sim_log::{Asked, ClusterLog};
use gaslightmq_wire::messages::InitProducerIdRequest;
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{ProducerSequence, Record, RecordBatch};
use gaslightmq_world::{TopicStart, World, WorldStart};

use crate::support::PartitionRequests;

const PRODUCE_V11: i16 = 11;
const UNSUPPORTED_VERSION: i16 = ErrorCode::UNSUPPORTED_VERSION.value();
const NO_PRODUCER_ID: i64 = -1;
const NO_OFFSET: i64 = -1;
/// What an answer writes where it tells no time of an append, and what a batch writes for an epoch that is none.
const NO_TIMESTAMP: i64 = -1;
const NO_PRODUCER_EPOCH: i16 = -1;
/// When the orders of a test were placed and paid, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;
const PAID_AT: i64 = 1_700_000_060_000;

#[test]
fn sequence_numbers_tell_a_retry_from_a_new_batch_and_from_a_gap() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    let idempotent = InitProducerIdRequest::default().with_transactional_id(None);
    let producer_id = log.init_producer_id(&mut world, &idempotent).producer_id.0;
    let (first_epoch, bumped_epoch) = (0, 1);
    let two_orders = RecordBatch::new(vec![
        Record::new("order 1").with_timestamp(PLACED_AT),
        Record::new("order 2").with_timestamp(PAID_AT),
    ]);

    // Each case: the epoch and the first sequence number of the batch, and the error, the base offset and the time
    // of the append that the answer tells.
    let cases = [
        ("the first batch", first_epoch, 0, None, 0, NO_TIMESTAMP),
        // Kafka answers a retry with the highest timestamp of the batch that the log has.
        (
            "a retry of it, which keeps its offset",
            first_epoch,
            0,
            None,
            0,
            PAID_AT,
        ),
        (
            "a gap after it",
            first_epoch,
            5,
            Some(ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER),
            NO_OFFSET,
            NO_TIMESTAMP,
        ),
        ("the next batch", first_epoch, 2, None, 2, NO_TIMESTAMP),
        (
            "a new epoch that does not start at 0",
            bumped_epoch,
            3,
            Some(ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER),
            NO_OFFSET,
            NO_TIMESTAMP,
        ),
        ("a new epoch from 0", bumped_epoch, 0, None, 4, NO_TIMESTAMP),
        (
            "the old epoch again",
            first_epoch,
            4,
            Some(ErrorCode::INVALID_PRODUCER_EPOCH),
            NO_OFFSET,
            NO_TIMESTAMP,
        ),
        (
            "an epoch that no producer has",
            NO_PRODUCER_EPOCH,
            2,
            Some(ErrorCode::INVALID_PRODUCER_EPOCH),
            NO_OFFSET,
            NO_TIMESTAMP,
        ),
    ];
    for (case, producer_epoch, base_sequence, expected_error, expected_offset, expected_time) in cases {
        let sequence = ProducerSequence {
            producer_id,
            producer_epoch,
            base_sequence,
        };
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        let answer = log.produce(
            &mut world,
            asked,
            &orders_0.produce(two_orders.encode_idempotent(sequence)?),
        );
        let partition = &answer.responses[0].partition_responses[0];
        assert_eq!(
            (
                partition.error_code,
                partition.base_offset,
                partition.log_append_time_ms
            ),
            (ErrorCode::to_wire(expected_error), expected_offset, expected_time),
            "{case}"
        );
        // Kafka tells where the log starts beside every refusal of a batch that reached the log.
        assert_eq!(partition.log_start_offset, 0, "{case}");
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
fn a_producer_id_that_the_cluster_never_gave_out_writes_from_any_sequence_number_as_in_kafka() -> anyhow::Result<()> {
    let orders: TopicName = "orders".parse()?;
    let orders_0 = orders.partition(PartitionNumber::from(0));
    let broker = BrokerId::from(1);
    let mut world = World::new(
        WorldStart::new(ClusterId::from_bytes([7; 16])).with_topic(TopicStart::new(orders, TopicId::new([1; 16])?)),
    )?;
    let log = ClusterLog::new();
    // The World gives out 0 first: a producer writes with it before anyone asked for an ID.
    let never_given_out = 0;
    let two_orders = RecordBatch::new(vec![Record::new("order 1"), Record::new("order 2")]);

    let mut answers = Vec::new();
    for base_sequence in [17, 17, 19, 22] {
        let sequence = ProducerSequence {
            producer_id: never_given_out,
            producer_epoch: 0,
            base_sequence,
        };
        let asked = Asked {
            node: broker,
            version: PRODUCE_V11,
            at: Instant::ZERO,
        };
        let answer = log.produce(
            &mut world,
            asked,
            &orders_0.produce(two_orders.encode_idempotent(sequence)?),
        );
        let partition = &answer.responses[0].partition_responses[0];
        answers.push((partition.error_code, partition.base_offset));
    }
    // The first batch starts the producer on the partition, and the rest follow its sequence numbers.
    let out_of_order = ErrorCode::OUT_OF_ORDER_SEQUENCE_NUMBER.value();
    assert_eq!(answers, [(0, 0), (0, 0), (0, 2), (out_of_order, NO_OFFSET)]);

    // The World gives out the IDs after the one that is taken.
    let idempotent = InitProducerIdRequest::default().with_transactional_id(None);
    let given: Vec<i64> = (0..2)
        .map(|_| log.init_producer_id(&mut world, &idempotent).producer_id.0)
        .collect();
    assert_eq!(given, [1, 2]);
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
