//! Writing records, reading them, the offsets of a log, and the IDs of producers.

use bytes::Bytes;
use gaslightmq_test::{GaslightMq, world};
use gaslightmq_test_kafka::{KafkaCluster, NewTopic};
use gaslightmq_wire::messages::{
    CreateTopicsRequest, DeleteRecordsRequest, DeleteTopicsRequest, FetchRequest, InitProducerIdRequest,
    ListOffsetsRequest, OffsetForLeaderEpochRequest, ProduceRequest,
};
use gaslightmq_wire::{Compression, Record, RecordBatch};

use crate::both::{Both, Each};
use crate::requests::{
    CreateTopics, DeleteRecords, DeleteTopics, Fetch, InitProducerId, KnownTopic, ListOffsets, OffsetForLeaderEpoch,
    Produce, Producer,
};

/// Kafka's property of a broker that lets a request create a topic.
const AUTO_CREATE_TOPICS: &str = "auto.create.topics.enable";

/// The topic of the orders, and how many partitions it has.
const ORDERS: &str = "orders";
const ORDERS_PARTITIONS: u32 = 3;
/// The partitions of the orders that a test writes to and reads, and one that the topic does not have.
const FIRST_PARTITION: i32 = 0;
const SECOND_PARTITION: i32 = 1;
const THIRD_PARTITION: i32 = 2;
const NO_SUCH_PARTITION: i32 = 9;

/// The topic of the payments, which takes no batch over its `max.message.bytes`.
const PAYMENTS: &str = "payments";
const PAYMENTS_MAX_MESSAGE_BYTES: &str = "256";
/// A value that makes a batch larger than the payments take.
const LARGER_THAN_THE_PAYMENTS_TAKE: [u8; 512] = [b'x'; 512];

/// The ledger, which wants more in-sync replicas than its one replica.
const LEDGER: &str = "ledger";
const LEDGER_MIN_INSYNC_REPLICAS: &str = "2";

/// The audit log, which keeps the time of the append in place of the timestamp of the producer.
const AUDIT: &str = "audit";

/// A topic that both clusters had, and deleted before the test asks about it.
const DELETED: &str = "deleted";

/// A topic that neither cluster ever had.
const NO_SUCH_TOPIC: &str = "no-such-topic";

/// When the orders of a test were placed, paid and shipped, in milliseconds since 1970.
const PLACED_AT: i64 = 1_700_000_000_000;
const PAID_AT: i64 = 1_700_000_060_000;
const SHIPPED_AT: i64 = 1_700_000_120_000;
/// An instant between two of them, and one after the last.
const BEFORE_PAID: i64 = 1_700_000_030_000;
const AFTER_SHIPPED: i64 = 1_700_000_180_000;

/// The leader epoch of a partition that never changed its leader, and one that no partition of a test has reached.
const FIRST_LEADER_EPOCH: i32 = 0;
const LEADER_EPOCH_FROM_THE_FUTURE: i32 = 7;

/// The offsets of the five orders that a test reads from: the start of their log, the middle of its first batch,
/// its end, and one past its end.
const START: i64 = 0;
const INSIDE_THE_FIRST_BATCH: i64 = 1;
const END: i64 = 5;
const PAST_THE_END: i64 = 9;
/// An offset before the start of every log.
const BEFORE_EVERY_LOG: i64 = -7;

/// Fewer bytes than a batch has: a broker hands over the first batch all the same.
const FEWER_BYTES_THAN_A_BATCH: i32 = 1;

/// The sequence number of the first batch of a producer, of the batch after its two records, and one that leaves a
/// gap behind them.
const FIRST_SEQUENCE: i32 = 0;
const SECOND_SEQUENCE: i32 = 2;
const SEQUENCE_AFTER_A_GAP: i32 = 9;

/// The log of an order: what it holds once the test wrote to it, and the batches that the test writes.
struct OrderLog;

impl OrderLog {
    /// The batch of an order that was placed, and paid.
    fn placed_and_paid() -> RecordBatch {
        RecordBatch::new(vec![
            Record::new("placed").with_key("o-1").with_timestamp(PLACED_AT),
            Record::new("paid")
                .with_key("o-1")
                .with_header("source", "web")
                .with_timestamp(PAID_AT),
        ])
    }

    /// The batch of an order that was shipped.
    fn shipped() -> RecordBatch {
        RecordBatch::new(vec![Record::new("shipped").with_key("o-1").with_timestamp(SHIPPED_AT)])
    }

    /// Write five orders to the first partition of the orders of both clusters, in three batches: the log then ends
    /// at [`END`].
    async fn of_five_orders(both: &Both, orders: &Each<KnownTopic>) -> anyhow::Result<()> {
        let produce = *both.versions_of::<ProduceRequest>()?.end();
        for batch in [Self::placed_and_paid(), Self::shipped(), Self::placed_and_paid()] {
            let records = batch.encode()?;
            let written = orders
                .as_ref()
                .map(|orders| Produce::to(orders, &[FIRST_PARTITION], &records, Produce::ALL_IN_SYNC_REPLICAS));
            both.hear_each(produce, written.as_ref()).await?;
        }
        Ok(())
    }
}

/// A batch that an idempotent producer sends: the sequence number of its first record, and the producer that it
/// claims to come from, made of the one that the cluster knows.
struct Sent {
    batch: RecordBatch,
    sequence: i32,
    claimed: fn(Producer) -> Producer,
}

impl Sent {
    /// `batch` at `sequence`, from the producer as the cluster knows it.
    fn by_the_producer(batch: RecordBatch, sequence: i32) -> Self {
        Self {
            batch,
            sequence,
            claimed: |producer| producer,
        }
    }
}

/// The two clusters of a test of the log: a real one, and a World with the same topics.
struct SameTopics;

impl SameTopics {
    /// A real cluster with the topics of the tests, and a broker of GaslightMQ whose World starts with the same ones:
    /// the orders, the payments with their small batches, the ledger that wants a second in-sync replica, and the
    /// audit log that keeps the time of the append.
    async fn start() -> anyhow::Result<(KafkaCluster, GaslightMq)> {
        let kafka = KafkaCluster::plaintext()
            .with_broker_property(AUTO_CREATE_TOPICS, "false")
            .start()
            .await?;
        let topics = kafka.topics();
        topics
            .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
            .await?;
        topics
            .create(NewTopic::named(PAYMENTS).with_config("max.message.bytes", PAYMENTS_MAX_MESSAGE_BYTES))
            .await?;
        topics
            .create(NewTopic::named(LEDGER).with_config("min.insync.replicas", LEDGER_MIN_INSYNC_REPLICAS))
            .await?;
        topics
            .create(NewTopic::named(AUDIT).with_config("message.timestamp.type", "LogAppendTime"))
            .await?;
        let gaslight = GaslightMq::broker()
            .with_world(world! {
                configs: { auto.create.topics.enable: false },
                topics: [
                    { name: (ORDERS), partitions: (ORDERS_PARTITIONS) },
                    { name: (PAYMENTS), configs: { max.message.bytes: (PAYMENTS_MAX_MESSAGE_BYTES) } },
                    { name: (LEDGER), configs: { min.insync.replicas: (LEDGER_MIN_INSYNC_REPLICAS) } },
                    { name: (AUDIT), configs: { message.timestamp.type: LogAppendTime } },
                ],
            })
            .start()
            .await?;
        Ok((kafka, gaslight))
    }

    /// A topic that both clusters created and deleted again, as each of them knew it: its name names no topic any
    /// more, and neither does its ID.
    async fn a_deleted_topic(both: &mut Both) -> anyhow::Result<Each<KnownTopic>> {
        let create = *both.versions_of::<CreateTopicsRequest>()?.end();
        let delete = *both.versions_of::<DeleteTopicsRequest>()?.end();
        both.hear(create, &CreateTopics::of(vec![CreateTopics::topic(DELETED, 1, 1)]))
            .await?;
        both.wait_for_topic(DELETED, 1).await?;
        let deleted = both.topic(DELETED).await?;
        both.hear(delete, &DeleteTopics::named(delete, &[DELETED])).await?;
        both.wait_until_gone(DELETED).await?;
        Ok(deleted)
    }
}

#[tokio::test]
#[ignore = "PR B: Kafka takes acks=all with min.insync.replicas above the replicas, and tells the append time of a LogAppendTime topic"]
async fn produce_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    let payments = both.topic(PAYMENTS).await?;
    let ledger = both.topic(LEDGER).await?;
    let audit = both.topic(AUDIT).await?;
    let deleted = SameTopics::a_deleted_topic(&mut both).await?;
    let two_orders = OrderLog::placed_and_paid().encode()?;
    let compressed = OrderLog::placed_and_paid()
        .with_compression(Compression::Gzip)
        .encode()?;
    let too_large = RecordBatch::new(vec![Record::new(&LARGER_THAN_THE_PAYMENTS_TAKE[..])]).encode()?;

    for version in both.versions_of::<ProduceRequest>()? {
        for acks in [Produce::ALL_IN_SYNC_REPLICAS, Produce::THE_LEADER_ALONE] {
            both.ask_with(version, &orders, |orders| {
                Produce::to(orders, &[FIRST_PARTITION], &two_orders, acks)
            })
            .await;
        }
        both.ask_with(version, &orders, |orders| {
            Produce::to(
                orders,
                &[FIRST_PARTITION, SECOND_PARTITION],
                &compressed,
                Produce::ALL_IN_SYNC_REPLICAS,
            )
        })
        .await;
        // The partition that the topic does not have is refused, and the one beside it is written.
        both.ask_with(version, &orders, |orders| {
            Produce::to(
                orders,
                &[SECOND_PARTITION, NO_SUCH_PARTITION],
                &two_orders,
                Produce::ALL_IN_SYNC_REPLICAS,
            )
        })
        .await;
        both.ask_with(version, &deleted, |deleted| {
            Produce::to(deleted, &[FIRST_PARTITION], &two_orders, Produce::ALL_IN_SYNC_REPLICAS)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            Produce::to(
                orders,
                &[FIRST_PARTITION],
                &Produce::with_a_wrong_checksum(&two_orders),
                Produce::ALL_IN_SYNC_REPLICAS,
            )
        })
        .await;
        // A request with no batch for its partition.
        both.ask_with(version, &orders, |orders| {
            Produce::to(orders, &[FIRST_PARTITION], &Bytes::new(), Produce::ALL_IN_SYNC_REPLICAS)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            Produce::to(orders, &[FIRST_PARTITION], &two_orders, Produce::NO_SUCH_ACKS)
        })
        .await;
        both.ask_with(version, &payments, |payments| {
            Produce::to(payments, &[FIRST_PARTITION], &too_large, Produce::ALL_IN_SYNC_REPLICAS)
        })
        .await;
        // The ledger has one replica and wants two in sync: the leader alone takes the batch, and "all" do not.
        for acks in [Produce::ALL_IN_SYNC_REPLICAS, Produce::THE_LEADER_ALONE] {
            both.ask_with(version, &ledger, |ledger| {
                Produce::to(ledger, &[FIRST_PARTITION], &two_orders, acks)
            })
            .await;
        }
        both.ask_with(version, &audit, |audit| {
            Produce::to(audit, &[FIRST_PARTITION], &two_orders, Produce::ALL_IN_SYNC_REPLICAS)
        })
        .await;
    }

    // What the logs hold after all of it, as a consumer reads it.
    let fetch = *both.versions_of::<FetchRequest>()?.end();
    for topic in [&orders, &payments, &ledger] {
        both.ask_with(fetch, topic, |topic| {
            Fetch::from(topic, &[FIRST_PARTITION, SECOND_PARTITION], START)
        })
        .await;
    }

    both.agree()
}

#[tokio::test]
#[ignore = "PR B: Kafka refuses an older producer epoch with INVALID_PRODUCER_EPOCH, and tells the log start of a duplicate"]
async fn an_idempotent_producer_gets_its_id_and_writes_in_sequence_as_in_kafka() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    let produce = *both.versions_of::<ProduceRequest>()?.end();
    let fetch = *both.versions_of::<FetchRequest>()?.end();
    both.wait_for_producer_ids().await?;
    // The producers of the versions take turns on the partitions of the orders.
    let partitions = [FIRST_PARTITION, SECOND_PARTITION, THIRD_PARTITION].into_iter().cycle();

    for (version, partition) in both.versions_of::<InitProducerIdRequest>()?.zip(partitions) {
        // Two producers get an ID each, and a cluster gives no ID twice.
        both.ask(version, &InitProducerId::of_a_new_producer()).await;
        let producer = both
            .ask(version, &InitProducerId::of_a_new_producer())
            .await
            .both("InitProducerId")?
            .map(|told| Producer {
                id: told.producer_id.0,
                epoch: told.producer_epoch,
            });
        if version >= InitProducerId::NAMES_THE_PRODUCER {
            // A producer without transactions that names the ID it has.
            both.ask_each(version, producer.map(InitProducerId::of).as_ref()).await;
        }

        // What the producer sends, in this order.
        let sent = [
            Sent::by_the_producer(OrderLog::placed_and_paid(), FIRST_SEQUENCE),
            // The same batch again is the retry of a producer: it is written once, and answered as before.
            Sent::by_the_producer(OrderLog::placed_and_paid(), FIRST_SEQUENCE),
            Sent::by_the_producer(OrderLog::shipped(), SEQUENCE_AFTER_A_GAP),
            Sent::by_the_producer(OrderLog::shipped(), SECOND_SEQUENCE),
            // An epoch that the producer left behind, and one that it has not reached.
            Sent {
                batch: OrderLog::shipped(),
                sequence: SECOND_SEQUENCE,
                claimed: Producer::an_epoch_earlier,
            },
            Sent {
                batch: OrderLog::shipped(),
                sequence: FIRST_SEQUENCE,
                claimed: Producer::an_epoch_later,
            },
        ];
        for Sent {
            batch,
            sequence,
            claimed,
        } in sent
        {
            let requests = Each {
                kafka: Produce::to(
                    &orders.kafka,
                    &[partition],
                    &Produce::as_producer(&batch, claimed(producer.kafka), sequence)?,
                    Produce::ALL_IN_SYNC_REPLICAS,
                ),
                gaslight: Produce::to(
                    &orders.gaslight,
                    &[partition],
                    &Produce::as_producer(&batch, claimed(producer.gaslight), sequence)?,
                    Produce::ALL_IN_SYNC_REPLICAS,
                ),
            };
            both.ask_each(produce, requests.as_ref()).await;
        }
    }

    // The logs hold every batch once, with its producer and its sequence numbers.
    both.ask_with(fetch, &orders, |orders| {
        Fetch::from(orders, &[FIRST_PARTITION, SECOND_PARTITION, THIRD_PARTITION], START)
    })
    .await;

    both.agree()
}

#[tokio::test]
async fn fetch_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    let deleted = SameTopics::a_deleted_topic(&mut both).await?;
    OrderLog::of_five_orders(&both, &orders).await?;

    for version in both.versions_of::<FetchRequest>()? {
        for offset in [START, INSIDE_THE_FIRST_BATCH, END, PAST_THE_END, BEFORE_EVERY_LOG] {
            both.ask_with(version, &orders, |orders| {
                Fetch::from(orders, &[FIRST_PARTITION], offset)
            })
            .await;
        }
        // A partition with records, an empty one, and one that the topic does not have.
        both.ask_with(version, &orders, |orders| {
            Fetch::from(orders, &[FIRST_PARTITION, SECOND_PARTITION, NO_SUCH_PARTITION], START)
        })
        .await;
        both.ask_with(version, &deleted, |deleted| {
            Fetch::from(deleted, &[FIRST_PARTITION], START)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            Fetch::at_most(orders, FIRST_PARTITION, START, FEWER_BYTES_THAN_A_BATCH)
        })
        .await;
        both.ask_with(version, &orders, |orders| {
            Fetch::of_committed_records(orders, FIRST_PARTITION, START)
        })
        .await;
        if version >= Fetch::NAMES_THE_LEADER_EPOCH {
            for leader_epoch in [FIRST_LEADER_EPOCH, LEADER_EPOCH_FROM_THE_FUTURE] {
                both.ask_with(version, &orders, |orders| {
                    Fetch::knowing_the_leader_epoch(orders, FIRST_PARTITION, START, leader_epoch)
                })
                .await;
            }
        }
    }

    both.agree()
}

#[tokio::test]
#[ignore = "gmq#162: below v4 the answer does not build, and the connection ends"]
async fn list_offsets_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    OrderLog::of_five_orders(&both, &orders).await?;

    for version in both.versions_of::<ListOffsetsRequest>()? {
        let mut timestamps = vec![
            ListOffsets::EARLIEST,
            ListOffsets::LATEST,
            PLACED_AT,
            BEFORE_PAID,
            SHIPPED_AT,
            AFTER_SHIPPED,
        ];
        if version >= ListOffsets::ASKS_FOR_THE_MAX_TIMESTAMP {
            timestamps.push(ListOffsets::MAX_TIMESTAMP);
        }
        if version >= ListOffsets::ASKS_FOR_THE_EARLIEST_LOCAL {
            timestamps.push(ListOffsets::EARLIEST_LOCAL);
        }
        if version >= ListOffsets::ASKS_FOR_THE_LATEST_TIERED {
            timestamps.push(ListOffsets::LATEST_TIERED);
        }
        if version >= ListOffsets::ASKS_FOR_THE_EARLIEST_PENDING_UPLOAD {
            timestamps.push(ListOffsets::EARLIEST_PENDING_UPLOAD);
        }
        // A timestamp that asks for something that the version does not know yet, and one that asks for nothing that
        // any version knows.
        if version < ListOffsets::ASKS_FOR_THE_MAX_TIMESTAMP {
            timestamps.push(ListOffsets::MAX_TIMESTAMP);
        }
        timestamps.push(ListOffsets::NO_SUCH_SPECIAL_TIMESTAMP);
        for timestamp in timestamps {
            // A partition with records, and an empty one.
            for partition in [FIRST_PARTITION, SECOND_PARTITION] {
                both.ask(version, &ListOffsets::at(ORDERS, partition, timestamp)).await;
            }
        }
        both.ask(
            version,
            &ListOffsets::at(ORDERS, NO_SUCH_PARTITION, ListOffsets::LATEST),
        )
        .await;
        both.ask(
            version,
            &ListOffsets::at(NO_SUCH_TOPIC, FIRST_PARTITION, ListOffsets::LATEST),
        )
        .await;
        if version >= ListOffsets::NAMES_THE_ISOLATION_LEVEL {
            both.ask(
                version,
                &ListOffsets::of_committed_records(ORDERS, FIRST_PARTITION, ListOffsets::LATEST),
            )
            .await;
        }
        if version >= ListOffsets::NAMES_THE_LEADER_EPOCH {
            for leader_epoch in [FIRST_LEADER_EPOCH, LEADER_EPOCH_FROM_THE_FUTURE] {
                both.ask(
                    version,
                    &ListOffsets::knowing_the_leader_epoch(ORDERS, FIRST_PARTITION, ListOffsets::LATEST, leader_epoch),
                )
                .await;
            }
        }
    }

    both.agree()
}

#[tokio::test]
async fn offset_for_leader_epoch_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    OrderLog::of_five_orders(&both, &orders).await?;

    for version in both.versions_of::<OffsetForLeaderEpochRequest>()? {
        for leader_epoch in [FIRST_LEADER_EPOCH, LEADER_EPOCH_FROM_THE_FUTURE] {
            // A partition with records, an empty one, and one that the topic does not have.
            for partition in [FIRST_PARTITION, SECOND_PARTITION, NO_SUCH_PARTITION] {
                both.ask(version, &OffsetForLeaderEpoch::of(ORDERS, partition, leader_epoch))
                    .await;
            }
            both.ask(
                version,
                &OffsetForLeaderEpoch::knowing_the_leader_epoch(
                    ORDERS,
                    FIRST_PARTITION,
                    FIRST_LEADER_EPOCH,
                    leader_epoch,
                ),
            )
            .await;
        }
        both.ask(
            version,
            &OffsetForLeaderEpoch::of(NO_SUCH_TOPIC, FIRST_PARTITION, FIRST_LEADER_EPOCH),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
async fn delete_records_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let (kafka, gaslight) = SameTopics::start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;
    OrderLog::of_five_orders(&both, &orders).await?;
    let fetch = *both.versions_of::<FetchRequest>()?.end();
    let list_offsets = *both.versions_of::<ListOffsetsRequest>()?.end();

    // Each version deletes a little more of the same log: the start of a log only moves forward.
    for (version, before) in both
        .versions_of::<DeleteRecordsRequest>()?
        .zip(INSIDE_THE_FIRST_BATCH..)
    {
        both.ask(version, &DeleteRecords::before(ORDERS, FIRST_PARTITION, before))
            .await;
        // The same offset again, and one before the start of the log, delete nothing more.
        both.ask(version, &DeleteRecords::before(ORDERS, FIRST_PARTITION, before))
            .await;
        both.ask(version, &DeleteRecords::before(ORDERS, FIRST_PARTITION, START))
            .await;
        both.ask(version, &DeleteRecords::before(ORDERS, FIRST_PARTITION, PAST_THE_END))
            .await;
        both.ask(
            version,
            &DeleteRecords::before(ORDERS, FIRST_PARTITION, BEFORE_EVERY_LOG),
        )
        .await;
        both.ask(version, &DeleteRecords::before(ORDERS, NO_SUCH_PARTITION, before))
            .await;
        both.ask(version, &DeleteRecords::before(NO_SUCH_TOPIC, FIRST_PARTITION, before))
            .await;
        // What a consumer sees of the log now: where it starts, what is before that, and what is left.
        both.ask(
            list_offsets,
            &ListOffsets::at(ORDERS, FIRST_PARTITION, ListOffsets::EARLIEST),
        )
        .await;
        for offset in [START, before] {
            both.ask_with(fetch, &orders, |orders| Fetch::from(orders, &[FIRST_PARTITION], offset))
                .await;
        }
    }
    // Everything up to the high watermark, of a log with records and of an empty one.
    let latest = *both.versions_of::<DeleteRecordsRequest>()?.end();
    for partition in [FIRST_PARTITION, SECOND_PARTITION] {
        both.ask(
            latest,
            &DeleteRecords::before(ORDERS, partition, DeleteRecords::UP_TO_THE_HIGH_WATERMARK),
        )
        .await;
        both.ask(list_offsets, &ListOffsets::at(ORDERS, partition, ListOffsets::EARLIEST))
            .await;
    }

    both.agree()
}
