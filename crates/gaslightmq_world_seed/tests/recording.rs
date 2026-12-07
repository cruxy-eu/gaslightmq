//! A recording gives a world definition and the records of its topics: what its calls show of the cluster behind
//! them, read through the reader of a storage.
//!
//! Each test writes the calls of a recording into a storage in memory, as a recorder writes them: each with the
//! frame of its request and the truth that the cluster answered with. It then reads the recording as the host
//! does: a seed with the facets of an index of the same calls, and the records as the logs of a World.

use std::num::NonZeroU32;

use anyhow::Context;
use bytes::Bytes;
use futures::executor::block_on;
use gaslightmq_call::prelude::*;
use gaslightmq_clock::Instant;
use gaslightmq_environment::RecordingMode;
use gaslightmq_field::prelude::*;
use gaslightmq_incident::PartitionCount;
use gaslightmq_index::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_recording::prelude::*;
use gaslightmq_recording_conformance::MemoryStorage;
use gaslightmq_selector::EffectiveSelector;
use gaslightmq_virtual_log::{Records, Source};
use gaslightmq_wire::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use gaslightmq_wire::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use gaslightmq_wire::messages::{
    BrokerId as WireBroker, FetchRequest, FetchResponse, HeartbeatRequest, HeartbeatResponse, MetadataRequest,
    MetadataResponse, ProduceRequest, ProduceResponse,
};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Offset as WireOffset, Record, RecordBatch, Request, Response};
use gaslightmq_world::{Brokers, StoredLog, TopicDefinition, TopicRecords, WorldDefinition};
use gaslightmq_world_seed::{RecordedRecords, RecordedRecordsError, WorldSeed};

/// The recording of every test: its environment, and the instant at which it started.
const STAGING_PROXY: &str = "staging-proxy";
const STARTED: &str = "2026-11-21T14:02:11.527Z";

/// The world that a seed of a test writes, and its title.
const STAGING_COPY: &str = "staging-copy";
const STAGING_COPY_TITLE: &str = "Staging, as recorded on 21 November";

/// The brokers of the recorded cluster.
const BROKERS: [u16; 3] = [1, 2, 3];

/// The topic of the orders: six partitions, each with a replica on every broker, and the ID that the cluster gave
/// the topic.
const ORDERS_EU: &str = "orders.eu";
const PARTITIONS_OF_ORDERS_EU: u32 = 6;
const REPLICAS_OF_ORDERS_EU: u32 = 3;
const ID_OF_ORDERS_EU: [u8; 16] = [7; 16];

/// A topic that the cluster knows and no call names, and a topic of the cluster's own, each with one partition
/// and the ID that the cluster gave it.
const PAYMENTS: &str = "payments";
const ID_OF_PAYMENTS: [u8; 16] = [8; 16];
const CONSUMER_OFFSETS: &str = "__consumer_offsets";
const ID_OF_CONSUMER_OFFSETS: [u8; 16] = [9; 16];
const ONE_PARTITION: u32 = 1;

/// A topic that the recording saw no answer to Metadata for: the cluster answered a Produce on its partition 2.
const AUDIT_LOG: &str = "audit.log";
const PARTITION_OF_AUDIT_LOG: u16 = 2;
const PARTITIONS_OF_AUDIT_LOG: u32 = 3;

/// The group of the consumer of the recording.
const ANALYTICS_ETL: &str = "analytics-etl";

/// The partition of the orders that the tests produce to and fetch from.
const ORDERS_EU_3: u16 = 3;

/// Where the cluster put the first batch of a Produce, with its second record, where its log started then, and
/// where the batch ends.
const FIRST_BATCH_AT: u32 = 40;
const SECOND_RECORD_AT: u32 = 41;
const LOG_START: u32 = 10;
const AFTER_THE_FIRST_BATCH: u32 = 42;

/// Where a later batch lies that the recording saw in an answer to a Fetch, with nothing in between, where it
/// ends, and the high watermark that the answer named.
const LATER_BATCH_AT: u32 = 90;
const AFTER_THE_LATER_BATCH: u32 = 91;
const HIGH_WATERMARK: u32 = 120;

/// The version of each API that the clients of a test speak. A Fetch of version 13 names its topics by their IDs
/// alone, and a Produce of version 9 by their names.
const METADATA_VERSION: i16 = 12;
const PRODUCE_VERSION: i16 = 9;
const FETCH_VERSION: i16 = 13;
const HEARTBEAT_VERSION: i16 = 4;

/// The error code with which a cluster refuses a Produce to a partition that it does not lead.
const NOT_LEADER_OR_FOLLOWER: i16 = 6;

/// The connection of the client of a test, and the correlation ID of each of its requests: a test answers every
/// request by itself, so none has to be told from another.
const CONNECTION: u64 = 7;
const CORRELATION: i32 = 1;

/// What a recording of a test is, in the mode that the test names.
fn description(mode: RecordingMode) -> anyhow::Result<Description> {
    Ok(Description {
        environment: STAGING_PROXY.parse()?,
        started: STARTED.parse()?,
        clock: Instant::ZERO,
        mode,
        backend: RecordedBackend::Upstream,
        written_by: env!("CARGO_PKG_VERSION").to_owned(),
        armed: Vec::new(),
        scenario: None,
        journal_after: None,
    })
}

/// A call of the recording as a recorder gets it: its fields, the frame of its request, and the truth that the
/// cluster answered with, when it answered.
struct Recorded {
    fields: Fields,
    request: Request,
    truth: Option<Response>,
}

impl Recorded {
    /// The call with the answer of the cluster to it.
    fn answered(fields: Fields, request: Request, truth: Response) -> Self {
        Self {
            fields,
            request,
            truth: Some(truth),
        }
    }
}

/// Writes `calls` into a recording of `storage` in `mode`, and returns the ID of the recording, with the facets of
/// an index of the same calls under no filter.
async fn record(
    storage: &MemoryStorage,
    mode: RecordingMode,
    calls: Vec<Recorded>,
) -> anyhow::Result<(RecordingId, Facets)> {
    let description = description(mode)?;
    let mut writer = storage.start(description.clone()).await?;
    let mut index = CallIndex::new(IndexConfiguration::new());
    let mut id = CallId::FIRST;
    for recorded in calls {
        let fields = recorded
            .fields
            .with(ConnectionNumber::new(CONNECTION))
            .with(Outcome::Ok);
        let arrived = CallTiming::arrived(Instant::ZERO);
        let call = Call::new(id, fields, Delivered::Nothing, Explanation::none(), arrived)?;
        index.add(&call);
        let mut frames = CallFrames::new(recorded.request.into_frame());
        if let Some(truth) = recorded.truth {
            frames = frames.with_truth(truth.into_frame());
        }
        writer.append(Entry::call(call, frames, mode)?).await?;
        id = id.next();
    }
    writer.commit().await?;
    Ok((description.id(), index.facets(&EffectiveSelector::new())))
}

/// A Metadata call that names `orders.eu`, and the answer of a cluster of three brokers that also tells of a topic
/// that nobody asked for, and of one of its own.
fn metadata() -> anyhow::Result<Recorded> {
    let request = Request::new(METADATA_VERSION, CORRELATION, None, &MetadataRequest::default())?;
    let replicas: Vec<WireBroker> = BROKERS.iter().map(|id| WireBroker(i32::from(*id))).collect();
    let topic = |name: &'static str, id: [u8; 16], partitions: u32, internal: bool| -> anyhow::Result<_> {
        let partitions = (0..partitions).map(|index| {
            MetadataResponsePartition::default()
                .with_partition_index(index.cast_signed())
                .with_replica_nodes(replicas.clone())
        });
        Ok(MetadataResponseTopic::default()
            .with_name(Some(StrBytes::from_static_str(name).into()))
            .with_topic_id(id.to_vec().try_into()?)
            .with_is_internal(internal)
            .with_partitions(partitions.collect()))
    };
    let answer = MetadataResponse::default()
        .with_brokers(
            replicas
                .iter()
                .map(|id| MetadataResponseBroker::default().with_node_id(*id))
                .collect(),
        )
        .with_topics(vec![
            topic(ORDERS_EU, ID_OF_ORDERS_EU, PARTITIONS_OF_ORDERS_EU, false)?,
            topic(PAYMENTS, ID_OF_PAYMENTS, ONE_PARTITION, false)?,
            topic(CONSUMER_OFFSETS, ID_OF_CONSUMER_OFFSETS, ONE_PARTITION, true)?,
        ]);
    let fields = Fields::new()
        .with(ApiKey::METADATA)
        .with_part(PartFields::new(ORDERS_EU.parse::<TopicName>()?));
    let truth = request.response(&answer)?;
    Ok(Recorded::answered(fields, request, truth))
}

/// A Produce of `records` to a partition of a topic that the request names by its name, and the answer of the
/// cluster: the offset that it gave the batch and where its log starts, or the error that it refused with.
fn produce(
    partition: &TopicPartition,
    records: &[Record],
    answer: PartitionProduceResponse,
) -> anyhow::Result<Recorded> {
    let topic = || StrBytes::from_string(partition.topic().as_str().to_owned());
    let index = i32::from(partition.partition());
    let batch = RecordBatch::new(records.to_vec()).encode()?;
    let body = ProduceRequest::default().with_topic_data(vec![
        TopicProduceData::default()
            .with_name(topic().into())
            .with_partition_data(vec![
                PartitionProduceData::default()
                    .with_index(index)
                    .with_records(Some(batch)),
            ]),
    ]);
    let request = Request::new(PRODUCE_VERSION, CORRELATION, None, &body)?;
    let answer = ProduceResponse::default().with_responses(vec![
        TopicProduceResponse::default()
            .with_name(topic().into())
            .with_partition_responses(vec![answer.with_index(index)]),
    ]);
    let fields = Fields::new()
        .with(ApiKey::PRODUCE)
        .with_part(PartFields::new(partition.clone()));
    let truth = request.response(&answer)?;
    Ok(Recorded::answered(fields, request, truth))
}

/// The answer of a cluster that accepted a batch at `base_offset`, while its log started at `log_start`.
fn accepted(base_offset: u32, log_start: u32) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_base_offset(i64::from(base_offset))
        .with_log_start_offset(i64::from(log_start))
}

/// A Fetch of `orders.eu/3` of a version that names the topic by its ID alone, and the answer of the cluster with
/// `batches` as its records, and with its high watermark.
fn fetch(batches: &[Bytes], high_watermark: u32) -> anyhow::Result<Recorded> {
    let request = Request::new(FETCH_VERSION, CORRELATION, None, &FetchRequest::default())?;
    let answer = FetchResponse::default().with_responses(vec![
        FetchableTopicResponse::default()
            .with_topic_id(ID_OF_ORDERS_EU.to_vec().try_into()?)
            .with_partitions(vec![
                PartitionData::default()
                    .with_partition_index(i32::from(ORDERS_EU_3))
                    .with_high_watermark(i64::from(high_watermark))
                    .with_log_start_offset(i64::from(LOG_START))
                    .with_records(Some(Bytes::from(batches.concat()))),
            ]),
    ]);
    let partition = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(ORDERS_EU_3));
    let fields = Fields::new().with(ApiKey::FETCH).with_part(PartFields::new(partition));
    let truth = request.response(&answer)?;
    Ok(Recorded::answered(fields, request, truth))
}

/// A heartbeat of a member of the group `analytics-etl`.
fn heartbeat() -> anyhow::Result<Recorded> {
    let request = Request::new(HEARTBEAT_VERSION, CORRELATION, None, &HeartbeatRequest::default())?;
    let fields = Fields::new()
        .with(ApiKey::HEARTBEAT)
        .with(ANALYTICS_ETL.parse::<GroupId>()?);
    let truth = request.response(&HeartbeatResponse::default())?;
    Ok(Recorded::answered(fields, request, truth))
}

/// The records of a stored log, with the offsets at which its batches hold them.
fn records_of(log: &StoredLog) -> anyhow::Result<Vec<Record>> {
    let mut records = Vec::new();
    for batch in &log.batches {
        for decoded in RecordBatch::decode_all(batch.bytes())? {
            records.extend(decoded.records);
        }
    }
    Ok(records)
}

#[test]
fn a_seed_gets_the_brokers_the_topics_and_the_groups_that_its_recording_shows() -> anyhow::Result<()> {
    let storage = MemoryStorage::new();
    let orders = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(ORDERS_EU_3));
    let audit = TopicPartition::new(AUDIT_LOG.parse()?, PartitionNumber::from(PARTITION_OF_AUDIT_LOG));
    let placed = [Record::new("order o-1 placed")];
    let calls = vec![
        metadata()?,
        produce(&orders, &placed, accepted(FIRST_BATCH_AT, LOG_START))?,
        produce(&audit, &placed, accepted(FIRST_BATCH_AT, LOG_START))?,
        heartbeat()?,
    ];
    let seed = WorldSeed {
        name: STAGING_COPY.parse()?,
        title: Some(STAGING_COPY_TITLE.parse()?),
        records: true,
    };

    let seeded = block_on(async {
        let (recording, facets) = record(&storage, RecordingMode::Full, calls).await?;
        let reader = storage.open(&recording).await?;
        anyhow::Ok(seed.read(&reader, &facets).await?)
    })?;

    // The world starts when the recording started, with the brokers that the answer to Metadata named.
    // It has the topics that a call named and the cluster knew, in the order of their names: `payments` is known
    // and nobody named it, and `__consumer_offsets` is the cluster's own.
    let recording = description(RecordingMode::Full)?.id();
    let from_the_recording = || Records::new(Source::Recording(recording.clone()));
    let as_recorded = WorldDefinition::new(STAGING_COPY.parse()?)
        .with_title(STAGING_COPY_TITLE.parse()?)
        .starting_at(STARTED.parse()?)
        .with_brokers(Brokers::list(BROKERS.map(BrokerId::from))?)
        // No answer to Metadata told of the audit log: it has the partitions that the cluster answered on, and the
        // replication of the cluster.
        .with_topic(
            TopicDefinition::new(AUDIT_LOG.parse()?)
                .with_partitions(PartitionCount::new(PARTITIONS_OF_AUDIT_LOG)?)
                .with_records(from_the_recording()?),
        )
        .with_topic(
            TopicDefinition::new(ORDERS_EU.parse()?)
                .with_partitions(PartitionCount::new(PARTITIONS_OF_ORDERS_EU)?)
                .with_replication(NonZeroU32::new(REPLICAS_OF_ORDERS_EU).context("a topic has a replica")?)
                .with_records(from_the_recording()?),
        )
        .with_group(ANALYTICS_ETL.parse()?);
    assert_eq!(seeded.definition, as_recorded);
    assert!(seeded.records);
    Ok(())
}

#[test]
fn a_seed_of_a_metadata_only_recording_gets_the_structure_alone() -> anyhow::Result<()> {
    let storage = MemoryStorage::new();
    let seed = WorldSeed {
        name: STAGING_COPY.parse()?,
        title: None,
        records: true,
    };

    let (seeded, records) = block_on(async {
        let (recording, facets) = record(&storage, RecordingMode::MetadataOnly, vec![metadata()?]).await?;
        let reader = storage.open(&recording).await?;
        anyhow::Ok((seed.read(&reader, &facets).await?, RecordedRecords::read(&reader).await))
    })?;

    // The seed asked for the records, and the recording holds none: the topic names no source.
    let structure = WorldDefinition::new(STAGING_COPY.parse()?)
        .starting_at(STARTED.parse()?)
        .with_brokers(Brokers::list(BROKERS.map(BrokerId::from))?)
        .with_topic(
            TopicDefinition::new(ORDERS_EU.parse()?)
                .with_partitions(PartitionCount::new(PARTITIONS_OF_ORDERS_EU)?)
                .with_replication(NonZeroU32::new(REPLICAS_OF_ORDERS_EU).context("a topic has a replica")?),
        );
    assert_eq!(seeded.definition, structure);
    assert!(!seeded.records);
    // Nothing starts a topic from such a recording either.
    assert_eq!(
        records,
        Err(RecordedRecordsError::NoRecords {
            recording: description(RecordingMode::MetadataOnly)?.id()
        })
    );
    Ok(())
}

#[test]
fn the_log_of_a_partition_holds_each_batch_once_at_the_offsets_that_the_cluster_gave_it() -> anyhow::Result<()> {
    let storage = MemoryStorage::new();
    let orders = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(ORDERS_EU_3));
    let first = Record::new("order o-1 placed")
        .with_key("o-1")
        .with_header("trace", "t-1");
    let second = Record::new("order o-2 placed").with_key("o-2");
    let later = Record::new("order o-9 placed").with_key("o-9");
    let produced = [first.clone(), second.clone()];
    // The cluster holds the produced batch at the offsets that it gave it, and a consumer reads it back with a
    // later batch, which the recording saw in the answer to a Fetch alone.
    let at = |offset: u32| WireOffset::new(u64::from(offset));
    let as_the_cluster_holds_it = RecordBatch::new(vec![
        first.clone().with_offset(at(FIRST_BATCH_AT)),
        second.clone().with_offset(at(SECOND_RECORD_AT)),
    ])
    .encode()?;
    let later_batch = RecordBatch::new(vec![later.clone().with_offset(at(LATER_BATCH_AT))]).encode()?;
    // A batch that the broker cut off at the size that the client asked for is no batch of the log.
    let cut_off = later_batch.slice(..later_batch.len() - 1);
    let refused = PartitionProduceResponse::default().with_error_code(NOT_LEADER_OR_FOLLOWER);
    let calls = vec![
        metadata()?,
        produce(&orders, &produced, refused)?,
        produce(&orders, &produced, accepted(FIRST_BATCH_AT, LOG_START))?,
        fetch(&[as_the_cluster_holds_it, later_batch, cut_off], HIGH_WATERMARK)?,
    ];

    let records = block_on(async {
        let (recording, _) = record(&storage, RecordingMode::Full, calls).await?;
        let reader = storage.open(&recording).await?;
        anyhow::Ok(RecordedRecords::read(&reader).await?)
    })?;

    // The log starts at the lowest offset that an answer named, and ends at the highest: the high watermark of
    // the Fetch. The Produce that the cluster refused shows nothing, and the batch that both a Produce and a Fetch
    // showed is there once. Between the two batches the log holds nothing, as the recording saw nothing there.
    let log = records
        .log(&orders)
        .context("the recording saw offsets of orders.eu/3")?;
    assert_eq!(
        (log.log_start, log.high_watermark),
        (Offset::from(LOG_START), Offset::from(HIGH_WATERMARK))
    );
    let lie: Vec<(Offset, Option<Offset>)> = log
        .batches
        .iter()
        .map(|batch| (batch.base_offset(), batch.next_offset()))
        .collect();
    assert_eq!(
        lie,
        [
            (Offset::from(FIRST_BATCH_AT), Some(Offset::from(AFTER_THE_FIRST_BATCH))),
            (Offset::from(LATER_BATCH_AT), Some(Offset::from(AFTER_THE_LATER_BATCH))),
        ]
    );
    // A record is what it was: its key, its value and its headers, at the offset that the cluster gave it.
    let without_its_time = |record: Record| (record.offset, record.key, record.value, record.headers);
    let held: Vec<_> = records_of(log)?.into_iter().map(without_its_time).collect();
    let written = [
        first.with_offset(at(FIRST_BATCH_AT)),
        second.with_offset(at(SECOND_RECORD_AT)),
        later.with_offset(at(LATER_BATCH_AT)),
    ];
    assert_eq!(held, written.map(without_its_time));
    assert_eq!(records.topics().collect::<Vec<_>>(), [orders.topic()]);
    Ok(())
}

#[test]
fn a_topic_starts_with_the_logs_of_the_partitions_that_it_has() -> anyhow::Result<()> {
    let storage = MemoryStorage::new();
    let orders = TopicPartition::new(ORDERS_EU.parse()?, PartitionNumber::from(ORDERS_EU_3));
    let placed = [Record::new("order o-1 placed")];
    let calls = vec![
        metadata()?,
        produce(&orders, &placed, accepted(FIRST_BATCH_AT, LOG_START))?,
    ];

    let records = block_on(async {
        let (recording, _) = record(&storage, RecordingMode::Full, calls).await?;
        let reader = storage.open(&recording).await?;
        anyhow::Ok(RecordedRecords::read(&reader).await?)
    })?;

    // A topic of six partitions starts with the log of its partition 3, and its other partitions start empty.
    let TopicRecords::Stored(of_six) = records.of(orders.topic(), PartitionCount::new(PARTITIONS_OF_ORDERS_EU)?) else {
        anyhow::bail!("the records of a recording are stored");
    };
    assert_eq!(of_six.keys().copied().collect::<Vec<_>>(), [orders.partition()]);
    // A topic that its definition gives fewer partitions has no partition 3, and so no log of it.
    assert_eq!(
        records.of(orders.topic(), PartitionCount::ONE),
        TopicRecords::Stored(std::collections::BTreeMap::new())
    );
    // A topic that the recording saw nothing of starts empty too.
    assert_eq!(
        records.of(&PAYMENTS.parse()?, PartitionCount::ONE),
        TopicRecords::Stored(std::collections::BTreeMap::new())
    );
    Ok(())
}
