//! What the broker routes to the log: a Produce, a Fetch at once, and a Fetch that waits for records or for the end
//! of its wait, on the virtual clock.

use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use bytes::Bytes;
use gaslightmq_backend::prelude::*;
use gaslightmq_broker::prelude::*;
use gaslightmq_call::CallId;
use gaslightmq_clock::{Clock, Instant, UtcInstant};
use gaslightmq_field::prelude::*;
use gaslightmq_incident::prelude::*;
use gaslightmq_kernel::prelude::*;
use gaslightmq_virtual_log::{
    BatchSize, Lists, Rate, RecordValues, Seed, Template, VirtualRecords, VirtualTopic, WorldTopic,
};
use gaslightmq_wire::messages::fetch_request::{FetchPartition, FetchTopic};
use gaslightmq_wire::messages::produce_request::{PartitionProduceData, TopicProduceData};
use gaslightmq_wire::messages::{self, FetchRequest, FetchResponse, ProduceRequest, ProduceResponse};
use gaslightmq_wire::protocol::StrBytes;
use gaslightmq_wire::{Record, RecordBatch, Request, Response};
use gaslightmq_world::{TopicRecords, TopicStart, World, WorldStart};

const CLUSTER: ClusterId = ClusterId::from_bytes([7; 16]);
const PRODUCER: ConnectionNumber = ConnectionNumber::new(1);
const CONSUMER: ConnectionNumber = ConnectionNumber::new(2);
const PRODUCE_V11: i16 = 11;
const FETCH_V12: i16 = 12;
/// The last version of Fetch that only the leader of a partition answers.
const FETCH_V10: i16 = 10;
/// The first version of Fetch whose answer names a new leader with the endpoint of its listener.
const FETCH_V16: i16 = 16;
/// How long a Fetch of the consumer waits for its minimum of bytes: its `fetch.max.wait.ms`.
const FETCH_MAX_WAIT: Duration = Duration::from_millis(500);
/// The correlation ID of the first request of the producer, and of the consumer.
const FIRST_PRODUCE: i32 = 1;
const FIRST_FETCH: i32 = 1;

/// The response that `call` got in `outputs`.
fn response_of(outputs: &Outputs, call: CallId) -> anyhow::Result<Response> {
    for output in outputs {
        if let Output::Answer { call: answered, answer } = output
            && *answered == call
        {
            let BackendAnswer::Truth(truth) = answer else {
                anyhow::bail!("call {call} got no response: {answer:?}");
            };
            return Ok(truth.response().clone());
        }
    }
    anyhow::bail!("call {call} got no answer: {outputs:?}")
}

/// A Fetch of orders/0 from `offset`, waiting up to its maximum wait for one byte.
fn fetch_orders(offset: i64) -> FetchRequest {
    FetchRequest::default()
        .with_max_wait_ms(i32::try_from(FETCH_MAX_WAIT.as_millis()).unwrap_or(i32::MAX))
        .with_min_bytes(1)
        .with_max_bytes(1 << 20)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(messages::TopicName(StrBytes::from_static_str("orders")))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(offset)
                        .with_partition_max_bytes(1 << 20),
                ]),
        ])
}

/// A Produce of one record to orders/0, for every in-sync replica.
fn produce_order(value: &'static str) -> anyhow::Result<ProduceRequest> {
    let records = RecordBatch::new(vec![Record::new(value)]).encode()?;
    Ok(ProduceRequest::default().with_acks(-1).with_topic_data(vec![
        TopicProduceData::default()
            .with_name(messages::TopicName(StrBytes::from_static_str("orders")))
            .with_partition_data(vec![
                PartitionProduceData::default()
                    .with_index(0)
                    .with_records(Some(records)),
            ]),
    ]))
}

/// The values of the records of the first partition of a Fetch response.
fn values(fetched: &FetchResponse) -> anyhow::Result<Vec<Option<Bytes>>> {
    let records = fetched.responses[0].partitions[0].records.clone().unwrap_or_default();
    Ok(RecordBatch::decode_all(&records)?
        .into_iter()
        .flat_map(|batch| batch.records)
        .map(|record| record.value)
        .collect())
}

/// A broker of three nodes with the topic orders, of one partition on every node, and the endpoint of the node that
/// leads it.
fn orders_on_three_nodes() -> anyhow::Result<(Broker, Endpoint)> {
    let orders = TopicName::new("orders")?;
    let start = WorldStart::new(CLUSTER)
        .with_nodes([1, 2, 3].map(BrokerId::from))
        .with_topic(
            TopicStart::new(orders.clone(), TopicId::new([1; 16])?)
                .with_replication(NonZeroU32::new(3).unwrap_or(NonZeroU32::MIN)),
        );
    let mut broker = Broker::start(World::new(start)?, BrokerConfiguration::default());
    for (node, port) in [(1, 9093), (2, 9094), (3, 9095)] {
        broker.listens(
            Endpoint::Broker(BrokerId::from(node)),
            BrokerAddress::new("proxy.local", port)?,
        )?;
    }
    let leader = broker
        .world()
        .partition(&orders.partition(PartitionNumber::from(0)))
        .and_then(gaslightmq_world::Partition::leader)
        .ok_or_else(|| anyhow::anyhow!("orders/0 has a leader"))?;
    Ok((broker, Endpoint::Broker(leader)))
}

#[test]
fn a_consumer_fetches_what_a_producer_appended() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;

    let produce = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        produce,
        PRODUCER,
        leader,
        Request::new(PRODUCE_V11, FIRST_PRODUCE, Some("producer"), &produce_order("order 1")?)?,
    )));
    let produced: ProduceResponse = response_of(&outputs, produce)?.body()?;
    assert_eq!(produced.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(produced.responses[0].partition_responses[0].base_offset, 0);
    assert_eq!(
        outputs.len(),
        1,
        "an append is no change that others must hear: {outputs:?}"
    );

    let fetch = produce.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        leader,
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    let fetched: FetchResponse = response_of(&outputs, fetch)?.body()?;
    assert_eq!(values(&fetched)?, [Some(Bytes::from("order 1"))]);
    assert_eq!(fetched.responses[0].partitions[0].high_watermark, 1);
    Ok(())
}

#[test]
fn a_fetch_that_waits_is_answered_by_a_later_produce() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;

    // The consumer is at the end of orders/0, and waits.
    let fetch = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        leader,
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    assert!(outputs.is_empty(), "the Fetch waits: {outputs:?}");
    assert_eq!(broker.waits_until(), Some(Instant::ZERO + FETCH_MAX_WAIT));

    // A tenth of a second later, a producer appends, and the Fetch gets the record in the same step.
    let a_tenth = Duration::from_millis(100);
    assert!(broker.step(a_tenth).is_empty());
    let produce = fetch.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        produce,
        PRODUCER,
        leader,
        Request::new(PRODUCE_V11, FIRST_PRODUCE, Some("producer"), &produce_order("order 1")?)?,
    )));
    let [Output::Answer { call: first, .. }, Output::Answer { call: second, .. }] = outputs.as_slice() else {
        anyhow::bail!("the answers of the Produce and of the Fetch: {outputs:?}");
    };
    assert_eq!(
        (*first, *second),
        (produce, fetch),
        "the Produce first, then the Fetch it woke"
    );
    let fetched: FetchResponse = response_of(&outputs, fetch)?.body()?;
    assert_eq!(values(&fetched)?, [Some(Bytes::from("order 1"))]);
    assert_eq!(broker.waits_until(), None, "nothing waits any more");
    Ok(())
}

#[test]
fn a_fetch_that_finds_nothing_is_answered_when_its_wait_ends() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;

    let fetch = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        leader,
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    assert!(outputs.is_empty(), "the Fetch waits: {outputs:?}");

    // Just before its wait ends, nothing comes. At its end, the Fetch gets an empty answer, with no real wait.
    let just_before = FETCH_MAX_WAIT.saturating_sub(Duration::from_millis(1));
    assert!(broker.step(just_before).is_empty());
    let long_after = Duration::from_secs(10);
    let outputs = broker.step(long_after);
    let fetched: FetchResponse = response_of(&outputs, fetch)?.body()?;
    assert_eq!(values(&fetched)?, []);
    assert_eq!(fetched.responses[0].partitions[0].high_watermark, 0);
    assert_eq!(broker.clock().now(), Instant::ZERO + just_before + long_after);
    Ok(())
}

#[test]
fn a_dropped_fetch_waits_for_nothing() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;

    let fetch = CallId::FIRST;
    broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        leader,
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    assert!(broker.handle(Input::CallDropped { call: fetch }).is_empty());
    assert_eq!(broker.waits_until(), None);

    // A record appended later answers only the Produce.
    let produce = fetch.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        produce,
        PRODUCER,
        leader,
        Request::new(PRODUCE_V11, FIRST_PRODUCE, Some("producer"), &produce_order("order 1")?)?,
    )));
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    response_of(&outputs, produce)?;
    Ok(())
}

#[test]
fn a_replica_in_sync_serves_the_fetch_of_a_consumer_from_the_version_in_which_kafka_lets_it() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;
    let Endpoint::Broker(leading) = leader else {
        anyhow::bail!("the leader is a node");
    };
    let follower = [1, 2, 3]
        .map(BrokerId::from)
        .into_iter()
        .find(|node| *node != leading)
        .map(Endpoint::Broker)
        .ok_or_else(|| anyhow::anyhow!("the cluster has a node that does not lead orders/0"))?;
    let produce = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        produce,
        PRODUCER,
        leader,
        Request::new(PRODUCE_V11, FIRST_PRODUCE, Some("producer"), &produce_order("order 1")?)?,
    )));
    response_of(&outputs, produce)?;

    // From Fetch v11 a broker of Kafka reads its own copy of the log for a consumer, leader or not.
    let from_v12 = produce.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        from_v12,
        CONSUMER,
        follower,
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    let served: FetchResponse = response_of(&outputs, from_v12)?.body()?;
    // Before it, only the leader answers.
    let before_v11 = from_v12.next();
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        before_v11,
        CONSUMER,
        follower,
        Request::new(FETCH_V10, FIRST_FETCH, Some("consumer"), &fetch_orders(0))?,
    )));
    let refused: FetchResponse = response_of(&outputs, before_v11)?.body()?;

    assert_eq!(served.responses[0].partitions[0].error_code, 0);
    assert_eq!(values(&served)?, [Some(Bytes::from("order 1"))]);
    assert_eq!(served.responses[0].partitions[0].high_watermark, 1);
    assert_eq!(
        served.responses[0].partitions[0].preferred_read_replica.0, -1,
        "no replica selector names another replica"
    );
    assert_eq!(
        refused.responses[0].partitions[0].error_code,
        ErrorCode::NOT_LEADER_OR_FOLLOWER.value()
    );
    Ok(())
}

#[test]
fn a_fetch_that_waits_on_a_node_that_goes_down_names_the_new_leader_at_its_listener() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;
    let Endpoint::Broker(down) = leader else {
        anyhow::bail!("the leader is a node");
    };

    // A consumer of Fetch v16 names the topic by its ID, and learns a new leader with its endpoint.
    let mut by_id = fetch_orders(0);
    by_id.topics[0].topic_id = [1; 16].to_vec().try_into()?;
    let fetch = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        leader,
        Request::new(FETCH_V16, FIRST_FETCH, Some("consumer"), &by_id)?,
    )));
    assert!(outputs.is_empty(), "the Fetch waits: {outputs:?}");

    let (_, outputs) = broker.apply(Incident::BrokerGoesDown {
        broker: down,
        failover: true,
    })?;
    let fetched: FetchResponse = response_of(&outputs, fetch)?.body()?;
    let partition = &fetched.responses[0].partitions[0];
    assert_eq!(partition.error_code, ErrorCode::NOT_LEADER_OR_FOLLOWER.value());
    let new_leader = broker
        .world()
        .partition(&TopicName::new("orders")?.partition(PartitionNumber::from(0)))
        .and_then(gaslightmq_world::Partition::leader)
        .ok_or_else(|| anyhow::anyhow!("orders/0 has a new leader"))?;
    assert_ne!(new_leader, down);
    assert_eq!(
        partition.current_leader.leader_id.0,
        BrokerId::to_wire(Some(new_leader))
    );
    let address = broker
        .address(Endpoint::Broker(new_leader))
        .ok_or_else(|| anyhow::anyhow!("the new leader listens"))?;
    let [endpoint] = fetched.node_endpoints.as_slice() else {
        anyhow::bail!("the endpoint of the new leader: {fetched:?}");
    };
    assert_eq!(
        (endpoint.node_id.0, endpoint.host.as_str(), endpoint.port),
        (
            BrokerId::to_wire(Some(new_leader)),
            address.host(),
            i32::from(address.port())
        )
    );
    assert_eq!(broker.waits_until(), None);
    Ok(())
}

#[test]
fn a_fetch_at_the_end_of_arriving_records_wakes_at_the_tick_at_which_they_are_there() -> anyhow::Result<()> {
    let start = UtcInstant::new(1_767_225_600_000)?;
    let clicks = TopicName::new("clicks")?;
    let world = World::new(WorldStart::new(CLUSTER).starting_at(start).with_topic(
        TopicStart::new(clicks.clone(), TopicId::new([2; 16])?).with_records(TopicRecords::Virtual { existing: 0 }),
    ))?;
    let fifty_a_second = Rate::per_second(NonZeroU64::new(50).ok_or_else(|| anyhow::anyhow!("fifty"))?);
    let arriving = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start,
            topic: clicks,
            partitions: NonZeroU32::MIN,
        },
        &VirtualRecords::new(0, Some(fifty_a_second))?,
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(Template::from_json(r#"{"id": "click-{{seq}}"}"#)?),
            schema: None,
        },
        &Lists::default(),
    )?;
    let mut broker = Broker::start(world, BrokerConfiguration::default()).with_virtual_topic(arriving);

    // A click arrives every 20 milliseconds, and the clicks of each tenth of a second are there at the next tick.
    let mut fetch_clicks = fetch_orders(0);
    fetch_clicks.topics[0].topic = messages::TopicName(StrBytes::from_static_str("clicks"));
    let fetch = CallId::FIRST;
    let outputs = broker.handle(Input::Request(BackendRequest::new(
        fetch,
        CONSUMER,
        Endpoint::Broker(BrokerId::from(1)),
        Request::new(FETCH_V12, FIRST_FETCH, Some("consumer"), &fetch_clicks)?,
    )));
    assert!(outputs.is_empty(), "nothing arrived yet: {outputs:?}");
    let first_tick = Instant::ZERO + Duration::from_millis(100);
    assert_eq!(broker.waits_until(), Some(first_tick));

    let outputs = broker.advance_to(first_tick);
    let fetched: FetchResponse = response_of(&outputs, fetch)?.body()?;
    assert_eq!(fetched.responses[0].partitions[0].high_watermark, 5);
    assert_eq!(
        values(&fetched)?,
        (0..5)
            .map(|seq| Some(Bytes::from(format!(r#"{{"id":"click-{seq}"}}"#))))
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[test]
fn whoever_shows_the_world_reads_the_records_of_a_partition_without_a_call() -> anyhow::Result<()> {
    let (mut broker, leader) = orders_on_three_nodes()?;
    let orders_0 = TopicName::new("orders")?.partition(PartitionNumber::from(0));
    let mut call = CallId::FIRST;
    for (order, correlation) in [("order 1", 1), ("order 2", 2), ("order 3", 3)] {
        broker.handle(Input::Request(BackendRequest::new(
            call,
            PRODUCER,
            leader,
            Request::new(PRODUCE_V11, correlation, Some("producer"), &produce_order(order)?)?,
        )));
        call = call.next();
    }
    // No node leads orders/0 any more, so no client reads it. Its log is still there.
    for node in [1, 2, 3] {
        broker.apply(Incident::BrokerGoesDown {
            broker: BrokerId::from(node),
            failover: false,
        })?;
    }

    let read = |broker: &mut Broker, offset: u32, count: usize| {
        broker.records(&orders_0, Offset::from(offset), count).map(|records| {
            records
                .into_iter()
                .map(|found| {
                    (
                        found.record.offset.map(|offset| offset.value()),
                        found.record.value,
                        found.made_up,
                    )
                })
                .collect::<Vec<_>>()
        })
    };
    let held = |offset: u64, order: &'static str| (Some(offset), Some(Bytes::from(order)), false);
    assert_eq!(
        read(&mut broker, 0, 10),
        Some(vec![held(0, "order 1"), held(1, "order 2"), held(2, "order 3")])
    );
    // A read takes as many records as it is asked for, from the offset on.
    assert_eq!(read(&mut broker, 1, 1), Some(vec![held(1, "order 2")]));
    // The end of the log holds no record, and neither does an offset beyond it.
    assert_eq!(read(&mut broker, 3, 10), Some(vec![]));
    assert_eq!(read(&mut broker, 9, 10), Some(vec![]));
    // A partition that the World does not have has no log.
    let orders_9 = TopicName::new("orders")?.partition(PartitionNumber::from(9));
    assert_eq!(broker.records(&orders_9, Offset::from(0), 10), None);
    Ok(())
}

#[test]
fn the_world_at_the_instant_of_the_clock_holds_the_virtual_records_that_arrived_by_then() -> anyhow::Result<()> {
    let start = UtcInstant::new(1_767_225_600_000)?;
    let clicks = TopicName::new("clicks")?;
    let clicks_0 = clicks.partition(PartitionNumber::from(0));
    let world = World::new(WorldStart::new(CLUSTER).starting_at(start).with_topic(
        TopicStart::new(clicks.clone(), TopicId::new([2; 16])?).with_records(TopicRecords::Virtual { existing: 0 }),
    ))?;
    let fifty_a_second = Rate::per_second(NonZeroU64::new(50).ok_or_else(|| anyhow::anyhow!("fifty"))?);
    let arriving = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start,
            topic: clicks,
            partitions: NonZeroU32::MIN,
        },
        &VirtualRecords::new(0, Some(fifty_a_second))?,
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(Template::from_json(r#"{"id": "click-{{seq}}"}"#)?),
            schema: None,
        },
        &Lists::default(),
    )?;
    let mut broker = Broker::start(world, BrokerConfiguration::default()).with_virtual_topic(arriving);
    let end = |world: &World| world.partition(&clicks_0).map(|found| found.log().high_watermark());

    // A click arrives every 20 milliseconds, and the clicks of each tenth of a second are there at the next tick.
    // No client asked since, so the World is as the last call left it: without them.
    let outputs = broker.advance_to(Instant::ZERO + Duration::from_millis(100));
    assert!(outputs.is_empty(), "{outputs:?}");
    assert_eq!(end(broker.world()), Some(Offset::from(0)));

    assert_eq!(end(broker.world_now()), Some(Offset::from(5)));
    // The broker made the clicks up, and a read says so.
    let read: Vec<(Option<Bytes>, bool)> = broker
        .records(&clicks_0, Offset::from(3), 10)
        .ok_or_else(|| anyhow::anyhow!("the World has clicks/0"))?
        .into_iter()
        .map(|found| (found.record.value, found.made_up))
        .collect();
    assert_eq!(
        read,
        [
            (Some(Bytes::from(r#"{"id":"click-3"}"#)), true),
            (Some(Bytes::from(r#"{"id":"click-4"}"#)), true),
        ]
    );
    Ok(())
}
