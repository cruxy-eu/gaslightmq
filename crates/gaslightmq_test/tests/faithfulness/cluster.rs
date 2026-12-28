//! What the broker says about the cluster and its topics, and how it creates, grows and deletes a topic.

use gaslightmq_test::{GaslightMq, world};
use gaslightmq_test_kafka::{KafkaCluster, NewTopic};
use gaslightmq_wire::messages::{
    CreatePartitionsRequest, CreateTopicsRequest, DeleteTopicsRequest, DescribeClusterRequest, DescribeConfigsRequest,
    DescribeTopicPartitionsRequest, FindCoordinatorRequest, MetadataRequest,
};

use crate::both::{Both, Each};
use crate::requests::{
    CreatePartitions, CreateTopics, DeleteTopics, DescribeCluster, DescribeConfigs, DescribeTopicPartitions,
    FindCoordinator, Metadata,
};

/// Kafka's property of a broker that lets a Metadata request create a topic.
const AUTO_CREATE_TOPICS: &str = "auto.create.topics.enable";

/// The topic of the orders, and how many partitions it has.
const ORDERS: &str = "orders";
const ORDERS_PARTITIONS: u32 = 3;

/// The topic of the payments, with one partition.
const PAYMENTS: &str = "payments";

/// A topic that neither cluster has.
const NO_SUCH_TOPIC: &str = "no-such-topic";

/// Text that is no name of a topic: Kafka takes no exclamation mark.
const NOT_A_TOPIC_NAME: &str = "not a topic!";

/// The one broker of each cluster.
const ONLY_BROKER: i32 = 1;

/// More replicas than a cluster of one broker can hold.
const TOO_MANY_REPLICAS: i16 = 3;

/// More partitions than the controller of Kafka creates or adds for one request: it takes 10,000 at most, beside
/// the few that a topic of these tests has.
const TOO_MANY_PARTITIONS_AT_ONCE: i32 = 20_000;

/// The groups of the tests.
const ANALYTICS: &str = "analytics-etl";
const BILLING: &str = "billing";

/// The properties of a topic that the broker acts on, and two that it keeps for whoever asks.
const TOPIC_PROPERTIES: [&str; 5] = [
    "max.message.bytes",
    "min.insync.replicas",
    "message.timestamp.type",
    "cleanup.policy",
    "retention.ms",
];

/// A property of a topic that Kafka does not have.
const NO_SUCH_PROPERTY: &str = "no.such.property";

/// The properties of a broker that the broker of GaslightMQ has.
const BROKER_PROPERTIES: [&str; 13] = [
    "auto.create.topics.enable",
    "num.partitions",
    "default.replication.factor",
    "message.max.bytes",
    "min.insync.replicas",
    "group.initial.rebalance.delay.ms",
    "group.min.session.timeout.ms",
    "group.max.session.timeout.ms",
    "group.consumer.session.timeout.ms",
    "group.consumer.heartbeat.interval.ms",
    "group.consumer.assignment.interval.ms",
    "group.consumer.migration.policy",
    "group.consumer.assignors",
];

/// A broker that neither cluster has.
const NO_SUCH_BROKER: i32 = 9;

/// A page of two partitions.
const PAGE_OF_PARTITIONS: i32 = 2;

#[tokio::test]
async fn metadata_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    kafka
        .topics()
        .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            configs: { auto.create.topics.enable: false },
            topics: [{ name: (ORDERS), partitions: (ORDERS_PARTITIONS) }],
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let orders = both.topic(ORDERS).await?;

    for version in both.versions_of::<MetadataRequest>()? {
        both.ask(version, &Metadata::of_topics(version, &[ORDERS])).await;
        both.ask(version, &Metadata::of_every_topic(version)).await;
        both.ask(version, &Metadata::of_topics(version, &[NO_SUCH_TOPIC])).await;
        both.ask(version, &Metadata::of_topics(version, &[ORDERS, NO_SUCH_TOPIC]))
            .await;
        both.ask(version, &Metadata::of_topics(version, &[NOT_A_TOPIC_NAME]))
            .await;
        if version >= Metadata::ASKS_FOR_NO_TOPIC {
            both.ask(version, &Metadata::of_topics(version, &[])).await;
        }
        if version >= Metadata::ASKS_FOR_OPERATIONS {
            both.ask(version, &Metadata::of_topics_with_operations(version, &[ORDERS]))
                .await;
        }
        if version >= Metadata::NAMES_A_TOPIC_BY_ID {
            both.ask_with(version, &orders, |orders| Metadata::of_topic_by_id(version, orders))
                .await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn a_metadata_request_creates_a_topic_as_it_does_in_kafka() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<MetadataRequest>()? {
        let topic = format!("made-by-v{version}");
        // The first answer comes before the topic is there, and the next one describes it.
        both.ask(version, &Metadata::of_topic_to_create(&topic)).await;
        both.wait_for_topic(&topic, 1).await?;
        both.ask(version, &Metadata::of_topic_to_create(&topic)).await;
    }
    // A name that is no topic name creates nothing.
    let latest = *both.versions_of::<MetadataRequest>()?.end();
    both.ask(latest, &Metadata::of_topic_to_create(NOT_A_TOPIC_NAME)).await;

    both.agree()
}

#[tokio::test]
async fn describe_cluster_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<DescribeClusterRequest>()? {
        both.ask(version, &DescribeCluster::of_brokers()).await;
        both.ask(version, &DescribeCluster::of_brokers_with_operations()).await;
        if version >= DescribeCluster::NAMES_THE_KIND_OF_NODE {
            both.ask(version, &DescribeCluster::of_controllers()).await;
        }
        if version >= DescribeCluster::ASKS_FOR_FENCED_BROKERS {
            both.ask(version, &DescribeCluster::of_brokers_and_fenced_ones()).await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn describe_topic_partitions_is_what_kafka_answers_page_by_page() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    kafka
        .topics()
        .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
        .await?;
    kafka.topics().create(PAYMENTS).await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            configs: { auto.create.topics.enable: false },
            topics: [{ name: (ORDERS), partitions: (ORDERS_PARTITIONS) }, { name: (PAYMENTS) }],
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<DescribeTopicPartitionsRequest>()? {
        both.ask(version, &DescribeTopicPartitions::of_topics(&[ORDERS, PAYMENTS]))
            .await;
        both.ask(version, &DescribeTopicPartitions::of_topics(&[NO_SUCH_TOPIC, ORDERS]))
            .await;
        both.ask(version, &DescribeTopicPartitions::of_topics(&[NOT_A_TOPIC_NAME]))
            .await;
        // Every topic of the cluster, for a request that names none.
        both.ask(version, &DescribeTopicPartitions::of_topics(&[])).await;
        // The first page ends inside the orders, and its cursor says where the next one starts.
        both.ask(
            version,
            &DescribeTopicPartitions::of_a_page(&[ORDERS, PAYMENTS], PAGE_OF_PARTITIONS),
        )
        .await;
        both.ask(
            version,
            &DescribeTopicPartitions::of_the_page_from(&[ORDERS, PAYMENTS], PAGE_OF_PARTITIONS, ORDERS, 2),
        )
        .await;
        // A cursor that points past the topics of the request.
        both.ask(
            version,
            &DescribeTopicPartitions::of_the_page_from(&[ORDERS], PAGE_OF_PARTITIONS, PAYMENTS, 0),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
async fn find_coordinator_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    both.wait_for_coordinator(ANALYTICS).await?;

    for version in both.versions_of::<FindCoordinatorRequest>()? {
        both.ask(version, &FindCoordinator::of_groups(version, &[ANALYTICS]))
            .await;
        if version >= FindCoordinator::OF_SEVERAL_KEYS {
            both.ask(version, &FindCoordinator::of_groups(version, &[ANALYTICS, BILLING]))
                .await;
            both.ask(version, &FindCoordinator::of_groups(version, &[])).await;
        }
        if version >= FindCoordinator::NAMES_THE_KIND {
            both.ask(
                version,
                &FindCoordinator::of_kind(version, ANALYTICS, FindCoordinator::NO_SUCH_KIND),
            )
            .await;
        }
    }

    both.agree()
}

#[tokio::test]
#[ignore = "configs PR: from v5 Kafka lists every property of the created topic"]
async fn create_topics_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    for version in both.versions_of::<CreateTopicsRequest>()? {
        let created = format!("created-by-v{version}");
        let with_defaults = format!("with-defaults-by-v{version}");
        let with_a_property = format!("with-a-property-by-v{version}");
        let placed = format!("placed-by-v{version}");
        let checked = format!("checked-by-v{version}");

        both.ask(version, &CreateTopics::of(vec![CreateTopics::topic(&created, 3, 1)]))
            .await;
        both.wait_for_topic(&created, 3).await?;
        // The topic is there already.
        both.ask(version, &CreateTopics::of(vec![CreateTopics::topic(&created, 3, 1)]))
            .await;
        both.ask(
            version,
            &CreateTopics::of(vec![CreateTopics::topic(&with_defaults, -1, -1)]),
        )
        .await;
        both.ask(
            version,
            &CreateTopics::of(vec![CreateTopics::topic_with_config(
                &with_a_property,
                "retention.ms",
                "60000",
            )]),
        )
        .await;
        both.ask(
            version,
            &CreateTopics::of(vec![CreateTopics::topic_on(&placed, &[&[ONLY_BROKER], &[ONLY_BROKER]])]),
        )
        .await;
        both.wait_for_topic(&placed, 2).await?;
        // Nothing is created for a check, so the same check passes twice.
        both.ask(
            version,
            &CreateTopics::checking(vec![CreateTopics::topic(&checked, 2, 1)]),
        )
        .await;
        both.ask(
            version,
            &CreateTopics::checking(vec![CreateTopics::topic(&checked, 2, 1)]),
        )
        .await;

        both.wait_for_topic(&with_defaults, 1).await?;
        both.wait_for_topic(&with_a_property, 1).await?;
        both.ask(
            latest_metadata,
            &Metadata::of_topics(
                latest_metadata,
                &[&created, &with_defaults, &with_a_property, &placed, &checked],
            ),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
#[ignore = "configs PR: from v5 Kafka lists every property of the created topic"]
async fn create_topics_refuses_what_kafka_refuses_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker().start().await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    for version in both.versions_of::<CreateTopicsRequest>()? {
        // What a cluster refuses, each for a reason of its own.
        let refused = format!("refused-by-v{version}");
        for topic in [
            CreateTopics::topic(NOT_A_TOPIC_NAME, 1, 1),
            CreateTopics::topic(&refused, 0, 1),
            CreateTopics::topic(&refused, 1, 0),
            CreateTopics::topic(&refused, 1, TOO_MANY_REPLICAS),
            CreateTopics::topic(&refused, TOO_MANY_PARTITIONS_AT_ONCE, 1),
            CreateTopics::topic_with_config(&refused, NO_SUCH_PROPERTY, "1"),
            CreateTopics::topic_with_config(&refused, "max.message.bytes", "many"),
            CreateTopics::topic_with_config(&refused, "min.insync.replicas", "0"),
            CreateTopics::topic_with_config(&refused, "message.timestamp.type", "SomeTime"),
            CreateTopics::topic_on(&refused, &[&[NO_SUCH_BROKER]]),
            CreateTopics::topic_on(&refused, &[&[ONLY_BROKER, ONLY_BROKER]]),
            CreateTopics::topic_on(&refused, &[&[]]),
        ] {
            both.ask(version, &CreateTopics::of(vec![topic])).await;
        }
        // One request names a topic that the cluster creates and one that it refuses, and the same topic twice.
        let beside = format!("beside-a-refused-one-by-v{version}");
        both.ask(
            version,
            &CreateTopics::of(vec![
                CreateTopics::topic(&beside, 1, 1),
                CreateTopics::topic(NOT_A_TOPIC_NAME, 1, 1),
            ]),
        )
        .await;
        let twice = format!("twice-by-v{version}");
        both.ask(
            version,
            &CreateTopics::of(vec![
                CreateTopics::topic(&twice, 1, 1),
                CreateTopics::topic(&twice, 1, 1),
            ]),
        )
        .await;

        both.wait_for_topic(&beside, 1).await?;
        both.ask(
            latest_metadata,
            &Metadata::of_topics(latest_metadata, &[&refused, &beside, &twice]),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
async fn delete_topics_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! { configs: { auto.create.topics.enable: false } })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_create = *both.versions_of::<CreateTopicsRequest>()?.end();
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    for version in both.versions_of::<DeleteTopicsRequest>()? {
        let doomed = format!("doomed-by-v{version}");
        let kept = format!("kept-by-v{version}");
        both.hear(
            latest_create,
            &CreateTopics::of(vec![
                CreateTopics::topic(&doomed, 1, 1),
                CreateTopics::topic(&kept, 1, 1),
            ]),
        )
        .await?;
        both.wait_for_topic(&doomed, 1).await?;
        both.wait_for_topic(&kept, 1).await?;

        both.ask(version, &DeleteTopics::named(version, &[&doomed, NO_SUCH_TOPIC]))
            .await;
        both.wait_until_gone(&doomed).await?;
        // The topic is gone, so nothing is left to delete, and nobody finds it.
        both.ask(version, &DeleteTopics::named(version, &[&doomed])).await;
        both.ask(version, &DeleteTopics::named(version, &[NOT_A_TOPIC_NAME]))
            .await;
        both.ask(version, &DeleteTopics::named(version, &[])).await;
        both.ask(
            latest_metadata,
            &Metadata::of_topics(latest_metadata, &[&doomed, &kept]),
        )
        .await;

        if version >= DeleteTopics::NAMES_A_TOPIC_BY_ID {
            let kept_topic = both.topic(&kept).await?;
            both.ask_with(version, &kept_topic, DeleteTopics::by_id).await;
            both.wait_until_gone(&kept).await?;
            // The ID names no topic any more.
            both.ask_with(version, &kept_topic, DeleteTopics::by_id).await;
        }
    }

    both.agree()
}

#[tokio::test]
async fn create_partitions_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! { configs: { auto.create.topics.enable: false } })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_create = *both.versions_of::<CreateTopicsRequest>()?.end();
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    for version in both.versions_of::<CreatePartitionsRequest>()? {
        let grown = format!("grown-by-v{version}");
        both.hear(
            latest_create,
            &CreateTopics::of(vec![CreateTopics::topic(&grown, 1, 1)]),
        )
        .await?;
        both.wait_for_topic(&grown, 1).await?;

        // A check adds nothing.
        both.ask(version, &CreatePartitions::checking(&grown, 3)).await;
        both.ask(version, &CreatePartitions::to(&grown, 3)).await;
        both.wait_for_topic(&grown, 3).await?;
        // A topic grows, and neither stays as it is nor shrinks.
        both.ask(version, &CreatePartitions::to(&grown, 3)).await;
        both.ask(version, &CreatePartitions::to(&grown, 2)).await;
        both.ask(version, &CreatePartitions::to(&grown, 0)).await;
        both.ask(version, &CreatePartitions::to(NO_SUCH_TOPIC, 3)).await;
        // More partitions than one request adds.
        both.ask(version, &CreatePartitions::to(&grown, TOO_MANY_PARTITIONS_AT_ONCE))
            .await;
        // The new partitions go where the request puts them: one list of brokers for each new partition.
        both.ask(version, &CreatePartitions::to_on(&grown, 4, &[&[ONLY_BROKER]]))
            .await;
        both.wait_for_topic(&grown, 4).await?;
        both.ask(version, &CreatePartitions::to_on(&grown, 6, &[&[ONLY_BROKER]]))
            .await;
        both.ask(version, &CreatePartitions::to_on(&grown, 5, &[&[NO_SUCH_BROKER]]))
            .await;
        both.ask(latest_metadata, &Metadata::of_topics(latest_metadata, &[&grown]))
            .await;
    }

    both.agree()
}

#[tokio::test]
#[ignore = "configs PR: Kafka lists every property with its source, its synonyms and its documentation, and has other errors and texts"]
async fn describe_configs_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property(AUTO_CREATE_TOPICS, "false")
        .start()
        .await?;
    kafka
        .topics()
        .create(NewTopic::named(ORDERS).with_partitions(ORDERS_PARTITIONS))
        .await?;
    kafka
        .topics()
        .create(
            NewTopic::named(PAYMENTS)
                .with_config("max.message.bytes", "2048")
                .with_config("message.timestamp.type", "LogAppendTime")
                .with_config("retention.ms", "60000"),
        )
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            // The cluster of the test sets the delay itself, in the properties of its brokers.
            configs: { auto.create.topics.enable: false, group.initial.rebalance.delay.ms: 0 },
            topics: [
                { name: (ORDERS), partitions: (ORDERS_PARTITIONS) },
                {
                    name: (PAYMENTS),
                    configs: {
                        max.message.bytes: 2048,
                        message.timestamp.type: LogAppendTime,
                        retention.ms: 60000,
                    },
                },
            ],
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<DescribeConfigsRequest>()? {
        let mut asked = Vec::new();
        for topic in [ORDERS, PAYMENTS] {
            asked.push(DescribeConfigs::of_topic(topic, &TOPIC_PROPERTIES));
            asked.push(DescribeConfigs::of_topic_in_detail(version, topic, &TOPIC_PROPERTIES));
            asked.push(DescribeConfigs::of_every_property_of_topic(topic));
        }
        asked.push(DescribeConfigs::of_topic(ORDERS, &[NO_SUCH_PROPERTY]));
        asked.push(DescribeConfigs::of_topic(ORDERS, &[]));
        asked.push(DescribeConfigs::of_topic(NO_SUCH_TOPIC, &TOPIC_PROPERTIES));
        asked.push(DescribeConfigs::of_topic(NOT_A_TOPIC_NAME, &TOPIC_PROPERTIES));
        asked.push(DescribeConfigs::of_broker(ONLY_BROKER, &BROKER_PROPERTIES));
        asked.push(DescribeConfigs::of_broker(NO_SUCH_BROKER, &BROKER_PROPERTIES));
        asked.push(DescribeConfigs::of_no_such_resource(ORDERS));
        // A broker lists the properties of a resource in no order: they come by their names here. The properties
        // that one falls back to keep the order that the broker gives them, which is the order it falls back in.
        for request in asked {
            both.ask_in_order(
                version,
                &Each::same(()),
                |()| request.clone(),
                |(), told| {
                    for resource in &mut told.results {
                        resource.configs.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
                    }
                },
            )
            .await;
        }
    }

    both.agree()
}
