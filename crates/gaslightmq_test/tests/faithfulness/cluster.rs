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

/// A property of a topic that Kafka does not have, and another one. Kafka keeps the properties of a request in a
/// hash map, and so meets the other one first.
const NO_SUCH_PROPERTY: &str = "no.such.property";
const ANOTHER_UNKNOWN_PROPERTY: &str = "another.unknown.property";

/// A topic that sets properties as a person writes them, and not as Kafka writes them back.
const AUDIT: &str = "audit";

/// Properties of a topic written otherwise than Kafka writes them back: a boolean in capitals, a number with zeros
/// before it, a number in Arabic-Indic digits, a number with a sign in full-width digits, a ratio without its
/// fraction, a list with spaces, a list that names a word twice, replicas with a space between them, and the
/// property that Kafka keeps to itself.
const WRITTEN_OTHERWISE: [(&str, Option<&str>); 9] = [
    ("preallocate", Some("TRUE")),
    ("segment.index.bytes", Some("0010485760")),
    ("retention.ms", Some("٦٠٠٠٠")),
    ("max.message.bytes", Some("+２０４８")),
    ("min.cleanable.dirty.ratio", Some("1")),
    ("cleanup.policy", Some("compact , delete")),
    ("compression.type", Some(" gzip ")),
    ("leader.replication.throttled.replicas", Some("0:1, 1:1")),
    ("internal.segment.bytes", Some("1048576")),
];

/// The names of [`WRITTEN_OTHERWISE`].
const WRITTEN_OTHERWISE_NAMES: [&str; 9] = [
    "preallocate",
    "segment.index.bytes",
    "retention.ms",
    "max.message.bytes",
    "min.cleanable.dirty.ratio",
    "cleanup.policy",
    "compression.type",
    "leader.replication.throttled.replicas",
    "internal.segment.bytes",
];

/// A topic whose ratio is written as Java alone reads a number: in base 16, with a power of two, and with the
/// letter that marks a number with a fraction.
const LEDGER: &str = "ledger";
const A_RATIO_AS_JAVA_READS_ONE: [(&str, Option<&str>); 1] = [("min.cleanable.dirty.ratio", Some("0x1p-1d"))];
const THE_RATIO: [&str; 1] = ["min.cleanable.dirty.ratio"];

/// How many hours the brokers of the test keep a segment before they roll it. They set no `log.roll.ms`, which
/// counts before it, so Kafka names no property that `segment.ms` of a topic falls back to.
const ROLL_HOURS: &str = "24";
const ROLLED_BY_THE_HOURS: [&str; 1] = ["segment.ms"];

/// Values that Kafka refuses for a property of a new topic, each for a reason of its own.
const REFUSED_VALUES: [(&str, &str); 20] = [
    (NO_SUCH_PROPERTY, "1"),
    ("max.message.bytes", "many"),
    ("min.insync.replicas", "0"),
    ("message.timestamp.type", "SomeTime"),
    // A value that does not read is shown as it was written, and one outside its bounds as Kafka read it.
    ("retention.ms", " soon "),
    ("segment.bytes", "0010"),
    ("min.cleanable.dirty.ratio", "2"),
    ("min.cleanable.dirty.ratio", "-1"),
    ("compression.gzip.level", "0"),
    ("preallocate", "yes"),
    // The lists.
    ("cleanup.policy", "delete,shred"),
    ("cleanup.policy", "delete,,compact"),
    ("leader.replication.throttled.replicas", "0:1,two"),
    // What the cluster cannot do.
    ("remote.storage.enable", "true"),
    // Numbers that Java does not read, although Rust reads most of them: a whole number with the letter of a
    // fraction behind it or in digits of two units of UTF-16, and a ratio that is `inf`, `nan` or in base 16
    // without a power of two. And a ratio that Java reads and that lies outside the bounds: one without an end.
    ("retention.ms", "1d"),
    ("segment.bytes", "𝟏𝟎𝟒𝟖𝟓𝟕𝟔"),
    ("min.cleanable.dirty.ratio", "inf"),
    ("min.cleanable.dirty.ratio", "nan"),
    ("min.cleanable.dirty.ratio", "0x10"),
    ("min.cleanable.dirty.ratio", "-Infinity"),
];

/// Lists that Kafka takes although nobody would write them: the same word twice, and no word at all.
const A_WORD_TWICE: &str = "delete,delete";
const NO_WORD: &str = "";

/// One byte more than the longest string that a broker of Kafka reads.
const TOO_LONG_A_STRING: usize = 32_768;

/// Text that is no ID of a broker.
const NOT_A_BROKER_ID: &str = "one";

/// The ID of the one broker of each cluster as Java reads a number: with a sign, and in the digits of another
/// script. And with a space in front, which Java does not read.
const ONLY_BROKER_WITH_A_SIGN: &str = "+1";
const ONLY_BROKER_IN_ARABIC_DIGITS: &str = "١";
const ONLY_BROKER_BEHIND_A_SPACE: &str = " 1";

/// A subscription to the metrics of clients that nobody made.
const NO_SUCH_SUBSCRIPTION: &str = "no-such-subscription";

/// The name that no group and no subscription has.
const NO_NAME: &str = "";

/// The properties of a broker that the broker of GaslightMQ acts on.
const BROKER_PROPERTIES: [&str; 13] = [
    "auto.create.topics.enable",
    "num.partitions",
    "default.replication.factor",
    "message.max.bytes",
    "min.insync.replicas",
    "offset.metadata.max.bytes",
    "group.initial.rebalance.delay.ms",
    "group.min.session.timeout.ms",
    "group.max.session.timeout.ms",
    "group.consumer.session.timeout.ms",
    "group.consumer.heartbeat.interval.ms",
    "group.consumer.migration.policy",
    "group.consumer.assignors",
];

/// A broker that neither cluster has.
const NO_SUCH_BROKER: i32 = 9;

/// What the cluster of the test sets for its broker and a World does not: the listeners inside its container, where
/// its controller is, its directory, and how many replicas the topics of Kafka itself have in a cluster of one broker.
/// The name of the listener of its controllers is not among them: every broker sets one, and a node of a World too.
const SET_BY_THE_CLUSTER_OF_THE_TEST: [&str; 10] = [
    "controller.quorum.voters",
    "inter.broker.listener.name",
    "listener.security.protocol.map",
    "listeners",
    "log.dirs",
    "offsets.topic.replication.factor",
    "share.coordinator.state.topic.min.isr",
    "share.coordinator.state.topic.replication.factor",
    "transaction.state.log.min.isr",
    "transaction.state.log.replication.factor",
];

/// What the broker of each cluster sets to a value of its own: whether it is a controller too, and where clients
/// reach it.
const SET_TO_A_VALUE_OF_ITS_OWN: [&str; 2] = ["advertised.listeners", "process.roles"];

/// Where a value comes from that nobody set, as Kafka writes it.
const DEFAULT_CONFIG: i8 = 5;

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
async fn create_topics_is_what_kafka_answers_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker()
        // The cluster of the test sets the delay and the retention itself, in the properties of its brokers.
        .with_world(world! { configs: { group.initial.rebalance.delay.ms: 0, log.retention.ms: -1 } })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    for version in both.versions_of::<CreateTopicsRequest>()? {
        let created = format!("created-by-v{version}");
        let with_defaults = format!("with-defaults-by-v{version}");
        let with_a_property = format!("with-a-property-by-v{version}");
        let placed = format!("placed-by-v{version}");
        let checked = format!("checked-by-v{version}");
        let written_otherwise = format!("written-otherwise-by-v{version}");
        let with_odd_lists = format!("with-odd-lists-by-v{version}");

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
        // The answer tells a value as the client wrote it, and not as Kafka read it.
        both.ask(
            version,
            &CreateTopics::of(vec![CreateTopics::topic_with_configs(
                &written_otherwise,
                1,
                &WRITTEN_OTHERWISE,
            )]),
        )
        .await;
        both.ask(
            version,
            &CreateTopics::of(vec![CreateTopics::topic_with_configs(
                &with_odd_lists,
                1,
                &[
                    ("cleanup.policy", Some(A_WORD_TWICE)),
                    ("follower.replication.throttled.replicas", Some(NO_WORD)),
                ],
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
        both.wait_for_topic(&written_otherwise, 1).await?;
        both.wait_for_topic(&with_odd_lists, 1).await?;
        both.ask(
            latest_metadata,
            &Metadata::of_topics(
                latest_metadata,
                &[
                    &created,
                    &with_defaults,
                    &with_a_property,
                    &written_otherwise,
                    &with_odd_lists,
                    &placed,
                    &checked,
                ],
            ),
        )
        .await;
    }

    both.agree()
}

#[tokio::test]
async fn create_topics_refuses_what_kafka_refuses_at_every_version() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker()
        // The cluster of the test sets the delay and the retention itself, in the properties of its brokers.
        .with_world(world! { configs: { group.initial.rebalance.delay.ms: 0, log.retention.ms: -1 } })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_metadata = *both.versions_of::<MetadataRequest>()?.end();

    let too_long = "1".repeat(TOO_LONG_A_STRING);
    for version in both.versions_of::<CreateTopicsRequest>()? {
        // What a cluster refuses, each for a reason of its own.
        let refused = format!("refused-by-v{version}");
        for topic in [
            CreateTopics::topic(NOT_A_TOPIC_NAME, 1, 1),
            CreateTopics::topic(&refused, 0, 1),
            CreateTopics::topic(&refused, 1, 0),
            CreateTopics::topic(&refused, 1, TOO_MANY_REPLICAS),
            // What the properties say together.
            CreateTopics::topic_with_configs(
                &refused,
                1,
                &[
                    ("min.compaction.lag.ms", Some("9")),
                    ("max.compaction.lag.ms", Some("3")),
                ],
            ),
            // A property without a value, alone and beside others.
            CreateTopics::topic_with_configs(&refused, 1, &[("retention.ms", None)]),
            CreateTopics::topic_with_configs(
                &refused,
                1,
                &[
                    ("retention.ms", None),
                    (NO_SUCH_PROPERTY, Some("1")),
                    ("cleanup.policy", None),
                ],
            ),
            // The order of the checks: every name before any value, the names in the order of Kafka's hash map, the
            // values in the order in which Kafka defines the properties, and the properties before the partitions.
            CreateTopics::topic_with_configs(
                &refused,
                1,
                &[("retention.ms", Some("soon")), (NO_SUCH_PROPERTY, Some("1"))],
            ),
            CreateTopics::topic_with_configs(
                &refused,
                1,
                &[(NO_SUCH_PROPERTY, Some("1")), (ANOTHER_UNKNOWN_PROPERTY, Some("1"))],
            ),
            CreateTopics::topic_with_configs(
                &refused,
                1,
                &[("retention.ms", Some("soon")), ("segment.bytes", Some("soon"))],
            ),
            CreateTopics::topic_with_configs(&refused, 0, &[("retention.ms", Some("soon"))]),
            CreateTopics::topic_on(&refused, &[&[NO_SUCH_BROKER]]),
            CreateTopics::topic_on(&refused, &[&[ONLY_BROKER, ONLY_BROKER]]),
            CreateTopics::topic_on(&refused, &[&[]]),
        ] {
            both.ask(version, &CreateTopics::of(vec![topic])).await;
        }
        for (property, value) in REFUSED_VALUES {
            let topic = CreateTopics::topic_with_config(&refused, property, value);
            both.ask(version, &CreateTopics::of(vec![topic])).await;
        }
        // A string that is too long to read: the cluster answers nothing, and closes the connection. Before that
        // version, no request holds a string that long.
        if version >= CreateTopics::WRITES_A_STRING_OF_ANY_LENGTH {
            for topic in [
                CreateTopics::topic_with_config(&refused, "retention.ms", &too_long),
                CreateTopics::topic_with_configs(
                    &refused,
                    1,
                    &[(NO_SUCH_PROPERTY, Some("1")), ("retention.ms", Some(&too_long))],
                ),
                CreateTopics::topic_with_config(&refused, &too_long, "1"),
                CreateTopics::topic(&too_long, 1, 1),
            ] {
                both.ask(version, &CreateTopics::of(vec![topic])).await;
            }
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
async fn describe_configs_tells_a_value_as_kafka_read_it_and_worked_it_out() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext()
        .with_broker_property("log.roll.hours", ROLL_HOURS)
        .start()
        .await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            // The cluster of the test sets the delay and the retention itself, in the properties of its brokers.
            configs: { group.initial.rebalance.delay.ms: 0, log.retention.ms: -1, log.roll.hours: (ROLL_HOURS) },
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;
    let latest_create = *both.versions_of::<CreateTopicsRequest>()?.end();
    // The answer tells `segment.ms` of both topics in milliseconds, worked out from the hours of the brokers.
    both.ask(
        latest_create,
        &CreateTopics::of(vec![
            CreateTopics::topic_with_configs(AUDIT, 1, &WRITTEN_OTHERWISE),
            CreateTopics::topic_with_configs(LEDGER, 1, &A_RATIO_AS_JAVA_READS_ONE),
        ]),
    )
    .await;
    both.wait_for_topic(AUDIT, 1).await?;
    both.wait_for_topic(LEDGER, 1).await?;

    for version in both.versions_of::<DescribeConfigsRequest>()? {
        for request in [
            // Kafka writes a value back as it read it, and not as the client wrote it.
            DescribeConfigs::of_topic_in_detail(version, AUDIT, &WRITTEN_OTHERWISE_NAMES),
            DescribeConfigs::of_every_property_of_topic(AUDIT),
            DescribeConfigs::of_topic_in_detail(version, LEDGER, &THE_RATIO),
            // The brokers set the hours and not the milliseconds that count before them: the topic takes the value,
            // and Kafka says that nobody set it.
            DescribeConfigs::of_topic_in_detail(version, LEDGER, &ROLLED_BY_THE_HOURS),
        ] {
            // A broker lists the properties of a resource in no order: they come by their names here.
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

#[tokio::test]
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
            // The cluster of the test sets the delay and the retention itself, in the properties of its brokers.
            configs: {
                auto.create.topics.enable: false,
                group.initial.rebalance.delay.ms: 0,
                log.retention.ms: -1,
            },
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
        asked.push(DescribeConfigs::of_broker_named(NOT_A_BROKER_ID));
        asked.push(DescribeConfigs::of_broker_written(
            ONLY_BROKER_WITH_A_SIGN,
            &BROKER_PROPERTIES,
        ));
        asked.push(DescribeConfigs::of_broker_written(
            ONLY_BROKER_IN_ARABIC_DIGITS,
            &BROKER_PROPERTIES,
        ));
        asked.push(DescribeConfigs::of_broker_named(ONLY_BROKER_BEHIND_A_SPACE));
        asked.push(DescribeConfigs::of_what_the_cluster_sets_for_every_broker());
        // The resources that hold no property of a topic or of a broker: what Kafka refuses of them, and a
        // subscription that nobody made, which has the defaults.
        asked.push(DescribeConfigs::of_loggers_of_broker_named(NO_NAME));
        asked.push(DescribeConfigs::of_loggers_of_broker_named(NOT_A_BROKER_ID));
        asked.push(DescribeConfigs::of_loggers_of_broker_named(&NO_SUCH_BROKER.to_string()));
        asked.push(DescribeConfigs::of_client_metrics(NO_NAME));
        asked.push(DescribeConfigs::of_client_metrics(NO_SUCH_SUBSCRIPTION));
        asked.push(DescribeConfigs::of_group(NO_NAME));
        // Kafka has the properties of a group that nobody made, each with what the brokers give it.
        asked.push(DescribeConfigs::of_group(ANALYTICS));
        asked.push(DescribeConfigs::of_group_in_detail(version, ANALYTICS));
        asked.push(DescribeConfigs::of_no_such_resource(ORDERS));
        // One resource of a type that Kafka does not have fails every resource of the request.
        asked.push(DescribeConfigs::of_topic_and_no_such_resource(ORDERS));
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

#[tokio::test]
async fn describe_configs_lists_every_property_of_a_broker_as_kafka_does() -> anyhow::Result<()> {
    let kafka = KafkaCluster::plaintext().start().await?;
    let gaslight = GaslightMq::broker()
        .with_world(world! {
            // The cluster of the test sets the delay and the retention itself, in the properties of its brokers.
            configs: { group.initial.rebalance.delay.ms: 0, log.retention.ms: -1 },
        })
        .start()
        .await?;
    let mut both = Both::between(kafka.brokers()[0].address(), gaslight.bootstrap()).await?;

    for version in both.versions_of::<DescribeConfigsRequest>()? {
        for request in [
            DescribeConfigs::of_broker_named(&ONLY_BROKER.to_string()),
            DescribeConfigs::of_every_property_of_broker_in_detail(version, ONLY_BROKER),
        ] {
            // A broker lists its properties in no order: they come by their names here. The properties that one
            // falls back to keep the order that the broker gives them.
            both.ask_in_order(
                version,
                &Each::same(()),
                |()| request.clone(),
                |(), told| {
                    for resource in &mut told.results {
                        resource.configs.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));
                        for property in &mut resource.configs {
                            // Such a property is held against Kafka as a broker describes it that leaves it out,
                            // without its value: its name, its type, its documentation and its default are left.
                            if SET_BY_THE_CLUSTER_OF_THE_TEST.contains(&property.name.as_str()) {
                                property.value = None;
                                property.config_source = DEFAULT_CONFIG;
                                property.synonyms.retain(|synonym| synonym.source == DEFAULT_CONFIG);
                            }
                            // Such a property keeps where its value comes from, and loses the value.
                            if SET_TO_A_VALUE_OF_ITS_OWN.contains(&property.name.as_str()) {
                                property.value = None;
                                for synonym in &mut property.synonyms {
                                    synonym.value = None;
                                }
                            }
                        }
                    }
                },
            )
            .await;
        }
    }

    both.agree()
}
