//! A world definition as the file of a world writes it: every key, with its default, and the worlds of the examples.

use std::num::NonZeroU32;
use std::time::Duration;

use gaslightmq_definition_text::DefinitionText;
use gaslightmq_incident::PartitionCount;
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Format, Value};
use gaslightmq_virtual_log::{
    FilePath, List, ListName, Lists, Rate, Records, SchemaSource, Seed, Source, TemplateSource, TemplateText,
    VirtualRecords,
};
use gaslightmq_world::prelude::*;
use gaslightmq_world::{
    ClusterConfigs, ClusterProperty, ConsumerAssignor, MigrationPolicy, TimestampType, TopicConfigs,
};
use serde_json::json;

/// The world of example 11, as the definition holds it.
fn orders_world() -> WorldDefinition {
    let text = |items: &[&str]| List::new(items.iter().map(|item| Value::from(*item))).expect("a list");
    let lists = Lists::new([
        (
            ListName::new("customers").expect("a list name"),
            text(&["acme", "globex", "initech", "umbrella", "hooli"]),
        ),
        (
            ListName::new("currencies").expect("a list name"),
            text(&["EUR", "USD", "GBP"]),
        ),
    ])
    .expect("lists of their own names");
    let order_schema = || Some(SchemaSource::File(FilePath::new("schemas/order.avsc")));
    let eu = VirtualRecords::new(100_000_000, Some(Rate::per_second(50.try_into().expect("fifty"))))
        .expect("existing and arriving records")
        .with_template(TemplateSource::File(FilePath::new("templates/order.json")))
        .with_key(TemplateText::new("order-{{seq}}").expect("a key"));
    let us = VirtualRecords::new(5_000_000, None).expect("existing records");
    let six = PartitionCount::new(6).expect("six");
    let three = NonZeroU32::new(3).expect("three");
    WorldDefinition::new(WorldName::new("orders-world").expect("a world name"))
        .with_seed(Seed::new(7))
        .starting_at("2026-01-01T00:00:00.000Z".parse().expect("an instant"))
        .with_brokers(Brokers::count(3).expect("three broker nodes"))
        .with_lists(lists)
        .with_topic(
            TopicDefinition::new(TopicName::new("orders.eu").expect("a topic name"))
                .with_partitions(six)
                .with_replication(three)
                .with_records(
                    Records::with_schema_of(Source::Virtual(eu), Format::Avro, order_schema(), None)
                        .expect("records with a schema"),
                ),
        )
        .with_topic(
            TopicDefinition::new(TopicName::new("orders.us").expect("a topic name"))
                .with_partitions(six)
                .with_replication(three)
                .with_records(
                    Records::with_schema_of(Source::Virtual(us), Format::Avro, order_schema(), None)
                        .expect("records with a schema"),
                ),
        )
        .with_topic(
            TopicDefinition::new(TopicName::new("payments.settled").expect("a topic name"))
                .with_partitions(PartitionCount::new(3).expect("three"))
                .with_records(Records::new(Source::File(FilePath::new("data/payments.jsonl"))).expect("a data file")),
        )
        .with_topic(
            TopicDefinition::new(TopicName::new("audit.log").expect("a topic name"))
                .with_partitions(PartitionCount::ONE),
        )
        .with_group(GroupId::new("analytics-etl").expect("a group ID"))
}

#[test]
fn the_world_of_example_11_reads_as_the_definition_that_it_writes() {
    let file = include_str!("../../../examples/11-complete-orders-setup/gaslight/worlds/orders-world.yaml");

    let world: WorldDefinition = DefinitionText::new(file).read().expect("the world of example 11 reads");

    assert_eq!(world, orders_world());
}

#[test]
fn every_example_world_reads() {
    let files = [
        include_str!("../../../examples/01-fixed-records/worlds/payments-world.yaml"),
        include_str!("../../../examples/02-virtual-records/worlds/orders-world.yaml"),
        include_str!("../../../examples/03-live-traffic/worlds/orders-world.yaml"),
        include_str!("../../../examples/04-errors-on-a-topic/worlds/orders-world.yaml"),
        include_str!("../../../examples/05-delays-for-one-client/worlds/orders-world.yaml"),
        include_str!("../../../examples/06-avro-and-schema-registry/worlds/orders-world.yaml"),
        include_str!("../../../examples/07-scenario-step-by-step/worlds/orders-world.yaml"),
        include_str!("../../../examples/08-broker-node-goes-down/worlds/orders-world.yaml"),
        include_str!("../../../examples/10-several-environments/worlds/orders-world.yaml"),
        include_str!("../../../examples/11-complete-orders-setup/gaslight/worlds/orders-world.yaml"),
    ];

    for file in files {
        let read: Result<WorldDefinition, _> = DefinitionText::new(file).read();
        assert!(read.is_ok(), "{file}\n{read:?}");
    }
}

#[test]
fn a_world_with_a_name_alone_has_every_default() {
    let world: WorldDefinition = serde_json::from_value(json!({ "name": "empty" })).expect("a world reads");

    assert_eq!(
        world,
        WorldDefinition::new(WorldName::new("empty").expect("a world name"))
    );
    assert_eq!(world.seed(), Seed::new(0));
    assert_eq!(world.start().to_string(), "2026-01-01T00:00:00.000Z");
    assert_eq!(world.brokers().ids(), [BrokerId::from(1)]);
    assert_eq!(*world.configs(), ClusterConfigs::default());
    assert!(world.lists().is_empty() && world.topics().is_empty() && world.groups().is_empty());
}

#[test]
fn a_world_writes_its_keys_in_the_order_of_the_table_and_reads_back_as_itself() {
    let configs = ClusterConfigs {
        auto_create_topics_enable: false,
        num_partitions: PartitionCount::new(3).expect("three"),
        group_consumer_session_timeout: Duration::from_secs(10),
        group_consumer_migration_policy: MigrationPolicy::Upgrade,
        ..ClusterConfigs::default()
    };
    let topic_configs = TopicConfigs::default()
        .with("max.message.bytes", "4096")
        .and_then(|configs| configs.with("message.timestamp.type", TimestampType::LogAppendTime.name()))
        .expect("two properties of a topic");
    let world = WorldDefinition::new(WorldName::new("orders-world").expect("a world name"))
        .with_title(WorldTitle::new("The order cluster").expect("a world title"))
        .with_seed(Seed::new(7))
        .with_brokers(Brokers::list([BrokerId::from(0), BrokerId::from(1)]).expect("two IDs"))
        .with_configs(configs)
        .with_topic(
            TopicDefinition::new(TopicName::new("audit.log").expect("a topic name")).with_configs(topic_configs),
        )
        .with_group(GroupId::new("analytics-etl").expect("a group ID"));

    let written = serde_json::to_value(&world).expect("a world writes");

    assert_eq!(
        written,
        json!({
            "name": "orders-world",
            "title": "The order cluster",
            "seed": 7,
            "start": "2026-01-01T00:00:00.000Z",
            "brokers": [0, 1],
            "configs": {
                "auto.create.topics.enable": false,
                "num.partitions": 3,
                "group.consumer.session.timeout.ms": 10000,
                "group.consumer.migration.policy": "upgrade",
            },
            "topics": [{
                "name": "audit.log",
                "configs": { "max.message.bytes": 4096, "message.timestamp.type": "LogAppendTime" },
            }],
            "groups": [{ "name": "analytics-etl" }],
        })
    );
    let text = serde_json::to_string(&world).expect("a world writes");
    let places: Vec<usize> = [
        "name", "title", "seed", "start", "brokers", "configs", "topics", "groups",
    ]
    .iter()
    .map(|key| text.find(&format!("\"{key}\":")).expect("the key is written"))
    .collect();
    assert!(places.is_sorted(), "{text}");
    assert_eq!(
        serde_json::from_value::<WorldDefinition>(written).expect("a world reads"),
        world
    );
}

#[test]
fn every_property_of_the_cluster_reads_by_its_name_in_kafka() {
    let world: WorldDefinition = serde_json::from_value(json!({
        "name": "tuned",
        "configs": {
            "auto.create.topics.enable": "false",
            "num.partitions": 6,
            "default.replication.factor": 3,
            "message.max.bytes": 2048,
            "min.insync.replicas": 2,
            "offset.metadata.max.bytes": 1024,
            "group.initial.rebalance.delay.ms": 0,
            "group.min.session.timeout.ms": 1000,
            "group.max.session.timeout.ms": "60000",
            "group.consumer.session.timeout.ms": 30000,
            "group.consumer.heartbeat.interval.ms": 1000,
            "group.consumer.assignors": "range, uniform",
            "group.consumer.migration.policy": "DISABLED",
        },
    }))
    .expect("a world reads");

    assert_eq!(
        *world.configs(),
        ClusterConfigs {
            auto_create_topics_enable: false,
            num_partitions: PartitionCount::new(6).expect("six"),
            default_replication_factor: NonZeroU32::new(3).expect("three"),
            message_max_bytes: 2048,
            min_insync_replicas: NonZeroU32::new(2).expect("two"),
            offset_metadata_max_bytes: 1024,
            group_initial_rebalance_delay: Duration::ZERO,
            group_min_session_timeout: Duration::from_secs(1),
            group_max_session_timeout: Duration::from_mins(1),
            group_consumer_session_timeout: Duration::from_secs(30),
            group_consumer_heartbeat_interval: Duration::from_secs(1),
            group_consumer_assignors: vec![ConsumerAssignor::Range, ConsumerAssignor::Uniform],
            group_consumer_migration_policy: MigrationPolicy::Disabled,
            ..ClusterConfigs::default()
        }
    );
}

#[test]
fn a_property_of_the_cluster_reads_as_kafka_reads_its_text() {
    // Java reads a number with a sign and in the digits of any script, a boolean in either case, and a list with
    // white space around its commas. Kafka takes the white space off the ends of every value first.
    let world: WorldDefinition = serde_json::from_value(json!({
        "name": "written-otherwise",
        "configs": {
            "auto.create.topics.enable": " FALSE ",
            "num.partitions": "+٦",
            "message.max.bytes": "002048",
            "group.initial.rebalance.delay.ms": "\t0\n",
            "group.consumer.assignors": " range ,\tuniform ",
            "group.consumer.migration.policy": " Upgrade ",
        },
    }))
    .expect("a world reads");

    assert_eq!(
        *world.configs(),
        ClusterConfigs {
            auto_create_topics_enable: false,
            num_partitions: PartitionCount::new(6).expect("six"),
            message_max_bytes: 2048,
            group_initial_rebalance_delay: Duration::ZERO,
            group_consumer_assignors: vec![ConsumerAssignor::Range, ConsumerAssignor::Uniform],
            group_consumer_migration_policy: MigrationPolicy::Upgrade,
            ..ClusterConfigs::default()
        }
    );
}

#[test]
fn a_property_of_the_cluster_that_kafka_does_not_take_is_refused_in_the_words_of_kafka() {
    let refused = |configs: serde_json::Value| {
        serde_json::from_value::<WorldDefinition>(json!({ "name": "refused", "configs": configs }))
            .map(|_| ())
            .map_err(|error| error.to_string())
    };
    let kafka_says = |words: &str| Err(words.to_owned());

    assert_eq!(
        refused(json!({ "auto.create.topics.enable": "yes" })),
        kafka_says(
            "Invalid value yes for configuration auto.create.topics.enable: Expected value to be either true or false"
        )
    );
    // Java reads no number with a space inside it, and none that does not fit 32 bits.
    assert_eq!(
        refused(json!({ "num.partitions": "1 0" })),
        kafka_says("Invalid value 1 0 for configuration num.partitions: Not a number of type INT")
    );
    assert_eq!(
        refused(json!({ "message.max.bytes": 2_147_483_648_u32 })),
        kafka_says("Invalid value 2147483648 for configuration message.max.bytes: Not a number of type INT")
    );
    assert_eq!(
        refused(json!({ "num.partitions": 0 })),
        kafka_says("Invalid value 0 for configuration num.partitions: Value must be at least 1")
    );
    assert_eq!(
        refused(json!({ "min.insync.replicas": 0 })),
        kafka_says("Invalid value 0 for configuration min.insync.replicas: Value must be at least 1")
    );
    assert_eq!(
        refused(json!({ "message.max.bytes": -1 })),
        kafka_says("Invalid value -1 for configuration message.max.bytes: Value must be at least 0")
    );
    assert_eq!(
        refused(json!({ "group.consumer.heartbeat.interval.ms": 0 })),
        kafka_says("Invalid value 0 for configuration group.consumer.heartbeat.interval.ms: Value must be at least 1")
    );
    // Kafka names the policies in upper case, in the order of the set that it keeps them in.
    assert_eq!(
        refused(json!({ "group.consumer.migration.policy": "sideways" })),
        kafka_says(
            "Invalid value sideways for configuration group.consumer.migration.policy: String must be one of (case \
             insensitive): DISABLED, DOWNGRADE, UPGRADE, BIDIRECTIONAL"
        )
    );
    assert_eq!(
        refused(json!({ "group.consumer.assignors": "" })),
        kafka_says(
            "Configuration 'group.consumer.assignors' must not be empty. Valid values include: any non-empty value"
        )
    );
    assert_eq!(
        refused(json!({ "group.consumer.assignors": "range,range" })),
        kafka_says("Configuration 'group.consumer.assignors' values must not be duplicated.")
    );
    assert_eq!(
        refused(json!({ "group.consumer.assignors": "range,,uniform" })),
        kafka_says("Configuration 'group.consumer.assignors' values must not be empty.")
    );
}

#[test]
fn a_property_of_the_cluster_that_kafka_takes_and_a_world_cannot_have_is_refused() {
    let refused = |configs: serde_json::Value| {
        serde_json::from_value::<WorldDefinition>(json!({ "name": "refused", "configs": configs }))
            .map(|_| ())
            .map_err(|error| error.to_string())
    };

    // Kafka sets no bound on these, and a World counts bytes, replicas and time from nothing up.
    assert_eq!(
        refused(json!({ "offset.metadata.max.bytes": -1 })),
        Err("`offset.metadata.max.bytes` is at least 0, and not -1".to_owned())
    );
    assert_eq!(
        refused(json!({ "group.min.session.timeout.ms": -1 })),
        Err("`group.min.session.timeout.ms` is at least 0, and not -1".to_owned())
    );
    assert_eq!(
        refused(json!({ "default.replication.factor": 0 })),
        Err("`default.replication.factor` is at least 1".to_owned())
    );
    // Kafka takes the name of a class for an assignor, and a World has the two that Kafka has built in.
    assert_eq!(
        refused(json!({ "group.consumer.assignors": "sticky" })),
        Err("`group.consumer.assignors` names the assignors `uniform` and `range`, and not \"sticky\"".to_owned())
    );
}

#[test]
fn the_cluster_keeps_what_its_brokers_set_for_their_topics_and_what_they_set_to_its_default() {
    let world: WorldDefinition = serde_json::from_value(json!({
        "name": "kept",
        "configs": { "num.partitions": 1, "log.retention.ms": -1, "log.cleanup.policy": "compact" },
    }))
    .expect("a world reads");
    let configs = world.configs();

    assert_eq!(configs.num_partitions, ClusterConfigs::default().num_partitions);
    assert!(configs.set_to_default.contains(&ClusterProperty::NumPartitions));
    assert_eq!(
        configs.topic_defaults.written().collect::<Vec<_>>(),
        [("log.cleanup.policy", "compact"), ("log.retention.ms", "-1")]
    );
    let written = serde_json::to_value(&world).expect("a world writes");
    assert_eq!(
        written["configs"],
        json!({ "num.partitions": 1, "log.cleanup.policy": "compact", "log.retention.ms": "-1" })
    );
    assert_eq!(
        serde_json::from_value::<WorldDefinition>(written).expect("a world reads"),
        world
    );
}

#[test]
fn a_key_or_a_property_that_the_tables_do_not_have_is_a_reading_error() {
    let read = |world: serde_json::Value| {
        DefinitionText::<WorldDefinition>::new(world.to_string())
            .read()
            .expect_err("a reading error")
            .to_string()
    };

    assert_eq!(
        read(json!({ "name": "w", "clock": "fast" })),
        "clock: unknown field `clock`, expected one of name, title, seed, start, brokers, configs, lists, topics, \
         groups at line 1, column 2"
    );
    assert_eq!(
        read(json!({ "name": "w", "configs": { "log.dirs": "/var/kafka" } })),
        "configs: `log.dirs` is no property of the cluster that the broker acts on or keeps for its topics"
    );
    assert_eq!(
        read(json!({ "name": "w", "configs": { "log.roll.hours": 0 } })),
        "configs: Invalid value 0 for configuration log.roll.hours: Value must be at least 1"
    );
    assert_eq!(
        read(json!({ "name": "w", "topics": [{ "name": "t", "configs": { "cleanup.policy.max": "compact" } }] })),
        "topics[0].configs: Unknown topic config name: cleanup.policy.max"
    );
    assert_eq!(
        read(json!({ "name": "w", "topics": [{ "name": "t", "configs": { "segment.bytes": 1024 } }] })),
        "topics[0].configs: Invalid value 1024 for configuration segment.bytes: Value must be at least 1048576"
    );
    assert_eq!(
        read(json!({ "name": "w", "topics": [{ "name": "t", "retention": 3 }] })),
        "topics[0].retention: unknown field `retention`, expected one of name, partitions, replication, configs, \
         records at line 1, column 35"
    );
    assert_eq!(
        read(json!({ "name": "w", "brokers": [1, 1] })),
        "brokers: broker 1 is named twice"
    );
    assert_eq!(
        read(json!({ "name": "w", "brokers": 0 })),
        "brokers: a world has at least one broker node"
    );
    assert_eq!(
        read(json!({ "name": "W" })),
        "name: world name \"W\" holds 'W' at position 0, which is no lowercase letter, digit or hyphen"
    );
    assert_eq!(
        read(json!({ "name": "w", "configs": { "num.partitions": -1 } })),
        "configs: Invalid value -1 for configuration num.partitions: Value must be at least 1"
    );
    assert_eq!(
        read(json!({ "name": "w", "groups": [{ "id": "g" }] })),
        "groups[0].id: unknown field `id`, expected one of name at line 1, column 13"
    );
}

#[test]
fn a_topic_takes_every_property_of_a_topic_of_kafka_and_keeps_those_that_the_world_does_not_act_on() {
    let world: WorldDefinition = serde_json::from_value(json!({
        "name": "w",
        "topics": [{
            "name": "t",
            "configs": { "cleanup.policy": "compact", "retention.ms": 86_400_000, "min.insync.replicas": 2 },
        }],
    }))
    .expect("a world reads");
    let configs = world.topics()[0].configs();

    assert_eq!(
        configs.min_insync_replicas(&ClusterConfigs::default()),
        NonZeroU32::new(2).expect("two")
    );
    assert_eq!(
        configs.written().collect::<Vec<_>>(),
        [
            ("cleanup.policy", "compact"),
            ("min.insync.replicas", "2"),
            ("retention.ms", "86400000"),
        ]
    );
    let written = serde_json::to_value(&world).expect("a world writes");
    assert_eq!(
        written["topics"][0]["configs"],
        json!({ "min.insync.replicas": 2, "cleanup.policy": "compact", "retention.ms": "86400000" })
    );
    assert_eq!(
        serde_json::from_value::<WorldDefinition>(written).expect("a world reads"),
        world
    );
}

#[test]
fn a_template_and_a_schema_can_stand_in_the_world_itself() {
    let world: WorldDefinition = DefinitionText::new(
        "name: inline\n\
         topics:\n  \
           - name: orders\n    \
             records:\n      \
               schema: { type: object, properties: { id: { type: string } } }\n      \
               template:\n        \
                 id: \"order-{{seq}}\"\n      \
               existing: 1000\n",
    )
    .read()
    .expect("a world reads");

    assert_eq!(world.files(), Vec::<FilePath>::new());
    let records = world.topics()[0].records().expect("records");
    assert!(matches!(records.schema(), Some(SchemaSource::Inline(_))));
}

#[test]
fn a_world_names_each_file_of_its_topics_once() {
    assert_eq!(
        orders_world().files(),
        [
            FilePath::new("data/payments.jsonl"),
            FilePath::new("schemas/order.avsc"),
            FilePath::new("templates/order.json"),
        ]
    );
}
