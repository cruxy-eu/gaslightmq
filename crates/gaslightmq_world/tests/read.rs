//! A world definition read with the texts of its files: the start of a World, its virtual topics, its subjects,
//! and everything that does not fit, each with the path of its key.

use bytes::Bytes;
use gaslightmq_clock::Instant;
use gaslightmq_definition_text::DefinitionText;
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{SchemaId, SubjectName};
use gaslightmq_virtual_log::FilePath;
use gaslightmq_wire::RecordBatch;
use gaslightmq_world::prelude::*;
use gaslightmq_world::{ConfigSource, StoredLog, TopicRecords, WorldStart};

const ORDERS_WORLD: &str = include_str!("../../../examples/11-complete-orders-setup/gaslight/worlds/orders-world.yaml");
const ORDER_TEMPLATE: &str = include_str!("../../../examples/11-complete-orders-setup/gaslight/templates/order.json");
const ORDER_SCHEMA: &str = include_str!("../../../examples/11-complete-orders-setup/gaslight/schemas/order.avsc");
const PAYMENTS: &str = include_str!("../../../examples/11-complete-orders-setup/gaslight/data/payments.jsonl");

/// A world, read from its YAML as the files of a workspace are read.
fn world(yaml: &str) -> WorldDefinition {
    DefinitionText::new(yaml).read().expect("the world reads")
}

/// The files of example 11.
fn example_files() -> WorldFiles {
    WorldFiles::new()
        .with(FilePath::new("templates/order.json"), ORDER_TEMPLATE)
        .with(FilePath::new("schemas/order.avsc"), ORDER_SCHEMA)
        .with(FilePath::new("data/payments.jsonl"), PAYMENTS)
}

/// The misfits of a world that does not read, each as `key: reason`.
fn misfits(world: &WorldDefinition, files: &WorldFiles) -> Vec<String> {
    let error = world.read(files).expect_err("the world does not read");
    error.errors.iter().map(ToString::to_string).collect()
}

fn topic<'a>(start: &'a WorldStart, name: &str) -> &'a gaslightmq_world::TopicStart {
    start
        .topics
        .iter()
        .find(|topic| topic.name.as_str() == name)
        .expect("the topic is there")
}

/// The keys, the values and the timestamps of the records of a stored log, in the order of their offsets.
fn records_of(log: &StoredLog) -> Vec<(Option<String>, Option<String>, i64, u64)> {
    log.batches
        .iter()
        .flat_map(|batch| RecordBatch::decode_all(batch.bytes()).expect("a batch decodes"))
        .flat_map(|batch| batch.records)
        .map(|record| {
            let text = |bytes: Option<Bytes>| bytes.map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
            (
                text(record.key),
                text(record.value),
                record.timestamp.expect("a timestamp"),
                record.offset.expect("an offset").into(),
            )
        })
        .collect()
}

#[test]
fn the_world_of_example_11_reads_into_the_start_of_a_world() {
    let read = world(ORDERS_WORLD).read(&example_files()).expect("the world reads");
    let start = read.start();

    assert_eq!(start.nodes, [BrokerId::from(1), BrokerId::from(2), BrokerId::from(3)]);
    assert_eq!(
        start.cluster_id.to_string(),
        gaslightmq_virtual_log::Seed::new(7)
            .cluster_id(Some("orders-world"))
            .to_string()
    );
    assert_eq!(start.start.to_string(), "2026-01-01T00:00:00.000Z");
    assert_eq!(start.groups, [GroupId::new("analytics-etl").expect("a group ID")]);
    assert_eq!(
        topic(start, "orders.eu").records,
        TopicRecords::Virtual { existing: 100_000_000 }
    );
    assert_eq!(
        topic(start, "orders.us").records,
        TopicRecords::Virtual { existing: 5_000_000 }
    );
    assert_eq!(topic(start, "audit.log").records, TopicRecords::None);
    let names: Vec<&str> = read
        .virtual_topics()
        .iter()
        .map(|topic| topic.topic().as_str())
        .collect();
    assert_eq!(names, ["orders.eu", "orders.us"]);

    // Both topics hold the schema of `schemas/order.avsc`, so both subjects have the ID 1.
    let subjects: Vec<(&str, SchemaId)> = read
        .subjects()
        .iter()
        .map(|subject| (subject.name().as_str(), subject.id()))
        .collect();
    assert_eq!(
        subjects,
        [
            ("orders.eu-value", SchemaId::from(1)),
            ("orders.us-value", SchemaId::from(1))
        ]
    );
}

#[test]
fn the_first_topic_of_a_name_has_the_id_that_the_seed_derives() {
    let read = world("name: orders-world\nseed: 7\ntopics:\n  - name: orders\n")
        .read(&WorldFiles::new())
        .expect("the world reads");

    // `208470bc-41d6-4a79-8ea1-340327529937`, as the golden vectors of the specification write it.
    let golden = TopicId::new([
        0x20, 0x84, 0x70, 0xbc, 0x41, 0xd6, 0x4a, 0x79, 0x8e, 0xa1, 0x34, 0x03, 0x27, 0x52, 0x99, 0x37,
    ])
    .expect("a topic ID");
    assert_eq!(read.start().topics[0].id, golden);
}

#[test]
fn the_world_of_example_02_gives_the_records_of_the_golden_vectors() {
    let read = world(include_str!(
        "../../../examples/02-virtual-records/worlds/orders-world.yaml"
    ))
    .read(&WorldFiles::new().with(
        FilePath::new("templates/order.json"),
        include_str!("../../../examples/02-virtual-records/templates/order.json"),
    ))
    .expect("the world reads");
    let orders = &read.virtual_topics()[0];

    let batch = orders
        .batch(PartitionNumber::from(0), Offset::from(0), Instant::ZERO)
        .expect("records that are made")
        .expect("a batch at an existing offset");
    let first = &batch.records()[0];
    assert_eq!(first.key(), Some("order-0"));
    assert_eq!(
        String::from_utf8_lossy(first.value()),
        r#"{"id":"order-0","customer":"globex","amount":493,"placed_at":1667225601000}"#
    );
}

#[test]
fn a_data_file_is_stored_in_the_partitions_that_a_producer_of_kafka_would_pick() {
    let read = world(ORDERS_WORLD).read(&example_files()).expect("the world reads");
    let TopicRecords::Stored(logs) = &topic(read.start(), "payments.settled").records else {
        panic!("the records of a data file are stored");
    };

    // The keys `pay-1001` to `pay-1004` go to the partitions 2, 1, 2 and 2, and the last line has the start time.
    let start = 1_767_225_600_000;
    let value = |line: &str| {
        let from = line.find("\"value\": ").expect("a value") + "\"value\": ".len();
        line[from..line.len() - 1].to_owned()
    };
    let lines: Vec<&str> = PAYMENTS.lines().collect();
    assert_eq!(
        logs.keys().copied().collect::<Vec<_>>(),
        [PartitionNumber::from(1), PartitionNumber::from(2)]
    );
    assert_eq!(
        records_of(&logs[&PartitionNumber::from(1)]),
        [(Some("pay-1002".to_owned()), Some(value(lines[1])), start - 2000, 0)]
    );
    assert_eq!(
        records_of(&logs[&PartitionNumber::from(2)]),
        [
            (Some("pay-1001".to_owned()), Some(value(lines[0])), start - 3000, 0),
            (Some("pay-1003".to_owned()), Some(value(lines[2])), start - 1000, 1),
            (Some("pay-1004".to_owned()), Some(value(lines[3])), start, 2),
        ]
    );
    assert_eq!(logs[&PartitionNumber::from(2)].high_watermark, Offset::from(3));
}

#[test]
fn a_line_says_its_partition_its_timestamp_and_its_headers_and_keeps_the_text_of_its_value() {
    let world = world(
        "name: payments\n\
         topics:\n  \
           - name: payments\n    \
             partitions: 2\n    \
             records:\n      \
               file: data/payments.jsonl\n      \
               batch: 2\n",
    );
    let lines = [
        r#"{"value": {"amount":  129.50 }, "partition": 1, "timestamp": "2025-12-31T23:00:00Z", "headers": {"source": "test"}}"#,
        r#"{"value": null}"#,
        r#"{"value": 1}"#,
        r#"{"value": [true]}"#,
    ];
    let files = WorldFiles::new().with(FilePath::new("data/payments.jsonl"), lines.join("\n"));

    let read = world.read(&files).expect("the world reads");
    let TopicRecords::Stored(logs) = &read.start().topics[0].records else {
        panic!("the records of a data file are stored");
    };

    // Records without a key take the partitions in turn, starting at 0.
    let start = 1_767_225_600_000;
    assert_eq!(
        records_of(&logs[&PartitionNumber::from(1)]),
        [
            (None, Some(r#"{"amount":  129.50 }"#.to_owned()), 1_767_222_000_000, 0),
            (None, Some("1".to_owned()), start - 1000, 1),
        ]
    );
    assert_eq!(
        records_of(&logs[&PartitionNumber::from(0)]),
        [
            (None, None, start - 2000, 0),
            (None, Some("[true]".to_owned()), start, 1)
        ]
    );
    // Two records in one batch.
    assert_eq!(logs[&PartitionNumber::from(0)].batches.len(), 1);
    let header = RecordBatch::decode_all(logs[&PartitionNumber::from(1)].batches[0].bytes()).expect("a batch")[0]
        .records[0]
        .headers[0]
        .clone();
    assert_eq!(
        (header.key.as_str(), header.value.as_deref()),
        ("source", Some(&b"test"[..]))
    );
}

#[test]
fn a_line_of_a_topic_with_a_json_schema_has_its_frame_in_front() {
    let world = world(
        "name: payments\n\
         topics:\n  \
           - name: payments\n    \
             records:\n      \
               schema: { type: object, properties: { amount: { type: number } } }\n      \
               file: data/payments.jsonl\n",
    );
    let files = WorldFiles::new().with(FilePath::new("data/payments.jsonl"), r#"{"value": {"amount": 1.5}}"#);

    let read = world.read(&files).expect("the world reads");
    let TopicRecords::Stored(logs) = &read.start().topics[0].records else {
        panic!("the records of a data file are stored");
    };
    let value = records_of(&logs[&PartitionNumber::from(0)])[0]
        .1
        .clone()
        .expect("a value");

    assert_eq!(value.as_bytes()[..5], [0, 0, 0, 0, 1]);
    assert_eq!(&value[5..], r#"{"amount": 1.5}"#);
    assert_eq!(
        read.subjects()
            .get(&SubjectName::value_of("payments"))
            .map(gaslightmq_schema::Subject::id),
        Some(SchemaId::from(1))
    );
}

#[test]
fn a_world_that_holds_its_template_and_its_schema_names_no_file() {
    let read = world(
        "name: inline\n\
         lists:\n  \
           customers: [acme, globex]\n\
         topics:\n  \
           - name: orders\n    \
             records:\n      \
               schema: { type: object, properties: { id: { type: string }, customer: { enum: [acme, globex] } } }\n      \
               template: { id: \"order-{{seq}}\", customer: \"{{pick customers}}\" }\n      \
               existing: 10\n",
    )
    .read(&WorldFiles::new())
    .expect("the world reads");

    assert_eq!(read.virtual_topics().len(), 1);
    assert_eq!(read.start().topics[0].records, TopicRecords::Virtual { existing: 10 });
}

#[test]
fn a_file_that_is_not_there_does_not_read_and_names_its_key() {
    assert_eq!(
        misfits(&world(ORDERS_WORLD), &WorldFiles::new()),
        [
            "topics[0].records.schema: the file `schemas/order.avsc` is not in the workspace",
            "topics[0].records.template: the file `templates/order.json` is not in the workspace",
            "topics[1].records.schema: the file `schemas/order.avsc` is not in the workspace",
            "topics[2].records.file: the file `data/payments.jsonl` is not in the workspace",
        ]
    );
}

#[test]
fn a_template_that_its_schema_does_not_allow_names_the_field_without_making_a_record() {
    let schema = r#"{"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "string"},
        {"name": "customer", "type": "string"},
        {"name": "amount", "type": "int"},
        {"name": "currency", "type": "string"},
        {"name": "placed_at", "type": "int"}
    ]}"#;
    let files = example_files().with(FilePath::new("schemas/order.avsc"), schema);

    let found = misfits(&world(ORDERS_WORLD), &files);

    // `{{number 5 500}}` fits an `int`, and a timestamp of 64 bits does not. `orders.us` makes up its records,
    // and a made-up `int` fits.
    assert_eq!(
        found,
        [
            "topics[0].records.template: templates/order.json: `/placed_at` does not fit its schema: \
          9223372036854775807 lies outside an `int`"
        ]
    );
}

#[test]
fn every_misfit_of_a_world_is_said_at_once_with_the_path_of_its_key() {
    let world = world(
        "name: broken\n\
         brokers: 1\n\
         topics:\n  \
           - name: orders\n    \
             replication: 2\n    \
             records:\n      \
               template: templates/order.json\n      \
               key: \"{{pick regions}}\"\n      \
               existing: 10\n  \
           - name: orders\n  \
           - name: payments\n    \
             records:\n      \
               file: data/payments.jsonl\n  \
           - name: avro\n    \
             records:\n      \
               format: avro\n      \
               schema: schemas/broken.avsc\n  \
           - name: proto\n    \
             records:\n      \
               format: protobuf\n      \
               schema: schemas/order.proto\n      \
               message: Missing\n\
         groups:\n  \
           - name: etl\n  \
           - name: etl\n",
    );
    let files = WorldFiles::new()
        .with(FilePath::new("templates/order.json"), r#"{"id": "{{seq"}"#)
        .with(
            FilePath::new("data/payments.jsonl"),
            "{\"value\": 1}\n{\"value\": 2, \"offset\": 3}\n",
        )
        .with(FilePath::new("schemas/broken.avsc"), "{")
        .with(
            FilePath::new("schemas/order.proto"),
            "syntax = \"proto3\";\nmessage Order { string id = 1; }\n",
        );

    let found = misfits(&world, &files);

    assert_eq!(found.len(), 8, "{found:#?}");
    assert_eq!(
        found[0],
        "topics[0].replication: topic orders has 2 replicas, and the cluster has 1 broker nodes"
    );
    assert_eq!(found[1], "topics[1].name: topic orders is named twice");
    assert_eq!(found[2], "groups[1].name: group etl is named twice");
    assert_eq!(
        found[3],
        "topics[0].records.key: `{{pick regions}}` names a list that the world does not have"
    );
    assert!(
        found[4].starts_with("topics[0].records.template: templates/order.json: "),
        "{}",
        found[4]
    );
    assert!(
        found[5].starts_with("topics[3].records.schema: schemas/broken.avsc: "),
        "{}",
        found[5]
    );
    assert!(found[6].starts_with("topics[4].records.message: "), "{}", found[6]);
    assert_eq!(
        found[7],
        "topics[2].records.file: data/payments.jsonl: line 2: `offset` is no key of a line, which has `value`, \
         `key`, `headers`, `partition` and `timestamp`"
    );
}

#[test]
fn a_list_that_the_world_does_not_name_is_a_misfit_of_the_template_or_of_the_key() {
    let world = world(
        "name: orders\n\
         topics:\n  \
           - name: orders\n    \
             records:\n      \
               template: { customer: \"{{pick customers}}\" }\n      \
               key: \"{{pick regions}}\"\n      \
               existing: 10\n",
    );

    assert_eq!(
        misfits(&world, &WorldFiles::new()),
        [
            "topics[0].records.key: `{{pick regions}}` names a list that the world does not have",
            "topics[0].records.template: /customer: `{{pick customers}}` names a list that the world does not have",
        ]
    );
}

#[test]
fn a_line_that_does_not_fit_names_its_number() {
    let world = world(
        "name: payments\n\
         topics:\n  \
           - name: payments\n    \
             partitions: 2\n    \
             records:\n      \
               format: avro\n      \
               schema: { type: record, name: Payment, fields: [{ name: amount, type: double }] }\n      \
               file: data/payments.jsonl\n",
    );
    let lines = |text: &str| WorldFiles::new().with(FilePath::new("data/payments.jsonl"), text.to_owned());

    assert_eq!(
        misfits(
            &world,
            &lines("{\"value\": {\"amount\": 1.5}}\n{\"value\": {\"amount\": \"high\"}}")
        ),
        [
            "topics[0].records.file: data/payments.jsonl: line 2: `value`: `/amount` does not fit its schema: \
          \"high\" is no double"
        ]
    );
    assert_eq!(
        misfits(&world, &lines("{\"value\": {\"amount\": 1.5}, \"partition\": 2}")),
        ["topics[0].records.file: data/payments.jsonl: line 1: `partition` is 2, and the topic has 2 partitions"]
    );
    assert_eq!(
        misfits(&world, &lines("not json")),
        [
            "topics[0].records.file: data/payments.jsonl: line 1: a line is one JSON object: expected ident at line 1 \
          column 2"
        ]
    );
}

#[test]
fn two_topics_that_give_one_subject_two_schemas_do_not_read() {
    let world = world(
        "name: orders\n\
         topics:\n  \
           - name: orders\n    \
             records:\n      \
               schema: { type: object }\n      \
               subject: shared\n  \
           - name: payments\n    \
             records:\n      \
               schema: { type: array }\n      \
               subject: shared\n",
    );

    assert_eq!(
        misfits(&world, &WorldFiles::new()),
        ["topics[1].records.subject: the subject `shared` has another schema in topics[0]"]
    );
}

#[test]
fn a_number_with_a_fraction_reads_without_quotes_as_kafka_reads_its_text() {
    let ratio = "min.cleanable.dirty.ratio";
    let world = world(
        "name: ledgers\n\
         configs:\n  \
           log.cleaner.min.cleanable.ratio: 0.75\n\
         topics:\n  \
           - name: orders\n    \
             configs:\n      \
               min.cleanable.dirty.ratio: 0.5\n  \
           - name: payments\n    \
             configs:\n      \
               min.cleanable.dirty.ratio: 0.0001\n  \
           - name: refunds\n",
    );
    let read = world.read(&WorldFiles::new()).expect("the world reads");
    let start = read.start();
    let described = |name: &str| {
        topic(start, name)
            .configs
            .described(&start.configs)
            .into_iter()
            .find(|property| property.name == ratio)
            .map(|property| (property.value, property.source))
    };

    assert_eq!(
        topic(start, "orders").configs.written().collect::<Vec<_>>(),
        [(ratio, "0.5")]
    );
    assert_eq!(described("orders"), Some(("0.5".to_owned(), ConfigSource::Topic)));
    // Kafka writes a small number with its exponent.
    assert_eq!(described("payments"), Some(("1.0E-4".to_owned(), ConfigSource::Topic)));
    assert_eq!(described("refunds"), Some(("0.75".to_owned(), ConfigSource::Brokers)));
}

#[test]
fn a_number_with_a_fraction_that_kafka_does_not_take_does_not_read() {
    let read = |yaml: &str| {
        DefinitionText::<WorldDefinition>::new(yaml)
            .read()
            .expect_err("a reading error")
            .to_string()
    };

    assert_eq!(
        read("name: ledgers\ntopics:\n  - name: orders\n    configs:\n      min.cleanable.dirty.ratio: 1.5\n"),
        "topics[0].configs: Invalid value 1.5 for configuration min.cleanable.dirty.ratio: Value must be no more than 1"
    );
    // A number of milliseconds has no fraction.
    assert_eq!(
        read("name: ledgers\ntopics:\n  - name: orders\n    configs:\n      retention.ms: 1.5\n"),
        "topics[0].configs: Invalid value 1.5 for configuration retention.ms: Not a number of type LONG"
    );
    assert_eq!(
        read("name: ledgers\nconfigs:\n  num.partitions: 1.5\n"),
        "configs: Invalid value 1.5 for configuration num.partitions: Not a number of type INT"
    );
}

#[test]
fn a_world_whose_brokers_kafka_would_not_start_does_not_read_in_whatever_order_it_writes_their_properties() {
    let with_configs = |configs: &str| world(&format!("name: ledgers\nconfigs:\n{configs}"));
    let no_retention = [
        "configs: requirement failed: log.retention.ms must be unlimited (-1) or, greater than or \
                         equal to 1",
    ];

    // The hours do not count behind the milliseconds, whichever the file writes first.
    for read in [
        "  log.retention.hours: 0\n  log.retention.ms: 1000\n",
        "  log.retention.ms: 1000\n  log.retention.hours: 0\n",
    ] {
        assert!(with_configs(read).read(&WorldFiles::new()).is_ok(), "{read}");
    }
    // The minutes count before the hours, whichever the file writes first.
    for unread in [
        "  log.retention.hours: 24\n  log.retention.minutes: 0\n",
        "  log.retention.minutes: 0\n  log.retention.hours: 24\n",
    ] {
        assert_eq!(
            misfits(&with_configs(unread), &WorldFiles::new()),
            no_retention,
            "{unread}"
        );
    }
    assert_eq!(
        misfits(&with_configs("  log.roll.ms: 0\n"), &WorldFiles::new()),
        ["configs: requirement failed: log.roll.ms must be greater than or equal to 1"]
    );
    assert_eq!(
        misfits(&with_configs("  log.flush.interval.ms: -1\n"), &WorldFiles::new()),
        ["configs: Invalid value -1 for configuration flush.ms: Value must be at least 0"]
    );
}

#[test]
fn a_topic_whose_properties_kafka_refuses_together_does_not_read() {
    // `payments` takes `min.compaction.lag.ms` from the brokers, as a new topic of Kafka does.
    let world = world(
        "name: ledgers\n\
         configs:\n  \
           log.cleaner.min.compaction.lag.ms: 9\n\
         topics:\n  \
           - name: orders\n    \
             configs:\n      \
               remote.storage.enable: true\n  \
           - name: payments\n    \
             configs:\n      \
               max.compaction.lag.ms: 3\n",
    );

    assert_eq!(
        misfits(&world, &WorldFiles::new()),
        [
            "topics[0].configs: Tiered Storage functionality is disabled in the broker. Topic cannot be configured \
             with remote log storage.",
            "topics[1].configs: conflict topic config setting min.compaction.lag.ms (9) > max.compaction.lag.ms (3)",
        ]
    );
}
