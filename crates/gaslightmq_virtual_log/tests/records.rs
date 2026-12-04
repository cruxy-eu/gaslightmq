//! The key `records` of a topic, as a world definition writes it, and records that a schema makes up.

use std::num::NonZeroU32;

use gaslightmq_clock::{TimeSpan, UtcInstant};
use gaslightmq_journal::RecordingId;
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Format, Frame, Schema, SchemaId, SubjectName, Value, ValuePath};
use gaslightmq_virtual_log::{
    BatchSize, FilePath, Linger, Lists, Rate, RecordValues, Records, RecordsError, SchemaSource, Seed, Source,
    TemplateSource, VirtualTopic, WorldTopic,
};
use serde_json::json;

fn read(records: serde_json::Value) -> Result<Records, serde_json::Error> {
    serde_json::from_value(records)
}

/// Reads the records, writes them back, and checks that they write as they were written.
fn round_trip(records: &serde_json::Value) -> Records {
    let read = read(records.clone()).expect("records");
    assert_eq!(&serde_json::to_value(&read).expect("written"), records);
    read
}

#[test]
fn virtual_records_read_with_their_defaults() {
    let records = round_trip(&json!({
        "template": "templates/order.json",
        "key": "order-{{seq}}",
        "existing": 100_000_000,
        "arriving": "50/s",
    }));

    let Source::Virtual(virtual_records) = records.source() else {
        panic!("virtual records")
    };
    assert_eq!(
        virtual_records.template(),
        Some(&TemplateSource::File(FilePath::new("templates/order.json")))
    );
    assert_eq!(
        virtual_records.key().map(ToString::to_string).as_deref(),
        Some("order-{{seq}}")
    );
    assert_eq!(virtual_records.existing(), 100_000_000);
    assert_eq!(
        virtual_records.arriving(),
        Some("50/s".parse::<Rate>().expect("a rate"))
    );
    assert_eq!(virtual_records.linger(), Linger::DEFAULT);
    assert_eq!(records.batch(), BatchSize::DEFAULT);
    assert_eq!(records.format(), Format::Json);
}

#[test]
fn virtual_records_read_every_key() {
    let records = round_trip(&json!({
        "subject": "orders-v2",
        "template": {"id": "order-{{seq}}", "items": ["{{uuid}}"]},
        "arriving": "90/m",
        "batch": 500,
        "linger": "1s",
    }));

    let Source::Virtual(virtual_records) = records.source() else {
        panic!("virtual records")
    };
    let Some(TemplateSource::Inline(template)) = virtual_records.template() else {
        panic!("a template")
    };
    assert_eq!(template.as_value().field("id"), Some(&Value::from("order-{{seq}}")));
    assert_eq!(virtual_records.existing(), 0);
    assert_eq!(virtual_records.arriving().map(Rate::per_millis), Some(60_000));
    assert_eq!(virtual_records.linger().span(), TimeSpan::from_secs(1));
    assert_eq!(records.batch().get(), 500);
    assert_eq!(
        records.subject(),
        Some(&SubjectName::new("orders-v2").expect("a subject"))
    );
}

#[test]
fn a_data_file_reads() {
    let records = round_trip(&json!({"file": "data/payments.jsonl", "batch": 50}));

    assert_eq!(records.source(), &Source::File(FilePath::new("data/payments.jsonl")));
    assert_eq!(records.batch().get(), 50);
}

#[test]
fn a_recording_reads() {
    let records = round_trip(&json!({"recording": "staging-proxy.2026-11-21T14-02-11.527Z"}));

    let recording: RecordingId = "staging-proxy.2026-11-21T14-02-11.527Z"
        .parse()
        .expect("a recording ID");
    assert_eq!(records.source(), &Source::Recording(recording));
}

#[test]
fn a_schema_without_records_writes_what_clients_produce() {
    let records = round_trip(&json!({"schema": {"type": "object"}}));

    assert_eq!(records.source(), &Source::Produced);
    assert_eq!(
        records.schema(),
        Some(&SchemaSource::Inline(Value::object([("type", Value::from("object"))])))
    );
}

#[test]
fn records_come_from_one_source() {
    let error = read(json!({"file": "data/payments.jsonl", "existing": 10})).expect_err("an error");
    assert!(
        error.to_string().starts_with(
            &RecordsError::TwoSources {
                first: "a data file",
                second: "virtual records"
            }
            .to_string()
        ),
        "{error}"
    );
}

#[test]
fn records_that_do_not_read_say_why() {
    let cases = [
        (json!({"template": "t.json"}), RecordsError::NoRecords.to_string()),
        (
            json!({"existing": 10}),
            RecordsError::NothingToMakeRecordsFrom.to_string(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "message": "Order"}),
            RecordsError::MessageWithoutProtobuf { format: Format::Json }.to_string(),
        ),
        (
            json!({"recording": "staging-proxy.2026-11-21T14-02-11.527Z", "batch": 5}),
            "`batch` is no key of records from a recording".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "arriving": "0/s"}),
            "the rate \"0/s\" has no records".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "arriving": "50 a second"}),
            "\"50 a second\" is no rate".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "linger": "0ms"}),
            "`linger` is longer than no time".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "batch": 0}),
            "a batch holds at least one record".to_owned(),
        ),
        (
            json!({"existing": 10, "template": 5}),
            "a template is the path of its file".to_owned(),
        ),
        (
            json!({"existing": 10, "template": {"id": "{{nope}}"}}),
            "`/id`: the placeholder at byte 0: \"nope\" is no placeholder".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "format": "cobol"}),
            "\"cobol\" is no record format".to_owned(),
        ),
        (
            json!({"existing": 10, "template": "t.json", "partitions": 3}),
            "unknown field `partitions`".to_owned(),
        ),
    ];
    for (records, expected) in cases {
        let error = read(records.clone()).expect_err("an error").to_string();
        assert!(error.starts_with(&expected), "{records}: {error}");
    }
}

#[test]
fn a_schema_makes_up_every_field_without_a_template() {
    let schema = Schema::json(
        r#"{"type": "object", "properties": {"id": {"type": "string"}, "customer": {"type": "string"}, "amount": {"type": "number"}}}"#,
    )
    .expect("a JSON Schema");
    let id = SchemaId::from(1);
    let records: Records =
        serde_json::from_value(json!({"schema": "schemas/order.json", "existing": 1_000_000})).expect("records");
    let Source::Virtual(virtual_records) = records.source() else {
        panic!("virtual records")
    };
    let orders = TopicName::new("orders").expect("a topic name");
    let topic = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(1_767_225_600_000).expect("an instant"),
            topic: orders.clone(),
            partitions: NonZeroU32::new(3).expect("three partitions"),
        },
        virtual_records,
        records.batch(),
        RecordValues {
            template: None,
            schema: Some((schema.clone(), id)),
        },
        &Lists::default(),
    )
    .expect("a topic");
    let partition = PartitionNumber::from(0);

    let record = topic
        .record(partition, Offset::ZERO, 1_766_225_601_000)
        .expect("a record");

    let (frame, body) = Frame::read(Format::Json, record.value()).expect("a frame");
    assert_eq!(frame.id(), id);
    let value = schema.decode(body).expect("JSON");
    assert_eq!(
        value,
        Value::object([
            ("id", Value::from("id-5694")),
            ("customer", Value::from("customer-7095")),
            ("amount", Value::from(gaslightmq_schema::Number::decimal(73_272, 2))),
        ])
    );
    let draws = Seed::new(7).record(&orders, partition, Offset::ZERO);
    assert_eq!(draws.draw(&ValuePath::root().field("id"), 0) % 10_000, 5694);
}
