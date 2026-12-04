//! Templates of `world.md` § Templates: how they read, where a placeholder that does not read stands, and how a
//! record fills them.

use std::num::NonZeroU32;

use gaslightmq_clock::UtcInstant;
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Value, ValuePath};
use gaslightmq_virtual_log::{
    BatchSize, List, ListName, Lists, Placeholder, PlaceholderError, RecordValues, Seed, Template, TemplateError,
    TemplateText, TemplateTextError, VirtualRecords, VirtualTopic, VirtualTopicError, WorldTopic,
};

fn topic(template: &str, key: Option<&str>, lists: &Lists) -> Result<VirtualTopic, VirtualTopicError> {
    let mut records = VirtualRecords::new(1000, None).expect("existing records");
    if let Some(key) = key {
        records = records.with_key(TemplateText::new(key).expect("a key"));
    }
    VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(1_767_225_600_000).expect("an instant"),
            topic: TopicName::new("orders").expect("a topic name"),
            partitions: NonZeroU32::new(3).expect("three partitions"),
        },
        &records,
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(Template::from_json(template).expect("a template")),
            schema: None,
        },
        lists,
    )
}

fn amounts_and_customers() -> Lists {
    Lists::new([
        (
            ListName::new("customers").expect("a list name"),
            List::new([Value::from("acme"), Value::from("globex")]).expect("a list"),
        ),
        (
            ListName::new("amounts").expect("a list name"),
            List::new([Value::from(5), Value::from(10)]).expect("a list"),
        ),
    ])
    .expect("two lists")
}

fn value_at(topic: &VirtualTopic, offset: u32) -> String {
    let record = topic
        .record(PartitionNumber::from(1), Offset::from(offset), 1_767_225_600_000)
        .expect("a record");
    String::from_utf8(record.value().to_vec()).expect("JSON text")
}

#[test]
fn a_placeholder_that_is_the_whole_string_takes_its_type() {
    let topic = topic(
        r#"{"seq": "{{seq}}", "offset": "{{ offset }}", "partition": "{{partition}}", "at": "{{timestamp}}", "amount": "{{pick amounts}}", "flag": true, "none": null}"#,
        None,
        &amounts_and_customers(),
    )
    .expect("a topic");

    let value = Value::from_json(&value_at(&topic, 4)).expect("JSON");

    assert_eq!(value.field("seq"), Some(&Value::from(13)));
    assert_eq!(value.field("offset"), Some(&Value::from(4)));
    assert_eq!(value.field("partition"), Some(&Value::from(1)));
    assert_eq!(value.field("at"), Some(&Value::from(1_767_225_600_000_i64)));
    assert!(matches!(value.field("amount"), Some(Value::Number(_))));
    assert_eq!(value.field("flag"), Some(&Value::Boolean(true)));
    assert_eq!(value.field("none"), Some(&Value::Null));
}

#[test]
fn a_string_with_more_than_a_placeholder_is_text() {
    let topic = topic(
        r#"{"line": "order {{seq}} of {{pick customers}} at {{offset}}", "items": ["{{partition}}x"]}"#,
        Some("{{pick customers}}-{{seq}}"),
        &amounts_and_customers(),
    )
    .expect("a topic");

    let record = topic
        .record(PartitionNumber::from(1), Offset::from(4), 0)
        .expect("a record");
    let value = Value::from_json(std::str::from_utf8(record.value()).expect("UTF-8")).expect("JSON");

    let Some(Value::Text(line)) = value.field("line") else {
        panic!("text: {value:?}")
    };
    assert!(line.starts_with("order 13 of "), "{line}");
    assert!(line.ends_with(" at 4"), "{line}");
    assert_eq!(value.field("items"), Some(&Value::list([Value::from("1x")])));
    let key = record.key().expect("a key");
    assert!(
        key.ends_with("-13") && (key.starts_with("acme") || key.starts_with("globex")),
        "{key}"
    );
}

#[test]
fn a_number_counts_in_the_decimals_of_its_bounds() {
    let topic = topic(
        r#"{"whole": "{{number 5 500}}", "cents": "{{number 5.00 500.00}}", "mixed": "{{number -1 1.5}}"}"#,
        None,
        &Lists::default(),
    )
    .expect("a topic");

    for offset in 0..200 {
        let value = Value::from_json(&value_at(&topic, offset)).expect("JSON");
        let Some(Value::Number(whole)) = value.field("whole") else {
            panic!("a number")
        };
        let whole = whole.as_i64().expect("a whole number");
        assert!((5..=500).contains(&whole), "{whole}");
        let Some(Value::Number(cents)) = value.field("cents") else {
            panic!("a number")
        };
        let (digits, decimals) = cents.as_decimal().expect("a decimal");
        assert_eq!(decimals, 2, "{cents}");
        assert!((500..=50_000).contains(&digits), "{cents}");
        let Some(Value::Number(mixed)) = value.field("mixed") else {
            panic!("a number")
        };
        let (digits, decimals) = mixed.as_decimal().expect("a decimal");
        assert_eq!(decimals, 1, "{mixed}");
        assert!((-10..=15).contains(&digits), "{mixed}");
    }
}

#[test]
fn a_template_that_is_one_string_draws_with_the_empty_path() {
    let topic = topic(r#""{{uuid}}""#, None, &Lists::default()).expect("a topic");
    let record = Seed::new(7).record(
        &TopicName::new("orders").expect("a topic name"),
        PartitionNumber::from(1),
        Offset::from(4),
    );

    let value = value_at(&topic, 4);

    let draw = record.draw(&ValuePath::root(), 0);
    let uuid = value.trim_matches('"');
    assert_eq!(&uuid[..8], &format!("{draw:016x}")[..8]);
    assert_eq!(uuid.len(), 36);
    assert_eq!(&uuid[14..15], "4", "the version");
}

#[test]
fn a_field_added_to_a_template_changes_no_other_field() {
    let lists = amounts_and_customers();
    let before = topic(r#"{"customer": "{{pick customers}}"}"#, None, &lists).expect("a topic");
    let after = topic(
        r#"{"id": "{{uuid}}", "customer": "{{pick customers}}", "amount": "{{number 1 9}}"}"#,
        None,
        &lists,
    )
    .expect("a topic");

    for offset in 0..50 {
        let before = Value::from_json(&value_at(&before, offset)).expect("JSON");
        let after = Value::from_json(&value_at(&after, offset)).expect("JSON");
        assert_eq!(before.field("customer"), after.field("customer"));
    }
}

#[test]
fn a_pick_of_a_list_that_the_world_does_not_name_does_not_read() {
    let error = topic(r#"{"items": [{"who": "{{pick suppliers}}"}]}"#, None, &Lists::default()).expect_err("an error");

    assert_eq!(
        error,
        VirtualTopicError::UnknownList {
            path: ValuePath::root().field("items").item(0).field("who"),
            list: ListName::new("suppliers").expect("a list name"),
        }
    );
    assert_eq!(
        error.to_string(),
        "`/items/0/who`: `{{pick suppliers}}` names a list that the world does not have"
    );

    let key = topic("{}", Some("{{pick suppliers}}"), &Lists::default()).expect_err("an error");
    assert_eq!(
        key.to_string(),
        "`key`: `{{pick suppliers}}` names a list that the world does not have"
    );
}

/// A template whose string at `/field` holds `text`, and the error it reads with.
fn error_of(text: &str) -> TemplateError {
    let template = Value::object([("field", Value::from(text))]);
    Template::new(template).expect_err("an error")
}

fn placeholder_error(at: usize, error: PlaceholderError) -> TemplateError {
    TemplateError::InvalidText {
        path: ValuePath::root().field("field"),
        error: TemplateTextError::InvalidPlaceholder { at, error },
    }
}

#[test]
fn a_placeholder_that_does_not_read_says_where_it_stands() {
    assert_eq!(
        error_of("id-{{sequence}}"),
        placeholder_error(
            3,
            PlaceholderError::UnknownName {
                name: "sequence".to_owned()
            }
        )
    );
    assert_eq!(
        error_of("{{seq}} and {{number 5}}"),
        placeholder_error(
            12,
            PlaceholderError::Arguments {
                name: "number".to_owned(),
                expected: 2,
                found: 1
            }
        )
    );
    assert_eq!(
        error_of("{{number five 500}}"),
        placeholder_error(
            0,
            PlaceholderError::NotABound {
                text: "five".to_owned()
            }
        )
    );
    assert_eq!(
        error_of("{{number 1e3 5000}}"),
        placeholder_error(0, PlaceholderError::NotABound { text: "1e3".to_owned() })
    );
    assert_eq!(
        error_of("{{number  5 500}}"),
        placeholder_error(
            0,
            PlaceholderError::NotSingleSpaces {
                text: "number  5 500".to_owned()
            }
        )
    );
    assert_eq!(error_of("{{ }}"), placeholder_error(0, PlaceholderError::Empty));
    assert_eq!(
        error_of("x{{seq"),
        TemplateError::InvalidText {
            path: ValuePath::root().field("field"),
            error: TemplateTextError::Unclosed { at: 1 },
        }
    );
    assert_eq!(
        error_of("{{number 5.5 5.25}}").to_string(),
        "`/field`: the placeholder at byte 0: {{number 5.5 5.25}} has its low bound above its high one"
    );
}

#[test]
fn a_template_is_json() {
    let error = Template::from_json(r#"{"id": "order-{{seq}}""#).expect_err("an error");
    let TemplateError::NotJson { error } = error else {
        panic!("not JSON: {error}")
    };
    assert_eq!(error.at, 22);
}

#[test]
fn the_name_of_a_key_holds_no_placeholder() {
    let template = Template::from_json(r#"{"{{seq}}": "{{seq}}"}"#).expect("a template");
    let topic = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(1_767_225_600_000).expect("an instant"),
            topic: TopicName::new("orders").expect("a topic name"),
            partitions: NonZeroU32::new(1).expect("one partition"),
        },
        &VirtualRecords::new(10, None).expect("records"),
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(template),
            schema: None,
        },
        &Lists::default(),
    )
    .expect("a topic");

    let record = topic
        .record(PartitionNumber::from(0), Offset::from(3), 0)
        .expect("a record");

    assert_eq!(record.value(), br#"{"{{seq}}":3}"#);
}

#[test]
fn a_placeholder_writes_its_text_back() {
    for text in [
        "offset",
        "partition",
        "seq",
        "timestamp",
        "uuid",
        "pick customers",
        "number 5.00 500.00",
    ] {
        let placeholder: Placeholder = text.parse().expect("a placeholder");
        assert_eq!(placeholder.to_string(), format!("{{{{{text}}}}}"));
    }
}

#[test]
fn a_list_holds_text_or_numbers() {
    assert!(List::new([]).is_err());
    assert!(List::new([Value::from("acme"), Value::from(1)]).is_err());
    assert!(List::new([Value::Boolean(true)]).is_err());
    assert!(ListName::new("two words").is_err());
}
