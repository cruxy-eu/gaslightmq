//! The golden vectors of `world.md` § Golden vectors, byte for byte.
//!
//! The deriving function is frozen once it has shipped: people keep the data that it gives.
//! Every value here is the specification's own.

use std::fmt::Write as _;
use std::num::NonZeroU32;

use gaslightmq_clock::{Instant, UtcInstant};
use gaslightmq_kernel::prelude::*;
use gaslightmq_schema::{Value, ValuePath};
use gaslightmq_virtual_log::deriving::{hash, mix};
use gaslightmq_virtual_log::{
    BatchSize, List, ListName, Lists, RecordValues, Seed, Template, TemplateText, VirtualRecords, VirtualTopic,
    WorldTopic,
};

/// The order template of `world.md` § Templates, which example 02 uses.
const ORDER_TEMPLATE: &str = r#"{
  "id": "order-{{seq}}",
  "customer": "{{pick customers}}",
  "amount": "{{number 5 500}}",
  "placed_at": "{{timestamp}}"
}"#;

/// `2026-01-01T00:00:00Z`, the start of the worlds of examples 02 and 06.
const START: u64 = 1_767_225_600_000;

fn orders() -> TopicName {
    TopicName::new("orders").expect("a topic name")
}

/// The topic `orders` of example 02: seed 7, three partitions, a hundred million existing records,
/// the order template, the list `customers: [acme, globex, initech]` and the key `order-{{seq}}`.
fn example_02() -> VirtualTopic {
    let customers = List::new([Value::from("acme"), Value::from("globex"), Value::from("initech")]).expect("a list");
    let lists = Lists::new([(ListName::new("customers").expect("a list name"), customers)]).expect("one list");
    let records = VirtualRecords::new(100_000_000, None)
        .expect("existing records")
        .with_key(TemplateText::new("order-{{seq}}").expect("a key"));
    VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(START).expect("an instant"),
            topic: orders(),
            partitions: NonZeroU32::new(3).expect("three partitions"),
        },
        &records,
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(Template::from_json(ORDER_TEMPLATE).expect("the order template")),
            schema: None,
        },
        &lists,
    )
    .expect("the topic of example 02")
}

#[test]
fn mix_and_hash_give_their_golden_values() {
    assert_eq!(mix(0), 0xe220_a839_7b1d_cdaf);
    assert_eq!(mix(7), 0x63cb_e1e4_5932_0dd7);
    assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(hash("orders"), 0x0012_5d92_50be_8b4c);
    assert_eq!(hash("/customer"), 0x6928_8b51_82c7_d486);
    assert_eq!(hash("/amount"), 0x50fa_8430_56a7_cde2);
    assert_eq!(hash("key"), 0x3dc9_4a19_365b_10ec);
}

/// One row of the table of example 02: a record of partition 0.
struct Row {
    offset: u32,
    record: u64,
    customer_draw: u64,
    amount_draw: u64,
    key: &'static str,
    value: &'static str,
}

const PARTITION_0: [Row; 4] = [
    Row {
        offset: 0,
        record: 0x0082_48fe_4115_e614,
        customer_draw: 0xbea9_4bba_7e30_f6d7,
        amount_draw: 0x3c92_1990_18d8_b8f8,
        key: "order-0",
        value: r#"{"id":"order-0","customer":"globex","amount":493,"placed_at":1667225601000}"#,
    },
    Row {
        offset: 30_000_000,
        record: 0x1cdc_c1de_39a6_ec24,
        customer_draw: 0x8771_afbb_aa23_a9c1,
        amount_draw: 0xf42e_716f_f2af_81a4,
        key: "order-90000000",
        value: r#"{"id":"order-90000000","customer":"globex","amount":233,"placed_at":1757225601000}"#,
    },
    Row {
        offset: 30_000_001,
        record: 0x7d0f_45db_c377_af27,
        customer_draw: 0xe847_2add_c605_ba8e,
        amount_draw: 0x7c44_2c29_e2e2_b6f7,
        key: "order-90000003",
        value: r#"{"id":"order-90000003","customer":"initech","amount":204,"placed_at":1757225604000}"#,
    },
    Row {
        offset: 30_000_002,
        record: 0x9465_0f1e_6674_841c,
        customer_draw: 0x76aa_01ec_c5a8_1b58,
        amount_draw: 0xe24e_342c_6ac3_1061,
        key: "order-90000006",
        value: r#"{"id":"order-90000006","customer":"acme","amount":86,"placed_at":1757225607000}"#,
    },
];

#[test]
fn the_records_of_example_02_are_the_golden_ones() {
    let topic = example_02();
    let partition = PartitionNumber::from(0);
    for row in PARTITION_0 {
        let offset = Offset::from(row.offset);
        let record = Seed::new(7).record(&orders(), partition, offset);
        assert_eq!(record.value(), row.record, "record at {offset}");
        assert_eq!(
            record.draw(&ValuePath::from_pointer("/customer"), 0),
            row.customer_draw,
            "draw of /customer at {offset}"
        );
        assert_eq!(
            record.draw(&ValuePath::from_pointer("/amount"), 0),
            row.amount_draw,
            "draw of /amount at {offset}"
        );

        let timestamp = topic.existing_timestamp(partition, offset).expect("an existing record");
        let made = topic.record(partition, offset, timestamp).expect("a record");
        assert_eq!(made.key(), Some(row.key), "key at {offset}");
        assert_eq!(made.value(), row.value.as_bytes(), "value at {offset}");
    }
}

#[test]
fn a_batch_at_thirty_million_holds_the_golden_records() {
    let topic = example_02();
    let partition = PartitionNumber::from(0);

    let batch = topic
        .batch(partition, Offset::from(30_000_001), Instant::ZERO)
        .expect("records that are made")
        .expect("a batch at an existing offset");

    assert_eq!(batch.base_offset(), Offset::from(30_000_000));
    let golden: Vec<(&str, &[u8])> = PARTITION_0[1..]
        .iter()
        .map(|row| (row.key, row.value.as_bytes()))
        .collect();
    let made: Vec<(&str, &[u8])> = batch.records()[..3]
        .iter()
        .map(|record| (record.key().expect("a key"), record.value()))
        .collect();
    assert_eq!(made, golden);
}

#[test]
fn the_record_at_offset_41_of_partition_2_draws_its_golden_values() {
    let record = Seed::new(7).record(&orders(), PartitionNumber::from(2), Offset::from(41));
    assert_eq!(record.value(), 0xb9cd_cf03_fe79_08fc);

    let reference = record.draw(&ValuePath::from_pointer("/ref"), 0);
    assert_eq!(reference, 0x1348_35d8_ae1b_e024);
    assert_eq!(mix(reference), 0x8013_15df_79dd_153b);

    assert_eq!(
        record.draw(&ValuePath::from_pointer("/price"), 0),
        0xe663_99e7_cc42_8f6e
    );

    let note = ValuePath::from_pointer("/note");
    assert_eq!(record.draw(&note, 0), 0x0409_af6e_8b04_79dd);
    assert_eq!(record.draw(&note, 1), 0x0f9b_a1fb_af10_b647);
}

#[test]
fn the_placeholders_of_offset_41_of_partition_2_write_their_golden_text() {
    let template = Template::from_json(
        r#"{"seq": "{{seq}}", "ref": "{{uuid}}", "price": "{{number 5.00 500.00}}", "note": "{{offset}} {{partition}}"}"#,
    )
    .expect("a template");
    let topic = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start: UtcInstant::new(START).expect("an instant"),
            topic: orders(),
            partitions: NonZeroU32::new(3).expect("three partitions"),
        },
        &VirtualRecords::new(100_000_000, None).expect("existing records"),
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(template),
            schema: None,
        },
        &Lists::default(),
    )
    .expect("the topic");

    let record = topic
        .record(PartitionNumber::from(2), Offset::from(41), 0)
        .expect("a record");

    assert_eq!(
        record.value(),
        br#"{"seq":125,"ref":"134835d8-ae1b-4024-8013-15df79dd153b","price":168.17,"note":"41 2"}"#
    );
}

#[test]
fn the_ids_of_the_world_are_the_golden_ones() {
    let topic_id = Seed::new(7).topic_id(&orders(), 0).expect("a topic ID");
    assert_eq!(uuid(topic_id.as_bytes()), "208470bc-41d6-4a79-8ea1-340327529937");

    assert_eq!(
        base64_for_urls(&Seed::new(7).cluster_id(Some("orders-world"))),
        "BdoTmaWXRK-i_lgFwYKMMg"
    );
    assert_eq!(
        base64_for_urls(&Seed::default().cluster_id(None)),
        "vXQGyqEpR0eMWuddtPYgIw"
    );
}

/// The made-up values of the first two records of example 06, which the schema makes from these draws.
/// The bytes of their Avro encoding wait for the Avro schema of `gaslightmq_schema`.
#[test]
fn the_draws_of_example_06_make_its_golden_values() {
    let start = UtcInstant::new(START).expect("an instant");
    let topic = VirtualTopic::new(
        WorldTopic {
            seed: Seed::new(7),
            start,
            topic: orders(),
            partitions: NonZeroU32::new(3).expect("three partitions"),
        },
        &VirtualRecords::new(1_000_000, None).expect("existing records"),
        BatchSize::DEFAULT,
        RecordValues {
            template: Some(Template::from_json(r#"{"made": "up"}"#).expect("a template")),
            schema: None,
        },
        &Lists::default(),
    )
    .expect("the topic of example 06");
    let partition = PartitionNumber::from(0);

    let made: Vec<(u64, u64, u64, i64)> = [0, 1]
        .into_iter()
        .map(|offset| {
            let offset = Offset::from(offset);
            let record = Seed::new(7).record(&orders(), partition, offset);
            (
                record.draw(&ValuePath::from_pointer("/id"), 0) % 10_000,
                record.draw(&ValuePath::from_pointer("/customer"), 0) % 10_000,
                record.draw(&ValuePath::from_pointer("/amount"), 0) % 100_000,
                topic.existing_timestamp(partition, offset).expect("an existing record"),
            )
        })
        .collect();

    assert_eq!(
        made,
        [
            (5694, 7095, 73_272, 1_766_225_601_000),
            (4673, 1917, 19_251, 1_766_225_604_000)
        ]
    );
}

/// Sixteen bytes as a UUID writes them: `8-4-4-4-12` lower-case hexadecimal digits.
fn uuid(bytes: &[u8; 16]) -> String {
    let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
        write!(hex, "{byte:02x}").expect("a write to a string");
        hex
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// Base64 for URLs without padding, as Kafka writes a cluster ID.
fn base64_for_urls(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let bits = chunk.iter().enumerate().fold(0_u32, |bits, (index, byte)| {
            bits | (u32::from(*byte) << (16 - 8 * index))
        });
        for index in 0..=chunk.len() {
            text.push(char::from(ALPHABET[(bits >> (18 - 6 * index) & 0x3f) as usize]));
        }
    }
    text
}
