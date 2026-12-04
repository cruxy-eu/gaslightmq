//! An Avro schema reads from its text, encodes and decodes a record in Avro's binary encoding, says where a value
//! does not fit, and makes up a record from the draws of the record.

#![cfg(feature = "avro")]

use std::fmt::Write as _;

use gaslightmq_schema::{
    Draws, Format, Frame, Misfit, Number, Schema, SchemaId, SubjectName, Subjects, Value, ValuePath,
};

/// The schema of an order of example 06: `examples/06-avro-and-schema-registry/schemas/order.avsc`.
const ORDER: &str = include_str!("../../../examples/06-avro-and-schema-registry/schemas/order.avsc");

/// A record of the topic `orders` of example 06: its `record` number of the deriving function, and its timestamp.
struct Record {
    record: u64,
    timestamp: i64,
}

/// The records at offsets 0 and 1 of partition 0.
const OFFSET_0: Record = Record {
    record: 0x0082_48fe_4115_e614,
    timestamp: 1_766_225_601_000,
};

fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn hash(text: &str) -> u64 {
    text.bytes().fold(0xCBF2_9CE4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01B3)
    })
}

impl Draws for Record {
    /// `derive(record xor hash(path), 0)`.
    fn draw(&self, path: &ValuePath) -> u64 {
        mix(mix(self.record ^ hash(path.as_str())))
    }

    fn mix(&self, value: u64) -> u64 {
        mix(value)
    }

    fn timestamp(&self) -> i64 {
        self.timestamp
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

#[test]
fn the_orders_of_example_06_have_their_golden_bytes() -> Result<(), Misfit> {
    let order = Schema::avro(ORDER).expect("the Avro schema of example 06");
    let subjects = Subjects::new([(SubjectName::value_of("orders"), order)]).expect("one subject");
    let subject = subjects
        .get(&SubjectName::value_of("orders"))
        .expect("the subject of orders");

    let made_up = subject.schema().make_up(&OFFSET_0)?;
    let mut record = Vec::new();
    subject.schema().frame(subject.id()).write(&mut record);
    record.extend(subject.schema().encode(&made_up)?);

    assert_eq!(
        made_up,
        Value::object([
            ("id", Value::from("id-5694")),
            ("customer", Value::from("customer-7095")),
            ("amount", Value::Number("732.72".parse().expect("a number"))),
            ("placed_at", Value::from(1_766_225_601_000_i64)),
        ])
    );
    assert_eq!(
        hex(&record),
        "00000000010e69642d353639341a637573746f6d65722d37303935f6285c8fc2e58640d087ffb3e766"
    );

    let (frame, body) = Frame::read(Format::Avro, &record).expect("a frame");
    assert_eq!(frame.id(), SchemaId::from(1));
    assert_eq!(
        subjects
            .schema(frame.id())
            .expect("the schema of the frame")
            .decode(body),
        Ok(made_up)
    );
    Ok(())
}

/// `derive(a, b, c, …)` of the deriving function.
fn derive(numbers: &[u64]) -> u64 {
    numbers
        .iter()
        .skip(1)
        .fold(mix(numbers[0]), |state, number| mix(state ^ number))
}

#[test]
fn the_second_order_of_example_06_has_its_golden_bytes() -> Result<(), Misfit> {
    let order = Schema::avro(ORDER).expect("the Avro schema of example 06");
    let record = |offset| derive(&[7, hash("orders"), 0, offset]);
    assert_eq!(record(0), OFFSET_0.record, "the deriving function of the test");
    let offset_1 = Record {
        record: record(1),
        timestamp: 1_766_225_604_000,
    };

    let mut bytes = Vec::new();
    order.frame(SchemaId::from(1)).write(&mut bytes);
    bytes.extend(order.encode(&order.make_up(&offset_1)?)?);

    assert_eq!(
        hex(&bytes),
        "00000000010e69642d343637331a637573746f6d65722d31393137b81e85eb51106840c0b6ffb3e766"
    );
    Ok(())
}

/// A schema with every kind of type of Avro.
const SHIPMENT: &str = r#"{
    "type": "record",
    "name": "Shipment",
    "namespace": "com.example.shop",
    "fields": [
        {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["PLACED", "PAID", "SHIPPED"]}},
        {"name": "items", "type": {"type": "array", "items": {
            "type": "record",
            "name": "Item",
            "fields": [
                {"name": "sku", "type": "string"},
                {"name": "quantity", "type": "int"},
                {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 7, "scale": 2}}
            ]
        }}},
        {"name": "labels", "type": {"type": "map", "values": "string"}},
        {"name": "note", "type": ["null", "string"], "default": null},
        {"name": "checksum", "type": {"type": "fixed", "name": "Checksum", "size": 4}},
        {"name": "shipped_on", "type": {"type": "int", "logicalType": "date"}},
        {"name": "shipped_at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "weight", "type": "float"},
        {"name": "fragile", "type": "boolean"},
        {"name": "carrier", "type": "string", "default": "post"},
        {"name": "next", "type": ["null", "Shipment"], "default": null}
    ]
}"#;

fn number(text: &str) -> Value {
    Value::Number(text.parse::<Number>().expect("a number"))
}

fn shipment() -> Value {
    Value::object([
        ("id", Value::from("134835d8-ae1b-4024-8013-15df79dd153b")),
        ("status", Value::from("PAID")),
        (
            "items",
            Value::list([Value::object([
                ("sku", Value::from("sku-1")),
                ("quantity", Value::from(2)),
                ("price", number("-129.50")),
            ])]),
        ),
        ("labels", Value::object([("gate", Value::from("B"))])),
        ("note", Value::from("leave at the door")),
        ("checksum", Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])),
        ("shipped_on", Value::from(20_442)),
        ("shipped_at", Value::from(1_766_225_601_000_000_i64)),
        ("weight", number("2.5")),
        ("fragile", Value::from(true)),
        ("carrier", Value::from("post")),
        ("next", Value::Null),
    ])
}

#[test]
fn a_shipment_reads_back_as_it_was_written() -> Result<(), Misfit> {
    let schema = Schema::avro(SHIPMENT).expect("an Avro schema");

    let body = schema.encode(&shipment())?;

    assert_eq!(schema.decode(&body), Ok(shipment()));
    Ok(())
}

#[test]
fn a_field_that_a_value_leaves_out_takes_its_default() -> Result<(), Misfit> {
    let schema = Schema::avro(SHIPMENT).expect("an Avro schema");
    let without_defaults = match shipment() {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .filter(|(name, _)| !["note", "carrier", "next"].contains(&name.as_str()))
                .collect(),
        ),
        other => other,
    };

    let decoded = schema.decode(&schema.encode(&without_defaults)?).expect("a shipment");

    assert_eq!(decoded.field("note"), Some(&Value::Null));
    assert_eq!(decoded.field("carrier"), Some(&Value::from("post")));
    Ok(())
}

#[test]
fn a_decimal_is_written_as_its_digits() -> Result<(), Misfit> {
    let price =
        Schema::avro(r#"{"type": "bytes", "logicalType": "decimal", "precision": 7, "scale": 2}"#).expect("a decimal");

    // -12950 in two's complement is 0xcd6a.
    assert_eq!(price.encode(&number("-129.50"))?, b"\x04\xcd\x6a");
    assert_eq!(
        price.encode(&number("5"))?,
        price.encode(&number("5.00"))?,
        "a whole number fits a decimal"
    );
    assert_eq!(price.decode(b"\x04\xcd\x6a"), Ok(number("-129.50")));
    assert!(price.fits(&number("1.005")).is_err(), "more decimals than the scale");
    assert!(
        price.fits(&number("100000.00")).is_err(),
        "more digits than the precision"
    );
    Ok(())
}

#[test]
fn a_misfit_names_its_field() {
    let schema = Schema::avro(SHIPMENT).expect("an Avro schema");
    let with = |name: &str, value: Value| match shipment() {
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(own, field)| {
                    if own == name {
                        (own, value.clone())
                    } else {
                        (own, field)
                    }
                })
                .collect(),
        ),
        other => other,
    };
    let misfit = |value: Value| schema.fits(&value).map_err(|misfit| misfit.path.as_str().to_owned());

    let quantity = Value::list([Value::object([
        ("sku", Value::from("sku-1")),
        ("quantity", Value::from("two")),
        ("price", number("1.00")),
    ])]);
    assert_eq!(misfit(with("items", quantity)), Err("/items/0/quantity".to_owned()));
    assert_eq!(misfit(with("status", Value::from("LOST"))), Err("/status".to_owned()));
    assert_eq!(
        misfit(with("note", Value::from(5))),
        Err("/note".to_owned()),
        "the one type of the union besides null"
    );
    assert_eq!(
        misfit(with("checksum", Value::Bytes(vec![1]))),
        Err("/checksum".to_owned())
    );
    assert_eq!(misfit(with("id", Value::from("not-a-uuid"))), Err("/id".to_owned()));
    assert_eq!(
        misfit(with("shipped_on", Value::from(1_i64 << 40))),
        Err("/shipped_on".to_owned())
    );
    let mut extra = shipment();
    if let Value::Object(fields) = &mut extra {
        fields.push(("colour".to_owned(), Value::from("red")));
    }
    assert_eq!(misfit(extra), Err("/colour".to_owned()));
    let mut missing = shipment();
    if let Value::Object(fields) = &mut missing {
        fields.retain(|(name, _)| name != "fragile");
    }
    assert_eq!(misfit(missing), Err("/fragile".to_owned()));
}

#[test]
fn a_shipment_is_made_up_from_the_draws_of_its_fields() -> Result<(), Misfit> {
    let schema = Schema::avro(SHIPMENT).expect("an Avro schema");
    let draw = |path: &str| OFFSET_0.draw(&ValuePath::from_pointer(path));

    let made_up = schema.make_up(&OFFSET_0)?;

    let status = ["PLACED", "PAID", "SHIPPED"][usize::try_from(draw("/status") % 3).expect("an index")];
    assert_eq!(made_up.field("status"), Some(&Value::from(status)));
    let price = Number::decimal(i128::from(draw("/items/0/price") % 100_000), 2);
    let item = Value::object([
        ("sku", Value::from(format!("sku-{}", draw("/items/0/sku") % 10_000))),
        ("quantity", Value::from(draw("/items/0/quantity") % 1000)),
        ("price", Value::Number(price)),
    ]);
    assert_eq!(made_up.field("items"), Some(&Value::list([item])));
    assert_eq!(
        made_up.field("labels"),
        Some(&Value::object([(
            "key",
            Value::from(format!("key-{}", draw("/labels/key") % 10_000))
        )]))
    );
    assert_eq!(
        made_up.field("note"),
        Some(&Value::from(format!("note-{}", draw("/note") % 10_000)))
    );
    assert_eq!(
        made_up.field("checksum"),
        Some(&Value::Bytes(draw("/checksum").to_be_bytes()[..4].to_vec()))
    );
    assert_eq!(made_up.field("shipped_on"), Some(&Value::from(20_442)), "2025-12-20");
    assert_eq!(
        made_up.field("shipped_at"),
        Some(&Value::from(1_766_225_601_000_000_i64))
    );
    // The shipment comes again in `next`, which is null there.
    assert_eq!(made_up.field("next"), Some(&Value::Null));

    assert_eq!(
        schema.make_up(&OFFSET_0)?,
        made_up,
        "the same draws make up the same shipment"
    );
    assert_eq!(
        schema.decode(&schema.encode(&made_up)?),
        Ok(made_up),
        "a made-up shipment reads back"
    );
    Ok(())
}

#[test]
fn a_record_that_comes_again_takes_another_type_or_nothing() -> Result<(), Misfit> {
    let text = |path: &str| {
        let name = path.trim_start_matches('/');
        format!("{name}-{}", OFFSET_0.draw(&ValuePath::from_pointer(path)) % 10_000)
    };
    let or_text = Schema::avro(
        r#"{"type": "record", "name": "Node", "fields": [
            {"name": "name", "type": "string"},
            {"name": "next", "type": ["Node", "string"]}
        ]}"#,
    )
    .expect("an Avro schema");
    let or_empty = Schema::avro(
        r#"{"type": "record", "name": "Node", "fields": [
            {"name": "children", "type": {"type": "array", "items": {"type": "map", "values": "Node"}}}
        ]}"#,
    )
    .expect("an Avro schema");
    let endless = Schema::avro(r#"{"type": "record", "name": "Node", "fields": [{"name": "next", "type": "Node"}]}"#)
        .expect("an Avro schema");

    assert_eq!(
        or_text.make_up(&OFFSET_0)?,
        Value::object([
            ("name", Value::from(text("/name"))),
            ("next", Value::from(text("/next")))
        ])
    );
    assert_eq!(
        or_empty.make_up(&OFFSET_0)?,
        Value::object([("children", Value::list([Value::object::<&str>([])]))])
    );
    assert_eq!(
        endless.make_up(&OFFSET_0).map_err(|misfit| misfit.path),
        Err(ValuePath::root().field("next")),
        "no null, no default and no empty value where the record comes again"
    );
    Ok(())
}

#[test]
fn two_schemas_are_equal_when_they_read_as_the_same_schema() {
    let spaced =
        Schema::avro(r#"{ "type": "record", "name": "Order", "fields": [ {"name": "id", "type": "string"} ] }"#)
            .expect("an order");
    let reordered =
        Schema::avro(r#"{"fields":[{"type":"string","name":"id"}],"name":"Order","type":"record"}"#).expect("an order");
    let other =
        Schema::avro(r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#).expect("an order");

    assert_eq!(spaced, reordered);
    assert_ne!(spaced, other);
}

#[cfg(feature = "json")]
#[test]
fn an_avro_schema_is_no_json_schema_of_the_same_text() {
    let text = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}"#;

    assert_ne!(Schema::json(text).ok(), Schema::avro(text).ok());
}

#[test]
fn a_schema_that_names_a_type_it_does_not_define_does_not_read() {
    let error = Schema::avro(r#"{"type":"record","name":"Order","fields":[{"name":"customer","type":"Customer"}]}"#);

    assert_eq!(error.map_err(|error| error.format), Err(Format::Avro));
    assert!(Schema::avro("{\"type\": ").is_err(), "no JSON");
}

#[test]
fn a_body_that_is_no_record_does_not_decode() {
    let order = Schema::avro(ORDER).expect("the Avro schema of example 06");

    assert!(order.decode(b"\x0e").is_err(), "the body ends inside the id");
    assert!(order.decode(&[0xff; 11]).is_err(), "a number longer than ten bytes");
    let mut longer = Schema::avro("\"long\"")
        .expect("a long")
        .encode(&Value::from(1))
        .expect("a long");
    longer.push(0);
    assert!(
        Schema::avro("\"long\"").expect("a long").decode(&longer).is_err(),
        "a byte after the value"
    );
}
