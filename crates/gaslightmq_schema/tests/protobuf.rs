//! A message of a `.proto` file reads from the text of the file, encodes and decodes a record in Protobuf's encoding,
//! says where a value does not fit, and makes up a message from the draws of the record.

#![cfg(feature = "protobuf")]

use gaslightmq_schema::{
    Draws, Format, Frame, MessagePlace, Misfit, Number, Schema, SchemaId, Subject, SubjectName, Subjects, Value,
    ValuePath,
};

/// A file with an order, a message inside another one, and the types that a made-up message covers.
const SHOP: &str = r#"
syntax = "proto3";
package shop;

import "google/protobuf/timestamp.proto";

message Customer {
    string name = 1;
}

message Shop {
    message Order {
        string id = 1;
        string customer = 2;
        double amount = 3;
        google.protobuf.Timestamp placed_at = 4;
        Status status = 5;
        repeated Item items = 6;
        map<string, int32> stock = 7;
        repeated int32 counts = 8;
        optional bool express = 9;
        oneof payment {
            string card = 10;
            string invoice = 11;
        }
        bytes reference = 12;
        int64 sequence = 13;
    }
    repeated Order orders = 1;
}

message Item {
    string sku = 1;
    sint32 quantity = 2;
    float price = 3;
}

enum Status {
    PLACED = 0;
    PAID = 1;
    SHIPPED = 2;
}
"#;

/// A record of the topic `orders` of example 06, with its `record` number of the deriving function.
struct Record {
    record: u64,
    timestamp: i64,
}

/// The record at offset 0 of partition 0.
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

fn number(text: &str) -> Value {
    Value::Number(text.parse::<Number>().expect("a number"))
}

fn order() -> Schema {
    Schema::protobuf(SHOP)
        .and_then(|shop| shop.message("Shop.Order"))
        .expect("the order of the shop")
}

#[test]
fn an_order_encodes_its_fields_in_the_order_of_their_numbers() -> Result<(), Misfit> {
    let order = order();
    let value = Value::object([
        ("customer", Value::from("acme")),
        ("id", Value::from("order-0")),
        ("amount", Value::from(0)),
        (
            "counts",
            Value::list([Value::from(1), Value::from(2), Value::from(300)]),
        ),
        ("stock", Value::object([("b", Value::from(2)), ("a", Value::from(0))])),
        ("express", Value::from(false)),
    ]);

    let body = order.encode(&value)?;

    let expected = [
        &b"\x0a\x07order-0"[..],
        b"\x12\x04acme",
        // `amount` holds the default of its type, and is left out.
        // `stock`, in the order of the value, and without the default 0 of the entry `a`.
        b"\x3a\x05\x0a\x01b\x10\x02",
        b"\x3a\x03\x0a\x01a",
        // `counts`, packed.
        b"\x42\x04\x01\x02\xac\x02",
        // `express` has presence, so false is written.
        b"\x48\x00",
    ]
    .concat();
    assert_eq!(body, expected);
    Ok(())
}

#[test]
fn a_decoded_order_holds_every_field_without_presence() -> Result<(), Misfit> {
    let order = order();
    let value = Value::object([
        ("id", Value::from("order-0")),
        ("status", Value::from("PAID")),
        (
            "items",
            Value::list([Value::object([
                ("sku", Value::from("sku-1")),
                ("quantity", Value::from(-2)),
            ])]),
        ),
        ("stock", Value::object([("b", Value::from(2)), ("a", Value::from(1))])),
        ("invoice", Value::from("inv-7")),
        ("reference", Value::Bytes(vec![0, 255])),
        ("sequence", Value::from(-9_007_199_254_740_993_i64)),
    ]);

    let decoded = order.decode(&order.encode(&value)?);

    assert_eq!(
        decoded,
        Ok(Value::object([
            ("id", Value::from("order-0")),
            ("customer", Value::from("")),
            ("amount", Value::from(0)),
            ("status", Value::from("PAID")),
            (
                "items",
                Value::list([Value::object([
                    ("sku", Value::from("sku-1")),
                    ("quantity", Value::from(-2)),
                    ("price", Value::from(0)),
                ])])
            ),
            // The keys of a map in their order.
            ("stock", Value::object([("a", Value::from(1)), ("b", Value::from(2))])),
            ("counts", Value::list([])),
            ("invoice", Value::from("inv-7")),
            ("reference", Value::Bytes(vec![0, 255])),
            ("sequence", Value::from(-9_007_199_254_740_993_i64)),
        ]))
    );
    Ok(())
}

#[test]
fn the_frame_holds_the_place_of_the_message() -> Result<(), Misfit> {
    let order = order();
    let customer = Schema::protobuf(SHOP).expect("the first message of the file");
    let value = Value::object([("id", Value::from("order-0"))]);

    let mut record = Vec::new();
    order.frame(SchemaId::from(2)).write(&mut record);
    record.extend(order.encode(&value)?);
    let mut first = Vec::new();
    customer.frame(SchemaId::from(1)).write(&mut first);

    // `Shop` is the second message of the file, and `Order` the first inside it: `[1, 0]`.
    assert_eq!(record, b"\0\0\0\0\x02\x04\x02\x00\x0a\x07order-0");
    // The first message of a file is the single byte zero.
    assert_eq!(first, b"\0\0\0\0\x01\x00");

    let (frame, body) = Frame::read(Format::Protobuf, &record).expect("a frame");
    assert_eq!(frame, Frame::of_message(SchemaId::from(2), MessagePlace::new(1, [0])));
    assert_eq!(
        order.decode(body).map(|decoded| decoded.field("id").cloned()),
        Ok(Some(Value::from("order-0")))
    );
    Ok(())
}

#[test]
fn a_frame_without_a_place_does_not_read() {
    assert!(Frame::read(Format::Protobuf, b"\0\0\0\0\x01").is_err());
    assert!(
        Frame::read(Format::Protobuf, b"\0\0\0\0\x01\x06\x00").is_err(),
        "three indexes and one byte"
    );
    assert!(
        Frame::read(Format::Protobuf, b"\0\0\0\0\x01\x02\x01").is_err(),
        "an index below zero"
    );
}

#[test]
fn a_misfit_names_its_field() {
    let order = order();
    let misfit = |value: Value| order.fits(&value).map_err(|misfit| misfit.path.as_str().to_owned());

    let price = Value::object([("items", Value::list([Value::object([("price", Value::from("cheap"))])]))]);
    assert_eq!(misfit(price), Err("/items/0/price".to_owned()));
    assert_eq!(
        misfit(Value::object([("colour", Value::from("red"))])),
        Err("/colour".to_owned())
    );
    assert_eq!(
        misfit(Value::object([("status", Value::from("LOST"))])),
        Err("/status".to_owned())
    );
    let both = Value::object([("card", Value::from("visa")), ("invoice", Value::from("inv-7"))]);
    assert_eq!(misfit(both), Err("/invoice".to_owned()));
    let large = Value::object([(
        "items",
        Value::list([Value::object([("quantity", Value::from(1_i64 << 40))])]),
    )]);
    assert_eq!(misfit(large), Err("/items/0/quantity".to_owned()));
    assert_eq!(
        misfit(Value::object([("stock", Value::object([("a", Value::from("many"))]))])),
        Err("/stock/a".to_owned())
    );
    assert_eq!(
        misfit(Value::object([("id", Value::Null)])),
        Ok(()),
        "null is a field that is not set"
    );
}

#[test]
fn a_message_is_named_in_its_package_or_in_full() {
    let in_package = Schema::protobuf(SHOP)
        .and_then(|shop| shop.message("Item"))
        .expect("the item");
    let in_full = Schema::protobuf(SHOP)
        .and_then(|shop| shop.message("shop.Item"))
        .expect("the item");

    assert_eq!(in_package, in_full);
    assert!(
        Schema::protobuf(SHOP).and_then(|shop| shop.message("Basket")).is_err(),
        "no such message"
    );
    assert!(
        Schema::protobuf(SHOP).and_then(|shop| shop.message("Status")).is_err(),
        "an enum is no message"
    );
    assert!(
        Schema::protobuf("syntax = \"proto3\";").is_err(),
        "a file without a message"
    );
    let elsewhere = "syntax = \"proto3\"; import \"shop/customer.proto\"; message Order { string id = 1; }";
    assert!(
        Schema::protobuf(elsewhere).is_err(),
        "a schema imports no other file of the workspace"
    );
}

#[test]
fn two_schemas_are_equal_when_they_read_as_the_same_message() {
    let spaced = Schema::protobuf("syntax = \"proto3\";\n\n// An order.\nmessage Order {\n    string id = 1;\n}\n")
        .expect("an order");
    let tight = Schema::protobuf(r#"syntax="proto3";message Order{string id=1;}"#).expect("an order");
    let renumbered = Schema::protobuf(r#"syntax="proto3";message Order{string id=2;}"#).expect("an order");

    assert_eq!(spaced, tight);
    assert_ne!(tight, renumbered);

    let subjects = Subjects::new([
        (SubjectName::value_of("orders.us"), tight),
        (SubjectName::value_of("orders.eu"), spaced),
        (SubjectName::value_of("returns"), renumbered),
    ])
    .expect("one schema for each subject");
    let ids: Vec<u32> = subjects.iter().map(|subject| subject.id().get()).collect();
    assert_eq!(ids, [1, 1, 2]);
}

#[test]
fn an_order_is_made_up_from_the_draws_of_its_fields() -> Result<(), Misfit> {
    let order = order();
    let draw = |path: &str| OFFSET_0.draw(&ValuePath::from_pointer(path));

    let made_up = order.make_up(&OFFSET_0)?;

    assert_eq!(made_up.field("id"), Some(&Value::from("id-5694")));
    assert_eq!(made_up.field("customer"), Some(&Value::from("customer-7095")));
    assert_eq!(made_up.field("amount"), Some(&number("732.72")));
    assert_eq!(
        made_up.field("placed_at"),
        Some(&Value::object([
            ("seconds", Value::from(1_766_225_601_i64)),
            ("nanos", Value::from(0))
        ]))
    );
    let status = ["PLACED", "PAID", "SHIPPED"][usize::try_from(draw("/status") % 3).expect("an index")];
    assert_eq!(made_up.field("status"), Some(&Value::from(status)));
    let first_item = match made_up.field("items") {
        Some(Value::List(items)) => items.first(),
        _ => None,
    };
    let sku = format!("sku-{}", draw("/items/0/sku") % 10_000);
    assert_eq!(first_item.and_then(|item| item.field("sku")), Some(&Value::from(sku)));
    assert_eq!(
        made_up.field("stock"),
        Some(&Value::object([("key", Value::from(draw("/stock/key") % 1000))]))
    );
    assert_eq!(
        made_up.field("card"),
        Some(&Value::from(format!("card-{}", draw("/card") % 10_000)))
    );
    assert_eq!(made_up.field("invoice"), None, "a oneof makes up its first field");
    assert_eq!(
        made_up.field("reference"),
        Some(&Value::Bytes(draw("/reference").to_be_bytes().to_vec()))
    );

    assert_eq!(
        order.make_up(&OFFSET_0)?,
        made_up,
        "the same draws make up the same order"
    );
    assert_eq!(
        order.decode(&order.encode(&made_up)?),
        Ok(made_up),
        "a made-up order reads back"
    );
    Ok(())
}

#[test]
fn a_message_that_holds_itself_is_made_up_once() -> Result<(), Misfit> {
    let node = Schema::protobuf(
        r#"syntax = "proto3";
        message Node {
            string name = 1;
            Node next = 2;
            repeated Node children = 3;
            map<int64, Node> by_number = 4;
            map<int64, string> labels = 5;
        }"#,
    )
    .expect("a node");

    let made_up = node.make_up(&OFFSET_0)?;

    assert_eq!(
        made_up,
        Value::object([
            (
                "name",
                Value::from(format!(
                    "name-{}",
                    OFFSET_0.draw(&ValuePath::root().field("name")) % 10_000
                ))
            ),
            ("children", Value::list([])),
            ("by_number", Value::object::<&str>([])),
            (
                "labels",
                Value::object([(
                    "0",
                    Value::from(format!(
                        "0-{}",
                        OFFSET_0.draw(&ValuePath::from_pointer("/labels/0")) % 10_000
                    ))
                )])
            ),
        ])
    );
    Ok(())
}

#[test]
fn two_subjects_that_name_two_messages_of_one_file_share_its_id() -> Result<(), Misfit> {
    let order = order();
    let item = Schema::protobuf(SHOP)
        .and_then(|shop| shop.message("Item"))
        .expect("the item");
    assert_eq!(order, item, "one file is one schema");
    let subjects = Subjects::new([
        (SubjectName::value_of("orders"), order.clone()),
        (SubjectName::value_of("items"), item.clone()),
    ])
    .expect("one schema for each subject");
    let id = |topic: &str| subjects.get(&SubjectName::value_of(topic)).map(Subject::id);
    assert_eq!(id("orders"), Some(SchemaId::from(1)));
    assert_eq!(id("items"), Some(SchemaId::from(1)));

    let record = |schema: &Schema, value: &Value| -> Result<Vec<u8>, Misfit> {
        let mut record = Vec::new();
        schema.frame(SchemaId::from(1)).write(&mut record);
        record.extend(schema.encode(value)?);
        Ok(record)
    };
    let an_order = Value::object([("id", Value::from("order-0"))]);
    let an_item = Value::object([("sku", Value::from("sku-1")), ("quantity", Value::from(2))]);
    let records = [record(&order, &an_order)?, record(&item, &an_item)?];

    // Whichever subject the ID finds, the place in each frame says which message the record is.
    let registered = subjects.schema(SchemaId::from(1)).expect("the schema of the ID");
    let decoded: Vec<Value> = records
        .iter()
        .map(|record| {
            let (frame, body) = Frame::read(Format::Protobuf, record).expect("a frame");
            registered.decode_framed(&frame, body).expect("a message")
        })
        .collect();
    assert_eq!(decoded[0].field("id"), Some(&Value::from("order-0")));
    assert_eq!(
        decoded[1],
        Value::object([
            ("sku", Value::from("sku-1")),
            ("quantity", Value::from(2)),
            ("price", Value::from(0))
        ])
    );
    Ok(())
}

#[test]
fn a_frame_that_places_no_message_of_the_file_does_not_decode() {
    let mut record = Vec::new();
    Frame::of_message(SchemaId::from(1), MessagePlace::new(1, [5])).write(&mut record);
    let (frame, body) = Frame::read(Format::Protobuf, &record).expect("a frame");

    assert!(order().decode_framed(&frame, body).is_err());
}
