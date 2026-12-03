//! A schema makes up the value of a record from its types and the draws of the record, and nothing else.
//!
//! The draws here come from the deriving function of `world.md`, and the record of example 06:
//! the seed 7, the topic `orders`, partition 0 and offset 0.

#![cfg(feature = "json")]

use gaslightmq_schema::{Draws, Misfit, Schema, Value, ValuePath};

/// The record of example 06 at partition 0 and offset 0, with its golden `record` number.
const ORDER_0: Record = Record {
    record: 0x0082_48fe_4115_e614,
    timestamp: 1_766_225_601_000,
};

/// One record of a topic: its `record` number of the deriving function, and its timestamp.
struct Record {
    record: u64,
    timestamp: i64,
}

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

#[test]
fn an_order_is_made_up_from_the_draws_of_its_fields() -> Result<(), Misfit> {
    let order = Schema::json(
        r#"{
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "customer": {"type": "string"},
                "amount": {"type": "number"},
                "placed_at": {"type": "string", "format": "date-time"}
            },
            "required": ["id", "customer", "amount", "placed_at"]
        }"#,
    )
    .expect("a JSON Schema");

    let made_up = order.make_up(&ORDER_0)?;

    // The text, the decimals and the time that example 06 makes up for its Avro order.
    assert_eq!(
        made_up.to_json(),
        r#"{"id":"id-5694","customer":"customer-7095","amount":732.72,"placed_at":"2025-12-20T10:13:21.000Z"}"#
    );
    assert_eq!(
        order.make_up(&ORDER_0)?,
        made_up,
        "the same draws make up the same order"
    );
    Ok(())
}

#[test]
fn a_uuid_is_the_draw_and_its_mix() -> Result<(), Misfit> {
    // The record at offset 41 of partition 2 of the topic `orders` of example 02.
    let record = Record {
        record: 0xb9cd_cf03_fe79_08fc,
        timestamp: 0,
    };
    let reference = Schema::json(r#"{"type": "object", "properties": {"ref": {"type": "string", "format": "uuid"}}}"#)
        .expect("a JSON Schema");

    let made_up = reference.make_up(&record)?;

    assert_eq!(
        made_up.field("ref"),
        Some(&Value::from("134835d8-ae1b-4024-8013-15df79dd153b"))
    );
    Ok(())
}

#[test]
fn simple_limits_count() -> Result<(), Misfit> {
    let limited = Schema::json(
        r#"{
            "type": "object",
            "properties": {
                "status": {"enum": ["placed", "paid", "shipped"]},
                "currency": {"const": "EUR"},
                "quantity": {"type": "integer", "minimum": 1, "maximum": 5},
                "price": {"type": "number", "minimum": 5.00, "maximum": 500.00},
                "express": {"type": "boolean"},
                "items": {"type": "array", "items": {"type": "string"}},
                "note": {"type": ["null", "string"]}
            }
        }"#,
    )
    .expect("a JSON Schema");

    let made_up = limited.make_up(&ORDER_0)?;

    let draw = |field: &str| ORDER_0.draw(&ValuePath::root().field(field));
    let status = ["placed", "paid", "shipped"][usize::try_from(draw("status") % 3).expect("an index")];
    let quantity = 1 + draw("quantity") % 5;
    let price = 500 + draw("price") % 49_501;
    let items = ORDER_0.draw(&ValuePath::root().field("items").item(0)) % 10_000;
    assert_eq!(
        made_up.to_json(),
        format!(
            r#"{{"status":"{status}","currency":"EUR","quantity":{quantity},"price":{}.{:02},"express":{},"items":["items-{items}"],"note":"note-{}"}}"#,
            price / 100,
            price % 100,
            draw("express") % 2 == 1,
            draw("note") % 10_000,
        )
    );
    Ok(())
}

#[test]
fn a_type_that_holds_itself_is_made_up_once() -> Result<(), Misfit> {
    let category = Schema::json(
        r##"{
            "$ref": "#/$defs/category",
            "$defs": {
                "category": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "parent": {"$ref": "#/$defs/category"},
                        "children": {"type": "array", "items": {"$ref": "#/$defs/category"}}
                    },
                    "required": ["name", "children"]
                }
            }
        }"##,
    )
    .expect("a JSON Schema");

    let made_up = category.make_up(&ORDER_0)?;

    let name = ORDER_0.draw(&ValuePath::root().field("name")) % 10_000;
    assert_eq!(made_up.to_json(), format!(r#"{{"name":"name-{name}","children":[]}}"#));
    Ok(())
}

#[test]
fn a_made_up_value_that_does_not_fit_names_its_field() {
    let coded =
        Schema::json(r#"{"type": "object", "properties": {"code": {"type": "string", "pattern": "^[A-Z]{3}$"}}}"#)
            .expect("a JSON Schema");

    let misfit = coded
        .make_up(&ORDER_0)
        .expect_err("made-up text that the pattern does not allow");

    assert_eq!(misfit.path, ValuePath::root().field("code"));
}

#[test]
fn a_lone_bound_counts_from_itself() -> Result<(), Misfit> {
    let bounded = Schema::json(
        r#"{
            "type": "object",
            "properties": {
                "quantity": {"type": "integer", "minimum": 10},
                "temperature": {"type": "integer", "maximum": -40},
                "discount": {"type": "number", "maximum": 5.5},
                "weight": {"type": "number", "minimum": 1000.125}
            }
        }"#,
    )
    .expect("a JSON Schema");

    let made_up = bounded.make_up(&ORDER_0)?;

    let draw = |field: &str| ORDER_0.draw(&ValuePath::root().field(field));
    let discount = 550 - i64::try_from(draw("discount") % 100_000).expect("a number of five digits");
    let weight = 1_000_125 + 10 * (draw("weight") % 100_000);
    assert_eq!(
        made_up.to_json(),
        format!(
            r#"{{"quantity":{},"temperature":{},"discount":{}{}.{:02},"weight":{}.{:03}}}"#,
            10 + draw("quantity") % 1000,
            -40 - i64::try_from(draw("temperature") % 1000).expect("a number of three digits"),
            if discount < 0 { "-" } else { "" },
            discount.abs() / 100,
            discount.abs() % 100,
            weight / 1000,
            weight % 1000,
        )
    );
    Ok(())
}
