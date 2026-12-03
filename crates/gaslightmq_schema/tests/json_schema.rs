//! A JSON Schema encodes a value, decodes it back, and names the field that does not fit.

#![cfg(feature = "json")]

use gaslightmq_schema::{DecodeError, Format, Misfit, Number, Schema, SchemaError, Value, ValuePath};

const ORDER: &str = r#"{
    "type": "object",
    "properties": {
        "id": {"type": "string"},
        "amount": {"type": "number", "minimum": 0},
        "items": {"type": "array", "items": {"type": "object", "properties": {"sku": {"type": "string"}}}}
    },
    "required": ["id", "amount"]
}"#;

fn order() -> Value {
    Value::object([
        ("id", Value::from("order-17")),
        ("amount", Value::from(Number::decimal(12950, 2))),
        ("items", Value::list([Value::object([("sku", Value::from("sku-1"))])])),
    ])
}

#[test]
fn a_value_that_fits_encodes_and_decodes_back() -> Result<(), SchemaError> {
    let schema = Schema::json(ORDER)?;

    let body = schema.encode(&order()).expect("an order that fits");

    assert_eq!(body, br#"{"id":"order-17","amount":129.50,"items":[{"sku":"sku-1"}]}"#);
    assert_eq!(schema.decode(&body), Ok(order()));
    assert_eq!(schema.format(), Format::Json);
    Ok(())
}

#[test]
fn a_whole_number_fits_a_field_that_holds_decimals() -> Result<(), SchemaError> {
    let schema = Schema::json(ORDER)?;

    let whole = Value::object([("id", Value::from("order-17")), ("amount", Value::from(129))]);

    assert_eq!(schema.fits(&whole), Ok(()));
    Ok(())
}

#[test]
fn a_value_that_does_not_fit_names_its_field() -> Result<(), SchemaError> {
    let schema = Schema::json(ORDER)?;
    let wrong_sku = Value::object([
        ("id", Value::from("order-17")),
        ("amount", Value::from(1)),
        ("items", Value::list([Value::object([("sku", Value::from(42))])])),
    ]);
    let missing_amount = Value::object([("id", Value::from("order-17"))]);

    let misfit = schema.encode(&wrong_sku).expect_err("a sku that is no string");
    let missing = schema.fits(&missing_amount).expect_err("an order without an amount");

    assert_eq!(misfit.path, ValuePath::root().field("items").item(0).field("sku"));
    assert_eq!(
        misfit.to_string(),
        "`/items/0/sku` does not fit its schema: 42 is not of type \"string\""
    );
    assert_eq!(
        missing,
        Misfit {
            path: ValuePath::root(),
            reason: "\"amount\" is a required property".to_owned()
        }
    );
    assert_eq!(
        missing.to_string(),
        "the record does not fit its schema: \"amount\" is a required property"
    );
    Ok(())
}

#[test]
fn a_body_that_is_no_json_does_not_decode() -> Result<(), SchemaError> {
    let schema = Schema::json(ORDER)?;

    let error = schema.decode(br#"{"id": "#).expect_err("half an order");

    assert_eq!(
        error,
        DecodeError {
            format: Format::Json,
            reason: "not JSON at byte 7: the text ends before a value".to_owned()
        }
    );
    assert_eq!(
        error.to_string(),
        "the body of the record is no json value: not JSON at byte 7: the text ends before a value"
    );
    assert!(schema.decode(&[0xff]).is_err());
    Ok(())
}

#[test]
fn spacing_and_the_order_of_keys_do_not_make_another_schema() -> Result<(), SchemaError> {
    let compact = Schema::json(r#"{"type":"object","properties":{"id":{"type":"string"}}}"#)?;
    let spread = Schema::json("{\n  \"properties\": { \"id\": { \"type\": \"string\" } },\n  \"type\": \"object\"\n}")?;
    let other = Schema::json(r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#)?;

    assert_eq!(compact, spread);
    assert_ne!(compact, other);
    assert_eq!(
        spread.text(),
        "{\n  \"properties\": { \"id\": { \"type\": \"string\" } },\n  \"type\": \"object\"\n}"
    );
    Ok(())
}

#[test]
fn a_schema_that_does_not_read_says_why() {
    let not_json = Schema::json(r#"{"type": "#).expect_err("no JSON");
    let not_a_schema = Schema::json(r#""string""#).expect_err("no JSON Schema");
    let unknown_type = Schema::json(r#"{"type": "text"}"#).expect_err("no type of JSON Schema");
    let elsewhere = Schema::json(r#"{"$ref": "https://example.com/order.json"}"#).expect_err("a schema elsewhere");

    assert_eq!(
        not_json.to_string(),
        "the json schema does not read: not JSON at byte 9: the text ends before a value"
    );
    assert_eq!(not_a_schema.reason, "a JSON Schema is an object or a boolean");
    assert_eq!(unknown_type.format, Format::Json);
    assert_eq!(elsewhere.format, Format::Json);
}

#[test]
fn a_whole_number_past_64_bits_still_fits_an_integer() -> Result<(), SchemaError> {
    let schema = Schema::json(r#"{"type": "integer"}"#)?;
    let big = Value::from(Number::from(18_446_744_073_709_551_616_i128));

    assert_eq!(schema.fits(&big), Ok(()));
    assert!(schema.fits(&Value::from(Number::decimal(15, 1))).is_err());
    Ok(())
}
